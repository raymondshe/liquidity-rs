use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use reqwest::{Client, StatusCode};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};
use thiserror::Error;

use super::model::{
    BackendState, BackendsResponse, BookView, DeliverySide, DeliveryState, DepthView, DeskOrder,
    EngineOrder, OrdersView, PerpState,
};
use crate::venue::model::OpenOrderRow;

#[derive(Debug, Error)]
pub enum DeliveryError {
    #[error("delivery transport error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("delivery API error ({status}): {message}")]
    Api {
        status: u16,
        kind: Option<String>,
        message: String,
    },
    #[error("delivery invalid JSON: {0}")]
    InvalidJson(#[from] serde_json::Error),
    #[error("delivery request failed: {0}")]
    Other(String),
}

impl DeliveryError {
    pub fn is_not_found(&self) -> bool {
        match self {
            Self::Api {
                status,
                kind,
                message,
            } => {
                *status == StatusCode::NOT_FOUND.as_u16()
                    || kind.as_deref().is_some_and(|kind| {
                        matches!(
                            kind,
                            "order_not_found" | "delivery_order_not_found" | "order_terminal"
                        )
                    })
                    || message.contains("no delivery order")
                    || message.contains("order_terminal")
                    || message.contains("unknown")
            }
            _ => false,
        }
    }

    pub fn is_amend_pending(&self) -> bool {
        match self {
            Self::Api { kind, message, .. } => {
                kind.as_deref() == Some("amend_pending") || message.contains("amend_pending")
            }
            _ => false,
        }
    }

    pub fn is_retryable_halt(&self) -> bool {
        match self {
            Self::Api {
                status,
                kind,
                message,
            } => {
                let kind = kind.as_deref().unwrap_or_default();
                *status >= 500
                    || matches!(
                        kind,
                        "admission"
                            | "unavailable"
                            | "timeout"
                            | "delivery_contract_not_trading"
                            | "delivery_mark_unavailable"
                            | "delivery_mark_unhealthy"
                            | "delivery_mark_stale"
                            | "delivery_price_band"
                            | "target_closed"
                    )
                    || message.contains("target_closed")
                    || message.contains("close_only")
                    || message.contains("not_trading")
                    || message.contains("mark is older")
                    || message.contains("mark is unhealthy")
                    || message.contains("mark is unavailable")
                    || message.contains("mark unavailable")
                    || message.contains("not published a mark")
                    || message.contains("insufficient")
            }
            Self::Transport(_) => true,
            _ => false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderStateOutcome {
    Active { sequence: u64, state: String },
    Terminal { state: String },
    Pending { intent_id: String, state: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlaceOutcome {
    pub outcome: OrderStateOutcome,
    pub intent_id: Option<String>,
    pub error: Option<String>,
}

#[derive(Clone, Debug)]
pub struct StatusOutcome {
    pub state: String,
    pub engine_sequence: Option<u64>,
    pub amend_pending: bool,
    pub cancel_pending: bool,
    pub error: Option<String>,
}

#[derive(Clone, Debug)]
pub struct BatchOrder {
    pub side: DeliverySide,
    pub price: Decimal,
    pub volume: Decimal,
    pub leverage: u32,
    pub reduce_only: bool,
    pub post_only: bool,
    pub client_order_id: String,
}

#[derive(Clone, Debug, Deserialize)]
struct PublicBookResponse {
    #[serde(default, alias = "market_seq")]
    sequence: u64,
    depth: DepthView,
}

#[derive(Clone, Debug)]
pub struct DeliveryClient {
    client: Client,
    base_url: String,
    user_id: u64,
    wait_ms: u64,
}

impl DeliveryClient {
    pub fn new(base_url: &str, user_id: u64, wait_ms: u64) -> Result<Self> {
        let parsed = reqwest::Url::parse(base_url)
            .with_context(|| format!("invalid delivery REST URL {base_url:?}"))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            bail!("invalid delivery REST URL {base_url:?}");
        }
        let client = Client::builder()
            .timeout(Duration::from_secs(12))
            .user_agent(concat!("liquidity-rs-delivery/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            user_id,
            wait_ms: wait_ms.min(2_000),
        })
    }

    pub fn user_id(&self) -> u64 {
        self.user_id
    }

    fn url(&self, path: &str) -> String {
        if path.starts_with("http://") || path.starts_with("https://") {
            path.to_string()
        } else {
            format!("{}{path}", self.base_url)
        }
    }

    pub async fn backends(&self) -> Result<BackendsResponse, DeliveryError> {
        let response = self.client.get(self.url("/api/v1/backends")).send().await?;
        let value = Self::decode_value(response).await?;
        Ok(serde_json::from_value(value)?)
    }

    /// Compose the legacy state view from the public scoped endpoints now
    /// that `/api/v1/state` is retired: backends catalogue for contract
    /// metadata, `/api/v1/book` for depth, `/api/v1/perp/account` for the
    /// delivery account/mark/positions and `/fapi/v1/openOrders` for the
    /// owner-scoped resting orders.
    pub async fn state(&self, target: &str, depth: u16) -> Result<DeliveryState, DeliveryError> {
        let backends = self.backends().await?;
        let target_info = backends
            .targets
            .iter()
            .find(|info| {
                info.id.eq_ignore_ascii_case(target) || info.symbol.eq_ignore_ascii_case(target)
            })
            .cloned()
            .ok_or_else(|| DeliveryError::Other(format!("unknown delivery target {target}")))?;
        let backend = BackendState {
            id: target_info.id.clone(),
            symbol: target_info.symbol.clone(),
            product: target_info.product.clone(),
            phase: target_info.phase.clone(),
            trading_status: target_info.trading_status.clone(),
            price_tick: target_info.price_tick.clone(),
            quantity_step: target_info.quantity_step.clone(),
            delivery_contract: target_info.delivery_contract,
            delivery_target: target_info.delivery_target,
            delivery_expiry_ts: target_info.delivery_expiry_ts,
            delivery_last_trade_ts: target_info.delivery_last_trade_ts,
            delivery_settlement_ts: target_info.delivery_settlement_ts,
            delivery_multiplier: target_info.delivery_multiplier.clone(),
            delivery_display_alias: target_info.delivery_display_alias.clone(),
            cutoff_time: target_info.cutoff_time,
            order_wait_ms: target_info.order_wait_ms,
        };
        let book_value = self
            .get_value(
                "/api/v1/book",
                &[
                    ("target", target.to_string()),
                    ("limit", depth.max(1).to_string()),
                ],
            )
            .await?;
        let book: PublicBookResponse = serde_json::from_value(book_value)?;
        let perp_value = self
            .get_value(
                "/api/v1/perp/account",
                &[
                    ("target", target.to_string()),
                    ("user_id", self.user_id.to_string()),
                ],
            )
            .await?;
        let perp: PerpState = serde_json::from_value(perp_value)?;
        let order_symbol = if target_info.symbol.is_empty() {
            target.to_string()
        } else {
            target_info.symbol.clone()
        };
        let orders_value = self
            .get_value(
                "/fapi/v1/openOrders",
                &[
                    ("symbol", order_symbol),
                    ("userId", self.user_id.to_string()),
                ],
            )
            .await?;
        let rows: Vec<OpenOrderRow> = serde_json::from_value(orders_value)?;
        let items: Vec<DeskOrder> = rows
            .into_iter()
            .filter(|row| !row.is_pending_cancel())
            .filter_map(|row| row.into_desk_order(self.user_id))
            .map(|desk| DeskOrder {
                order: EngineOrder {
                    side: desk.order.side,
                    price: desk.order.price,
                    volume: desk.order.volume,
                    sequence: desk.order.sequence,
                    owner_id: desk.order.owner_id,
                    timestamp: desk.order.timestamp,
                },
            })
            .collect();
        let total = items.len() as u64;
        Ok(DeliveryState {
            backend,
            symbol: None,
            book: Some(BookView {
                sequence: book.sequence,
                last_trade_price: None,
                depth: book.depth,
            }),
            orders: Some(OrdersView { total, items }),
            perp: Some(perp),
        })
    }

    async fn get_value(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<Value, DeliveryError> {
        let response = self.client.get(self.url(path)).query(query).send().await?;
        Self::decode_value(response).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn place(
        &self,
        target: &str,
        side: DeliverySide,
        price: Decimal,
        volume: Decimal,
        leverage: u32,
        reduce_only: bool,
        post_only: bool,
        client_order_id: &str,
    ) -> Result<PlaceOutcome, DeliveryError> {
        let body = json!({
            "side": side.as_str(),
            "user_id": self.user_id,
            "target": target,
            "type": "Limit",
            "tif": "GTC",
            "price": price.normalize().to_string(),
            "volume": volume.normalize().to_string(),
            "volume_unit": "base",
            "post_only": post_only,
            "reduce_only": reduce_only,
            "leverage": leverage,
            "maker_fee_rate": "0",
            "taker_fee_rate": "0",
            "client_order_id": client_order_id,
            "wait_ms": self.wait_ms,
        });
        let response = self
            .client
            .post(self.url("/api/v1/orders"))
            .header("X-Demo-Action", "submit")
            .json(&body)
            .send()
            .await?;
        let value = Self::decode_value(response).await?;
        self.place_from_value(value, target).await
    }

    /// Submit a same-target group of post-only orders in one BFF batch. The
    /// response preserves request order; per-item rejections are returned as
    /// terminal outcomes instead of failing the whole batch.
    pub async fn place_batch(
        &self,
        target: &str,
        orders: &[BatchOrder],
    ) -> Result<Vec<PlaceOutcome>, DeliveryError> {
        let tickets: Vec<Value> = orders
            .iter()
            .map(|order| {
                json!({
                    "side": order.side.as_str(),
                    "user_id": self.user_id,
                    "target": target,
                    "type": "Limit",
                    "tif": "GTC",
                    "price": order.price.normalize().to_string(),
                    "volume": order.volume.normalize().to_string(),
                    "volume_unit": "base",
                    "post_only": order.post_only,
                    "reduce_only": order.reduce_only,
                    "leverage": order.leverage,
                    "maker_fee_rate": "0",
                    "taker_fee_rate": "0",
                    "client_order_id": order.client_order_id,
                    "wait_ms": self.wait_ms,
                })
            })
            .collect();
        let response = self
            .client
            .post(self.url("/api/v1/orders/batch"))
            .header("X-Demo-Action", "submit")
            .json(&json!({ "orders": tickets }))
            .send()
            .await?;
        let value = Self::decode_value(response).await?;
        let results = value
            .get("results")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if results.len() != orders.len() {
            return Err(DeliveryError::Other(format!(
                "batch place returned {} results for {} orders",
                results.len(),
                orders.len()
            )));
        }
        Ok(results.iter().map(batch_place_outcome_from_value).collect())
    }

    async fn place_from_value(
        &self,
        value: Value,
        target: &str,
    ) -> Result<PlaceOutcome, DeliveryError> {
        let error = value
            .get("error")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let state = value
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let intent_id = value
            .get("intent_id")
            .and_then(json_id)
            .or_else(|| value.get("order_id").and_then(json_id));
        let sequence = value
            .get("sequence")
            .and_then(Value::as_u64)
            .or_else(|| value.get("engine_sequence").and_then(Value::as_u64));
        if error.is_some() || is_rejected(&state) {
            return Ok(PlaceOutcome {
                outcome: OrderStateOutcome::Terminal {
                    state: if state.is_empty() {
                        "rejected".to_string()
                    } else {
                        state
                    },
                },
                intent_id,
                error,
            });
        }
        if let Some(sequence) = sequence {
            if is_terminal(&state) {
                return Ok(PlaceOutcome {
                    outcome: OrderStateOutcome::Terminal { state },
                    intent_id,
                    error,
                });
            }
            return Ok(PlaceOutcome {
                outcome: OrderStateOutcome::Active { sequence, state },
                intent_id,
                error,
            });
        }
        let Some(intent_id) = intent_id else {
            return Ok(PlaceOutcome {
                outcome: OrderStateOutcome::Terminal {
                    state: if state.is_empty() {
                        "rejected".to_string()
                    } else {
                        state
                    },
                },
                intent_id: None,
                error,
            });
        };
        let deadline = Instant::now() + Duration::from_millis(self.wait_ms);
        let mut last_state = if state.is_empty() {
            "pending_submit".to_string()
        } else {
            state
        };
        loop {
            let status = self.order_status(&intent_id, target).await?;
            if !status.state.is_empty() {
                last_state = status.state.clone();
            }
            if let Some(sequence) = status.engine_sequence {
                if is_terminal(&last_state) {
                    return Ok(PlaceOutcome {
                        outcome: OrderStateOutcome::Terminal { state: last_state },
                        intent_id: Some(intent_id),
                        error: status.error.or(error),
                    });
                }
                return Ok(PlaceOutcome {
                    outcome: OrderStateOutcome::Active {
                        sequence,
                        state: last_state,
                    },
                    intent_id: Some(intent_id),
                    error: status.error.or(error),
                });
            }
            if is_terminal(&last_state) {
                return Ok(PlaceOutcome {
                    outcome: OrderStateOutcome::Terminal { state: last_state },
                    intent_id: Some(intent_id),
                    error: status.error.or(error),
                });
            }
            if Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(PlaceOutcome {
            outcome: OrderStateOutcome::Pending {
                intent_id,
                state: last_state,
            },
            intent_id: None,
            error,
        })
    }

    pub async fn order_status(
        &self,
        intent_id: &str,
        target: &str,
    ) -> Result<StatusOutcome, DeliveryError> {
        let response = self
            .client
            .get(self.url(&format!("/api/v1/orders/{intent_id}")))
            .query(&[("target", target.to_string())])
            .send()
            .await?;
        let value = Self::decode_value(response).await?;
        let error = value
            .get("error")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let engine_sequence = value
            .get("engine_sequence")
            .and_then(Value::as_u64)
            .or_else(|| value.get("sequence").and_then(Value::as_u64));
        let state = value
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let amend_pending = value
            .get("amend_pending")
            .and_then(Value::as_bool)
            .unwrap_or_else(|| normalized_state(&state) == "pendingamend");
        let cancel_pending = value
            .get("cancel_pending")
            .and_then(Value::as_bool)
            .unwrap_or_else(|| normalized_state(&state) == "pendingcancel");
        Ok(StatusOutcome {
            state,
            engine_sequence,
            amend_pending,
            cancel_pending,
            error,
        })
    }

    pub async fn cancel(
        &self,
        target: &str,
        side: DeliverySide,
        price: Decimal,
        sequence: u64,
        client_request_id: &str,
    ) -> Result<PlaceOutcome, DeliveryError> {
        let body = json!({
            "target": target,
            "user_id": self.user_id,
            "side": side.as_str(),
            "price": price.normalize().to_string(),
            "sequence": sequence,
            "client_request_id": client_request_id,
            "wait_ms": self.wait_ms,
        });
        let response = self
            .client
            .post(self.url("/api/v1/orders/cancel"))
            .header("X-Demo-Action", "submit")
            .json(&body)
            .send()
            .await?;
        let value = Self::decode_value(response).await?;
        let intent_id = value
            .get("intent_id")
            .and_then(json_id)
            .or_else(|| value.get("order_id").and_then(json_id));
        let error = value
            .get("error")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let state = value
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if normalized_state(&state) == "pendingcancel" {
            return Ok(PlaceOutcome {
                outcome: OrderStateOutcome::Pending {
                    intent_id: intent_id.unwrap_or_default(),
                    state,
                },
                intent_id: None,
                error: None,
            });
        }
        if is_terminal(&state) {
            return Ok(PlaceOutcome {
                outcome: OrderStateOutcome::Terminal { state },
                intent_id,
                error,
            });
        }
        if error.is_some() {
            return Ok(PlaceOutcome {
                outcome: OrderStateOutcome::Terminal {
                    state: if state.is_empty() {
                        "rejected".to_string()
                    } else {
                        state
                    },
                },
                intent_id,
                error,
            });
        }
        if state.is_empty() {
            return Ok(PlaceOutcome {
                outcome: OrderStateOutcome::Terminal {
                    state: "cancelled".to_string(),
                },
                intent_id,
                error: None,
            });
        }
        Ok(PlaceOutcome {
            outcome: OrderStateOutcome::Pending {
                intent_id: intent_id.unwrap_or_default(),
                state,
            },
            intent_id: None,
            error: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn amend(
        &self,
        target: &str,
        side: DeliverySide,
        old_price: Decimal,
        sequence: u64,
        new_price: Decimal,
        new_volume: Decimal,
        client_request_id: &str,
    ) -> Result<PlaceOutcome, DeliveryError> {
        let body = json!({
            "target": target,
            "user_id": self.user_id,
            "side": side.as_str(),
            "price": old_price.normalize().to_string(),
            "sequence": sequence,
            "new_price": new_price.normalize().to_string(),
            "new_volume": new_volume.normalize().to_string(),
            "client_request_id": client_request_id,
            "wait_ms": self.wait_ms,
        });
        let response = self
            .client
            .post(self.url("/api/v1/orders/amend"))
            .header("X-Demo-Action", "submit")
            .json(&body)
            .send()
            .await?;
        let value = Self::decode_value(response).await?;
        let intent_id = value.get("intent_id").and_then(json_id);
        let error = value
            .get("error")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let state = value
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("open")
            .to_string();
        let new_sequence = value
            .get("sequence")
            .and_then(Value::as_u64)
            .or_else(|| value.get("engine_sequence").and_then(Value::as_u64))
            .unwrap_or(sequence);
        if error.is_some() {
            return Ok(PlaceOutcome {
                outcome: OrderStateOutcome::Terminal {
                    state: if state.is_empty() {
                        "rejected".to_string()
                    } else {
                        state
                    },
                },
                intent_id,
                error,
            });
        }
        if is_terminal(&state) || is_rejected(&state) {
            return Ok(PlaceOutcome {
                outcome: OrderStateOutcome::Terminal { state },
                intent_id,
                error: None,
            });
        }
        if normalized_state(&state) == "pendingamend" {
            let deadline = Instant::now() + Duration::from_millis(self.wait_ms.max(500));
            loop {
                if let Some(id) = intent_id.as_deref() {
                    match self.order_status(id, target).await {
                        Ok(status) => {
                            if is_terminal(&status.state) || is_rejected(&status.state) {
                                return Ok(PlaceOutcome {
                                    outcome: OrderStateOutcome::Terminal {
                                        state: status.state,
                                    },
                                    intent_id,
                                    error: status.error,
                                });
                            }
                            if !status.amend_pending
                                && !status.cancel_pending
                                && let Some(sequence) = status.engine_sequence
                            {
                                return Ok(PlaceOutcome {
                                    outcome: OrderStateOutcome::Active {
                                        sequence,
                                        state: status.state,
                                    },
                                    intent_id,
                                    error: None,
                                });
                            }
                        }
                        Err(error) if error.is_not_found() => {
                            return Ok(PlaceOutcome {
                                outcome: OrderStateOutcome::Pending {
                                    intent_id: id.to_string(),
                                    state,
                                },
                                intent_id: None,
                                error: None,
                            });
                        }
                        Err(error) => return Err(error),
                    }
                }
                if Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            return Ok(PlaceOutcome {
                outcome: OrderStateOutcome::Pending {
                    intent_id: intent_id.unwrap_or_default(),
                    state,
                },
                intent_id: None,
                error: None,
            });
        }
        Ok(PlaceOutcome {
            outcome: OrderStateOutcome::Active {
                sequence: new_sequence,
                state,
            },
            intent_id,
            error: None,
        })
    }

    async fn decode_value(response: reqwest::Response) -> Result<Value, DeliveryError> {
        let status = response.status();
        let bytes = response.bytes().await?;
        if !status.is_success() {
            let value = serde_json::from_slice::<Value>(&bytes).ok();
            let kind = value
                .as_ref()
                .and_then(|value| {
                    value
                        .pointer("/error/kind")
                        .and_then(Value::as_str)
                        .or_else(|| value.get("kind").and_then(Value::as_str))
                })
                .map(ToOwned::to_owned);
            let message = value
                .as_ref()
                .and_then(|value| {
                    value
                        .pointer("/error/message")
                        .and_then(Value::as_str)
                        .or_else(|| value.get("error").and_then(Value::as_str))
                        .or_else(|| value.get("message").and_then(Value::as_str))
                        .or_else(|| value.get("msg").and_then(Value::as_str))
                })
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| String::from_utf8_lossy(&bytes).into_owned());
            return Err(DeliveryError::Api {
                status: status.as_u16(),
                kind,
                message,
            });
        }
        if bytes.is_empty() {
            return Ok(Value::Null);
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
}

fn batch_place_outcome_from_value(value: &Value) -> PlaceOutcome {
    let error = value
        .get("error")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let state = value
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let intent_id = value.get("intent_id").and_then(json_id);
    let sequence = value
        .get("sequence")
        .and_then(Value::as_u64)
        .or_else(|| value.get("engine_sequence").and_then(Value::as_u64));
    if error.is_some() || is_rejected(&state) {
        return PlaceOutcome {
            outcome: OrderStateOutcome::Terminal {
                state: if state.is_empty() {
                    "rejected".to_string()
                } else {
                    state
                },
            },
            intent_id,
            error,
        };
    }
    if let Some(sequence) = sequence {
        if is_terminal(&state) {
            return PlaceOutcome {
                outcome: OrderStateOutcome::Terminal { state },
                intent_id,
                error,
            };
        }
        return PlaceOutcome {
            outcome: OrderStateOutcome::Active { sequence, state },
            intent_id,
            error,
        };
    }
    if let Some(intent_id) = intent_id {
        return PlaceOutcome {
            outcome: OrderStateOutcome::Pending {
                intent_id: intent_id.clone(),
                state: if state.is_empty() {
                    "pending_submit".to_string()
                } else {
                    state
                },
            },
            intent_id: Some(intent_id),
            error,
        };
    }
    PlaceOutcome {
        outcome: OrderStateOutcome::Terminal {
            state: if state.is_empty() {
                "rejected".to_string()
            } else {
                state
            },
        },
        intent_id: None,
        error: error.or_else(|| Some("batch place returned no intent or sequence".to_string())),
    }
}

fn json_id(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(ToOwned::to_owned)
        .or_else(|| value.as_u64().map(|id| id.to_string()))
}

pub fn normalized_state(state: &str) -> String {
    state
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .collect::<String>()
        .to_ascii_lowercase()
}

pub fn is_terminal(state: &str) -> bool {
    matches!(
        normalized_state(state).as_str(),
        "filled" | "cancelled" | "canceled" | "rejected" | "expired" | "unknown"
    )
}

pub fn is_rejected(state: &str) -> bool {
    normalized_state(state) == "rejected"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_results_map_to_active_pending_and_rejected_outcomes() {
        let active = batch_place_outcome_from_value(&json!({
            "intent_id": "1",
            "state": "open",
            "sequence": 42,
            "error": null
        }));
        assert!(matches!(
            active.outcome,
            OrderStateOutcome::Active { sequence: 42, .. }
        ));

        let pending = batch_place_outcome_from_value(&json!({
            "intent_id": "2",
            "state": "pending_submit",
            "sequence": null,
            "error": null
        }));
        assert!(matches!(pending.outcome, OrderStateOutcome::Pending { .. }));
        assert_eq!(pending.intent_id.as_deref(), Some("2"));

        let rejected = batch_place_outcome_from_value(&json!({
            "intent_id": "",
            "state": null,
            "error": "insufficient collateral"
        }));
        assert!(matches!(
            rejected.outcome,
            OrderStateOutcome::Terminal { .. }
        ));
        assert_eq!(rejected.error.as_deref(), Some("insufficient collateral"));
    }
}
