use std::time::Duration;

use anyhow::Result;
use reqwest::{Client, StatusCode};
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;

use super::model::{
    AmendTicket, CancelView, ChainPage, ExchangeInfo, MarkView, OptionSymbol, OrderView,
    OverviewResponse, PlaceResponse, PlaceTicket,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct VenueState {
    #[serde(default)]
    book: Option<VenueBook>,
}

#[derive(Deserialize)]
struct VenueBook {
    depth: VenueDepth,
}

#[derive(Deserialize)]
struct VenueDepth {
    #[serde(default)]
    bids: Vec<VenueLevel>,
    #[serde(default)]
    asks: Vec<VenueLevel>,
}

#[derive(Deserialize)]
struct VenueLevel {
    price: String,
}

#[derive(Debug, thiserror::Error)]
pub enum OptionsError {
    #[error("options transport error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("options API error ({status}): {message}")]
    Api { status: u16, message: String },
    #[error("invalid options JSON: {0}")]
    InvalidJson(#[from] serde_json::Error),
}

#[derive(Clone)]
pub struct OptionsClient {
    client: Client,
    base_url: String,
    user_id: u64,
}

impl OptionsClient {
    pub fn new(base_url: &str, user_id: u64) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .user_agent(concat!("liquidity-rs-options/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            user_id,
        })
    }

    pub fn user_id(&self) -> u64 {
        self.user_id
    }

    pub async fn exchange_info(&self) -> Result<ExchangeInfo, OptionsError> {
        self.get("/eapi/v1/exchangeInfo", &[]).await
    }

    pub async fn chain(&self, underlying: &str, expiry_ts: u64) -> Result<ChainPage, OptionsError> {
        self.get(
            "/options/v1/chain",
            &[
                ("underlying", underlying.to_string()),
                ("expiry_ts", expiry_ts.to_string()),
                ("limit", "500".to_string()),
            ],
        )
        .await
    }

    pub async fn overview(&self, symbol: &str) -> Result<OverviewResponse, OptionsError> {
        self.get(
            "/options/v1/overview",
            &[
                ("user_id", self.user_id.to_string()),
                ("symbol", symbol.to_string()),
            ],
        )
        .await
    }

    pub async fn mark(&self, symbol: &str) -> Result<MarkView, OptionsError> {
        self.get("/options/v1/mark", &[("symbol", symbol.to_string())])
            .await
    }

    /// Live contract book best bid/ask. The chain `bid`/`ask` fields are the
    /// pricer's theoretical quotes, not the matching-engine book.
    pub async fn best_bid_ask(&self, symbol: &str) -> Result<(Decimal, Decimal), OptionsError> {
        let state: VenueState = self
            .get(
                "/demo/api/state",
                &[
                    ("depth", "5".to_string()),
                    ("target", symbol.to_string()),
                    ("user_id", self.user_id.to_string()),
                ],
            )
            .await?;
        let Some(book) = state.book else {
            return Ok((Decimal::ZERO, Decimal::ZERO));
        };
        let bid = book
            .depth
            .bids
            .iter()
            .filter_map(|level| level.price.parse::<Decimal>().ok())
            .max()
            .unwrap_or(Decimal::ZERO);
        let ask = book
            .depth
            .asks
            .iter()
            .filter_map(|level| level.price.parse::<Decimal>().ok())
            .min()
            .unwrap_or(Decimal::ZERO);
        Ok((bid, ask))
    }

    pub async fn open_orders(&self, symbol: &str) -> Result<Vec<OrderView>, OptionsError> {
        let entries: Vec<super::model::OrderEntry> = self
            .get(
                "/options/v1/orders",
                &[
                    ("user_id", self.user_id.to_string()),
                    ("symbol", symbol.to_string()),
                    ("open", "true".to_string()),
                    ("limit", "512".to_string()),
                ],
            )
            .await?;
        Ok(entries.into_iter().map(|entry| entry.order).collect())
    }

    pub async fn place(&self, ticket: &PlaceTicket) -> Result<PlaceResponse, OptionsError> {
        self.post_json("/options/v1/orders", ticket).await
    }

    pub async fn cancel(&self, order_id: &str, symbol: &str) -> Result<CancelView, OptionsError> {
        let url = format!(
            "{}/options/v1/orders/{}?symbol={}",
            self.base_url, order_id, symbol
        );
        let response = self.client.delete(url).send().await?;
        self.decode(response).await
    }

    pub async fn amend(
        &self,
        order_id: &str,
        symbol: &str,
        price: &str,
        volume: &str,
    ) -> Result<CancelView, OptionsError> {
        let ticket = AmendTicket {
            price: price.to_string(),
            volume: volume.to_string(),
        };
        let url = format!(
            "{}/options/v1/orders/{}/amend?symbol={}",
            self.base_url, order_id, symbol
        );
        let response = self
            .client
            .post(url)
            .json(&ticket)
            .header("X-Demo-Action", "submit")
            .send()
            .await?;
        self.decode(response).await
    }

    /// Deposits quote collateral from the spot ledger into the options account.
    pub async fn deposit(&self, target: &str, amount: Decimal) -> Result<(), OptionsError> {
        let body = serde_json::json!({
            "user_id": self.user_id,
            "target": target,
            "from": "spot",
            "to": "options",
            "amount": amount.to_string(),
            "client_transfer_id": format!("options-mm-deposit-{}", super::now_ms()),
        });
        let response = self
            .client
            .post(format!("{}/demo/api/wallet/transfer", self.base_url))
            .json(&body)
            .header("X-Demo-Action", "submit")
            .send()
            .await?;
        let status = response.status();
        if status.is_success() {
            Ok(())
        } else {
            let message = response.text().await.unwrap_or_default();
            Err(OptionsError::Api {
                status: status.as_u16(),
                message,
            })
        }
    }

    pub async fn trading_symbols(
        &self,
        underlying: &str,
        expiries: &[u64],
    ) -> Result<Vec<OptionSymbol>, OptionsError> {
        let info = self.exchange_info().await?;
        let prefix = format!("{underlying}-");
        Ok(info
            .option_symbols
            .into_iter()
            .filter(|symbol| {
                symbol.symbol.starts_with(&prefix)
                    || symbol.underlying.eq_ignore_ascii_case(underlying)
                    || symbol
                        .underlying
                        .eq_ignore_ascii_case(&format!("{underlying}USD"))
            })
            .filter(|symbol| expiries.contains(&symbol.expiry_date))
            .collect())
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T, OptionsError> {
        let response = self
            .client
            .get(format!("{}{path}", self.base_url))
            .query(query)
            .send()
            .await?;
        self.decode(response).await
    }

    async fn post_json<B: serde::Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, OptionsError> {
        let response = self
            .client
            .post(format!("{}{path}", self.base_url))
            .json(body)
            .header("X-Demo-Action", "submit")
            .send()
            .await?;
        self.decode(response).await
    }

    async fn decode<T: DeserializeOwned>(
        &self,
        response: reqwest::Response,
    ) -> Result<T, OptionsError> {
        let status = response.status();
        let text = response.text().await?;
        if status.is_success() {
            return serde_json::from_str(&text).map_err(OptionsError::InvalidJson);
        }
        let message = serde_json::from_str::<serde_json::Value>(&text)
            .ok()
            .and_then(|value| {
                value
                    .get("error")
                    .and_then(|error| error.get("message"))
                    .and_then(|message| message.as_str())
                    .map(ToOwned::to_owned)
                    .or_else(|| {
                        value
                            .get("message")
                            .and_then(|message| message.as_str())
                            .map(ToOwned::to_owned)
                    })
            })
            .unwrap_or(text);
        Err(OptionsError::Api {
            status: status.as_u16(),
            message,
        })
    }
}

pub fn is_not_trading(error: &OptionsError) -> bool {
    matches!(
        error,
        OptionsError::Api { message, .. } if message.contains("contract_not_trading")
    )
}

/// A delisted or settled expiry reports `unknown options target` (404). The
/// engine uses this to move its overview read to the current front chain.
pub fn is_unknown_contract(error: &OptionsError) -> bool {
    matches!(
        error,
        OptionsError::Api { status, message }
            if *status == StatusCode::NOT_FOUND.as_u16()
                && (message.contains("unknown options")
                    || message.contains("unknown contract")
                    || message.contains("contract_not_found"))
    )
}

pub fn is_unknown_order(error: &OptionsError) -> bool {
    matches!(
        error,
        OptionsError::Api { status, message }
            if *status == StatusCode::NOT_FOUND.as_u16()
                || message.contains("unknown options order")
                || message.contains("order_terminal")
                || message.contains("options_unknown_order")
    )
}
