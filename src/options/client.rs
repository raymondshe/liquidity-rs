use std::{collections::HashSet, time::Duration};

use anyhow::Result;
use reqwest::{Client, StatusCode};
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;

use super::model::{
    AmendTicket, CancelView, ChainPage, ExchangeInfo, MarkView, OptionContractSummary,
    OptionSymbol, OrderView, OverviewResponse, PlaceResponse, PlaceTicket,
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

    /// Full retained contract catalog, including expired/delisted contracts.
    /// Used to resolve the symbol/expiry of stale open orders after a restart.
    pub async fn contracts(
        &self,
        underlying: &str,
    ) -> Result<Vec<OptionContractSummary>, OptionsError> {
        self.get(
            "/options/v1/contracts",
            &[("underlying", underlying.to_string())],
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

    /// Fetch every open order for the user/underlying from the paginated
    /// options ledger. The BFF honours `underlying` as a scope filter and
    /// returns at most 512 rows per page, signalling continuation through
    /// `X-Options-Has-More` / `X-Options-Next-Before`. Omitting `symbol` is
    /// essential: a symbol filter narrows the result to that single contract,
    /// which makes whole-book reconciliation drop every other quote.
    pub async fn all_open_orders(&self, underlying: &str) -> Result<Vec<OrderView>, OptionsError> {
        let mut orders = Vec::new();
        let mut before: Option<u64> = None;
        let mut seen_cursors = HashSet::new();
        let underlying = underlying.trim();
        for _ in 0..200 {
            let mut query = vec![
                ("user_id", self.user_id.to_string()),
                ("open", "true".to_string()),
                ("limit", "512".to_string()),
            ];
            if !underlying.is_empty() {
                query.push(("underlying", underlying.to_string()));
            }
            if let Some(cursor) = before {
                query.push(("before", cursor.to_string()));
            }
            let response = self
                .client
                .get(format!("{}/options/v1/orders", self.base_url))
                .query(&query)
                .send()
                .await?;
            let status = response.status();
            let has_more = response
                .headers()
                .get("x-options-has-more")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.eq_ignore_ascii_case("true"));
            let next_before = response
                .headers()
                .get("x-options-next-before")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            let text = response.text().await?;
            if !status.is_success() {
                return Err(api_error(status, text));
            }
            let entries: Vec<super::model::OrderEntry> = serde_json::from_str(&text)?;
            if entries.is_empty() {
                break;
            }
            orders.extend(entries.into_iter().map(|entry| entry.order));
            if !has_more {
                break;
            }
            let Some(cursor) = next_before else {
                break;
            };
            if !seen_cursors.insert(cursor) {
                break;
            }
            before = Some(cursor);
        }
        Ok(orders)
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
        Err(api_error(status, text))
    }
}

fn api_error(status: StatusCode, text: String) -> OptionsError {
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
    OptionsError::Api {
        status: status.as_u16(),
        message,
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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;

    #[tokio::test]
    async fn all_open_orders_scopes_by_underlying_and_follows_pages() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let server_requests = Arc::clone(&requests);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buffer = vec![0u8; 8192];
                let Ok(read) = stream.read(&mut buffer).await else {
                    continue;
                };
                let request = String::from_utf8_lossy(&buffer[..read]).to_string();
                let first_line = request.lines().next().unwrap_or_default().to_string();
                server_requests.lock().unwrap().push(first_line.clone());
                let (headers, body) = if first_line.contains("before=10") {
                    (
                        "X-Options-Has-More: false\r\n",
                        r#"[{"order":{"id":"3","contract":9,"state":"Open","side":"Sell","price":"3.00","volume":"1"}}]"#,
                    )
                } else {
                    (
                        "X-Options-Has-More: true\r\nX-Options-Next-Before: 10\r\n",
                        r#"[{"order":{"id":"1","contract":7,"state":"Open","side":"Buy","price":"1.00","volume":"1"}},{"order":{"id":"2","contract":9,"state":"Open","side":"Buy","price":"2.00","volume":"1"}}]"#,
                    )
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });

        let client = OptionsClient::new(&format!("http://{addr}"), 3).unwrap();
        let orders = client.all_open_orders("QQQ").await.unwrap();
        assert_eq!(
            orders
                .iter()
                .map(|order| order.id.as_str())
                .collect::<Vec<_>>(),
            vec!["1", "2", "3"]
        );
        let requests = requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].starts_with("GET /options/v1/orders?"));
        assert!(requests[0].contains("underlying=QQQ"));
        assert!(!requests[0].contains("symbol="));
        assert!(requests[1].contains("before=10"));
        assert!(!requests[1].contains("symbol="));
        server.abort();
    }
}
