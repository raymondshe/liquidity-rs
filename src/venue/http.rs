use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reqwest::{Client, StatusCode};
use rust_decimal::Decimal;
use serde::{Serialize, de::DeserializeOwned};
use thiserror::Error;

use super::model::{
    AmendOrderRequest, AssetsResponse, BookView, CancelOrderRequest, DepthView, DeskOrder, EventId,
    EventsResponse, MarketSession, NewLimitOrder, ORDER_WAIT_MS, OpenOrderRow, OrderIntentResponse,
    OrdersView, PerpView, PlaceBatchOutcome, PlaceBatchRequest, PlaceOrderRequest,
    PublicBackendsResponse, PublicBookResponse, PublicCatalogResponse, PublicTarget, StateResponse,
    SymbolConfig, SymbolView, WriteResponse,
};

const TARGET_METADATA_TTL: Duration = Duration::from_secs(60);

#[derive(Debug, Error)]
pub enum VenueError {
    #[error("invalid venue base URL: {0}")]
    InvalidBaseUrl(String),
    #[error("venue transport error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("venue API error ({status}): {message}")]
    Api {
        status: StatusCode,
        kind: Option<String>,
        message: String,
    },
    #[error("venue returned invalid JSON: {0}")]
    InvalidJson(#[from] serde_json::Error),
    #[error("venue catalogue missing target {0}")]
    MissingTarget(String),
}

impl VenueError {
    pub fn is_order_not_found(&self) -> bool {
        match self {
            Self::Api {
                status,
                kind,
                message,
            } => {
                kind.as_deref() == Some("order_not_found")
                    || (*status == StatusCode::BAD_REQUEST
                        && message.eq_ignore_ascii_case("Unknown order sent."))
            }
            _ => false,
        }
    }
}

#[derive(Clone)]
pub struct DemoHttpClient {
    client: Client,
    base_url: String,
    target: String,
    user_id: u64,
    /// Static target metadata (product, symbol, venue id) fetched from
    /// `/api/v1/backends`. Status polling and order reconciliation need only
    /// this metadata plus `openOrders`; refetching the full backends catalogue
    /// for every query multiplied request volume.
    target_cache: Arc<Mutex<Option<(Instant, PublicTarget)>>>,
}

impl DemoHttpClient {
    pub fn new(base_url: &str, target: &str, user_id: u64) -> Result<Self, VenueError> {
        let parsed = reqwest::Url::parse(base_url)
            .map_err(|error| VenueError::InvalidBaseUrl(error.to_string()))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(VenueError::InvalidBaseUrl(base_url.to_string()));
        }

        let client = Client::builder()
            .timeout(Duration::from_secs(3))
            .user_agent(concat!("liquidity-rs/", env!("CARGO_PKG_VERSION")))
            .build()?;

        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            target: target.to_string(),
            user_id,
            target_cache: Arc::new(Mutex::new(None)),
        })
    }

    pub fn target(&self) -> &str {
        &self.target
    }

    pub fn user_id(&self) -> u64 {
        self.user_id
    }

    /// Compose the legacy state view from the public scoped endpoints: the
    /// combined `/api/v1/state` route is retired. Metadata comes from the
    /// sanitized backends catalogue and each product's public exchange info,
    /// the book from `/api/v1/book`, own open orders from the owner-scoped
    /// openOrders endpoint and perp/delivery accounts from `/api/v1/perp/account`.
    fn matches_target(&self, target: &PublicTarget) -> bool {
        (!target.id.is_empty() && target.id.eq_ignore_ascii_case(&self.target))
            || (!target.target_id.is_empty() && target.target_id.eq_ignore_ascii_case(&self.target))
            || (!target.symbol.is_empty() && target.symbol.eq_ignore_ascii_case(&self.target))
    }

    fn find_target(&self, backends: PublicBackendsResponse) -> Result<PublicTarget, VenueError> {
        backends
            .targets
            .into_iter()
            .find(|target| self.matches_target(target))
            .ok_or_else(|| VenueError::MissingTarget(self.target.clone()))
    }

    /// Poll the public audience catalogue for the target's current market
    /// session (`phase`, `tradingStatus`, and exchange `marketHours`).
    pub async fn market_session(&self) -> Result<MarketSession, VenueError> {
        let backends: PublicBackendsResponse = self.get("/api/v1/backends", &[]).await?;
        let target = self.find_target(backends)?;
        Ok(MarketSession::from_target(&target))
    }

    pub async fn state(&self, depth: u16) -> Result<StateResponse, VenueError> {
        let backends: PublicBackendsResponse = self.get("/api/v1/backends", &[]).await?;
        let target = self.find_target(backends)?;
        let market_session = MarketSession::from_target(&target);
        let product = target.product.clone();
        let symbol = self.symbol_view(&target, &product).await?;
        let book: PublicBookResponse = self
            .get(
                "/api/v1/book",
                &[
                    ("target", self.target.clone()),
                    ("limit", depth.max(1).to_string()),
                ],
            )
            .await?;
        let orders = self.fetch_open_orders(&target, &product).await?;
        let perp = if product.eq_ignore_ascii_case("perpetual")
            || product.eq_ignore_ascii_case("delivery")
        {
            Some(
                self.get(
                    "/api/v1/perp/account",
                    &[
                        ("target", self.target.clone()),
                        ("user_id", self.user_id.to_string()),
                    ],
                )
                .await?,
            )
        } else {
            None
        };
        let spread = book_spread(&book.depth);
        Ok(StateResponse {
            product,
            symbol,
            book: BookView {
                sequence: book.sequence,
                spread,
                last_trade_price: None,
                depth: book.depth,
            },
            orders,
            perp,
            market_session,
        })
    }

    async fn symbol_view(
        &self,
        target: &PublicTarget,
        product: &str,
    ) -> Result<SymbolView, VenueError> {
        let path = if product.eq_ignore_ascii_case("perpetual") {
            "/fapi/v1/exchangeInfo"
        } else {
            "/api/v3/exchangeInfo"
        };
        let symbol = if !target.symbol.is_empty() {
            target.symbol.clone()
        } else {
            self.target.clone()
        };
        let catalog: PublicCatalogResponse = self.get(path, &[("symbol", symbol.clone())]).await?;
        let row = catalog
            .symbols
            .into_iter()
            .find(|row| {
                (!target.symbol.is_empty() && row.symbol.eq_ignore_ascii_case(&target.symbol))
                    || row
                        .target_id
                        .as_deref()
                        .is_some_and(|id| id.eq_ignore_ascii_case(&self.target))
                    || row.symbol.eq_ignore_ascii_case(&self.target)
            })
            .ok_or_else(|| VenueError::MissingTarget(self.target.clone()))?;
        let price_tick = if row.price_tick.trim().is_empty() {
            target.price_tick.clone().unwrap_or_default()
        } else {
            row.price_tick
        };
        let base_lot = if row.quantity_step.trim().is_empty() {
            target.quantity_step.clone().unwrap_or_default()
        } else {
            row.quantity_step
        };
        let price_decimals = row.price_decimals.or(target.price_decimals).unwrap_or(0);
        Ok(SymbolView {
            config: SymbolConfig {
                symbol_id: row.symbol_id.unwrap_or(0),
                base_asset: super::model::Asset {
                    code: row.base_asset,
                    class: row.base_asset_class.unwrap_or_default(),
                    decimals: row.base_asset_precision.unwrap_or(0),
                },
                quote_asset: super::model::Asset {
                    code: row.quote_asset,
                    class: row.quote_asset_class.unwrap_or_default(),
                    decimals: row.quote_asset_precision.unwrap_or(0),
                },
                price_decimals,
                price_tick,
                base_lot,
                fee_asset_policy: row.fee_asset_policy.unwrap_or_default(),
                stp: None,
            },
            locked: false,
        })
    }

    async fn fetch_open_orders(
        &self,
        target: &PublicTarget,
        product: &str,
    ) -> Result<OrdersView, VenueError> {
        let path = if product.eq_ignore_ascii_case("spot") {
            "/api/v3/openOrders"
        } else if product.eq_ignore_ascii_case("perpetual")
            || product.eq_ignore_ascii_case("delivery")
        {
            "/fapi/v1/openOrders"
        } else {
            return Ok(OrdersView {
                total: 0,
                truncated: false,
                items: Vec::new(),
            });
        };
        let symbol = if !target.symbol.is_empty() {
            target.symbol.clone()
        } else {
            self.target.clone()
        };
        let rows: Vec<OpenOrderRow> = self
            .get(
                path,
                &[("symbol", symbol), ("userId", self.user_id.to_string())],
            )
            .await?;
        let items: Vec<DeskOrder> = rows
            .into_iter()
            .filter_map(|row| row.into_desk_order(self.user_id))
            .collect();
        let total = items.len() as u64;
        Ok(OrdersView {
            total,
            truncated: false,
            items,
        })
    }

    async fn target_metadata(&self) -> Result<PublicTarget, VenueError> {
        if let Some(target) = self
            .target_cache
            .lock()
            .expect("target metadata cache poisoned")
            .as_ref()
            .filter(|(at, _)| at.elapsed() < TARGET_METADATA_TTL)
            .map(|(_, target)| target.clone())
        {
            return Ok(target);
        }
        let backends: PublicBackendsResponse = self.get("/api/v1/backends", &[]).await?;
        let target = self.find_target(backends)?;
        *self
            .target_cache
            .lock()
            .expect("target metadata cache poisoned") = Some((Instant::now(), target.clone()));
        Ok(target)
    }

    /// Owner-scoped open orders only. Used by order-status reconciliation so a
    /// single status check does not also fetch the book, catalog and account.
    pub async fn open_orders(&self) -> Result<OrdersView, VenueError> {
        let target = self.target_metadata().await?;
        let product = target.product.clone();
        self.fetch_open_orders(&target, &product).await
    }

    /// Perpetual account/position view without the book and open-orders reads.
    pub async fn perp_account(&self) -> Result<PerpView, VenueError> {
        let _ = self.target_metadata().await?;
        self.get(
            "/api/v1/perp/account",
            &[
                ("target", self.target.clone()),
                ("user_id", self.user_id.to_string()),
            ],
        )
        .await
    }

    pub async fn assets(&self) -> Result<AssetsResponse, VenueError> {
        self.get(
            "/api/v1/assets",
            &[
                ("target", self.target.clone()),
                ("user_id", self.user_id.to_string()),
            ],
        )
        .await
    }

    pub async fn place_limit(&self, order: NewLimitOrder) -> Result<WriteResponse, VenueError> {
        let request = PlaceOrderRequest::new(self.target.clone(), self.user_id, order);
        self.post("/api/v1/orders", &request).await
    }

    /// Places a same-target ladder in one ledger/engine batch entry. The BFF
    /// returns per-order results in request order; ledger-mode responses are
    /// generally `pending_submit` intent IDs that the caller polls.
    pub async fn place_batch(
        &self,
        orders: Vec<NewLimitOrder>,
    ) -> Result<PlaceBatchOutcome, VenueError> {
        let orders = orders
            .into_iter()
            .map(|order| PlaceOrderRequest::new(self.target.clone(), self.user_id, order))
            .collect();
        let request = PlaceBatchRequest { orders };
        let response = self
            .client
            .post(format!("{}/api/v1/orders/batch", self.base_url))
            .header("X-Demo-Action", "submit")
            .json(&request)
            .send()
            .await?;
        let status = response.status();
        let bytes = response.bytes().await?;
        if !status.is_success() {
            let (kind, message) = parse_api_error(&bytes);
            return Err(VenueError::Api {
                status,
                kind,
                message,
            });
        }
        // The BFF flattening repeats `intent_id` in each result. Deserializing
        // through Value keeps the duplicate-key shape tolerated.
        let value: serde_json::Value = serde_json::from_slice(&bytes)?;
        let results = value
            .get("results")
            .cloned()
            .unwrap_or_else(|| serde_json::Value::Array(Vec::new()));
        let results: Vec<WriteResponse> = serde_json::from_value(results)?;
        let bind_error = value
            .get("bind_error")
            .and_then(serde_json::Value::as_str)
            .map(ToOwned::to_owned);
        Ok(PlaceBatchOutcome {
            results,
            bind_error,
        })
    }

    pub async fn cancel(
        &self,
        side: &str,
        price: &str,
        sequence: u64,
        client_request_id: String,
    ) -> Result<WriteResponse, VenueError> {
        let request = CancelOrderRequest {
            target: self.target.clone(),
            user_id: self.user_id,
            side: side.to_string(),
            price: price.to_string(),
            sequence,
            client_request_id,
        };
        self.post("/api/v1/orders/cancel", &request).await
    }

    pub async fn amend(
        &self,
        side: &str,
        price: &str,
        sequence: u64,
        new_price: Option<String>,
        new_volume: Option<String>,
        client_request_id: String,
    ) -> Result<WriteResponse, VenueError> {
        let request = AmendOrderRequest {
            target: self.target.clone(),
            user_id: self.user_id,
            side: side.to_string(),
            price: price.to_string(),
            sequence,
            new_price,
            new_volume,
            client_request_id,
            wait_ms: Some(ORDER_WAIT_MS),
        };
        self.post("/api/v1/orders/amend", &request).await
    }

    pub async fn order_intent(&self, intent_id: &str) -> Result<OrderIntentResponse, VenueError> {
        self.get(
            &format!("/api/v1/orders/{intent_id}"),
            &[("target", self.target.clone())],
        )
        .await
    }

    /// Queries a single order by its client order id through the Binance-shaped
    /// exchange endpoints. This remains reliable after terminal fills/cancels
    /// (unlike openOrders) and is used to reconcile ambiguous submit outcomes.
    pub async fn order_by_client_id(
        &self,
        client_order_id: &str,
        derivative: bool,
    ) -> Result<Option<OpenOrderRow>, VenueError> {
        let path = if derivative {
            "/fapi/v1/order"
        } else {
            "/api/v3/order"
        };
        match self
            .get::<OpenOrderRow>(
                path,
                &[
                    ("symbol", self.target.clone()),
                    ("origClientOrderId", client_order_id.to_string()),
                    ("userId", self.user_id.to_string()),
                ],
            )
            .await
        {
            Ok(row) => Ok(Some(row)),
            Err(error) if error.is_order_not_found() => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub async fn events(
        &self,
        after: Option<EventId>,
        limit: u16,
    ) -> Result<EventsResponse, VenueError> {
        let mut query = vec![
            ("target", self.target.clone()),
            ("limit", limit.to_string()),
        ];
        if let Some(after) = after {
            query.push(("after_log_index", after.log_index.to_string()));
            query.push(("after_ordinal", after.ordinal.to_string()));
        }
        self.get("/api/v1/events", &query).await
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T, VenueError> {
        let response = self
            .client
            .get(format!("{}{path}", self.base_url))
            .query(query)
            .send()
            .await?;
        Self::decode(response).await
    }

    async fn post<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, VenueError> {
        let response = self
            .client
            .post(format!("{}{path}", self.base_url))
            .header("X-Demo-Action", "submit")
            .json(body)
            .send()
            .await?;
        Self::decode(response).await
    }

    async fn decode<T: DeserializeOwned>(response: reqwest::Response) -> Result<T, VenueError> {
        let status = response.status();
        let bytes = response.bytes().await?;
        if !status.is_success() {
            let (kind, message) = parse_api_error(&bytes);
            return Err(VenueError::Api {
                status,
                kind,
                message,
            });
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
}

fn parse_api_error(bytes: &[u8]) -> (Option<String>, String) {
    let fallback = String::from_utf8_lossy(bytes).into_owned();
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(bytes) else {
        return (None, fallback);
    };
    let nested = value.get("error");
    let kind = nested
        .and_then(|error| error.get("kind"))
        .and_then(serde_json::Value::as_str)
        .or_else(|| value.get("kind").and_then(serde_json::Value::as_str))
        .map(ToOwned::to_owned);
    let message = nested
        .and_then(|error| {
            error
                .get("message")
                .or_else(|| error.get("msg"))
                .and_then(serde_json::Value::as_str)
        })
        .or_else(|| value.get("msg").and_then(serde_json::Value::as_str))
        .or_else(|| value.get("message").and_then(serde_json::Value::as_str))
        .map(ToOwned::to_owned)
        .unwrap_or(fallback);
    (kind, message)
}

fn book_spread(depth: &DepthView) -> Option<String> {
    let bid = depth
        .bids
        .iter()
        .filter_map(|level| level.price.parse::<Decimal>().ok())
        .max()?;
    let ask = depth
        .asks
        .iter()
        .filter_map(|level| level.price.parse::<Decimal>().ok())
        .min()?;
    (ask > bid).then(|| (ask - bid).normalize().to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;

    #[test]
    fn place_batch_parses_results_with_duplicate_intent_id() {
        let body = r#"{
            "schema_version": 3,
            "target": "gbpusd",
            "product": "spot",
            "results": [
                {
                    "intent_id": "101",
                    "schema_version": 3,
                    "target": "gbpusd",
                    "product": "spot",
                    "sequence": null,
                    "log_index": 0,
                    "events": [],
                    "events_truncated": false,
                    "error": null,
                    "intent_id": "101",
                    "state": "pending_submit",
                    "status": "PENDING_NEW"
                }
            ],
            "bind_error": "intents are durable"
        }"#;
        let value: serde_json::Value = serde_json::from_str(body).unwrap();
        let results: Vec<WriteResponse> =
            serde_json::from_value(value.get("results").cloned().unwrap()).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].intent_id.as_deref(), Some("101"));
        assert_eq!(results[0].state.as_deref(), Some("pending_submit"));
    }

    #[tokio::test]
    async fn place_batch_posts_same_target_tickets_in_request_order() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let server_requests = Arc::clone(&requests);
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = vec![0u8; 16_384];
            let read = stream.read(&mut buffer).await.unwrap();
            let request = String::from_utf8_lossy(&buffer[..read]).to_string();
            server_requests.lock().unwrap().push(request);
            let body = r#"{
                "schema_version":3,
                "target":"gbpusd",
                "product":"spot",
                "results":[
                    {"intent_id":"11","sequence":101,"error":null,"state":"open","intent_id":"11"},
                    {"intent_id":"22","sequence":102,"error":null,"state":"open","intent_id":"22"}
                ]
            }"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });
        let client = DemoHttpClient::new(&format!("http://{addr}"), "gbpusd", 7).unwrap();
        let ticket = |side: &str, price: &str, id: &str| NewLimitOrder {
            side: side.to_string(),
            price: price.to_string(),
            volume: "1".to_string(),
            client_order_id: id.to_string(),
            tif: "GTC".to_string(),
            post_only: true,
            reduce_only: false,
            leverage: None,
            maker_fee_rate: "0".to_string(),
            taker_fee_rate: "0".to_string(),
            wait_ms: None,
        };
        let outcome = client
            .place_batch(vec![
                ticket("Buy", "1.25000", "batch-1"),
                ticket("Sell", "1.26000", "batch-2"),
            ])
            .await
            .unwrap();
        assert_eq!(outcome.results.len(), 2);
        assert_eq!(outcome.results[0].sequence, Some(101));
        assert_eq!(outcome.results[1].sequence, Some(102));
        server.await.unwrap();
        let requests = requests.lock().unwrap();
        let request = requests.first().unwrap();
        assert!(request.starts_with("POST /api/v1/orders/batch"));
        assert!(
            request
                .to_ascii_lowercase()
                .contains("x-demo-action: submit")
        );
        assert!(request.contains("\"client_order_id\":\"batch-1\""));
        assert!(request.contains("\"client_order_id\":\"batch-2\""));
        assert!(request.contains("\"target\":\"gbpusd\""));
    }
    #[test]
    fn parse_api_error_reads_flat_and_nested_envelopes() {
        let flat = br#"{"code":-2011,"kind":"order_not_found","msg":"Unknown order sent."}"#;
        let (kind, message) = parse_api_error(flat);
        assert_eq!(kind.as_deref(), Some("order_not_found"));
        assert_eq!(message, "Unknown order sent.");

        let nested = br#"{"error":{"kind":"duplicate_client_key","message":"duplicate"}}"#;
        let (kind, message) = parse_api_error(nested);
        assert_eq!(kind.as_deref(), Some("duplicate_client_key"));
        assert_eq!(message, "duplicate");

        let plain = b"gateway unavailable";
        assert_eq!(parse_api_error(plain), (None, "gateway unavailable".into()));
    }

    #[tokio::test]
    async fn order_lookup_by_client_id_uses_exchange_endpoint_and_handles_not_found() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let server_requests = Arc::clone(&requests);
        let server = tokio::spawn(async move {
            let not_found =
                r#"{"code":-2011,"kind":"order_not_found","msg":"Unknown order sent."}"#;
            let response = format!(
                "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                not_found.len(),
                not_found
            );
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = vec![0u8; 8192];
                let read = stream.read(&mut buffer).await.unwrap();
                server_requests
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buffer[..read]).to_string());
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let client = DemoHttpClient::new(&format!("http://{addr}"), "spyiusd", 1000).unwrap();
        assert!(
            client
                .order_by_client_id("O-TEST-1", false)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            client
                .order_by_client_id("O-TEST-2", true)
                .await
                .unwrap()
                .is_none()
        );
        server.await.unwrap();
        let requests = requests.lock().unwrap();
        assert!(requests[0].starts_with("GET /api/v3/order?"));
        assert!(requests[0].contains("symbol=spyiusd"));
        assert!(requests[0].contains("origClientOrderId=O-TEST-1"));
        assert!(requests[0].contains("userId=1000"));
        assert!(requests[1].starts_with("GET /fapi/v1/order?"));
        assert!(requests[1].contains("origClientOrderId=O-TEST-2"));
    }

    #[tokio::test]
    async fn market_session_reads_target_market_hours_and_phase() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let backends = r#"{
                "targets": [{
                    "id": "spyiusd",
                    "symbol": "SPYIUSD",
                    "product": "spot",
                    "phase": "closed",
                    "tradingStatus": "CLOSED",
                    "marketHours": {
                        "timezone": "America/New_York",
                        "openTime": "09:30",
                        "closeTime": "16:00",
                        "status": "closed",
                        "sessionPhase": "before_open",
                        "nextOpenTs": 1798557000000,
                        "nextCloseTs": 1798580400000
                    }
                }]
            }"#;
            let exchange_info = r#"{"symbols":[{"symbol":"SPYIUSD","targetId":"spyiusd","baseAsset":"SPYI","quoteAsset":"USD","priceTick":"0.01","quantityStep":"1"}]}"#;
            let book = r#"{"product":"spot","sequence":1,"depth":{"bids":[],"asks":[]}}"#;
            let open_orders = "[]";
            let bodies = [backends, backends, exchange_info, book, open_orders];
            for body in bodies {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = vec![0u8; 4096];
                let _ = stream.read(&mut buffer).await.unwrap();
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let client = DemoHttpClient::new(&format!("http://{addr}"), "spyiusd", 1000).unwrap();
        let session = client.market_session().await.unwrap();
        assert!(!session.open);
        assert_eq!(session.phase, "closed");
        assert_eq!(session.trading_status, "CLOSED");
        let hours = session.market_hours.as_ref().unwrap();
        assert_eq!(hours.status, "closed");
        assert_eq!(hours.session_phase, "before_open");
        assert_eq!(hours.next_open_ts, Some(1_798_557_000_000));
        assert!(session.describe().contains("closed"));
        // State carries the same session snapshot.
        let state = client.state(1).await.unwrap();
        assert!(!state.market_session.open);
        assert_eq!(state.product, "spot");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn open_orders_and_perp_account_reuse_cached_target_metadata() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let server_requests = Arc::clone(&requests);
        let server = tokio::spawn(async move {
            let backends = r#"{"targets":[{"id":"spyiusd","symbol":"SPYIUSD","product":"spot"}]}"#;
            let open_orders = r#"[{"orderId":42,"price":"1.30","origQty":"1","side":"Buy","type":"LIMIT_MAKER"}]"#;
            let perp = r#"{"instrument":1,"positions":[{"position":{"user":1,"instrument":1,"size":"2","entry_price":"100","state":"Open"}}]}"#;
            for body in [backends, open_orders, open_orders, perp] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = vec![0u8; 4096];
                let read = stream.read(&mut buffer).await.unwrap();
                server_requests
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buffer[..read]).to_string());
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let client = DemoHttpClient::new(&format!("http://{addr}"), "spyiusd", 1).unwrap();
        let first = client.open_orders().await.unwrap();
        assert_eq!(first.items.len(), 1);
        assert_eq!(first.items[0].order.sequence, 42);
        assert_eq!(first.items[0].order.side, "Buy");
        let second = client.open_orders().await.unwrap();
        assert_eq!(second.items.len(), 1);
        let perp = client.perp_account().await.unwrap();
        assert_eq!(perp.net_position(1), Some(dec_helper("2")));
        server.await.unwrap();
        let requests = requests.lock().unwrap();
        assert!(requests[0].starts_with("GET /api/v1/backends"));
        assert!(requests[1].starts_with("GET /api/v3/openOrders?"));
        assert!(requests[1].contains("symbol=SPYIUSD"));
        assert!(requests[1].contains("userId=1"));
        assert!(requests[2].starts_with("GET /api/v3/openOrders?"));
        assert!(requests[3].starts_with("GET /api/v1/perp/account?"));
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.starts_with("GET /api/v1/backends"))
                .count(),
            1,
            "target metadata is cached across status/account reads"
        );
    }

    fn dec_helper(value: &str) -> Decimal {
        value.parse().unwrap()
    }
}
