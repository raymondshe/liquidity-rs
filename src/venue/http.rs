use std::time::Duration;

use reqwest::{Client, StatusCode};
use serde::{Serialize, de::DeserializeOwned};
use thiserror::Error;

use super::model::{
    AmendOrderRequest, AssetsResponse, CancelOrderRequest, ErrorEnvelope, EventId, EventsResponse,
    NewLimitOrder, OrderIntentResponse, PlaceBatchOutcome, PlaceBatchRequest, PlaceOrderRequest,
    StateResponse, WriteResponse,
};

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
}

#[derive(Clone)]
pub struct DemoHttpClient {
    client: Client,
    base_url: String,
    target: String,
    user_id: u64,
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
        })
    }

    pub fn target(&self) -> &str {
        &self.target
    }

    pub fn user_id(&self) -> u64 {
        self.user_id
    }

    pub async fn state(&self, depth: u16) -> Result<StateResponse, VenueError> {
        self.get(
            "/demo/api/state",
            &[
                ("depth", depth.to_string()),
                ("target", self.target.clone()),
                ("user_id", self.user_id.to_string()),
            ],
        )
        .await
    }

    pub async fn assets(&self) -> Result<AssetsResponse, VenueError> {
        self.get(
            "/demo/api/assets",
            &[
                ("target", self.target.clone()),
                ("user_id", self.user_id.to_string()),
            ],
        )
        .await
    }

    pub async fn place_limit(&self, order: NewLimitOrder) -> Result<WriteResponse, VenueError> {
        let request = PlaceOrderRequest::new(self.target.clone(), self.user_id, order);
        self.post("/demo/api/orders", &request).await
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
            .post(format!("{}/demo/api/orders/batch", self.base_url))
            .header("X-Demo-Action", "submit")
            .json(&request)
            .send()
            .await?;
        let status = response.status();
        let bytes = response.bytes().await?;
        if !status.is_success() {
            let envelope = serde_json::from_slice::<ErrorEnvelope>(&bytes).ok();
            return Err(VenueError::Api {
                status,
                kind: envelope.as_ref().and_then(|error| error.error.kind.clone()),
                message: envelope
                    .map(|error| error.error.message)
                    .unwrap_or_else(|| String::from_utf8_lossy(&bytes).into_owned()),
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
        self.post("/demo/api/orders/cancel", &request).await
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
        };
        self.post("/demo/api/orders/amend", &request).await
    }

    pub async fn order_intent(&self, intent_id: &str) -> Result<OrderIntentResponse, VenueError> {
        self.get(
            &format!("/demo/api/orders/{intent_id}"),
            &[("target", self.target.clone())],
        )
        .await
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
        self.get("/demo/api/events", &query).await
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
            let envelope = serde_json::from_slice::<ErrorEnvelope>(&bytes).ok();
            return Err(VenueError::Api {
                status,
                kind: envelope.as_ref().and_then(|error| error.error.kind.clone()),
                message: envelope
                    .map(|error| error.error.message)
                    .unwrap_or_else(|| String::from_utf8_lossy(&bytes).into_owned()),
            });
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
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
            maker_fee_rate: "0".to_string(),
            taker_fee_rate: "0".to_string(),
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
        assert!(request.starts_with("POST /demo/api/orders/batch"));
        assert!(
            request
                .to_ascii_lowercase()
                .contains("x-demo-action: submit")
        );
        assert!(request.contains("\"client_order_id\":\"batch-1\""));
        assert!(request.contains("\"client_order_id\":\"batch-2\""));
        assert!(request.contains("\"target\":\"gbpusd\""));
    }
}
