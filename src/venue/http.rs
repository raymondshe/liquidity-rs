use std::time::Duration;

use reqwest::{Client, StatusCode};
use serde::{Serialize, de::DeserializeOwned};
use thiserror::Error;

use super::model::{
    AmendOrderRequest, AssetsResponse, CancelOrderRequest, ErrorEnvelope, EventId, EventsResponse,
    NewLimitOrder, OrderIntentResponse, PlaceOrderRequest, StateResponse, WriteResponse,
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
