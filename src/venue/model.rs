use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Asset {
    pub code: String,
    pub class: String,
    pub decimals: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SymbolConfig {
    pub symbol_id: u64,
    pub base_asset: Asset,
    pub quote_asset: Asset,
    pub price_decimals: u32,
    pub price_tick: String,
    pub base_lot: String,
    pub fee_asset_policy: String,
    pub stp: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SymbolView {
    pub config: SymbolConfig,
    pub locked: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StateResponse {
    #[serde(default)]
    pub product: String,
    pub symbol: SymbolView,
    pub book: BookView,
    pub orders: OrdersView,
    #[serde(default)]
    pub perp: Option<PerpView>,
}

/// Perpetual-only account, mark and position view returned by the demo API.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PerpView {
    #[serde(default)]
    pub mark: Option<PerpMark>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PerpMark {
    pub index: String,
    pub mark: String,
    #[serde(default)]
    pub timestamp_ms: u64,
}

impl PerpView {
    /// Venue mark price, falling back to the index price.
    pub fn fair_price(&self) -> Option<String> {
        self.mark
            .as_ref()
            .map(|mark| {
                if mark.mark.is_empty() {
                    mark.index.clone()
                } else {
                    mark.mark.clone()
                }
            })
            .filter(|price| !price.is_empty())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct BookView {
    pub sequence: u64,
    pub spread: Option<String>,
    pub last_trade_price: Option<String>,
    pub depth: DepthView,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct DepthView {
    pub bids: Vec<DepthLevel>,
    pub asks: Vec<DepthLevel>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct DepthLevel {
    pub price: String,
    pub volume: String,
    pub orders: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct OrdersView {
    pub total: u64,
    pub truncated: bool,
    pub items: Vec<DeskOrder>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct DeskOrder {
    pub order: EngineOrder,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct EngineOrder {
    pub live: String,
    pub side: String,
    pub price: String,
    pub volume: String,
    pub sequence: u64,
    #[serde(default)]
    pub tif: Option<String>,
    #[serde(default)]
    pub volume_unit: String,
    #[serde(default)]
    pub post_only: bool,
    #[serde(default)]
    pub owner_id: Option<u64>,
    #[serde(default)]
    pub requested_volume: Option<String>,
    #[serde(default)]
    pub requested_volume_unit: Option<String>,
    #[serde(default)]
    pub timestamp: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AssetsResponse {
    pub enforced: bool,
    pub ledger: bool,
    pub balances: Vec<Balance>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Balance {
    pub asset: String,
    pub free: String,
    pub locked: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct NewLimitOrder {
    pub side: String,
    pub price: String,
    pub volume: String,
    pub client_order_id: String,
    #[serde(default = "default_tif")]
    pub tif: String,
    #[serde(default)]
    pub post_only: bool,
    #[serde(default = "default_fee_rate")]
    pub maker_fee_rate: String,
    #[serde(default = "default_fee_rate")]
    pub taker_fee_rate: String,
}

fn default_tif() -> String {
    "GTC".to_string()
}

fn default_fee_rate() -> String {
    "0".to_string()
}

#[derive(Clone, Debug, Serialize)]
pub struct PlaceOrderRequest {
    pub side: String,
    pub user_id: u64,
    pub target: String,
    #[serde(rename = "type")]
    pub order_type: String,
    pub tif: String,
    pub price: String,
    pub volume: String,
    pub volume_unit: String,
    pub post_only: bool,
    pub maker_fee_rate: String,
    pub taker_fee_rate: String,
    pub client_order_id: String,
}

impl PlaceOrderRequest {
    pub fn new(target: String, user_id: u64, order: NewLimitOrder) -> Self {
        Self {
            side: order.side,
            user_id,
            target,
            order_type: "Limit".to_string(),
            tif: order.tif,
            price: order.price,
            volume: order.volume,
            volume_unit: "base".to_string(),
            post_only: order.post_only,
            maker_fee_rate: order.maker_fee_rate,
            taker_fee_rate: order.taker_fee_rate,
            client_order_id: order.client_order_id,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct CancelOrderRequest {
    pub target: String,
    pub user_id: u64,
    pub side: String,
    pub price: String,
    pub sequence: u64,
    pub client_request_id: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct AmendOrderRequest {
    pub target: String,
    pub user_id: u64,
    pub side: String,
    pub price: String,
    pub sequence: u64,
    pub new_price: Option<String>,
    pub new_volume: Option<String>,
    pub client_request_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct WriteResponse {
    pub sequence: Option<u64>,
    pub log_index: Option<u64>,
    #[serde(default)]
    pub events: Vec<MatchEvent>,
    pub error: Option<String>,
    pub intent_id: Option<String>,
    pub state: Option<String>,
    pub status_url: Option<String>,
    pub message: Option<String>,
}

impl WriteResponse {
    pub fn is_pending(&self) -> bool {
        self.state
            .as_deref()
            .is_some_and(|state| state.starts_with("pending"))
    }

    pub fn rejection_reason(&self) -> Option<String> {
        self.events
            .iter()
            .find(|event| event.kind == "rejected")
            .map(|event| {
                event
                    .reason
                    .clone()
                    .unwrap_or_else(|| "order rejected".to_string())
            })
            .or_else(|| self.error.clone())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MatchEvent {
    pub event_id: Option<EventId>,
    pub kind: String,
    pub order_sequence: Option<u64>,
    pub counterparty_sequence: Option<u64>,
    #[serde(default)]
    pub previous_sequence: Option<u64>,
    pub side: Option<String>,
    pub price: Option<String>,
    pub volume: Option<String>,
    pub quote_volume: Option<String>,
    pub taker_fee: Option<String>,
    pub taker_fee_asset: Option<String>,
    pub maker_fee: Option<String>,
    pub maker_fee_asset: Option<String>,
    pub reason: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct EventId {
    pub log_index: u64,
    pub ordinal: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct OrderIntentResponse {
    pub intent_id: String,
    pub state: String,
    pub engine_sequence: Option<u64>,
    pub cancel_pending: Option<bool>,
    pub amend_pending: Option<bool>,
    pub submit: Option<String>,
    pub cancel: Option<String>,
    pub amend: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct EventsResponse {
    pub events: Vec<MatchEvent>,
    pub next_after: Option<EventId>,
    pub oldest_event_id: Option<EventId>,
    pub last_event_id: Option<EventId>,
    pub has_more: bool,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ErrorEnvelope {
    pub error: ApiError,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ApiError {
    pub kind: Option<String>,
    pub message: String,
}
