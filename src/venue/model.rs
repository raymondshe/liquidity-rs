use rust_decimal::Decimal;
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

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MarketHours {
    #[serde(default)]
    pub timezone: String,
    #[serde(default)]
    pub open_time: String,
    #[serde(default)]
    pub close_time: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub session_phase: String,
    #[serde(default)]
    pub next_open_ts: Option<u64>,
    #[serde(default)]
    pub next_close_ts: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MarketSession {
    pub open: bool,
    #[serde(default)]
    pub phase: String,
    #[serde(default)]
    pub trading_status: String,
    #[serde(default)]
    pub market_hours: Option<MarketHours>,
}

impl MarketSession {
    pub fn from_target(target: &PublicTarget) -> Self {
        let phase = target.phase.trim().to_ascii_lowercase();
        let phase_open = phase.is_empty()
            || matches!(
                phase.as_str(),
                "trading" | "listed" | "ready" | "feed_pending" | "active" | "open"
            );
        let trading_status = target.trading_status.trim().to_ascii_uppercase();
        let status_open = trading_status.is_empty() || trading_status == "TRADING";
        let hours_open = target.market_hours.as_ref().is_none_or(|hours| {
            hours.status.trim().is_empty() || hours.status.eq_ignore_ascii_case("open")
        });
        Self {
            open: phase_open && status_open && hours_open,
            phase: target.phase.clone(),
            trading_status: target.trading_status.clone(),
            market_hours: target.market_hours.clone(),
        }
    }

    pub fn describe(&self) -> String {
        match &self.market_hours {
            Some(hours) => format!(
                "{} ({}, phase={}, next open={:?}, next close={:?})",
                if self.open { "open" } else { "closed" },
                hours.session_phase,
                if self.phase.is_empty() {
                    &self.trading_status
                } else {
                    &self.phase
                },
                hours.next_open_ts,
                hours.next_close_ts
            ),
            None => format!(
                "{} (phase={}, status={})",
                if self.open { "open" } else { "closed" },
                self.phase,
                self.trading_status
            ),
        }
    }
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
    #[serde(default)]
    pub market_session: MarketSession,
}

/// Perpetual-only account, mark and position view returned by the demo API.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PerpView {
    #[serde(default)]
    pub mark: Option<PerpMark>,
    #[serde(default)]
    pub instrument: Option<u32>,
    #[serde(default)]
    pub positions: Vec<PerpPositionEntry>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct PerpPositionEntry {
    #[serde(default)]
    pub position: PerpPosition,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct PerpPosition {
    #[serde(default)]
    pub user: Option<u64>,
    #[serde(default)]
    pub instrument: Option<u32>,
    #[serde(default)]
    pub size: String,
    #[serde(default)]
    pub entry_price: String,
    #[serde(default)]
    pub state: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PerpMark {
    pub index: String,
    pub mark: String,
    #[serde(default)]
    pub timestamp_ms: u64,
}

impl PerpView {
    /// Current signed net position for one user/instrument as reported by
    /// the venue state. Closed rows and other instruments are ignored.
    pub fn net_position(&self, user_id: u64) -> Option<Decimal> {
        let instrument = self.instrument;
        self.positions
            .iter()
            .filter(|entry| !entry.position.state.eq_ignore_ascii_case("closed"))
            .filter(|entry| {
                instrument.is_none()
                    || entry
                        .position
                        .instrument
                        .is_none_or(|id| Some(id) == instrument)
            })
            .filter(|entry| entry.position.user.is_none_or(|user| user == user_id))
            .try_fold(Decimal::ZERO, |total, entry| {
                entry
                    .position
                    .size
                    .trim()
                    .parse::<Decimal>()
                    .ok()
                    .map(|size| total + size)
            })
    }

    /// Venue-reported entry price for the user's open position. Returns
    /// `None` when flat or when the venue did not report a positive entry.
    pub fn entry_price(&self, user_id: u64) -> Option<Decimal> {
        let instrument = self.instrument;
        self.positions
            .iter()
            .map(|entry| &entry.position)
            .filter(|position| !position.state.eq_ignore_ascii_case("closed"))
            .filter(|position| {
                instrument.is_none() || position.instrument.is_none_or(|id| Some(id) == instrument)
            })
            .filter(|position| position.user.is_none_or(|user| user == user_id))
            .filter(|position| {
                position
                    .size
                    .trim()
                    .parse::<Decimal>()
                    .is_ok_and(|size| size != Decimal::ZERO)
            })
            .find_map(|position| {
                position
                    .entry_price
                    .trim()
                    .parse::<Decimal>()
                    .ok()
                    .filter(|price| *price > Decimal::ZERO)
            })
    }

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

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct DepthView {
    pub bids: Vec<DepthLevel>,
    pub asks: Vec<DepthLevel>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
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
    /// Top-level venue lifecycle status (`NEW`, `PENDING_CANCEL`, ...).
    #[serde(default)]
    pub status: Option<String>,
    /// Venue client order id used to scope cleanup to this bot's own orders.
    #[serde(default)]
    pub client_order_id: Option<String>,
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

/// Bounded wait sent with order writes so the BFF long-polls the ledger's
/// applied sequence instead of the client polling `/orders/{id}` in a loop.
pub const ORDER_WAIT_MS: u64 = 1_500;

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
    #[serde(default)]
    pub reduce_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leverage: Option<u32>,
    #[serde(default = "default_fee_rate")]
    pub maker_fee_rate: String,
    #[serde(default = "default_fee_rate")]
    pub taker_fee_rate: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
}

fn is_false(value: &bool) -> bool {
    !*value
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
    #[serde(skip_serializing_if = "is_false")]
    pub reduce_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub leverage: Option<u32>,
    pub maker_fee_rate: String,
    pub taker_fee_rate: String,
    pub client_order_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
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
            reduce_only: order.reduce_only,
            leverage: order.leverage,
            maker_fee_rate: order.maker_fee_rate,
            taker_fee_rate: order.taker_fee_rate,
            client_order_id: order.client_order_id,
            wait_ms: order.wait_ms.or(Some(ORDER_WAIT_MS)),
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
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

#[derive(Clone, Debug, Serialize)]
pub struct PlaceBatchRequest {
    pub orders: Vec<PlaceOrderRequest>,
}

#[derive(Clone, Debug)]
pub struct PlaceBatchOutcome {
    pub results: Vec<WriteResponse>,
    pub bind_error: Option<String>,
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

#[derive(Clone, Debug, Deserialize, Default)]
pub struct PublicBackendsResponse {
    #[serde(default)]
    pub targets: Vec<PublicTarget>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct PublicTarget {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub target_id: String,
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub product: String,
    #[serde(default)]
    pub phase: String,
    #[serde(default)]
    pub trading_status: String,
    #[serde(default)]
    pub price_tick: Option<String>,
    #[serde(default)]
    pub quantity_step: Option<String>,
    #[serde(default)]
    pub price_decimals: Option<u32>,
    #[serde(default)]
    pub market_hours: Option<MarketHours>,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct PublicBookResponse {
    #[serde(default)]
    pub product: String,
    #[serde(default, alias = "market_seq")]
    pub sequence: u64,
    #[serde(default)]
    pub depth: DepthView,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct PublicCatalogSymbol {
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub target_id: Option<String>,
    #[serde(default)]
    pub symbol_id: Option<u64>,
    #[serde(default)]
    pub base_asset: String,
    #[serde(default)]
    pub base_asset_class: Option<String>,
    #[serde(default)]
    pub base_asset_precision: Option<u32>,
    #[serde(default)]
    pub quote_asset: String,
    #[serde(default)]
    pub quote_asset_class: Option<String>,
    #[serde(default)]
    pub quote_asset_precision: Option<u32>,
    #[serde(default)]
    pub price_decimals: Option<u32>,
    #[serde(default)]
    pub price_tick: String,
    #[serde(default)]
    pub quantity_step: String,
    #[serde(default)]
    pub fee_asset_policy: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct PublicCatalogResponse {
    #[serde(default)]
    pub symbols: Vec<PublicCatalogSymbol>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenOrderRow {
    #[serde(default)]
    pub order_id: Option<u64>,
    #[serde(default)]
    pub client_order_id: Option<String>,
    #[serde(default)]
    pub price: String,
    #[serde(default)]
    pub orig_qty: String,
    #[serde(default)]
    pub executed_qty: Option<String>,
    #[serde(default)]
    pub side: String,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub intent_id: Option<String>,
    #[serde(default)]
    pub time: Option<u64>,
    #[serde(default)]
    pub update_time: Option<u64>,
    #[serde(default, rename = "type")]
    pub order_type: Option<String>,
    #[serde(default)]
    pub desk: Option<OpenOrderDesk>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct OpenOrderDesk {
    #[serde(default)]
    pub order: Option<EngineOrder>,
}

impl OpenOrderRow {
    pub fn is_terminal(&self) -> bool {
        self.status.as_deref().is_some_and(is_terminal_order_status)
    }

    pub fn is_pending_cancel(&self) -> bool {
        self.status
            .as_deref()
            .is_some_and(is_pending_cancel_order_status)
    }

    /// Convert an open-order row into the desk projection. Terminal rows can
    /// linger in the venue's owner index after fills/cancels, so they must not
    /// be treated as resting orders by cleanup or reconciliation.
    pub fn into_desk_order(self, user_id: u64) -> Option<DeskOrder> {
        if self.is_terminal() {
            return None;
        }
        self.into_desk_order_unfiltered(user_id)
    }

    /// Convert a row regardless of terminal status (used by order queries and
    /// status reports that need to report closed orders).
    pub fn into_desk_order_unfiltered(self, user_id: u64) -> Option<DeskOrder> {
        let status = self
            .status
            .as_deref()
            .map(str::trim)
            .filter(|status| !status.is_empty())
            .map(|status| status.to_ascii_uppercase());
        let client_order_id = self
            .client_order_id
            .as_deref()
            .map(str::trim)
            .filter(|client_order_id| !client_order_id.is_empty())
            .map(ToOwned::to_owned);
        let timestamp = self.update_time.or(self.time);
        if let Some(mut order) = self.desk.and_then(|desk| desk.order) {
            if order.sequence == 0 {
                order.sequence = self.order_id.unwrap_or(0);
            }
            if order.side.is_empty() {
                order.side = normalize_order_side(&self.side);
            }
            if order.price.is_empty() {
                order.price = self.price;
            }
            if order.volume.is_empty() {
                order.volume = self.orig_qty.clone();
            }
            if order.owner_id.is_none() {
                order.owner_id = Some(user_id);
            }
            if order.timestamp.is_none() {
                order.timestamp = timestamp;
            }
            if order.requested_volume.is_none() && !self.orig_qty.is_empty() {
                order.requested_volume = Some(self.orig_qty);
            }
            return (order.sequence > 0).then_some(DeskOrder {
                order,
                status,
                client_order_id,
            });
        }
        let sequence = self.order_id?;
        if sequence == 0 || self.price.is_empty() || self.orig_qty.is_empty() {
            return None;
        }
        let side = normalize_order_side(&self.side);
        if side.is_empty() {
            return None;
        }
        let post_only = self.order_type.as_deref() == Some("LIMIT_MAKER");
        Some(DeskOrder {
            order: EngineOrder {
                live: "Limit".to_string(),
                side,
                price: self.price,
                volume: self.orig_qty.clone(),
                sequence,
                tif: None,
                volume_unit: "base".to_string(),
                post_only,
                owner_id: Some(user_id),
                requested_volume: Some(self.orig_qty),
                requested_volume_unit: Some("base".to_string()),
                timestamp,
            },
            status,
            client_order_id,
        })
    }
}

/// Terminal exchange statuses from the Binance-shaped order endpoints.
pub fn is_terminal_order_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_uppercase().as_str(),
        "FILLED" | "CANCELED" | "CANCELLED" | "EXPIRED" | "REJECTED"
    )
}

pub fn is_pending_cancel_order_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_uppercase().as_str(),
        "PENDING_CANCEL" | "PENDING_CANCELED" | "PENDING_CANCELLED"
    )
}

/// NautilusTrader generates maker client order ids in the `O-...` format.
/// Trade simulators use `trade-sim-...`, and legacy book rows use `seq-N` /
/// `shard-*`; cleanup tied to this maker must leave those alone.
pub fn is_maker_owned_client_id(client_order_id: Option<&str>) -> bool {
    client_order_id
        .map(str::trim)
        .is_some_and(|id| id.starts_with("O-"))
}

/// Extracts the strategy order tag from a Nautilus-generated maker client
/// order id (`O-YYYYMMDD-HHMMSS-<trader-tag>-<strategy-tag>-<count>`).
pub fn maker_strategy_tag(client_order_id: Option<&str>) -> Option<&str> {
    let id = client_order_id?.trim();
    if !id.starts_with("O-") {
        return None;
    }
    let mut parts = id.rsplit('-');
    parts.next()?; // sequence count
    parts.next() // strategy order tag
}

pub fn is_maker_owned_client_id_for_tag(client_order_id: Option<&str>, strategy_tag: &str) -> bool {
    maker_strategy_tag(client_order_id).is_some_and(|tag| tag.eq_ignore_ascii_case(strategy_tag))
}

pub fn normalize_order_side(value: &str) -> String {
    match value.trim().to_ascii_lowercase().as_str() {
        "buy" => "Buy".to_string(),
        "sell" => "Sell".to_string(),
        _ => value.trim().to_string(),
    }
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

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn perp_view_net_position_filters_user_instrument_and_closed_rows() {
        let view: PerpView = serde_json::from_value(serde_json::json!({
            "instrument": 1,
            "positions": [
                {"position": {"user": 1, "instrument": 1, "size": "-0.0007", "state": "Open"}},
                {"position": {"user": 2, "instrument": 1, "size": "5", "state": "Open"}},
                {"position": {"user": 1, "instrument": 2, "size": "3", "state": "Open"}},
                {"position": {"user": 1, "instrument": 1, "size": "9", "state": "Closed"}}
            ]
        }))
        .unwrap();
        assert_eq!(view.net_position(1), Some(dec!(-0.0007)));
        assert_eq!(view.net_position(2), Some(dec!(5)));
    }

    #[test]
    fn perp_view_exposes_the_open_position_entry_price() {
        let view: PerpView = serde_json::from_value(serde_json::json!({
            "instrument": 1,
            "positions": [
                {"position": {"user": 6, "instrument": 1, "size": "0.0005", "entry_price": "48243.06", "state": "Open"}},
                {"position": {"user": 6, "instrument": 1, "size": "0", "entry_price": "48000", "state": "Closed"}}
            ]
        }))
        .unwrap();
        assert_eq!(view.net_position(6), Some(dec!(0.0005)));
        assert_eq!(view.entry_price(6), Some(dec!(48243.06)));
        assert_eq!(view.entry_price(7), None);
    }

    #[test]
    fn perp_view_empty_positions_is_flat() {
        let view: PerpView = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(view.net_position(1), Some(dec!(0)));
    }
    #[test]
    fn place_order_request_omits_false_reduce_only_and_none_leverage() {
        let spot = PlaceOrderRequest::new(
            "gbpusd".into(),
            9001,
            NewLimitOrder {
                side: "Buy".into(),
                price: "1.3".into(),
                volume: "1".into(),
                client_order_id: "spot-1".into(),
                tif: "GTC".into(),
                post_only: true,
                reduce_only: false,
                leverage: None,
                maker_fee_rate: "0".into(),
                taker_fee_rate: "0".into(),
                wait_ms: None,
            },
        );
        let spot_json = serde_json::to_value(&spot).unwrap();
        assert!(spot_json.get("reduce_only").is_none());
        assert!(spot_json.get("leverage").is_none());
        assert_eq!(spot_json["wait_ms"], ORDER_WAIT_MS);

        let perp = PlaceOrderRequest::new(
            "btcusdt-perp".into(),
            1000,
            NewLimitOrder {
                side: "Sell".into(),
                price: "48500".into(),
                volume: "0.001".into(),
                client_order_id: "perp-1".into(),
                tif: "IOC".into(),
                post_only: false,
                reduce_only: true,
                leverage: Some(5),
                maker_fee_rate: "0".into(),
                taker_fee_rate: "0".into(),
                wait_ms: Some(250),
            },
        );
        let perp_json = serde_json::to_value(&perp).unwrap();
        assert_eq!(perp_json["wait_ms"], 250);
        assert_eq!(perp_json["reduce_only"], true);
        assert_eq!(perp_json["leverage"], 5);
        assert_eq!(perp_json["tif"], "IOC");
    }

    #[test]
    fn open_order_rows_expose_status_and_scope_helpers() {
        let terminal: OpenOrderRow = serde_json::from_value(serde_json::json!({
            "orderId": 5,
            "clientOrderId": "shard-sol-buy-1",
            "status": "FILLED",
            "side": "BUY",
            "price": "101",
            "origQty": "1",
            "desk": {"order": {"live": "Limit", "sequence": 5, "side": "Buy", "price": "101", "volume": "0"}}
        }))
        .unwrap();
        assert!(terminal.is_terminal());
        assert!(terminal.into_desk_order(1000).is_none());

        let pending_cancel: OpenOrderRow = serde_json::from_value(serde_json::json!({
            "orderId": 15,
            "clientOrderId": "O-20261229-004724-001-001-11",
            "status": "PENDING_CANCEL",
            "side": "BUY",
            "price": "50.96",
            "origQty": "33"
        }))
        .unwrap();
        assert!(pending_cancel.is_pending_cancel());
        let desk = pending_cancel.into_desk_order(1000).unwrap();
        assert_eq!(desk.status.as_deref(), Some("PENDING_CANCEL"));
        assert_eq!(
            desk.client_order_id.as_deref(),
            Some("O-20261229-004724-001-001-11")
        );
        assert_eq!(desk.order.sequence, 15);
    }

    #[test]
    fn terminal_rows_can_still_be_projected_for_order_status_reports() {
        let row: OpenOrderRow = serde_json::from_value(serde_json::json!({
            "orderId": 42,
            "clientOrderId": "O-20261229-005631-001-001-1",
            "status": "CANCELED",
            "side": "SELL",
            "price": "51.10",
            "origQty": "10",
            "type": "LIMIT_MAKER"
        }))
        .unwrap();
        let desk = row.into_desk_order_unfiltered(1000).unwrap();
        assert_eq!(desk.status.as_deref(), Some("CANCELED"));
        assert_eq!(desk.order.side, "Sell");
        assert_eq!(desk.order.sequence, 42);
        assert!(desk.order.post_only);
    }

    #[test]
    fn only_nautilus_maker_client_ids_are_maker_owned() {
        assert!(is_maker_owned_client_id(Some(
            "O-20261229-005631-001-001-1"
        )));
        assert!(!is_maker_owned_client_id(Some("trade-sim-spot-1-1")));
        assert!(!is_maker_owned_client_id(Some("seq-19")));
        assert!(!is_maker_owned_client_id(Some("shard-sol-buy-1")));
        assert!(!is_maker_owned_client_id(None));
        assert_eq!(
            maker_strategy_tag(Some("O-20261229-005631-001-001-1")),
            Some("001")
        );
        assert_eq!(
            maker_strategy_tag(Some("O-20261229-005631-001-002-7")),
            Some("002")
        );
        assert_eq!(maker_strategy_tag(Some("trade-sim-spot-1-1")), None);
        assert!(is_maker_owned_client_id_for_tag(
            Some("O-20261229-005631-001-002-7"),
            "002"
        ));
        assert!(!is_maker_owned_client_id_for_tag(
            Some("O-20261229-005631-001-001-1"),
            "002"
        ));
    }

    #[test]
    fn market_session_combines_phase_status_and_calendar() {
        let open = PublicTarget {
            phase: "trading".to_string(),
            trading_status: "TRADING".to_string(),
            market_hours: Some(MarketHours {
                timezone: "America/New_York".to_string(),
                status: "open".to_string(),
                session_phase: "regular".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let session = MarketSession::from_target(&open);
        assert!(session.open);
        assert!(session.describe().contains("open"));
        let closed_by_phase = PublicTarget {
            phase: "closed".to_string(),
            trading_status: "CLOSED".to_string(),
            ..open.clone()
        };
        assert!(!MarketSession::from_target(&closed_by_phase).open);
        let closed_by_hours = PublicTarget {
            phase: "trading".to_string(),
            trading_status: "TRADING".to_string(),
            market_hours: Some(MarketHours {
                status: "closed".to_string(),
                session_phase: "holiday".to_string(),
                next_open_ts: Some(123),
                ..Default::default()
            }),
            ..Default::default()
        };
        let session = MarketSession::from_target(&closed_by_hours);
        assert!(!session.open);
        assert!(session.describe().contains("holiday"));
        assert!(session.describe().contains("next open=Some(123)"));
        let crypto = PublicTarget {
            phase: "trading".to_string(),
            trading_status: "TRADING".to_string(),
            market_hours: None,
            ..Default::default()
        };
        assert!(MarketSession::from_target(&crypto).open);
        assert!(
            MarketSession::from_target(&crypto)
                .describe()
                .contains("TRADING")
        );
    }

    #[test]
    fn terminal_and_pending_cancel_statuses_are_case_insensitive() {
        for status in ["FILLED", "filled", "CANCELED", "EXPIRED", "REJECTED"] {
            assert!(is_terminal_order_status(status), "{status}");
        }
        assert!(!is_terminal_order_status("NEW"));
        assert!(!is_terminal_order_status("PENDING_CANCEL"));
        assert!(is_pending_cancel_order_status("pending_cancel"));
        assert!(!is_pending_cancel_order_status("NEW"));
    }
}
