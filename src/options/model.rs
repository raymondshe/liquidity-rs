use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize)]
pub struct ExchangeInfo {
    #[serde(rename = "optionSymbols", default)]
    pub option_symbols: Vec<OptionSymbol>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OptionSymbol {
    pub symbol: String,
    pub underlying: String,
    pub expiry_date: u64,
    pub side: String,
    pub strike_price: String,
    pub status: String,
    #[serde(default)]
    pub unit: Option<u64>,
    #[serde(default)]
    pub contract_id: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OptionContractSummary {
    pub symbol: String,
    pub contract_id: u64,
    #[serde(default)]
    pub expiry_ts: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ChainPage {
    pub total: usize,
    #[serde(default)]
    pub contracts: Vec<ChainRow>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainRow {
    pub symbol: String,
    pub contract: u64,
    pub expiry_ts: u64,
    pub right: String,
    pub strike: String,
    pub mark: String,
    #[serde(default)]
    pub bid: String,
    #[serde(default)]
    pub ask: String,
    pub stress_im_per_contract: String,
    #[serde(default)]
    pub stress_mm_per_contract: String,
    #[serde(default)]
    pub ts_ms: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct OverviewResponse {
    pub overview: Overview,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Overview {
    pub account: AccountView,
    #[serde(default)]
    pub orders: Vec<OrderEntry>,
    #[serde(default)]
    pub positions: Vec<PositionEntry>,
    #[serde(default)]
    pub seq: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct AccountView {
    pub available: String,
    pub held: String,
    #[serde(default)]
    pub seq: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct OrderEntry {
    pub order: OrderView,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct OrderView {
    pub id: String,
    pub contract: u64,
    pub state: String,
    pub side: String,
    pub price: String,
    pub volume: String,
    #[serde(default)]
    pub filled_volume: String,
    #[serde(default)]
    pub cancel_pending: bool,
    #[serde(default)]
    pub engine_sequence: Option<u64>,
}

impl OrderView {
    pub fn is_open(&self) -> bool {
        matches!(
            self.state.to_ascii_lowercase().as_str(),
            "open" | "partiallyfilled" | "pending" | "pendingamend" | "pendingcancel"
        )
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self.state.to_ascii_lowercase().as_str(),
            "filled" | "cancelled" | "canceled" | "rejected" | "expired"
        )
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct PositionEntry {
    pub position: PositionView,
}

#[derive(Clone, Debug, Deserialize)]
pub struct PositionView {
    pub contract: u64,
    pub size: String,
    #[serde(default)]
    pub entry_price: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct MarkView {
    #[serde(rename = "underlyingPrice", default)]
    pub underlying_price: String,
    #[serde(default)]
    pub healthy: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct PlaceTicket {
    pub user_id: u64,
    pub target: String,
    pub symbol: String,
    pub side: String,
    pub price: String,
    pub volume: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub margin_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub leverage: Option<u32>,
    pub tif: String,
    pub post_only: bool,
    pub client_order_id: String,
    pub wait_ms: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct PlaceResponse {
    pub order_id: String,
    pub state: String,
    #[serde(default)]
    pub bound: bool,
    #[serde(default)]
    pub engine_sequence: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct AmendTicket {
    pub price: String,
    pub volume: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct CancelView {
    #[serde(default)]
    pub order: Option<OrderView>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "Buy",
            Self::Sell => "Sell",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Right {
    Call,
    Put,
}

impl Right {
    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "call" | "c" => Some(Self::Call),
            "put" | "p" => Some(Self::Put),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Contract {
    pub symbol: String,
    pub contract_id: u64,
    pub expiry_ts: u64,
    pub strike: Decimal,
    pub right: Right,
    pub status: String,
    pub mark: Decimal,
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub stress_im: Decimal,
    pub ts_ms: u64,
}

impl Contract {
    pub fn is_trading(&self) -> bool {
        self.status.eq_ignore_ascii_case("trading")
    }
}
