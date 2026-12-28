use rust_decimal::Decimal;
use serde::Deserialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DeliverySide {
    Buy,
    Sell,
}

impl DeliverySide {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "Buy",
            Self::Sell => "Sell",
        }
    }

    pub fn opposite(self) -> Self {
        match self {
            Self::Buy => Self::Sell,
            Self::Sell => Self::Buy,
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "buy" | "bid" => Some(Self::Buy),
            "sell" | "ask" => Some(Self::Sell),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct BackendsResponse {
    #[serde(default)]
    pub targets: Vec<TargetInfo>,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct TargetInfo {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub product: String,
    #[serde(default)]
    pub phase: String,
    #[serde(default, alias = "tradingStatus")]
    pub trading_status: String,
    #[serde(default)]
    pub price_tick: Option<String>,
    #[serde(default)]
    pub quantity_step: Option<String>,
    #[serde(default, alias = "delivery_contract")]
    pub delivery_contract: Option<u32>,
    #[serde(default, alias = "delivery_target")]
    pub delivery_target: Option<u64>,
    #[serde(default, alias = "delivery_expiry_ts")]
    pub delivery_expiry_ts: Option<u64>,
    #[serde(default, alias = "delivery_last_trade_ts")]
    pub delivery_last_trade_ts: Option<u64>,
    #[serde(default, alias = "delivery_settlement_ts")]
    pub delivery_settlement_ts: Option<u64>,
    #[serde(default, alias = "delivery_multiplier")]
    pub delivery_multiplier: Option<String>,
    #[serde(default, alias = "delivery_display_alias")]
    pub delivery_display_alias: Option<String>,
    #[serde(default, alias = "cutoffTime")]
    pub cutoff_time: Option<u64>,
    #[serde(default, alias = "orderWaitMs")]
    pub order_wait_ms: Option<u64>,
}

impl TargetInfo {
    pub fn is_delivery(&self) -> bool {
        self.product.eq_ignore_ascii_case("delivery")
    }
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct DeliveryState {
    #[serde(default)]
    pub backend: BackendState,
    #[serde(default)]
    pub symbol: Option<SymbolView>,
    #[serde(default)]
    pub book: Option<BookView>,
    #[serde(default)]
    pub orders: Option<OrdersView>,
    #[serde(default)]
    pub perp: Option<PerpState>,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct BackendState {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub product: String,
    #[serde(default)]
    pub phase: String,
    #[serde(default, alias = "tradingStatus")]
    pub trading_status: String,
    #[serde(default)]
    pub price_tick: Option<String>,
    #[serde(default)]
    pub quantity_step: Option<String>,
    #[serde(default, alias = "delivery_contract")]
    pub delivery_contract: Option<u32>,
    #[serde(default, alias = "delivery_target")]
    pub delivery_target: Option<u64>,
    #[serde(default, alias = "delivery_expiry_ts")]
    pub delivery_expiry_ts: Option<u64>,
    #[serde(default, alias = "delivery_last_trade_ts")]
    pub delivery_last_trade_ts: Option<u64>,
    #[serde(default, alias = "delivery_settlement_ts")]
    pub delivery_settlement_ts: Option<u64>,
    #[serde(default, alias = "delivery_multiplier")]
    pub delivery_multiplier: Option<String>,
    #[serde(default, alias = "delivery_display_alias")]
    pub delivery_display_alias: Option<String>,
    #[serde(default, alias = "cutoffTime")]
    pub cutoff_time: Option<u64>,
    #[serde(default, alias = "orderWaitMs")]
    pub order_wait_ms: Option<u64>,
}

impl BackendState {
    pub fn is_trading(&self) -> bool {
        let phase = self.phase.trim().to_ascii_lowercase();
        let status = self.trading_status.trim().to_ascii_uppercase();
        let phase_trading = phase.is_empty() || phase == "trading";
        let status_trading = status.is_empty() || status == "TRADING";
        phase_trading && status_trading
    }

    pub fn cutoff_time(&self) -> Option<u64> {
        self.cutoff_time
            .or(self.delivery_last_trade_ts)
            .or(self.delivery_expiry_ts)
    }
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct SymbolView {
    #[serde(default)]
    pub config: SymbolConfig,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct SymbolConfig {
    #[serde(default)]
    pub base_asset: AssetCode,
    #[serde(default)]
    pub quote_asset: AssetCode,
    #[serde(default)]
    pub price_tick: String,
    #[serde(default)]
    pub base_lot: String,
    #[serde(default)]
    pub quantity_step: String,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct AssetCode {
    #[serde(default)]
    pub code: String,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct BookView {
    #[serde(default)]
    pub sequence: u64,
    #[serde(default)]
    pub last_trade_price: Option<String>,
    #[serde(default)]
    pub depth: DepthView,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct DepthView {
    #[serde(default)]
    pub bids: Vec<DepthLevel>,
    #[serde(default)]
    pub asks: Vec<DepthLevel>,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct DepthLevel {
    #[serde(default)]
    pub price: String,
    #[serde(default)]
    pub volume: String,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct OrdersView {
    #[serde(default)]
    pub total: u64,
    #[serde(default)]
    pub items: Vec<DeskOrder>,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct DeskOrder {
    #[serde(default)]
    pub order: EngineOrder,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct EngineOrder {
    #[serde(default)]
    pub side: String,
    #[serde(default)]
    pub price: String,
    #[serde(default)]
    pub volume: String,
    #[serde(default)]
    pub sequence: u64,
    #[serde(default)]
    pub owner_id: Option<u64>,
    #[serde(default)]
    pub timestamp: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct PerpState {
    #[serde(default)]
    pub instrument: Option<u32>,
    #[serde(default)]
    pub mark: Option<MarkView>,
    #[serde(default)]
    pub positions: Vec<PositionEntry>,
    #[serde(default)]
    pub account: Option<AccountView>,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct MarkView {
    #[serde(default)]
    pub index: String,
    #[serde(default)]
    pub mark: String,
    #[serde(default)]
    pub timestamp_ms: u64,
}

impl MarkView {
    pub fn fair_price(&self) -> Option<Decimal> {
        let raw = if self.mark.trim().is_empty() {
            &self.index
        } else {
            &self.mark
        };
        raw.trim()
            .parse()
            .ok()
            .filter(|value: &Decimal| *value > Decimal::ZERO)
    }
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct PositionEntry {
    #[serde(default)]
    pub position: PositionView,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct PositionView {
    #[serde(default)]
    pub instrument: Option<u32>,
    #[serde(default)]
    pub size: String,
    #[serde(default)]
    pub entry_price: String,
    #[serde(default)]
    pub state: String,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct AccountView {
    #[serde(default)]
    pub available: String,
    #[serde(default)]
    pub held: String,
}

impl DeliveryState {
    pub fn target_id(&self) -> String {
        if !self.backend.id.is_empty() {
            self.backend.id.clone()
        } else {
            self.backend
                .delivery_display_alias
                .clone()
                .unwrap_or_default()
        }
    }

    pub fn display_symbol(&self) -> String {
        if !self.backend.symbol.is_empty() {
            self.backend.symbol.clone()
        } else if let Some(alias) = self
            .backend
            .delivery_display_alias
            .as_deref()
            .filter(|value| !value.trim().is_empty())
        {
            alias.to_string()
        } else if !self.backend.id.is_empty() {
            self.backend.id.clone()
        } else {
            "delivery".to_string()
        }
    }

    pub fn price_tick(&self) -> Option<Decimal> {
        self.symbol
            .as_ref()
            .map(|symbol| symbol.config.price_tick.trim().to_string())
            .filter(|value| !value.is_empty())
            .or_else(|| self.backend.price_tick.clone())
            .and_then(|value| value.parse().ok())
            .filter(|value: &Decimal| *value > Decimal::ZERO)
    }

    pub fn quantity_step(&self) -> Option<Decimal> {
        self.symbol
            .as_ref()
            .map(|symbol| {
                if !symbol.config.base_lot.trim().is_empty() {
                    symbol.config.base_lot.trim().to_string()
                } else {
                    symbol.config.quantity_step.trim().to_string()
                }
            })
            .filter(|value| !value.is_empty())
            .or_else(|| self.backend.quantity_step.clone())
            .and_then(|value| value.parse().ok())
            .filter(|value: &Decimal| *value > Decimal::ZERO)
    }

    pub fn mark(&self) -> Option<Decimal> {
        self.perp
            .as_ref()
            .and_then(|perp| perp.mark.as_ref())
            .and_then(MarkView::fair_price)
    }

    pub fn mark_timestamp_ms(&self) -> Option<u64> {
        self.perp
            .as_ref()
            .and_then(|perp| perp.mark.as_ref())
            .map(|mark| mark.timestamp_ms)
            .filter(|timestamp| *timestamp > 0)
    }

    pub fn contract_id(&self) -> Option<u32> {
        self.perp
            .as_ref()
            .and_then(|perp| perp.instrument)
            .or(self.backend.delivery_contract)
    }

    pub fn position(&self) -> Decimal {
        let contract = self.contract_id().unwrap_or(0);
        self.perp
            .as_ref()
            .map(|perp| {
                perp.positions
                    .iter()
                    .filter(|entry| !entry.position.state.trim().eq_ignore_ascii_case("closed"))
                    .filter(|entry| {
                        contract == 0
                            || entry
                                .position
                                .instrument
                                .is_none_or(|instrument| instrument == contract)
                    })
                    .filter_map(|entry| entry.position.size.trim().parse::<Decimal>().ok())
                    .sum()
            })
            .unwrap_or(Decimal::ZERO)
    }

    pub fn account_available(&self) -> Decimal {
        self.perp
            .as_ref()
            .and_then(|perp| perp.account.as_ref())
            .and_then(|account| account.available.trim().parse::<Decimal>().ok())
            .unwrap_or(Decimal::ZERO)
    }

    pub fn best_bid(&self) -> Decimal {
        self.book
            .as_ref()
            .map(|book| {
                book.depth
                    .bids
                    .iter()
                    .filter_map(|level| level.price.trim().parse::<Decimal>().ok())
                    .filter(|price| *price > Decimal::ZERO)
                    .max()
                    .unwrap_or(Decimal::ZERO)
            })
            .unwrap_or(Decimal::ZERO)
    }

    pub fn best_ask(&self) -> Decimal {
        self.book
            .as_ref()
            .map(|book| {
                book.depth
                    .asks
                    .iter()
                    .filter_map(|level| level.price.trim().parse::<Decimal>().ok())
                    .filter(|price| *price > Decimal::ZERO)
                    .min()
                    .unwrap_or(Decimal::ZERO)
            })
            .unwrap_or(Decimal::ZERO)
    }

    pub fn last_trade(&self) -> Option<Decimal> {
        self.book
            .as_ref()
            .and_then(|book| book.last_trade_price.as_deref())
            .and_then(|value| value.trim().parse::<Decimal>().ok())
            .filter(|value: &Decimal| *value > Decimal::ZERO)
    }

    pub fn open_orders(&self, user_id: u64) -> Vec<EngineOrder> {
        self.orders
            .as_ref()
            .map(|orders| {
                orders
                    .items
                    .iter()
                    .map(|item| item.order.clone())
                    .filter(|order| order.sequence > 0)
                    .filter(|order| order.owner_id.is_none_or(|owner| owner == user_id))
                    .collect()
            })
            .unwrap_or_default()
    }
}
