//! BFF-only trade simulator for spot, perpetual, options and delivery futures.
//!
//! Every cycle the simulator reads each product's live order book from the
//! BFF, places a marketable IOC limit order at the opposite best quote (buy at
//! the best ask, sell at the best bid), and logs the outcome. Spot alternates
//! buys and sells; perpetual and options manage their position so they open
//! and close rather than accumulating unbounded inventory.

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use log::{debug, info, warn};
use reqwest::Client;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::time::MissedTickBehavior;

use crate::{
    options::model::{ExchangeInfo, OptionSymbol},
    recovery::{RecoveryBackoff, RecoveryGate},
    venue::model::{MarketHours, OpenOrderRow},
    venue_write_lock::{VenueWriteLock, default_venue_lock_path},
};

const DEFAULT_ASSET_LIST: &str = "spot,perp,options,delivery";
// Covers one slow maker write (HTTP timeout plus intent wait).
const TRADE_SIM_WRITE_LOCK_TIMEOUT: Duration = Duration::from_secs(15);
const SPOT_MAKER_PENDING_TIMEOUT: Duration = Duration::from_secs(30);
const SUMMARY_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Asset {
    Spot,
    Perp,
    Options,
    Delivery,
}

impl Asset {
    fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Perp => "perp",
            Self::Options => "options",
            Self::Delivery => "delivery",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "spot" => Ok(Self::Spot),
            "perp" | "perpetual" => Ok(Self::Perp),
            "options" | "option" => Ok(Self::Options),
            "delivery" | "deliveries" | "delivery_futures" | "delivery-futures" => {
                Ok(Self::Delivery)
            }
            other => bail!("invalid SIM_ASSETS entry {other:?}"),
        }
    }
}

#[derive(Clone, Debug)]
struct SimConfig {
    rest_url: String,
    spot_user_id: u64,
    perp_user_id: u64,
    options_user_id: u64,
    delivery_user_id: u64,
    assets: Vec<Asset>,
    interval_ms: u64,
    trading_enabled: bool,
    order_wait_ms: u64,
    book_depth: u16,
    spot_target: String,
    spot_size: Decimal,
    take_full_level: bool,
    perp_target: String,
    perp_size: Decimal,
    perp_leverage: u32,
    options_underlying: String,
    options_contracts: Vec<String>,
    options_size: Decimal,
    options_leverage: u32,
    options_fund_usd: Decimal,
    options_min_collateral: Decimal,
    options_spot_reserve: Decimal,
    options_expiry_cutoff_ms: u64,
    delivery_targets: Vec<String>,
    delivery_size: Decimal,
    delivery_leverage: u32,
    delivery_fund_amount: Decimal,
    delivery_min_collateral: Decimal,
    delivery_cutoff_ms: u64,
    funding_wait_ms: u64,
    max_option_attempts: usize,
    max_cycles: u64,
    recovery_initial_ms: u64,
    recovery_max_ms: u64,
    order_sweep_ms: u64,
}

impl SimConfig {
    fn from_env() -> Result<Self> {
        let assets = parse_assets(&env_or("SIM_ASSETS", DEFAULT_ASSET_LIST))?;
        // Keep `SIM_USER_ID` as a legacy fallback when an asset-specific
        // variable is unset; the per-product defaults are the current scheme.
        let legacy_user_id = optional_u64_env("SIM_USER_ID")?;
        let user_id = |name: &str, default: u64| -> Result<u64> {
            Ok(optional_u64_env(name)?
                .or(legacy_user_id)
                .unwrap_or(default))
        };
        let spot_user_id = user_id("SIM_SPOT_USER_ID", 1001)?;
        let perp_user_id = user_id("SIM_PERP_USER_ID", 1002)?;
        let options_user_id = user_id("SIM_OPTIONS_USER_ID", 4)?;
        let delivery_user_id = user_id("SIM_DELIVERY_USER_ID", 1003)?;
        let config = Self {
            rest_url: env_or("SIM_REST_URL", "http://127.0.0.1:8080"),
            spot_user_id,
            perp_user_id,
            options_user_id,
            delivery_user_id,
            assets,
            interval_ms: parse_env("SIM_INTERVAL_MS", "1000")?,
            trading_enabled: parse_bool_env("SIM_TRADING_ENABLED", true)?,
            order_wait_ms: parse_env("SIM_ORDER_WAIT_MS", "2000")?,
            book_depth: parse_env("SIM_BOOK_DEPTH", "5")?,
            spot_target: env_or("SIM_SPOT_TARGET", "gbpusd"),
            spot_size: parse_env("SIM_SPOT_SIZE", "1")?,
            take_full_level: parse_bool_env("SIM_TAKE_FULL_LEVEL", true)?,
            perp_target: env_or("SIM_PERP_TARGET", "btcusdt-perp"),
            perp_size: parse_env("SIM_PERP_SIZE", "0.001")?,
            perp_leverage: parse_env("SIM_PERP_LEVERAGE", "5")?,
            options_underlying: env_or("SIM_OPTIONS_UNDERLYING", "QQQ"),
            options_contracts: parse_list_env("SIM_OPTIONS_CONTRACTS"),
            options_size: parse_env("SIM_OPTIONS_SIZE", "1")?,
            options_leverage: parse_env("SIM_OPTIONS_LEVERAGE", "5")?,
            options_fund_usd: parse_env("SIM_OPTIONS_FUND_USD", "100000")?,
            options_min_collateral: parse_env("SIM_OPTIONS_MIN_COLLATERAL", "10000")?,
            options_spot_reserve: parse_env("SIM_OPTIONS_SPOT_RESERVE", "1000")?,
            options_expiry_cutoff_ms: parse_env::<u64>("SIM_OPTIONS_EXPIRY_CUTOFF_SECS", "300")?
                .checked_mul(1000)
                .context("SIM_OPTIONS_EXPIRY_CUTOFF_SECS is too large")?,
            delivery_targets: parse_list_env("SIM_DELIVERY_TARGETS"),
            delivery_size: parse_env("SIM_DELIVERY_SIZE", "1")?,
            delivery_leverage: parse_env("SIM_DELIVERY_LEVERAGE", "5")?,
            delivery_fund_amount: parse_env("SIM_DELIVERY_FUND_AMOUNT", "0.1")?,
            delivery_min_collateral: parse_env("SIM_DELIVERY_MIN_COLLATERAL", "0.05")?,
            delivery_cutoff_ms: parse_env::<u64>("SIM_DELIVERY_CUTOFF_SECS", "300")?
                .checked_mul(1000)
                .context("SIM_DELIVERY_CUTOFF_SECS is too large")?,
            funding_wait_ms: parse_env("SIM_FUND_WAIT_MS", "15000")?,
            max_option_attempts: parse_env("SIM_MAX_OPTION_ATTEMPTS", "16")?,
            max_cycles: parse_env("SIM_MAX_CYCLES", "0")?,
            recovery_initial_ms: parse_env("SIM_RECOVERY_INITIAL_MS", "1000")?,
            recovery_max_ms: parse_env("SIM_RECOVERY_MAX_MS", "30000")?,
            order_sweep_ms: parse_env("SIM_ORDER_SWEEP_MS", "30000")?,
        };
        if config.spot_user_id == 0
            || config.perp_user_id == 0
            || config.options_user_id == 0
            || config.delivery_user_id == 0
            || config.interval_ms == 0
            || config.book_depth == 0
            || config.order_wait_ms == 0
            || config.max_option_attempts == 0
            || config.recovery_initial_ms == 0
            || config.recovery_max_ms < config.recovery_initial_ms
            || config.order_sweep_ms == 0
            || config.spot_size <= Decimal::ZERO
            || config.perp_size <= Decimal::ZERO
            || config.options_size <= Decimal::ZERO
            || config.perp_leverage == 0
            || config.options_leverage == 0
            || config.options_fund_usd < Decimal::ZERO
            || config.options_min_collateral < Decimal::ZERO
            || config.options_spot_reserve < Decimal::ZERO
            || config.delivery_size <= Decimal::ZERO
            || config.delivery_leverage == 0
            || config.delivery_fund_amount < Decimal::ZERO
            || config.delivery_min_collateral < Decimal::ZERO
        {
            bail!("invalid trade simulator configuration");
        }
        Ok(config)
    }

    fn has(&self, asset: Asset) -> bool {
        self.assets.contains(&asset)
    }
}

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

fn parse_list_env(name: &str) -> Vec<String> {
    std::env::var(name)
        .unwrap_or_default()
        .split(',')
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .collect()
}

fn parse_assets(value: &str) -> Result<Vec<Asset>> {
    let mut assets = Vec::new();
    for part in value.split(',') {
        if part.trim().is_empty() {
            continue;
        }
        let asset = Asset::parse(part)?;
        if !assets.contains(&asset) {
            assets.push(asset);
        }
    }
    if assets.is_empty() {
        bail!("SIM_ASSETS must enable at least one of spot, perp, options, delivery");
    }
    Ok(assets)
}

fn parse_env<T>(name: &str, default: &str) -> Result<T>
where
    T: std::str::FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    std::env::var(name)
        .unwrap_or_else(|_| default.to_string())
        .parse()
        .with_context(|| format!("invalid {name}"))
}

fn optional_u64_env(name: &str) -> Result<Option<u64>> {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(Some(
            value
                .trim()
                .parse()
                .with_context(|| format!("invalid {name}"))?,
        )),
        _ => Ok(None),
    }
}

fn parse_bool_env(name: &str, default: bool) -> Result<bool> {
    match std::env::var(name) {
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => bail!("invalid {name}; expected true/false"),
        },
        Err(_) => Ok(default),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Buy,
    Sell,
}

impl Side {
    fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "Buy",
            Self::Sell => "Sell",
        }
    }

    fn opposite(self) -> Self {
        match self {
            Self::Buy => Self::Sell,
            Self::Sell => Self::Buy,
        }
    }
}

#[derive(Clone, Debug)]
struct BookQuote {
    best_bid: Decimal,
    best_ask: Decimal,
    bid_volume: Decimal,
    ask_volume: Decimal,
    price_tick: Decimal,
    qty_step: Decimal,
    quote_asset: String,
}

#[derive(Clone, Debug, PartialEq)]
struct TradePlan {
    side: Side,
    price: Decimal,
    quantity: Decimal,
    reduce_only: bool,
}

#[derive(Deserialize)]
struct StateView {
    #[serde(default)]
    symbol: Option<SymbolState>,
    #[serde(default)]
    book: Option<BookSnap>,
    #[serde(default)]
    orders: Option<OrdersSnap>,
    #[serde(default)]
    backend: Option<BackendSnap>,
    #[serde(default)]
    perp: Option<PerpStateSnap>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct BackendSnap {
    #[serde(default)]
    symbol: String,
    #[serde(default)]
    product: String,
    #[serde(default)]
    phase: String,
    #[serde(default, alias = "trading_status")]
    trading_status: String,
    #[serde(default)]
    price_tick: String,
    #[serde(default)]
    quantity_step: String,
    #[serde(default, alias = "cutoff_time")]
    cutoff_time: Option<u64>,
    #[serde(default, alias = "delivery_last_trade_ts")]
    delivery_last_trade_ts: Option<u64>,
    #[serde(default, alias = "delivery_expiry_ts")]
    delivery_expiry_ts: Option<u64>,
    #[serde(default, alias = "delivery_contract")]
    delivery_contract: Option<u32>,
    #[serde(default)]
    market_hours: Option<MarketHours>,
}

impl BackendSnap {
    fn is_trading(&self) -> bool {
        let phase = self.phase.trim().to_ascii_lowercase();
        let status = self.trading_status.trim().to_ascii_uppercase();
        let hours_open = self.market_hours.as_ref().is_none_or(|hours| {
            hours.status.trim().is_empty() || hours.status.eq_ignore_ascii_case("open")
        });
        hours_open
            && (phase.is_empty() || phase == "trading")
            && (status.is_empty() || status == "TRADING")
    }

    fn cutoff_time(&self) -> Option<u64> {
        self.cutoff_time
            .or(self.delivery_last_trade_ts)
            .or(self.delivery_expiry_ts)
    }
}

#[derive(Deserialize, Default)]
struct PerpStateSnap {
    #[serde(default)]
    instrument: Option<u32>,
    #[serde(default)]
    positions: Vec<PositionEntrySnap>,
    #[serde(default)]
    account: Option<AccountSnap>,
}

#[derive(Deserialize, Default)]
struct PositionEntrySnap {
    #[serde(default)]
    position: PositionSnapshot,
}

#[derive(Deserialize, Default)]
struct PositionSnapshot {
    #[serde(default)]
    instrument: Option<u32>,
    #[serde(default)]
    size: String,
    #[serde(default)]
    state: String,
}

#[derive(Deserialize, Default)]
struct AccountSnap {
    #[serde(default)]
    available: String,
}

#[derive(Deserialize, Default)]
struct OrdersSnap {
    #[serde(default)]
    items: Vec<OrderItemSnap>,
}

#[derive(Deserialize, Default)]
struct OrderItemSnap {
    #[serde(default)]
    order: OpenOrderSnap,
}

#[derive(Deserialize, Default)]
struct OpenOrderSnap {
    #[serde(default)]
    side: String,
    #[serde(default)]
    price: String,
    #[serde(default)]
    sequence: u64,
    #[serde(default)]
    owner_id: Option<u64>,
    #[serde(default)]
    timestamp: Option<u64>,
    #[serde(default, rename = "clientOrderId", alias = "client_order_id")]
    client_order_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OwnedOrder {
    side: String,
    price: String,
    sequence: u64,
    timestamp_ms: Option<u64>,
    client_order_id: Option<String>,
}

/// Trade simulator client ids use this prefix; stale-order recovery must never
/// cancel another order on the same account (for example a manually placed
/// trader order that happens to share the configured user id).
const TRADE_SIM_CLIENT_ID_PREFIX: &str = "trade-sim-";

fn is_order_terminal_error(error: &anyhow::Error) -> bool {
    let text = error.to_string().to_ascii_lowercase();
    text.contains("order_terminal") || text.contains("already terminal")
}

fn owned_open_orders(state: &StateView, user_id: u64) -> Vec<OwnedOrder> {
    state
        .orders
        .as_ref()
        .map(|orders| {
            orders
                .items
                .iter()
                .filter(|item| {
                    item.order
                        .owner_id
                        .is_none_or(|owner_id| owner_id == user_id)
                })
                .filter(|item| {
                    item.order
                        .client_order_id
                        .as_deref()
                        .is_some_and(|id| id.starts_with(TRADE_SIM_CLIENT_ID_PREFIX))
                })
                .filter(|item| !item.order.side.is_empty() && item.order.sequence > 0)
                .map(|item| OwnedOrder {
                    side: item.order.side.clone(),
                    price: item.order.price.clone(),
                    sequence: item.order.sequence,
                    timestamp_ms: item.order.timestamp,
                    client_order_id: item.order.client_order_id.clone(),
                })
                .collect()
        })
        .unwrap_or_default()
}

#[derive(Deserialize)]
struct SymbolState {
    config: SymbolConfigState,
}

#[derive(Deserialize)]
struct SymbolConfigState {
    #[serde(default)]
    price_tick: String,
    #[serde(default)]
    base_lot: String,
    #[serde(default)]
    quote_asset: Option<AssetCode>,
    #[serde(default)]
    base_asset: Option<AssetCode>,
}

#[derive(Deserialize)]
struct AssetCode {
    #[serde(default)]
    code: String,
}

#[derive(Deserialize)]
struct BookSnap {
    #[serde(default)]
    depth: DepthSnap,
}

#[derive(Deserialize, Default)]
struct DepthSnap {
    #[serde(default)]
    bids: Vec<LevelSnap>,
    #[serde(default)]
    asks: Vec<LevelSnap>,
}

#[derive(Deserialize)]
struct LevelSnap {
    price: String,
    #[serde(default)]
    volume: String,
}

fn parse_state_quote(state: &StateView) -> Option<BookQuote> {
    let symbol = state.symbol.as_ref()?;
    let config = &symbol.config;
    let qty_step: Decimal = config
        .base_lot
        .parse()
        .ok()
        .filter(|value| *value > Decimal::ZERO)?;
    let price_tick: Decimal = config
        .price_tick
        .parse()
        .ok()
        .filter(|value| *value > Decimal::ZERO)?;
    let book = state.book.as_ref()?;
    let mut best_bid = Decimal::ZERO;
    let mut bid_volume = Decimal::ZERO;
    for level in &book.depth.bids {
        let Ok(price) = level.price.parse::<Decimal>() else {
            continue;
        };
        if price > best_bid {
            best_bid = price;
            bid_volume = level.volume.parse().unwrap_or(Decimal::ZERO);
        }
    }
    let mut best_ask = Decimal::ZERO;
    let mut ask_volume = Decimal::ZERO;
    for level in &book.depth.asks {
        let Ok(price) = level.price.parse::<Decimal>() else {
            continue;
        };
        if best_ask == Decimal::ZERO || price < best_ask {
            best_ask = price;
            ask_volume = level.volume.parse().unwrap_or(Decimal::ZERO);
        }
    }
    let quote_asset = config
        .quote_asset
        .as_ref()
        .map(|asset| asset.code.clone())
        .filter(|code| !code.is_empty())
        .unwrap_or_else(|| "USD".to_string());
    Some(BookQuote {
        best_bid,
        best_ask,
        bid_volume,
        ask_volume,
        price_tick,
        qty_step,
        quote_asset,
    })
}

fn delivery_position(state: &StateView) -> Decimal {
    let contract = state
        .perp
        .as_ref()
        .and_then(|perp| perp.instrument)
        .or_else(|| {
            state
                .backend
                .as_ref()
                .and_then(|backend| backend.delivery_contract)
        })
        .unwrap_or(0);
    state
        .perp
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

fn delivery_available(state: &StateView) -> Decimal {
    state
        .perp
        .as_ref()
        .and_then(|perp| perp.account.as_ref())
        .and_then(|account| account.available.trim().parse::<Decimal>().ok())
        .unwrap_or(Decimal::ZERO)
}

fn delivery_base_asset(state: &StateView) -> String {
    state
        .symbol
        .as_ref()
        .and_then(|symbol| symbol.config.base_asset.as_ref())
        .map(|asset| asset.code.trim().to_string())
        .filter(|code| !code.is_empty())
        .unwrap_or_default()
}

fn select_delivery_targets(value: &Value, pinned: &[String]) -> Vec<String> {
    let mut discovered: Vec<String> = value
        .get("targets")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter(|row| {
                    row.get("product")
                        .and_then(Value::as_str)
                        .is_some_and(|product| product.eq_ignore_ascii_case("delivery"))
                })
                .filter_map(|row| {
                    row.get("id")
                        .or_else(|| row.get("targetId"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|id| !id.is_empty())
                        .map(ToOwned::to_owned)
                })
                .collect()
        })
        .unwrap_or_default();
    discovered.sort();
    discovered.dedup();
    let pinned: Vec<String> = pinned
        .iter()
        .map(|target| target.trim().to_string())
        .filter(|target| !target.is_empty())
        .collect();
    if pinned.is_empty() {
        return discovered;
    }
    let allowed: HashSet<&str> = pinned.iter().map(String::as_str).collect();
    let matched: Vec<String> = discovered
        .iter()
        .filter(|target| allowed.contains(target.as_str()))
        .cloned()
        .collect();
    if !matched.is_empty() {
        matched
    } else if discovered.is_empty() {
        pinned
    } else {
        discovered
    }
}

fn cap_quantity(
    desired: Decimal,
    level_volume: Decimal,
    step: Decimal,
    take_full_level: bool,
) -> Option<Decimal> {
    if desired <= Decimal::ZERO || step <= Decimal::ZERO {
        return None;
    }
    let available = if level_volume <= Decimal::ZERO {
        desired
    } else if take_full_level {
        level_volume
    } else {
        desired.min(level_volume)
    };
    let quantity = (available / step).floor() * step;
    (quantity >= step).then_some(quantity)
}

/// Plan the passive half of a self-contained spot round trip: one tick inside
/// the live spread, on the side the taker is about to hit. Keeping both legs
/// inside the simulator avoids filling a fast-amending maker order while an
/// amend is in flight.
fn transferable_spot_funds(spot_free: Decimal, reserve: Decimal, desired: Decimal) -> Decimal {
    desired.min((spot_free - reserve).max(Decimal::ZERO))
}

fn plan_spot_maker(taker_side: Side, quote: &BookQuote, size: Decimal) -> Option<TradePlan> {
    if quote.best_bid <= Decimal::ZERO
        || quote.best_ask <= quote.best_bid
        || quote.price_tick <= Decimal::ZERO
    {
        return None;
    }
    let (side, price) = match taker_side {
        Side::Buy => (Side::Sell, quote.best_ask - quote.price_tick),
        Side::Sell => (Side::Buy, quote.best_bid + quote.price_tick),
    };
    if price <= quote.best_bid || price >= quote.best_ask {
        return None;
    }
    let quantity = cap_quantity(size, Decimal::ZERO, quote.qty_step, false)?;
    Some(TradePlan {
        side,
        price,
        quantity,
        reduce_only: false,
    })
}

/// Build the next taker leg from the live position and BBO. `allow_short`
/// enables alternating long/short opens for perpetuals; options pass false so
/// the taker only opens a long and closes it with a reduce-only sell.
fn plan_position_trade(
    quote: &BookQuote,
    position: Decimal,
    next_side: Side,
    size: Decimal,
    allow_short: bool,
    take_full_level: bool,
) -> Option<TradePlan> {
    let (side, price, level_volume, desired, reduce_only) = if position > Decimal::ZERO {
        (
            Side::Sell,
            quote.best_bid,
            quote.bid_volume,
            size.min(position),
            true,
        )
    } else if position < Decimal::ZERO {
        (
            Side::Buy,
            quote.best_ask,
            quote.ask_volume,
            size.min(-position),
            true,
        )
    } else {
        let side = if allow_short { next_side } else { Side::Buy };
        let (price, level_volume) = match side {
            Side::Buy => (quote.best_ask, quote.ask_volume),
            Side::Sell => (quote.best_bid, quote.bid_volume),
        };
        (side, price, level_volume, size, false)
    };
    if price <= Decimal::ZERO {
        return None;
    }
    let quantity = cap_quantity(
        desired,
        level_volume,
        quote.qty_step,
        take_full_level && !reduce_only,
    )?;
    Some(TradePlan {
        side,
        price,
        quantity,
        reduce_only,
    })
}

/// A flat options position may only be opened when a bid exists to exit it;
/// otherwise an IOC sell has no counterparty and the long accumulates.
fn option_open_has_exit_bid(position: Decimal, quote: &BookQuote) -> bool {
    position > Decimal::ZERO || quote.best_bid > Decimal::ZERO
}

fn fmt_decimal(value: Decimal) -> String {
    value.normalize().to_string()
}

fn normalized_state(value: &str) -> String {
    value
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .collect::<String>()
        .to_ascii_lowercase()
}

fn is_terminal_state(state: &str) -> bool {
    matches!(
        normalized_state(state).as_str(),
        "filled" | "cancelled" | "canceled" | "rejected" | "expired" | "unknown"
    )
}

fn is_filled_state(state: &str) -> bool {
    normalized_state(state).contains("filled")
}

fn is_pending_state(state: &str) -> bool {
    let normalized = normalized_state(state);
    normalized.starts_with("pending") || matches!(normalized.as_str(), "new" | "accepted" | "open")
}

fn is_mark_unhealthy_error(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    message.contains("mark is unhealthy")
        || message.contains("mark is older")
        || message.contains("mark is stale")
        || message.contains("mark is unavailable")
        || message.contains("mark unavailable")
        || message.contains("mark_unhealthy")
}

fn symbol_matches_underlying(symbol: &str, symbol_underlying: &str, underlying: &str) -> bool {
    let prefix = format!("{underlying}-");
    symbol.starts_with(&prefix)
        || symbol_underlying.eq_ignore_ascii_case(underlying)
        || symbol_underlying.eq_ignore_ascii_case(&format!("{underlying}USD"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SimOptionContract {
    symbol: String,
    /// Options-ledger contract id (exchangeInfo `contractId`), required to
    /// match `/options/v1/positions` rows to the contract symbol.
    contract_id: u64,
}

/// Discover the simulator's tradable option contracts. Near-expiry,
/// non-trading and unidentifiable contracts are dropped before they can
/// stall the bot; a pinned allowlist is honored while any pinned contract is
/// tradable, then the simulator rolls to the active trading set instead of
/// going idle.
fn select_option_contracts(
    symbols: Vec<OptionSymbol>,
    underlying: &str,
    pinned: &[String],
    now_ms: u64,
    cutoff_ms: u64,
) -> Vec<SimOptionContract> {
    let earliest = now_ms.saturating_add(cutoff_ms);
    let mut active: Vec<SimOptionContract> = symbols
        .into_iter()
        .filter(|symbol| symbol_matches_underlying(&symbol.symbol, &symbol.underlying, underlying))
        .filter(|symbol| symbol.status.eq_ignore_ascii_case("trading"))
        .filter(|symbol| symbol.expiry_date > earliest)
        .filter(|symbol| symbol.contract_id > 0)
        .map(|symbol| SimOptionContract {
            symbol: symbol.symbol,
            contract_id: symbol.contract_id,
        })
        .collect();
    active.sort_by(|left, right| left.symbol.cmp(&right.symbol));
    active.dedup_by(|left, right| left.symbol == right.symbol);
    if pinned.is_empty() {
        return active;
    }
    let allowed: HashSet<&str> = pinned.iter().map(String::as_str).collect();
    let matched: Vec<SimOptionContract> = active
        .iter()
        .filter(|contract| allowed.contains(contract.symbol.as_str()))
        .cloned()
        .collect();
    if matched.is_empty() { active } else { matched }
}

fn json_decimal(value: &Value) -> Decimal {
    if let Some(text) = value.as_str() {
        return text.parse().unwrap_or(Decimal::ZERO);
    }
    value
        .to_string()
        .parse::<Decimal>()
        .unwrap_or(Decimal::ZERO)
}

fn json_field_decimal(object: &Value, key: &str) -> Decimal {
    object.get(key).map(json_decimal).unwrap_or(Decimal::ZERO)
}

fn json_path_decimal(value: &Value, pointer: &str) -> Decimal {
    value
        .pointer(pointer)
        .map(json_decimal)
        .unwrap_or(Decimal::ZERO)
}

fn json_id(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(ToOwned::to_owned)
        .or_else(|| value.as_u64().map(|id| id.to_string()))
}

fn target_row(backends: &Value, target: &str, symbol_hint: Option<&str>) -> Result<Value> {
    backends
        .get("targets")
        .and_then(Value::as_array)
        .and_then(|rows| {
            rows.iter().find(|row| {
                ["id", "targetId", "symbol"].iter().any(|key| {
                    row.get(*key)
                        .and_then(Value::as_str)
                        .is_some_and(|value| value.eq_ignore_ascii_case(target))
                }) || symbol_hint.is_some_and(|symbol| {
                    row.get("symbol")
                        .and_then(Value::as_str)
                        .is_some_and(|value| value.eq_ignore_ascii_case(symbol))
                })
            })
        })
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("target {target} missing from /api/v1/backends"))
}

fn exchange_info_pair(value: &Value, symbol: &str, target: &str) -> Result<(String, String)> {
    let row = value
        .get("symbols")
        .and_then(Value::as_array)
        .and_then(|rows| {
            rows.iter().find(|row| {
                row.get("symbol")
                    .and_then(Value::as_str)
                    .is_some_and(|value| value.eq_ignore_ascii_case(symbol))
                    || row
                        .get("targetId")
                        .and_then(Value::as_str)
                        .is_some_and(|value| value.eq_ignore_ascii_case(target))
            })
        })
        .ok_or_else(|| anyhow::anyhow!("symbol {symbol} missing from exchangeInfo"))?;
    let base = row
        .get("baseAsset")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("baseAsset missing for {symbol}"))?;
    let quote = row
        .get("quoteAsset")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("quoteAsset missing for {symbol}"))?;
    Ok((base.to_string(), quote.to_string()))
}

fn delivery_contract_pair(value: &Value, target: &str, symbol: &str) -> Result<(String, String)> {
    let rows = value
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("delivery contracts response is not an array"))?;
    let row = rows
        .iter()
        .find(|row| {
            ["id", "targetId", "symbol"].iter().any(|key| {
                row.get(*key).and_then(Value::as_str).is_some_and(|value| {
                    value.eq_ignore_ascii_case(target) || value.eq_ignore_ascii_case(symbol)
                })
            })
        })
        .ok_or_else(|| anyhow::anyhow!("delivery contract {target} missing"))?;
    let base = row
        .get("baseAsset")
        .or_else(|| row.get("base"))
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("base asset missing for {target}"))?;
    let quote = row
        .get("quoteAsset")
        .or_else(|| row.get("quote"))
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("quote asset missing for {target}"))?;
    Ok((base.to_string(), quote.to_string()))
}

fn extract_option_state(value: &Value) -> Option<&str> {
    value
        .get("state")
        .and_then(Value::as_str)
        .or_else(|| value.pointer("/order/state").and_then(Value::as_str))
        .or_else(|| value.pointer("/order/order/state").and_then(Value::as_str))
}

#[derive(Clone)]
struct Bff {
    client: Client,
    base_url: String,
    backends_cache: Arc<Mutex<Option<(Instant, Value)>>>,
    asset_pairs: Arc<Mutex<HashMap<String, (String, String)>>>,
}

impl Bff {
    fn new(base_url: &str) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .user_agent(concat!(
                "liquidity-rs-trade-sim/",
                env!("CARGO_PKG_VERSION")
            ))
            .build()?;
        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            backends_cache: Arc::new(Mutex::new(None)),
            asset_pairs: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn url(&self, path: &str) -> String {
        if path.starts_with("http://") || path.starts_with("https://") {
            path.to_string()
        } else {
            format!("{}{}", self.base_url, path)
        }
    }

    async fn decode(response: reqwest::Response) -> Result<Value> {
        let status = response.status();
        let bytes = response.bytes().await?;
        if !status.is_success() {
            let message = serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|value| {
                    value
                        .pointer("/error/message")
                        .and_then(Value::as_str)
                        .or_else(|| value.get("message").and_then(Value::as_str))
                        .map(ToOwned::to_owned)
                })
                .unwrap_or_else(|| String::from_utf8_lossy(&bytes).into_owned());
            bail!("BFF error ({status}): {message}");
        }
        if bytes.is_empty() {
            return Ok(Value::Null);
        }
        Ok(serde_json::from_slice(&bytes)?)
    }

    async fn get_value(&self, path: &str, query: &[(&str, String)]) -> Result<Value> {
        let response = self.client.get(self.url(path)).query(query).send().await?;
        Self::decode(response).await
    }

    async fn get_typed<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T> {
        Ok(serde_json::from_value(self.get_value(path, query).await?)?)
    }

    async fn post_value<B: Serialize>(&self, path: &str, body: &B) -> Result<Value> {
        let response = self
            .client
            .post(self.url(path))
            .header("X-Demo-Action", "submit")
            .json(body)
            .send()
            .await?;
        Self::decode(response).await
    }

    /// Compose the legacy state view from the public scoped endpoints. The
    /// combined state endpoint is retired, so this reads the backends
    /// catalogue, the public depth snapshot, and (for perp/delivery) the
    /// owner-scoped perp account endpoint.
    async fn state(&self, target: &str, depth: u16, user_id: u64) -> Result<StateView> {
        let backends = self.backends().await?;
        let target_row = target_row(&backends, target, None)?;
        let backend: BackendSnap = serde_json::from_value(target_row.clone())?;
        let (base_asset, quote_asset) = self.asset_pair(target, &backend).await?;
        let product = backend.product.to_ascii_lowercase();
        let book_value = self
            .get_value(
                "/api/v1/book",
                &[
                    ("target", target.to_string()),
                    ("limit", depth.max(1).to_string()),
                ],
            )
            .await?;
        let book: BookSnap = serde_json::from_value(book_value)?;
        let perp = if product == "perpetual" || product == "delivery" {
            let value = self
                .get_value(
                    "/api/v1/perp/account",
                    &[
                        ("target", target.to_string()),
                        ("user_id", user_id.to_string()),
                    ],
                )
                .await?;
            Some(serde_json::from_value::<PerpStateSnap>(value)?)
        } else {
            None
        };
        Ok(StateView {
            symbol: Some(SymbolState {
                config: SymbolConfigState {
                    price_tick: backend.price_tick.clone(),
                    base_lot: backend.quantity_step.clone(),
                    quote_asset: Some(AssetCode { code: quote_asset }),
                    base_asset: Some(AssetCode { code: base_asset }),
                },
            }),
            book: Some(book),
            orders: None,
            backend: Some(backend),
            perp,
        })
    }

    async fn asset_pair(&self, target: &str, backend: &BackendSnap) -> Result<(String, String)> {
        let symbol = if backend.symbol.is_empty() {
            target.to_string()
        } else {
            backend.symbol.clone()
        };
        let key = format!("{}:{symbol}", backend.product.to_ascii_lowercase());
        if let Some(pair) = self
            .asset_pairs
            .lock()
            .expect("asset pair cache poisoned")
            .get(&key)
            .cloned()
        {
            return Ok(pair);
        }
        let product = backend.product.to_ascii_lowercase();
        let pair = match product.as_str() {
            "spot" => {
                let value = self
                    .get_value("/api/v3/exchangeInfo", &[("symbol", symbol.clone())])
                    .await?;
                exchange_info_pair(&value, &symbol, target)?
            }
            "perpetual" => {
                let value = self
                    .get_value("/fapi/v1/exchangeInfo", &[("symbol", symbol.clone())])
                    .await?;
                exchange_info_pair(&value, &symbol, target)?
            }
            "delivery" => {
                let value = self.get_value("/delivery/v1/contracts", &[]).await?;
                delivery_contract_pair(&value, target, &symbol)?
            }
            "options" => {
                let value = self
                    .get_value("/options/v1/contract", &[("symbol", symbol.clone())])
                    .await?;
                let quote = value
                    .get("quoteAsset")
                    .and_then(Value::as_str)
                    .unwrap_or("USD")
                    .to_string();
                ("OPTION".to_string(), quote)
            }
            other => bail!("unsupported product {other} for {target}"),
        };
        self.asset_pairs
            .lock()
            .expect("asset pair cache poisoned")
            .insert(key, pair.clone());
        Ok(pair)
    }

    async fn open_orders(&self, target: &str, user_id: u64) -> Result<OrdersSnap> {
        let backends = self.backends().await?;
        let target_row = target_row(&backends, target, None)?;
        let backend: BackendSnap = serde_json::from_value(target_row.clone())?;
        let product = backend.product.to_ascii_lowercase();
        let path = match product.as_str() {
            "spot" => "/api/v3/openOrders",
            "perpetual" | "delivery" => "/fapi/v1/openOrders",
            _ => return Ok(OrdersSnap::default()),
        };
        let symbol = if backend.symbol.is_empty() {
            target.to_string()
        } else {
            backend.symbol.clone()
        };
        let value = self
            .get_value(path, &[("symbol", symbol), ("userId", user_id.to_string())])
            .await?;
        let rows: Vec<OpenOrderRow> = serde_json::from_value(value)?;
        let items = rows
            .into_iter()
            .filter_map(|row| {
                if row.is_pending_cancel() {
                    return None;
                }
                let client_order_id = row.client_order_id.clone();
                let desk = row.into_desk_order(user_id)?;
                Some(OrderItemSnap {
                    order: OpenOrderSnap {
                        side: desk.order.side,
                        price: desk.order.price,
                        sequence: desk.order.sequence,
                        owner_id: desk.order.owner_id,
                        timestamp: desk.order.timestamp,
                        client_order_id,
                    },
                })
            })
            .collect();
        Ok(OrdersSnap { items })
    }

    async fn exchange_info(&self) -> Result<ExchangeInfo> {
        self.get_typed("/eapi/v1/exchangeInfo", &[]).await
    }

    async fn backends(&self) -> Result<Value> {
        if let Some((at, value)) = self
            .backends_cache
            .lock()
            .expect("backends cache poisoned")
            .as_ref()
            && at.elapsed() < Duration::from_millis(500)
        {
            return Ok(value.clone());
        }
        let value = self.get_value("/api/v1/backends", &[]).await?;
        *self.backends_cache.lock().expect("backends cache poisoned") =
            Some((Instant::now(), value.clone()));
        Ok(value)
    }

    async fn perp_position(&self, target: &str, user_id: u64) -> Result<Decimal> {
        let value = self
            .get_value(
                "/api/v1/perp/positions",
                &[
                    ("target", target.to_string()),
                    ("user_id", user_id.to_string()),
                ],
            )
            .await?;
        let rows = value
            .as_array()
            .cloned()
            .or_else(|| value.get("positions").and_then(Value::as_array).cloned())
            .unwrap_or_default();
        let mut total = Decimal::ZERO;
        for row in rows {
            if let Some(position) = row.get("position") {
                total += json_field_decimal(position, "size");
            }
        }
        Ok(total)
    }

    async fn options_position(
        &self,
        user_id: u64,
        symbol: &str,
        contract_id: u64,
    ) -> Result<Decimal> {
        let value = self
            .get_value(
                "/options/v1/positions",
                &[
                    ("user_id", user_id.to_string()),
                    ("symbol", symbol.to_string()),
                ],
            )
            .await?;
        let rows = value
            .as_array()
            .cloned()
            .or_else(|| value.get("positions").and_then(Value::as_array).cloned())
            .unwrap_or_default();
        let mut total = Decimal::ZERO;
        for row in rows {
            let Some(position) = row.get("position") else {
                continue;
            };
            let id = position
                .get("contract")
                .and_then(|value| {
                    value
                        .as_u64()
                        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
                })
                .unwrap_or(0);
            if id == contract_id {
                total += json_field_decimal(position, "size");
            }
        }
        Ok(total)
    }

    async fn options_available(&self, user_id: u64, symbol: &str) -> Result<Decimal> {
        let value = self
            .get_value(
                "/options/v1/account",
                &[
                    ("user_id", user_id.to_string()),
                    ("symbol", symbol.to_string()),
                ],
            )
            .await?;
        Ok(json_path_decimal(&value, "/account/available"))
    }

    async fn asset_free(&self, target: &str, user_id: u64, asset: &str) -> Result<Decimal> {
        let value = self
            .get_value(
                "/api/v1/assets",
                &[
                    ("target", target.to_string()),
                    ("user_id", user_id.to_string()),
                ],
            )
            .await?;
        let rows = value
            .get("balances")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for row in rows {
            if row.get("asset").and_then(Value::as_str) == Some(asset) {
                return Ok(json_field_decimal(&row, "free"));
            }
        }
        Ok(Decimal::ZERO)
    }

    async fn transfer_spot_to_options(
        &self,
        user_id: u64,
        target: &str,
        amount: Decimal,
        client_transfer_id: &str,
    ) -> Result<()> {
        let body = json!({
            "user_id": user_id,
            "target": target,
            "from": "spot",
            "to": "options",
            "amount": fmt_decimal(amount),
            "client_transfer_id": client_transfer_id,
        });
        self.post_value("/api/v1/wallet/transfer", &body).await?;
        Ok(())
    }

    async fn transfer_spot_to_delivery(
        &self,
        user_id: u64,
        target: &str,
        amount: Decimal,
        client_transfer_id: &str,
    ) -> Result<()> {
        let body = json!({
            "user_id": user_id,
            "target": target,
            "from": "spot",
            "to": "delivery",
            "amount": fmt_decimal(amount),
            "client_transfer_id": client_transfer_id,
        });
        self.post_value("/api/v1/wallet/transfer", &body).await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn place_spot_perp(
        &self,
        config: &SimConfig,
        user_id: u64,
        target: &str,
        side: Side,
        price: Decimal,
        quantity: Decimal,
        leverage: Option<u32>,
        reduce_only: bool,
        client_order_id: String,
    ) -> Result<String> {
        let mut body = json!({
            "side": side.as_str(),
            "user_id": user_id,
            "target": target,
            "type": "Limit",
            "tif": "IOC",
            "price": fmt_decimal(price),
            "volume": fmt_decimal(quantity),
            "volume_unit": "base",
            "post_only": false,
            "maker_fee_rate": "0",
            "taker_fee_rate": "0",
            "client_order_id": client_order_id,
        });
        if let Some(leverage) = leverage {
            body["leverage"] = json!(leverage);
            body["reduce_only"] = json!(reduce_only);
        }
        let response = self.post_value("/api/v1/orders", &body).await?;
        if let Some(error) = response.get("error").and_then(Value::as_str) {
            bail!("order rejected: {error}");
        }
        if let Some(state) = response.get("state").and_then(Value::as_str)
            && is_terminal_state(state)
        {
            return Ok(state.to_string());
        }
        let status_path = if let Some(url) = response
            .get("status_url")
            .and_then(Value::as_str)
            .filter(|url| !url.is_empty())
        {
            url.to_string()
        } else if let Some(intent_id) = response
            .get("intent_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        {
            format!("/api/v1/orders/{intent_id}?target={target}")
        } else if response.get("sequence").is_some() {
            let filled = response
                .get("events")
                .and_then(Value::as_array)
                .is_some_and(|events| !events.is_empty());
            return Ok(if filled {
                "filled".to_string()
            } else {
                response
                    .get("state")
                    .and_then(Value::as_str)
                    .unwrap_or("accepted")
                    .to_string()
            });
        } else {
            return Ok(response
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("accepted")
                .to_string());
        };
        let deadline = Instant::now() + Duration::from_millis(config.order_wait_ms);
        let mut last = response
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("pending_submit")
            .to_string();
        loop {
            match self.get_value(&status_path, &[]).await {
                Ok(status) => {
                    if let Some(state) = status.get("state").and_then(Value::as_str) {
                        last = state.to_string();
                    }
                    if is_terminal_state(&last) {
                        return Ok(last);
                    }
                }
                Err(error) => debug!("order status poll {status_path}: {error}"),
            }
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            tokio::time::sleep(
                Duration::from_millis(50).min(deadline.saturating_duration_since(now)),
            )
            .await;
        }
        Ok(last)
    }

    async fn place_spot_maker(
        &self,
        config: &SimConfig,
        target: &str,
        side: Side,
        price: Decimal,
        quantity: Decimal,
        client_order_id: String,
    ) -> Result<SpotMakerPlacement> {
        let body = json!({
            "side": side.as_str(),
            "user_id": config.spot_user_id,
            "target": target,
            "type": "Limit",
            "tif": "GTC",
            "price": fmt_decimal(price),
            "volume": fmt_decimal(quantity),
            "volume_unit": "base",
            "post_only": true,
            "maker_fee_rate": "0",
            "taker_fee_rate": "0",
            "client_order_id": client_order_id,
        });
        let response = self.post_value("/api/v1/orders", &body).await?;
        if let Some(error) = response.get("error").and_then(Value::as_str) {
            bail!("maker order rejected: {error}");
        }
        let status_path = response
            .get("status_url")
            .and_then(Value::as_str)
            .filter(|url| !url.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| {
                response
                    .get("intent_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .map(|intent_id| format!("/api/v1/orders/{intent_id}?target={target}"))
            });
        let mut state = response
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("pending_submit")
            .to_string();
        let mut sequence = response
            .get("engine_sequence")
            .and_then(Value::as_u64)
            .or_else(|| response.get("sequence").and_then(Value::as_u64));
        let Some(status_path) = status_path else {
            return Ok(SpotMakerPlacement {
                state,
                sequence,
                status_path: None,
            });
        };
        let deadline = Instant::now() + Duration::from_millis(config.order_wait_ms);
        while Instant::now() < deadline {
            if state.eq_ignore_ascii_case("open") && sequence.is_some() {
                return Ok(SpotMakerPlacement {
                    state,
                    sequence,
                    status_path: Some(status_path),
                });
            }
            if is_terminal_state(&state) {
                return Ok(SpotMakerPlacement {
                    state,
                    sequence,
                    status_path: Some(status_path),
                });
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            match self.get_value(&status_path, &[]).await {
                Ok(status) => {
                    if let Some(value) = status.get("state").and_then(Value::as_str) {
                        state = value.to_string();
                    }
                    if let Some(value) = status.get("engine_sequence").and_then(Value::as_u64) {
                        sequence = Some(value);
                    }
                }
                Err(error) => debug!("maker status poll {status_path}: {error}"),
            }
        }
        Ok(SpotMakerPlacement {
            state,
            sequence,
            status_path: Some(status_path),
        })
    }

    async fn cancel_order(
        &self,
        user_id: u64,
        target: &str,
        side: &str,
        price: &str,
        sequence: u64,
    ) -> Result<()> {
        let body = json!({
            "user_id": user_id,
            "target": target,
            "side": side,
            "price": price,
            "sequence": sequence,
            "client_request_id": format!("trade-sim-cancel-{}-{sequence}", now_ms()),
        });
        self.post_value("/api/v1/orders/cancel", &body).await?;
        Ok(())
    }

    async fn place_delivery(
        &self,
        config: &SimConfig,
        target: &str,
        plan: &TradePlan,
        client_order_id: String,
    ) -> Result<String> {
        let body = json!({
            "side": plan.side.as_str(),
            "user_id": config.delivery_user_id,
            "target": target,
            "type": "Limit",
            "tif": "IOC",
            "price": fmt_decimal(plan.price),
            "volume": fmt_decimal(plan.quantity),
            "volume_unit": "base",
            "post_only": false,
            "reduce_only": plan.reduce_only,
            "leverage": config.delivery_leverage,
            "maker_fee_rate": "0",
            "taker_fee_rate": "0",
            "client_order_id": client_order_id,
            "wait_ms": config.order_wait_ms.min(2_000),
        });
        let response = self.post_value("/api/v1/orders", &body).await?;
        if let Some(error) = response.get("error").and_then(Value::as_str) {
            bail!("delivery order rejected: {error}");
        }
        let initial_state = response
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if is_terminal_state(&initial_state) {
            return Ok(initial_state);
        }
        let Some(intent_id) = response.get("intent_id").and_then(json_id) else {
            let filled = response
                .get("events")
                .and_then(Value::as_array)
                .is_some_and(|events| !events.is_empty());
            if filled {
                return Ok("filled".to_string());
            }
            return Ok(if initial_state.is_empty() {
                "accepted".to_string()
            } else {
                initial_state
            });
        };
        let status_path = format!("/api/v1/orders/{intent_id}?target={target}");
        let deadline = Instant::now() + Duration::from_millis(config.order_wait_ms);
        let mut last = if initial_state.is_empty() {
            "pending_submit".to_string()
        } else {
            initial_state
        };
        loop {
            match self.get_value(&status_path, &[]).await {
                Ok(status) => {
                    if let Some(state) = status
                        .get("state")
                        .and_then(Value::as_str)
                        .filter(|state| !state.is_empty())
                    {
                        last = state.to_string();
                    }
                    if is_terminal_state(&last) {
                        return Ok(last);
                    }
                }
                Err(error) => debug!("delivery order status poll {status_path}: {error}"),
            }
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            tokio::time::sleep(
                Duration::from_millis(50).min(deadline.saturating_duration_since(now)),
            )
            .await;
        }
        Ok(last)
    }

    async fn place_option(
        &self,
        config: &SimConfig,
        symbol: &str,
        plan: &TradePlan,
        client_order_id: String,
    ) -> Result<String> {
        let body = json!({
            "user_id": config.options_user_id,
            "target": symbol,
            "side": plan.side.as_str(),
            "price": fmt_decimal(plan.price),
            "volume": fmt_decimal(plan.quantity),
            "margin_mode": "standard",
            "leverage": config.options_leverage,
            "tif": "IOC",
            "post_only": false,
            "reduce_only": plan.reduce_only,
            "client_order_id": client_order_id,
            "wait_ms": 0,
        });
        let response = self.post_value("/options/v1/orders", &body).await?;
        if let Some(error) = response.get("error").and_then(Value::as_str) {
            bail!("options order rejected: {error}");
        }
        if let Some(state) = extract_option_state(&response)
            && is_terminal_state(state)
        {
            return Ok(state.to_string());
        }
        let order_id = response
            .get("order_id")
            .or_else(|| response.get("intent_id"))
            .or_else(|| response.get("id"))
            .and_then(json_id);
        let Some(order_id) = order_id else {
            let state = extract_option_state(&response)
                .unwrap_or("accepted")
                .to_string();
            return Ok(state);
        };
        let status_path = format!("/options/v1/orders/{order_id}?target={symbol}");
        let deadline = Instant::now() + Duration::from_millis(config.order_wait_ms);
        let mut last = extract_option_state(&response)
            .unwrap_or("pending")
            .to_string();
        while Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
            match self.get_value(&status_path, &[]).await {
                Ok(status) => {
                    if let Some(state) = extract_option_state(&status) {
                        last = state.to_string();
                    }
                    if is_terminal_state(&last) {
                        return Ok(last);
                    }
                }
                Err(error) => debug!("options order status poll {status_path}: {error}"),
            }
        }
        Ok(last)
    }
}

#[derive(Default)]
struct Stats {
    placed: u64,
    filled: u64,
    skipped: u64,
    errors: u64,
}

struct SpotMakerPlacement {
    state: String,
    sequence: Option<u64>,
    status_path: Option<String>,
}

#[derive(Clone, Debug)]
struct PendingSpotMaker {
    status_path: String,
    side: Side,
    price: Decimal,
    started_at: Instant,
}

struct Simulator {
    config: SimConfig,
    bff: Bff,
    seq: u64,
    spot_next: Side,
    pending_spot_maker: Option<PendingSpotMaker>,
    perp_next: Side,
    options_contracts: Vec<SimOptionContract>,
    options_cursor: usize,
    options_quote_asset: String,
    last_fund_check: Instant,
    recovery: HashMap<Asset, RecoveryBackoff>,
    last_order_sweep: Instant,
    spot_write_lock: Option<PathBuf>,
    perp_write_lock: Option<PathBuf>,
    option_cooldowns: HashMap<String, Instant>,
    delivery_targets: Vec<String>,
    delivery_cursor: usize,
    delivery_next: HashMap<String, Side>,
    delivery_cooldowns: HashMap<String, Instant>,
    delivery_write_locks: HashMap<String, PathBuf>,
    last_delivery_refresh: Instant,
    last_delivery_fund_check: Instant,
    stats: Stats,
    last_summary_at: Option<Instant>,
    cycle: u64,
}

impl Simulator {
    fn new(config: SimConfig, bff: Bff) -> Self {
        let initial = Duration::from_millis(config.recovery_initial_ms);
        let max = Duration::from_millis(config.recovery_max_ms);
        let recovery = [Asset::Spot, Asset::Perp, Asset::Options, Asset::Delivery]
            .into_iter()
            .map(|asset| (asset, RecoveryBackoff::new(initial, max)))
            .collect();
        let spot_write_lock = config
            .has(Asset::Spot)
            .then(|| default_venue_lock_path(&config.spot_target));
        let perp_write_lock = config
            .has(Asset::Perp)
            .then(|| default_venue_lock_path(&config.perp_target));
        Self {
            config,
            bff,
            seq: 0,
            spot_next: Side::Buy,
            pending_spot_maker: None,
            perp_next: Side::Buy,
            options_contracts: Vec::new(),
            options_cursor: 0,
            options_quote_asset: "USD".to_string(),
            last_fund_check: Instant::now(),
            recovery,
            last_order_sweep: Instant::now(),
            spot_write_lock,
            perp_write_lock,
            option_cooldowns: HashMap::new(),
            delivery_targets: Vec::new(),
            delivery_cursor: 0,
            delivery_next: HashMap::new(),
            delivery_cooldowns: HashMap::new(),
            delivery_write_locks: HashMap::new(),
            last_delivery_refresh: Instant::now() - Duration::from_secs(3600),
            last_delivery_fund_check: Instant::now(),
            stats: Stats::default(),
            last_summary_at: None,
            cycle: 0,
        }
    }

    fn asset_ready(&mut self, asset: Asset) -> bool {
        let gate = self
            .recovery
            .get_mut(&asset)
            .expect("asset recovery state missing")
            .poll(Instant::now());
        match gate {
            RecoveryGate::Ready { retried } => {
                if retried {
                    info!(
                        "trade sim {} recovery retry (attempt {})",
                        asset.as_str(),
                        self.recovery
                            .get(&asset)
                            .map_or(1, RecoveryBackoff::attempts)
                    );
                }
                true
            }
            RecoveryGate::Wait { .. } => false,
        }
    }

    fn asset_success(&mut self, asset: Asset) {
        let attempts = self
            .recovery
            .get(&asset)
            .map_or(0, RecoveryBackoff::attempts);
        if let Some(backoff) = self.recovery.get_mut(&asset) {
            backoff.record_success();
        }
        if attempts > 0 {
            info!(
                "trade sim {} recovered after {attempts} failed attempt(s)",
                asset.as_str()
            );
        }
    }

    fn asset_failure(&mut self, asset: Asset) {
        let Some(backoff) = self.recovery.get_mut(&asset) else {
            return;
        };
        let (delay, fresh) = backoff.record_failure(Instant::now());
        if fresh {
            debug!(
                "trade sim {} backing off for {}ms before retrying",
                asset.as_str(),
                delay.as_millis()
            );
        }
    }

    /// Cancel resting orders left behind by a previous simulator process or
    /// an interrupted spot self-trade cycle. Runs at startup and periodically
    /// between cycles so the simulator never stacks stale quotes on itself.
    async fn recover_stale_orders(&mut self) {
        let config = self.config.clone();
        let mut targets: Vec<(String, u64)> = Vec::new();
        if config.has(Asset::Spot) {
            targets.push((config.spot_target.clone(), config.spot_user_id));
        }
        if config.has(Asset::Perp)
            && !targets
                .iter()
                .any(|(target, _)| target == &config.perp_target)
        {
            targets.push((config.perp_target.clone(), config.perp_user_id));
        }
        if config.has(Asset::Delivery) {
            for target in &self.delivery_targets {
                if !targets.iter().any(|(known, _)| known == target) {
                    targets.push((target.clone(), config.delivery_user_id));
                }
            }
        }
        for (target, user_id) in targets {
            let orders = match self.bff.open_orders(&target, user_id).await {
                Ok(orders) => orders,
                Err(error) => {
                    debug!("trade sim stale order scan {target} failed: {error}");
                    continue;
                }
            };
            let state = StateView {
                symbol: None,
                book: None,
                orders: Some(orders),
                backend: None,
                perp: None,
            };
            let stale = owned_open_orders(&state, user_id);
            if stale.is_empty() {
                continue;
            }
            info!(
                "trade sim recovering {} stale {} order(s) for user {}",
                stale.len(),
                target,
                user_id
            );
            for order in stale {
                match self
                    .bff
                    .cancel_order(user_id, &target, &order.side, &order.price, order.sequence)
                    .await
                {
                    Ok(_) => info!(
                        "trade sim cancelled stale {} order seq={} {} @ {}",
                        target, order.sequence, order.side, order.price
                    ),
                    Err(error) if is_order_terminal_error(&error) => debug!(
                        "trade sim stale {} order seq={} already terminal: {error}",
                        target, order.sequence
                    ),
                    Err(error) => warn!(
                        "trade sim stale {} order seq={} cleanup failed: {error}",
                        target, order.sequence
                    ),
                }
            }
        }
    }

    async fn startup(&mut self) -> Result<()> {
        info!(
            "trade simulator: pid={} url={} users=spot:{} perp:{} delivery:{} options:{} assets={:?} interval_ms={} trading_enabled={}",
            std::process::id(),
            self.config.rest_url,
            self.config.spot_user_id,
            self.config.perp_user_id,
            self.config.delivery_user_id,
            self.config.options_user_id,
            self.config
                .assets
                .iter()
                .map(|asset| asset.as_str())
                .collect::<Vec<_>>(),
            self.config.interval_ms,
            self.config.trading_enabled
        );
        if self.config.has(Asset::Options) {
            self.refresh_options_contracts().await;
            if self.config.trading_enabled
                && let Err(error) = self.ensure_options_collateral().await
            {
                warn!("options collateral check failed: {error:#}");
            }
            info!(
                "trade simulator options: {} trading contracts (first={:?})",
                self.options_contracts.len(),
                self.options_contracts.first().map(|c| &c.symbol)
            );
        }
        if self.config.has(Asset::Delivery) {
            self.refresh_delivery_targets().await;
            if self.config.trading_enabled
                && let Err(error) = self.ensure_delivery_collateral().await
            {
                warn!("delivery collateral check failed: {error:#}");
            }
            info!(
                "trade simulator delivery: {} target(s) (first={:?})",
                self.delivery_targets.len(),
                self.delivery_targets.first()
            );
        }
        self.recover_stale_orders().await;
        self.last_order_sweep = Instant::now();
        Ok(())
    }

    async fn refresh_delivery_targets(&mut self) {
        self.last_delivery_refresh = Instant::now();
        let value = match self.bff.backends().await {
            Ok(value) => value,
            Err(error) => {
                debug!("unable to read delivery backends: {error}");
                if self.delivery_targets.is_empty() && !self.config.delivery_targets.is_empty() {
                    self.delivery_targets = self.config.delivery_targets.clone();
                }
                return;
            }
        };
        let targets = select_delivery_targets(&value, &self.config.delivery_targets);
        if targets != self.delivery_targets {
            info!(
                "trade simulator delivery targets: active={} targets={:?}",
                targets.len(),
                targets
            );
            self.delivery_targets = targets;
            let active: HashSet<&str> = self.delivery_targets.iter().map(String::as_str).collect();
            self.delivery_next
                .retain(|target, _| active.contains(target.as_str()));
            self.delivery_cooldowns
                .retain(|target, _| active.contains(target.as_str()));
            self.delivery_write_locks
                .retain(|target, _| active.contains(target.as_str()));
            if self.delivery_targets.is_empty() {
                self.delivery_cursor = 0;
            } else {
                self.delivery_cursor %= self.delivery_targets.len();
            }
        }
    }

    async fn ensure_delivery_collateral(&mut self) -> Result<()> {
        self.last_delivery_fund_check = Instant::now();
        let config = self.config.clone();
        let user_id = config.delivery_user_id;
        let mut checked_bases = HashSet::new();
        for target in self.delivery_targets.clone() {
            let state = match self.bff.state(&target, 1, user_id).await {
                Ok(state) => state,
                Err(error) => {
                    debug!("delivery collateral state {target} failed: {error}");
                    continue;
                }
            };
            let base = delivery_base_asset(&state);
            if base.is_empty() || !checked_bases.insert(base.clone()) {
                continue;
            }
            let available = delivery_available(&state);
            if available >= config.delivery_min_collateral {
                continue;
            }
            let spot_free = match self
                .bff
                .asset_free(&config.spot_target, user_id, &base)
                .await
            {
                Ok(value) => value,
                Err(error) => {
                    warn!("delivery collateral spot {base} check failed: {error}");
                    continue;
                }
            };
            let reserve = Decimal::new(1, 3);
            let amount = config
                .delivery_fund_amount
                .min((spot_free - reserve).max(Decimal::ZERO));
            if amount <= Decimal::ZERO {
                warn!(
                    "delivery collateral {base} available={available} below {} and spot free is {spot_free}",
                    config.delivery_min_collateral
                );
                continue;
            }
            info!(
                "funding delivery user {} {} with {amount} {base} from spot {} (available={available})",
                user_id, target, config.spot_target
            );
            let transfer_id = format!("trade-sim-delivery-fund-{base}-{}", now_ms());
            if let Err(error) = self
                .bff
                .transfer_spot_to_delivery(user_id, &target, amount, &transfer_id)
                .await
            {
                warn!("spot->delivery funding transfer for {target} failed: {error:#}");
                continue;
            }
            let expected = available + amount;
            let deadline = Instant::now() + Duration::from_millis(config.funding_wait_ms);
            let mut settled = false;
            while Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(250)).await;
                if let Ok(state) = self.bff.state(&target, 1, user_id).await {
                    let now = delivery_available(&state);
                    if now >= expected || now >= config.delivery_min_collateral {
                        info!("delivery collateral {base} now available={now}");
                        settled = true;
                        break;
                    }
                }
            }
            if !settled {
                warn!(
                    "delivery funding for {base} did not settle within {}ms",
                    config.funding_wait_ms
                );
            }
        }
        Ok(())
    }

    async fn refresh_options_contracts(&mut self) {
        let info = match self.bff.exchange_info().await {
            Ok(info) => info,
            Err(error) => {
                debug!("unable to read options exchange info: {error}");
                return;
            }
        };
        let symbols = select_option_contracts(
            info.option_symbols,
            &self.config.options_underlying,
            &self.config.options_contracts,
            now_ms(),
            self.config.options_expiry_cutoff_ms,
        );
        if symbols != self.options_contracts {
            let previous: HashSet<&str> = self
                .options_contracts
                .iter()
                .map(|contract| contract.symbol.as_str())
                .collect();
            let next: HashSet<&str> = symbols
                .iter()
                .map(|contract| contract.symbol.as_str())
                .collect();
            let added = next.difference(&previous).count();
            let dropped = previous.difference(&next).count();
            if !self.config.options_contracts.is_empty()
                && symbols
                    .iter()
                    .any(|contract| !self.config.options_contracts.contains(&contract.symbol))
            {
                info!(
                    "trade simulator options pinned contracts unavailable; rotating to {} active trading contracts",
                    symbols.len()
                );
            }
            info!(
                "trade simulator options contracts: active={} added={added} dropped={dropped}",
                symbols.len()
            );
            self.options_contracts = symbols;
            let active: HashSet<&str> = self
                .options_contracts
                .iter()
                .map(|contract| contract.symbol.as_str())
                .collect();
            self.option_cooldowns
                .retain(|symbol, _| active.contains(symbol.as_str()));
            if self.options_contracts.is_empty() {
                self.options_cursor = 0;
            } else {
                self.options_cursor %= self.options_contracts.len();
            }
        }
    }

    async fn ensure_options_collateral(&mut self) -> Result<()> {
        let Some(first) = self.options_contracts.first().cloned() else {
            return Ok(());
        };
        let symbol = first.symbol;
        let config = self.config.clone();
        let user_id = config.options_user_id;
        let available = self.bff.options_available(user_id, &symbol).await?;
        if available >= config.options_min_collateral {
            return Ok(());
        }
        if config.options_fund_usd <= Decimal::ZERO {
            warn!(
                "options collateral {available} below {} and funding is disabled",
                config.options_min_collateral
            );
            return Ok(());
        }
        let state = self.bff.state(&symbol, 1, user_id).await?;
        let quote_asset = parse_state_quote(&state)
            .map(|quote| quote.quote_asset)
            .unwrap_or_else(|| self.options_quote_asset.clone());
        let spot_free = self
            .bff
            .asset_free(&config.spot_target, user_id, &quote_asset)
            .await?;
        let amount = transferable_spot_funds(
            spot_free,
            config.options_spot_reserve,
            config.options_fund_usd,
        );
        if amount <= Decimal::ZERO {
            warn!(
                "options collateral {available} below {} but spot {} free {quote_asset} is {spot_free}",
                config.options_min_collateral, config.spot_target
            );
            return Ok(());
        }
        info!(
            "funding options user {} with {amount} {quote_asset} from spot {} (available={available})",
            user_id, config.spot_target
        );
        let transfer_id = format!("trade-sim-fund-{}", now_ms());
        self.bff
            .transfer_spot_to_options(user_id, &symbol, amount, &transfer_id)
            .await
            .with_context(|| "spot->options funding transfer")?;
        let target = available + amount - Decimal::new(1, 2);
        let deadline = Instant::now() + Duration::from_millis(config.funding_wait_ms);
        while Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(250)).await;
            match self.bff.options_available(user_id, &symbol).await {
                Ok(now) if now >= target || now >= config.options_min_collateral => {
                    info!("options collateral now available={now}");
                    return Ok(());
                }
                Ok(_) | Err(_) => {}
            }
        }
        warn!(
            "options funding did not settle within {}ms",
            config.funding_wait_ms
        );
        Ok(())
    }

    async fn step(&mut self) {
        if self.last_order_sweep.elapsed() >= Duration::from_millis(self.config.order_sweep_ms) {
            self.recover_stale_orders().await;
            self.last_order_sweep = Instant::now();
        }
        if self.config.has(Asset::Spot) {
            self.trade_spot().await;
        }
        if self.config.has(Asset::Perp) {
            self.trade_perp().await;
        }
        if self.config.has(Asset::Options) {
            self.trade_options().await;
        }
        if self.config.has(Asset::Delivery) {
            if self.last_delivery_refresh.elapsed() >= Duration::from_secs(30) {
                self.refresh_delivery_targets().await;
            }
            if self.config.trading_enabled
                && self.last_delivery_fund_check.elapsed() >= Duration::from_secs(30)
                && let Err(error) = self.ensure_delivery_collateral().await
            {
                warn!("delivery collateral check failed: {error:#}");
            }
            self.trade_delivery().await;
        }
        if self
            .last_summary_at
            .is_none_or(|at| at.elapsed() >= SUMMARY_INTERVAL)
        {
            self.last_summary_at = Some(Instant::now());
            info!(
                "trade sim summary: placed={} filled={} skipped={} errors={} options_contracts={} delivery_targets={}",
                self.stats.placed,
                self.stats.filled,
                self.stats.skipped,
                self.stats.errors,
                self.options_contracts.len(),
                self.delivery_targets.len()
            );
        }
        self.cycle += 1;
    }

    async fn poll_pending_spot_maker(&mut self) -> bool {
        let Some(pending) = self.pending_spot_maker.clone() else {
            return false;
        };
        let config = self.config.clone();
        match self.bff.get_value(&pending.status_path, &[]).await {
            Ok(status) => {
                let state = status
                    .get("state")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let normalized = normalized_state(&state);
                let sequence = status.get("engine_sequence").and_then(Value::as_u64);
                if is_terminal_state(&state) {
                    debug!(
                        "trade sim spot maker {} @ {} settled: {state}",
                        pending.side.as_str(),
                        fmt_decimal(pending.price),
                    );
                    self.pending_spot_maker = None;
                    self.stats.skipped += 1;
                    return true;
                }
                if normalized == "open" {
                    if let Some(sequence) = sequence {
                        match self
                            .bff
                            .cancel_order(
                                config.spot_user_id,
                                &config.spot_target,
                                pending.side.as_str(),
                                &fmt_decimal(pending.price),
                                sequence,
                            )
                            .await
                        {
                            Ok(()) => debug!(
                                "trade sim spot pending maker {} @ {} opened; cancelled seq={sequence}",
                                pending.side.as_str(),
                                fmt_decimal(pending.price),
                            ),
                            Err(error) => debug!(
                                "trade sim spot pending maker {} @ {} cleanup failed: {error}",
                                pending.side.as_str(),
                                fmt_decimal(pending.price),
                            ),
                        }
                        self.pending_spot_maker = None;
                    } else if pending.started_at.elapsed() >= SPOT_MAKER_PENDING_TIMEOUT {
                        debug!(
                            "trade sim spot pending maker {} @ {} stayed open without a sequence for {}s; dropping tracking",
                            pending.side.as_str(),
                            fmt_decimal(pending.price),
                            SPOT_MAKER_PENDING_TIMEOUT.as_secs(),
                        );
                        self.pending_spot_maker = None;
                    } else {
                        debug!(
                            "trade sim spot pending maker {} @ {} reports open without a sequence; polling again",
                            pending.side.as_str(),
                            fmt_decimal(pending.price),
                        );
                    }
                    self.stats.skipped += 1;
                    return true;
                }
                if pending.started_at.elapsed() >= SPOT_MAKER_PENDING_TIMEOUT {
                    debug!(
                        "trade sim spot pending maker {} @ {} still {state} after {}s; dropping tracking",
                        pending.side.as_str(),
                        fmt_decimal(pending.price),
                        SPOT_MAKER_PENDING_TIMEOUT.as_secs(),
                    );
                    self.pending_spot_maker = None;
                    self.stats.skipped += 1;
                    return true;
                }
                debug!(
                    "trade sim spot pending maker {} @ {} still {state}; polling again next cycle",
                    pending.side.as_str(),
                    fmt_decimal(pending.price),
                );
                self.stats.skipped += 1;
                true
            }
            Err(error) => {
                if pending.started_at.elapsed() >= SPOT_MAKER_PENDING_TIMEOUT {
                    debug!(
                        "trade sim spot pending maker {} @ {} status poll timed out: {error}",
                        pending.side.as_str(),
                        fmt_decimal(pending.price),
                    );
                    self.pending_spot_maker = None;
                } else {
                    debug!(
                        "trade sim spot pending maker {} @ {} status poll failed: {error}",
                        pending.side.as_str(),
                        fmt_decimal(pending.price),
                    );
                }
                self.stats.skipped += 1;
                true
            }
        }
    }

    async fn trade_spot(&mut self) {
        if self.poll_pending_spot_maker().await {
            return;
        }
        if !self.asset_ready(Asset::Spot) {
            return;
        }
        let config = self.config.clone();
        let state = match self
            .bff
            .state(&config.spot_target, config.book_depth, config.spot_user_id)
            .await
        {
            Ok(state) => state,
            Err(error) => {
                debug!("spot state failed: {error}");
                self.asset_failure(Asset::Spot);
                self.stats.errors += 1;
                return;
            }
        };
        if let Some(backend) = state.backend.as_ref()
            && !backend.is_trading()
        {
            self.stats.skipped += 1;
            debug!(
                "spot {}: outside trading session phase={} status={} marketHours={:?}",
                config.spot_target,
                backend.phase,
                backend.trading_status,
                backend.market_hours.as_ref().map(|hours| &hours.status)
            );
            return;
        }
        let Some(quote) = parse_state_quote(&state) else {
            self.stats.skipped += 1;
            return;
        };
        let taker_side = self.spot_next;
        let Some(plan) = plan_spot_maker(taker_side, &quote, config.spot_size) else {
            self.stats.skipped += 1;
            debug!(
                "spot {}: no executable BBO bid={} ask={}",
                config.spot_target, quote.best_bid, quote.best_ask
            );
            return;
        };
        if !config.trading_enabled {
            info!(
                "[dry-run] spot {} maker {} {} @ {} taker {} (bid={} ask={})",
                config.spot_target,
                plan.side.as_str(),
                fmt_decimal(plan.quantity),
                fmt_decimal(plan.price),
                taker_side.as_str(),
                fmt_decimal(quote.best_bid),
                fmt_decimal(quote.best_ask)
            );
            self.spot_next = self.spot_next.opposite();
            return;
        }
        let _lock = match self.spot_write_lock.as_ref() {
            Some(path) => match VenueWriteLock::acquire(path, TRADE_SIM_WRITE_LOCK_TIMEOUT).await {
                Ok(lock) => Some(lock),
                Err(error) => {
                    self.asset_failure(Asset::Spot);
                    self.stats.errors += 1;
                    warn!("trade sim spot write lock unavailable: {error}");
                    return;
                }
            },
            None => None,
        };
        let maker_order_id = self.next_client_id("spot-maker");
        let maker = match self
            .bff
            .place_spot_maker(
                &config,
                &config.spot_target,
                plan.side,
                plan.price,
                plan.quantity,
                maker_order_id,
            )
            .await
        {
            Ok(maker) => maker,
            Err(error) => {
                if is_mark_unhealthy_error(&error.to_string()) {
                    self.stats.skipped += 1;
                    debug!(
                        "trade sim spot maker {} {} @ {} skipped: mark unavailable ({error})",
                        plan.side.as_str(),
                        fmt_decimal(plan.quantity),
                        fmt_decimal(plan.price)
                    );
                    return;
                }
                self.asset_failure(Asset::Spot);
                self.stats.errors += 1;
                warn!(
                    "trade sim spot maker {} {} @ {} failed: {error}",
                    plan.side.as_str(),
                    fmt_decimal(plan.quantity),
                    fmt_decimal(plan.price)
                );
                return;
            }
        };
        let SpotMakerPlacement {
            state: maker_state,
            sequence: maker_sequence,
            status_path,
        } = maker;
        let normalized_maker = normalized_state(&maker_state);
        let maker_ready = (normalized_maker == "open" && maker_sequence.is_some())
            || is_filled_state(&maker_state);
        if !maker_ready {
            if is_pending_state(&maker_state) {
                if let Some(status_path) = status_path {
                    self.pending_spot_maker = Some(PendingSpotMaker {
                        status_path,
                        side: plan.side,
                        price: plan.price,
                        started_at: Instant::now(),
                    });
                    self.stats.skipped += 1;
                    debug!(
                        "trade sim spot maker {} {} @ {} still {maker_state}; polling before retrying",
                        plan.side.as_str(),
                        fmt_decimal(plan.quantity),
                        fmt_decimal(plan.price)
                    );
                } else {
                    self.stats.skipped += 1;
                    debug!(
                        "trade sim spot maker {} {} @ {} still {maker_state}; retrying next cycle",
                        plan.side.as_str(),
                        fmt_decimal(plan.quantity),
                        fmt_decimal(plan.price)
                    );
                }
                return;
            }
            self.asset_failure(Asset::Spot);
            self.stats.errors += 1;
            warn!(
                "trade sim spot maker {} {} @ {} not open: {maker_state}",
                plan.side.as_str(),
                fmt_decimal(plan.quantity),
                fmt_decimal(plan.price)
            );
            return;
        }
        let taker_order_id = self.next_client_id("spot");
        let result = self
            .bff
            .place_spot_perp(
                &config,
                config.spot_user_id,
                &config.spot_target,
                taker_side,
                plan.price,
                plan.quantity,
                None,
                false,
                taker_order_id,
            )
            .await;
        let filled = match result {
            Ok(state) => {
                let normalized = normalized_state(&state);
                if matches!(
                    normalized.as_str(),
                    "rejected" | "cancelled" | "canceled" | "expired" | "unknown"
                ) {
                    self.asset_failure(Asset::Spot);
                    self.stats.errors += 1;
                    warn!(
                        "trade sim spot {} {} {} @ {} taker not filled: {state}",
                        config.spot_target,
                        taker_side.as_str(),
                        fmt_decimal(plan.quantity),
                        fmt_decimal(plan.price)
                    );
                    false
                } else {
                    self.asset_success(Asset::Spot);
                    if is_filled_state(&state) {
                        self.stats.filled += 1;
                    } else {
                        self.stats.placed += 1;
                    }
                    debug!(
                        "trade sim spot {} {} {} @ {} maker={} (bid={} ask={}) -> {state}",
                        config.spot_target,
                        taker_side.as_str(),
                        fmt_decimal(plan.quantity),
                        fmt_decimal(plan.price),
                        plan.side.as_str(),
                        fmt_decimal(quote.best_bid),
                        fmt_decimal(quote.best_ask)
                    );
                    true
                }
            }
            Err(error) => {
                if is_mark_unhealthy_error(&error.to_string()) {
                    self.stats.skipped += 1;
                    debug!(
                        "trade sim spot {} {} {} @ {} skipped: mark unavailable ({error})",
                        config.spot_target,
                        taker_side.as_str(),
                        fmt_decimal(plan.quantity),
                        fmt_decimal(plan.price)
                    );
                } else {
                    self.asset_failure(Asset::Spot);
                    self.stats.errors += 1;
                    warn!(
                        "trade sim spot {} {} {} @ {} failed: {error}",
                        config.spot_target,
                        taker_side.as_str(),
                        fmt_decimal(plan.quantity),
                        fmt_decimal(plan.price)
                    );
                }
                false
            }
        };
        if filled {
            self.spot_next = self.spot_next.opposite();
            return;
        }
        if let Some(sequence) = maker_sequence {
            let maker_price = fmt_decimal(plan.price);
            if let Err(error) = self
                .bff
                .cancel_order(
                    config.spot_user_id,
                    &config.spot_target,
                    plan.side.as_str(),
                    &maker_price,
                    sequence,
                )
                .await
            {
                warn!(
                    "trade sim spot maker cleanup {} @ {} seq={sequence} failed: {error}",
                    plan.side.as_str(),
                    maker_price
                );
            }
        }
    }

    async fn trade_perp(&mut self) {
        if !self.asset_ready(Asset::Perp) {
            return;
        }
        let config = self.config.clone();
        let state = match self
            .bff
            .state(&config.perp_target, config.book_depth, config.perp_user_id)
            .await
        {
            Ok(state) => state,
            Err(error) => {
                debug!("perp state failed: {error}");
                self.asset_failure(Asset::Perp);
                self.stats.errors += 1;
                return;
            }
        };
        let Some(quote) = parse_state_quote(&state) else {
            self.stats.skipped += 1;
            return;
        };
        let position = match self
            .bff
            .perp_position(&config.perp_target, config.perp_user_id)
            .await
        {
            Ok(position) => position,
            Err(error) => {
                debug!("perp position failed: {error}");
                self.asset_failure(Asset::Perp);
                self.stats.errors += 1;
                return;
            }
        };
        let Some(plan) = plan_position_trade(
            &quote,
            position,
            self.perp_next,
            config.perp_size,
            true,
            config.take_full_level,
        ) else {
            self.stats.skipped += 1;
            debug!(
                "perp {}: no executable BBO bid={} ask={} position={position}",
                config.perp_target, quote.best_bid, quote.best_ask
            );
            return;
        };
        if !config.trading_enabled {
            info!(
                "[dry-run] perp {} {} {} @ {} reduce_only={} (position={}, bid={} ask={})",
                config.perp_target,
                plan.side.as_str(),
                fmt_decimal(plan.quantity),
                fmt_decimal(plan.price),
                plan.reduce_only,
                position,
                fmt_decimal(quote.best_bid),
                fmt_decimal(quote.best_ask)
            );
            if !plan.reduce_only {
                self.perp_next = self.perp_next.opposite();
            }
            return;
        }
        let _lock = match self.perp_write_lock.as_ref() {
            Some(path) => match VenueWriteLock::acquire(path, TRADE_SIM_WRITE_LOCK_TIMEOUT).await {
                Ok(lock) => Some(lock),
                Err(error) => {
                    self.asset_failure(Asset::Perp);
                    self.stats.errors += 1;
                    warn!("trade sim perp write lock unavailable: {error}");
                    return;
                }
            },
            None => None,
        };
        let client_order_id = self.next_client_id("perp");
        let result = self
            .bff
            .place_spot_perp(
                &config,
                config.perp_user_id,
                &config.perp_target,
                plan.side,
                plan.price,
                plan.quantity,
                Some(config.perp_leverage),
                plan.reduce_only,
                client_order_id,
            )
            .await;
        let outcome = self.record_outcome("perp", &config.perp_target, &quote, &plan, result);
        match outcome {
            TradeOutcome::Filled => {
                self.asset_success(Asset::Perp);
                if !plan.reduce_only {
                    self.perp_next = self.perp_next.opposite();
                }
            }
            TradeOutcome::Unfilled => {
                // An unfilled IOC means the BBO moved before the order landed;
                // the venue is healthy, so do not treat it as an outage or
                // trigger recovery backoff.
                self.asset_success(Asset::Perp);
            }
            TradeOutcome::Failed => self.asset_failure(Asset::Perp),
        }
    }

    async fn trade_delivery(&mut self) {
        if !self.asset_ready(Asset::Delivery) {
            return;
        }
        if self.delivery_targets.is_empty() {
            self.stats.skipped += 1;
            return;
        }
        let len = self.delivery_targets.len();
        for _ in 0..len {
            let index = self.delivery_cursor % len;
            let target = self.delivery_targets[index].clone();
            if self
                .delivery_cooldowns
                .get(&target)
                .is_some_and(|until| *until > Instant::now())
            {
                self.delivery_cursor = (index + 1) % len;
                continue;
            }
            match self.try_trade_delivery(&target).await {
                DeliveryOutcome::Placed { close } => {
                    self.asset_success(Asset::Delivery);
                    self.delivery_cursor = if close { (index + 1) % len } else { index };
                    return;
                }
                DeliveryOutcome::Skip => {
                    self.delivery_cursor = (index + 1) % len;
                }
            }
        }
        self.stats.skipped += 1;
        debug!("delivery: no executable target among {len} target(s)");
    }

    async fn try_trade_delivery(&mut self, target: &str) -> DeliveryOutcome {
        let config = self.config.clone();
        let state = match self
            .bff
            .state(target, config.book_depth, config.delivery_user_id)
            .await
        {
            Ok(state) => state,
            Err(error) => {
                debug!("delivery state {target} failed: {error}");
                self.asset_failure(Asset::Delivery);
                return DeliveryOutcome::Skip;
            }
        };
        if let Some(backend) = state.backend.as_ref() {
            if !backend.is_trading() {
                debug!(
                    "delivery {target}: not trading phase={} status={}",
                    backend.phase, backend.trading_status
                );
                return DeliveryOutcome::Skip;
            }
            let now = now_ms();
            if backend
                .cutoff_time()
                .is_some_and(|cutoff| now.saturating_add(config.delivery_cutoff_ms) >= cutoff)
            {
                debug!("delivery {target}: inside pre-expiry cutoff; skipping");
                return DeliveryOutcome::Skip;
            }
        }
        let Some(quote) = parse_state_quote(&state) else {
            return DeliveryOutcome::Skip;
        };
        let position = delivery_position(&state);
        let next_side = self.delivery_next.get(target).copied().unwrap_or(Side::Buy);
        let Some(plan) = plan_position_trade(
            &quote,
            position,
            next_side,
            config.delivery_size,
            true,
            config.take_full_level,
        ) else {
            debug!(
                "delivery {target}: no executable BBO bid={} ask={} position={position}",
                quote.best_bid, quote.best_ask
            );
            return DeliveryOutcome::Skip;
        };
        if !config.trading_enabled {
            info!(
                "[dry-run] delivery {target} {} {} @ {} reduce_only={} (position={}, bid={} ask={})",
                plan.side.as_str(),
                fmt_decimal(plan.quantity),
                fmt_decimal(plan.price),
                plan.reduce_only,
                position,
                fmt_decimal(quote.best_bid),
                fmt_decimal(quote.best_ask)
            );
            if !plan.reduce_only {
                self.delivery_next
                    .insert(target.to_string(), next_side.opposite());
            }
            return DeliveryOutcome::Placed {
                close: plan.reduce_only,
            };
        }
        let lock_path = self
            .delivery_write_locks
            .entry(target.to_string())
            .or_insert_with(|| default_venue_lock_path(target))
            .clone();
        let _lock = match VenueWriteLock::acquire(&lock_path, TRADE_SIM_WRITE_LOCK_TIMEOUT).await {
            Ok(lock) => lock,
            Err(error) => {
                self.asset_failure(Asset::Delivery);
                self.stats.errors += 1;
                warn!("trade sim delivery write lock unavailable for {target}: {error}");
                return DeliveryOutcome::Skip;
            }
        };
        let client_order_id = self.next_client_id("delivery");
        let result = self
            .bff
            .place_delivery(&config, target, &plan, client_order_id)
            .await;
        let collateral_shortfall = result.as_ref().err().is_some_and(|error| {
            let message = error.to_string().to_ascii_lowercase();
            message.contains("insufficient delivery") && message.contains("collateral")
        });
        if let Err(error) = &result
            && is_contract_not_trading_error(&error.to_string())
        {
            self.delivery_cooldowns
                .insert(target.to_string(), Instant::now() + Duration::from_secs(30));
            self.stats.skipped += 1;
            debug!("delivery {target}: contract not trading; cooling down for 30s");
            return DeliveryOutcome::Skip;
        }
        match self.record_outcome("delivery", target, &quote, &plan, result) {
            TradeOutcome::Filled => {
                if !plan.reduce_only {
                    self.delivery_next
                        .insert(target.to_string(), next_side.opposite());
                }
                DeliveryOutcome::Placed {
                    close: plan.reduce_only,
                }
            }
            TradeOutcome::Unfilled => {
                self.asset_success(Asset::Delivery);
                DeliveryOutcome::Skip
            }
            TradeOutcome::Failed => {
                if collateral_shortfall {
                    // Force the regular funding check on the next cycle
                    // instead of waiting for the periodic timer to expire.
                    self.last_delivery_fund_check = Instant::now() - Duration::from_secs(30);
                }
                self.asset_failure(Asset::Delivery);
                DeliveryOutcome::Skip
            }
        }
    }

    async fn trade_options(&mut self) {
        if !self.asset_ready(Asset::Options) {
            return;
        }
        self.refresh_options_contracts().await;
        if self.config.trading_enabled && self.last_fund_check.elapsed() >= Duration::from_secs(30)
        {
            self.last_fund_check = Instant::now();
            if let Err(error) = self.ensure_options_collateral().await {
                warn!("options collateral check failed: {error:#}");
            }
        }
        if self.options_contracts.is_empty() {
            self.stats.skipped += 1;
            return;
        }
        let len = self.options_contracts.len();
        let attempts = self.config.max_option_attempts.min(len);
        for _ in 0..attempts {
            let index = self.options_cursor % len;
            let contract = self.options_contracts[index].clone();
            if self
                .option_cooldowns
                .get(&contract.symbol)
                .is_some_and(|until| *until > Instant::now())
            {
                self.options_cursor = (index + 1) % len;
                continue;
            }
            match self.try_trade_option(&contract).await {
                OptionOutcome::Placed { close } => {
                    self.asset_success(Asset::Options);
                    self.options_cursor = if close { (index + 1) % len } else { index };
                    return;
                }
                OptionOutcome::Skip => {
                    self.options_cursor = (index + 1) % len;
                }
            }
        }
        self.stats.skipped += 1;
        debug!(
            "options: no executable contract among {} attempts",
            attempts
        );
    }

    async fn try_trade_option(&mut self, contract: &SimOptionContract) -> OptionOutcome {
        let config = self.config.clone();
        let symbol = contract.symbol.as_str();
        let state = match self
            .bff
            .state(symbol, config.book_depth, config.options_user_id)
            .await
        {
            Ok(state) => state,
            Err(error) => {
                debug!("options state {symbol} failed: {error}");
                self.asset_failure(Asset::Options);
                return OptionOutcome::Skip;
            }
        };
        let Some(quote) = parse_state_quote(&state) else {
            return OptionOutcome::Skip;
        };
        self.options_quote_asset = quote.quote_asset.clone();
        let position = match self
            .bff
            .options_position(config.options_user_id, symbol, contract.contract_id)
            .await
        {
            Ok(position) => position,
            Err(error) => {
                debug!("options position {symbol} failed: {error}");
                self.asset_failure(Asset::Options);
                return OptionOutcome::Skip;
            }
        };
        if !option_open_has_exit_bid(position, &quote) {
            debug!("options {symbol}: no bid available to exit a new long; skipping");
            return OptionOutcome::Skip;
        }
        let Some(plan) = plan_position_trade(
            &quote,
            position,
            Side::Buy,
            config.options_size,
            false,
            config.take_full_level,
        ) else {
            debug!(
                "options {symbol}: no executable BBO bid={} ask={} position={position}",
                quote.best_bid, quote.best_ask
            );
            return OptionOutcome::Skip;
        };
        if !config.trading_enabled {
            info!(
                "[dry-run] options {symbol} {} {} @ {} reduce_only={} (position={}, bid={} ask={})",
                plan.side.as_str(),
                fmt_decimal(plan.quantity),
                fmt_decimal(plan.price),
                plan.reduce_only,
                position,
                fmt_decimal(quote.best_bid),
                fmt_decimal(quote.best_ask)
            );
            return OptionOutcome::Placed {
                close: plan.side == Side::Sell,
            };
        }
        let client_order_id = self.next_client_id("opt");
        let result = self
            .bff
            .place_option(&config, symbol, &plan, client_order_id)
            .await;
        if let Err(error) = &result
            && is_contract_not_trading_error(&error.to_string())
        {
            self.option_cooldowns
                .insert(symbol.to_string(), Instant::now() + Duration::from_secs(30));
            self.stats.skipped += 1;
            debug!("options {symbol}: contract_not_trading; cooling down for 30s");
            return OptionOutcome::Skip;
        }
        match self.record_outcome("options", symbol, &quote, &plan, result) {
            TradeOutcome::Filled => OptionOutcome::Placed {
                close: plan.side == Side::Sell,
            },
            TradeOutcome::Unfilled => OptionOutcome::Skip,
            TradeOutcome::Failed => {
                self.asset_failure(Asset::Options);
                OptionOutcome::Skip
            }
        }
    }

    fn record_outcome(
        &mut self,
        asset: &str,
        symbol: &str,
        quote: &BookQuote,
        plan: &TradePlan,
        result: Result<String>,
    ) -> TradeOutcome {
        match result {
            Ok(state) => {
                let normalized = normalized_state(&state);
                if is_ioc_unfilled_state(&normalized) {
                    self.stats.skipped += 1;
                    debug!(
                        "trade sim {asset} {symbol} {} {} @ {} unfilled IOC: {state}",
                        plan.side.as_str(),
                        fmt_decimal(plan.quantity),
                        fmt_decimal(plan.price)
                    );
                    return TradeOutcome::Unfilled;
                }
                if matches!(normalized.as_str(), "rejected" | "unknown") {
                    self.stats.errors += 1;
                    warn!(
                        "trade sim {asset} {symbol} {} {} @ {} not filled: {state}",
                        plan.side.as_str(),
                        fmt_decimal(plan.quantity),
                        fmt_decimal(plan.price)
                    );
                    return TradeOutcome::Failed;
                }
                if is_filled_state(&state) {
                    self.stats.filled += 1;
                } else {
                    self.stats.placed += 1;
                }
                debug!(
                    "trade sim {asset} {symbol} {} {} @ {} reduce_only={} (bid={} ask={}) -> {state}",
                    plan.side.as_str(),
                    fmt_decimal(plan.quantity),
                    fmt_decimal(plan.price),
                    plan.reduce_only,
                    fmt_decimal(quote.best_bid),
                    fmt_decimal(quote.best_ask)
                );
                TradeOutcome::Filled
            }
            Err(error) => {
                if is_mark_unhealthy_error(&error.to_string()) {
                    self.stats.skipped += 1;
                    debug!(
                        "trade sim {asset} {symbol} {} {} @ {} skipped: mark unavailable ({error})",
                        plan.side.as_str(),
                        fmt_decimal(plan.quantity),
                        fmt_decimal(plan.price)
                    );
                    return TradeOutcome::Unfilled;
                }
                self.stats.errors += 1;
                warn!(
                    "trade sim {asset} {symbol} {} {} @ {} failed: {error}",
                    plan.side.as_str(),
                    fmt_decimal(plan.quantity),
                    fmt_decimal(plan.price)
                );
                TradeOutcome::Failed
            }
        }
    }

    fn next_client_id(&mut self, kind: &str) -> String {
        self.seq += 1;
        format!("trade-sim-{kind}-{}-{}", now_ms(), self.seq)
    }

    async fn run(mut self) -> Result<()> {
        self.startup().await?;
        let mut tick = tokio::time::interval(Duration::from_millis(self.config.interval_ms));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let shutdown = shutdown_signal();
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    info!(
                        "trade simulator stopping: placed={} filled={} skipped={} errors={}",
                        self.stats.placed, self.stats.filled, self.stats.skipped, self.stats.errors
                    );
                    return Ok(());
                }
                _ = tick.tick() => {
                    self.step().await;
                    if self.config.max_cycles > 0 && self.cycle >= self.config.max_cycles {
                        info!(
                            "trade simulator finished {} cycles: placed={} filled={} skipped={} errors={}",
                            self.cycle,
                            self.stats.placed,
                            self.stats.filled,
                            self.stats.skipped,
                            self.stats.errors
                        );
                        return Ok(());
                    }
                }
            }
        }
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

enum OptionOutcome {
    Placed { close: bool },
    Skip,
}

enum DeliveryOutcome {
    Placed { close: bool },
    Skip,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TradeOutcome {
    Filled,
    Unfilled,
    Failed,
}

fn is_ioc_unfilled_state(normalized_state: &str) -> bool {
    matches!(normalized_state, "cancelled" | "canceled" | "expired")
}

fn is_contract_not_trading_error(message: &str) -> bool {
    message
        .to_ascii_lowercase()
        .contains("contract_not_trading")
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

pub async fn run() -> Result<()> {
    let config = SimConfig::from_env()?;
    let bff = Bff::new(&config.rest_url)?;
    Simulator::new(config, bff).run().await
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    fn quote() -> BookQuote {
        BookQuote {
            best_bid: dec!(100),
            best_ask: dec!(101),
            bid_volume: dec!(5),
            ask_volume: dec!(5),
            price_tick: dec!(0.01),
            qty_step: dec!(0.1),
            quote_asset: "USD".into(),
        }
    }

    #[test]
    fn spot_maker_posts_one_tick_inside_the_spread() {
        let buy = plan_spot_maker(Side::Buy, &quote(), dec!(2)).unwrap();
        assert_eq!(buy.side, Side::Sell);
        assert_eq!(buy.price, dec!(100.99));
        assert_eq!(buy.quantity, dec!(2));

        let sell = plan_spot_maker(Side::Sell, &quote(), dec!(2)).unwrap();
        assert_eq!(sell.side, Side::Buy);
        assert_eq!(sell.price, dec!(100.01));
        assert_eq!(sell.quantity, dec!(2));
    }

    #[test]
    fn options_funding_preserves_the_spot_quote_reserve() {
        assert_eq!(
            transferable_spot_funds(dec!(10000.5), dec!(1000), dec!(100000)),
            dec!(9000.5)
        );
        assert_eq!(
            transferable_spot_funds(dec!(10000.5), dec!(1000), dec!(2500)),
            dec!(2500)
        );
        assert_eq!(
            transferable_spot_funds(dec!(1000), dec!(1000), dec!(100000)),
            Decimal::ZERO
        );
        assert_eq!(
            transferable_spot_funds(dec!(1), dec!(1000), dec!(100000)),
            Decimal::ZERO
        );
    }

    #[test]
    fn spot_maker_skips_a_one_tick_spread() {
        let mut quote = quote();
        quote.best_ask = dec!(100.01);
        assert!(plan_spot_maker(Side::Buy, &quote, dec!(1)).is_none());
        assert!(plan_spot_maker(Side::Sell, &quote, dec!(1)).is_none());
    }

    #[test]
    fn full_level_mode_consumes_the_whole_bbo_level() {
        let plan =
            plan_position_trade(&quote(), Decimal::ZERO, Side::Buy, dec!(2), true, true).unwrap();
        assert_eq!(plan.quantity, dec!(5));
    }

    #[test]
    fn plans_cap_quantity_to_bbo_volume_and_step() {
        let quote = BookQuote {
            ask_volume: dec!(1.25),
            qty_step: dec!(0.5),
            ..quote()
        };
        let plan =
            plan_position_trade(&quote, Decimal::ZERO, Side::Buy, dec!(3), true, false).unwrap();
        assert_eq!(plan.quantity, dec!(1.0));
    }

    #[test]
    fn plans_skip_when_the_required_book_side_is_empty() {
        let mut bid_missing = quote();
        bid_missing.best_bid = dec!(0);
        assert!(plan_spot_maker(Side::Sell, &bid_missing, dec!(1)).is_none());
        // A flat buy only needs the ask; closing a long still needs the bid.
        assert!(
            plan_position_trade(&bid_missing, Decimal::ZERO, Side::Buy, dec!(1), true, false)
                .is_some()
        );
        assert!(
            plan_position_trade(&bid_missing, dec!(1), Side::Buy, dec!(1), true, false).is_none()
        );
        assert!(
            plan_position_trade(&bid_missing, dec!(-1), Side::Buy, dec!(1), true, false).is_some()
        );

        let mut ask_missing = quote();
        ask_missing.best_ask = dec!(0);
        assert!(
            plan_position_trade(&ask_missing, dec!(1), Side::Buy, dec!(1), true, false).is_some()
        );
        assert!(
            plan_position_trade(&ask_missing, Decimal::ZERO, Side::Buy, dec!(1), true, false)
                .is_none()
        );
        assert!(
            plan_position_trade(
                &ask_missing,
                Decimal::ZERO,
                Side::Sell,
                dec!(1),
                true,
                false
            )
            .is_some()
        );
    }

    #[test]
    fn option_open_requires_a_bid_to_exit() {
        let mut quote = quote();
        quote.best_bid = dec!(0.01);
        assert!(option_open_has_exit_bid(dec!(0), &quote));
        assert!(option_open_has_exit_bid(dec!(1), &quote));
        quote.best_bid = dec!(0);
        assert!(!option_open_has_exit_bid(dec!(0), &quote));
        assert!(option_open_has_exit_bid(dec!(1), &quote));
    }

    #[test]
    fn ioc_cancellations_are_unfilled_not_failures() {
        assert!(is_ioc_unfilled_state("cancelled"));
        assert!(is_ioc_unfilled_state("canceled"));
        assert!(is_ioc_unfilled_state("expired"));
        assert!(!is_ioc_unfilled_state("rejected"));
        assert!(!is_ioc_unfilled_state("filled"));
        assert!(is_contract_not_trading_error(
            "BFF error (400 Bad Request): options rejected: contract_not_trading (options_contract_not_trading)"
        ));
        assert!(!is_contract_not_trading_error("BFF error: stale_risk"));
        assert!(is_pending_state("pending_submit"));
        assert!(is_pending_state("Pending"));
        assert!(is_pending_state("open"));
        assert!(!is_pending_state("rejected"));
        assert!(is_mark_unhealthy_error(
            "BFF error (503 Service Unavailable): perp mark is unhealthy, new risk is halted: source quorum 1 < 2"
        ));
        assert!(is_mark_unhealthy_error(
            "BFF error (503 Service Unavailable): delivery mark is unhealthy, new risk is halted: binance fetch failed"
        ));
        assert!(!is_mark_unhealthy_error(
            "BFF error (502 Bad Gateway): <html>"
        ));
    }

    #[test]
    fn position_trades_close_inventory_with_reduce_only() {
        let long = plan_position_trade(&quote(), dec!(2), Side::Buy, dec!(1), true, true).unwrap();
        assert_eq!(long.side, Side::Sell);
        assert_eq!(long.price, dec!(100));
        assert_eq!(long.quantity, dec!(1));
        assert!(long.reduce_only);

        let short =
            plan_position_trade(&quote(), dec!(-2), Side::Sell, dec!(1), true, true).unwrap();
        assert_eq!(short.side, Side::Buy);
        assert_eq!(short.price, dec!(101));
        assert!(short.reduce_only);
    }

    #[test]
    fn flat_position_opens_alternating_for_perp_but_buys_only_for_options() {
        let perp_buy =
            plan_position_trade(&quote(), Decimal::ZERO, Side::Buy, dec!(1), true, false).unwrap();
        assert_eq!(perp_buy.side, Side::Buy);
        assert_eq!(perp_buy.quantity, dec!(1));
        assert!(!perp_buy.reduce_only);
        let perp_sell =
            plan_position_trade(&quote(), Decimal::ZERO, Side::Sell, dec!(1), true, false).unwrap();
        assert_eq!(perp_sell.side, Side::Sell);

        let options_sell =
            plan_position_trade(&quote(), Decimal::ZERO, Side::Sell, dec!(1), false, false)
                .unwrap();
        assert_eq!(options_sell.side, Side::Buy);
    }

    #[test]
    fn option_state_extraction_handles_nested_order_views() {
        let top = json!({"order": {"state": "Filled"}});
        assert_eq!(extract_option_state(&top), Some("Filled"));
        let nested = json!({"state": "Rejected"});
        assert_eq!(extract_option_state(&nested), Some("Rejected"));
        assert!(is_terminal_state("Filled"));
        assert!(!is_terminal_state("partially_filled"));
    }

    #[test]
    fn asset_parsing_dedups_and_rejects_unknown() {
        assert_eq!(
            parse_assets("spot, perp, options, spot").unwrap(),
            vec![Asset::Spot, Asset::Perp, Asset::Options]
        );
        assert!(parse_assets("bonds").is_err());
        assert!(parse_assets(" ").is_err());
    }

    #[test]
    fn simulator_option_discovery_skips_near_expiry_and_rotates_pins() {
        let symbol = |name: &str, expiry: u64, status: &str, underlying: &str, contract_id: u64| {
            OptionSymbol {
                symbol: name.into(),
                underlying: underlying.into(),
                expiry_date: expiry,
                side: "CALL".into(),
                strike_price: "640".into(),
                status: status.into(),
                unit: Some(100),
                contract_id,
            }
        };
        let symbols = vec![
            symbol("QQQ-261216-640-C", 10_500, "TRADING", "QQQUSD", 216),
            symbol("QQQ-261217-640-C", 12_000, "TRADING", "QQQUSD", 217),
            symbol("QQQ-261225-640-C", 20_000, "TRADING", "QQQUSD", 225),
            symbol("QQQ-261218-640-C", 15_000, "PENDING", "QQQUSD", 218),
            symbol("SPY-261225-640-C", 20_000, "TRADING", "SPYUSD", 999),
            symbol("QQQ-261225-650-C", 20_000, "TRADING", "QQQUSD", 0),
        ];
        let discovered = |name: &str, contract_id: u64| SimOptionContract {
            symbol: name.into(),
            contract_id,
        };
        assert_eq!(
            select_option_contracts(symbols.clone(), "QQQ", &[], 10_000, 1_000),
            vec![
                discovered("QQQ-261217-640-C", 217),
                discovered("QQQ-261225-640-C", 225)
            ]
        );
        // Pinned contract enters the pre-expiry cutoff: fall back to all
        // active trading chains rather than stalling the simulator.
        assert_eq!(
            select_option_contracts(
                symbols.clone(),
                "QQQ",
                &["QQQ-261216-640-C".to_string()],
                10_000,
                1_000
            ),
            vec![
                discovered("QQQ-261217-640-C", 217),
                discovered("QQQ-261225-640-C", 225)
            ]
        );
        // A still-active pin is honored and narrows the set.
        assert_eq!(
            select_option_contracts(
                symbols.clone(),
                "QQQ",
                &["QQQ-261225-640-C".to_string()],
                10_000,
                1_000
            ),
            vec![discovered("QQQ-261225-640-C", 225)]
        );
        // Once the pinned expiry enters the cutoff, the simulator rolls to
        // the next trading chain with the correct ledger contract id.
        assert_eq!(
            select_option_contracts(
                symbols,
                "QQQ",
                &["QQQ-261217-640-C".to_string()],
                12_000,
                1_000
            ),
            vec![discovered("QQQ-261225-640-C", 225)]
        );
    }

    #[test]
    fn owned_open_orders_only_recover_trade_sim_client_ids_on_the_bot_account() {
        let state: StateView = serde_json::from_value(json!({
            "orders": {
                "items": [
                    {"order": {"side": "Buy", "price": "1.2499", "sequence": 7, "owner_id": 9002, "timestamp": 123, "clientOrderId": "trade-sim-spot-1-1"}},
                    {"order": {"side": "Sell", "price": "1.2518", "sequence": 8, "owner_id": 9002, "clientOrderId": "manual-trader"}},
                    {"order": {"side": "Sell", "price": "1.2519", "sequence": 9, "owner_id": 1, "clientOrderId": "trade-sim-spot-1-2"}},
                    {"order": {"side": "Sell", "price": "1.2520", "sequence": 10, "owner_id": 9002}}
                ]
            }
        }))
        .unwrap();
        let orders = owned_open_orders(&state, 9002);
        assert_eq!(
            orders,
            vec![OwnedOrder {
                side: "Buy".into(),
                price: "1.2499".into(),
                sequence: 7,
                timestamp_ms: Some(123),
                client_order_id: Some("trade-sim-spot-1-1".into()),
            }]
        );
    }

    #[test]
    fn asset_parsing_accepts_delivery_aliases() {
        assert_eq!(parse_assets("delivery").unwrap(), vec![Asset::Delivery]);
        assert_eq!(
            parse_assets("spot, delivery-futures, deliveries").unwrap(),
            vec![Asset::Spot, Asset::Delivery]
        );
        assert!(
            parse_assets("spot,perp,options,delivery")
                .unwrap()
                .contains(&Asset::Delivery)
        );
    }

    #[test]
    fn delivery_target_discovery_filters_dedups_and_honors_pins() {
        let backends = json!({
            "targets": [
                {"id": "btcusd-261225", "product": "delivery"},
                {"id": "btcusd-261225", "product": "delivery"},
                {"id": "ethusd-261225", "product": "delivery"},
                {"id": "gbpusd", "product": "spot"}
            ]
        });
        assert_eq!(
            select_delivery_targets(&backends, &[]),
            vec!["btcusd-261225", "ethusd-261225"]
        );
        assert_eq!(
            select_delivery_targets(&backends, &["ethusd-261225".into()]),
            vec!["ethusd-261225"]
        );
        assert_eq!(
            select_delivery_targets(&json!({"targets": []}), &["btcusd-261225".into()]),
            vec!["btcusd-261225"]
        );
    }

    #[test]
    fn delivery_state_parses_quote_position_and_collateral() {
        let state: StateView = serde_json::from_value(json!({
            "backend": {
                "id": "btcusd-261225",
                "product": "delivery",
                "phase": "trading",
                "tradingStatus": "TRADING",
                "delivery_contract": 1,
                "deliveryExpiryTs": 1798185600000_i64,
                "cutoffTime": 1798185000000_i64
            },
            "symbol": {
                "config": {
                    "base_asset": {"code": "BTC"},
                    "quote_asset": {"code": "USD"},
                    "price_tick": "0.1",
                    "base_lot": "1"
                }
            },
            "book": {
                "depth": {
                    "bids": [{"price": "44985.9", "volume": "1"}],
                    "asks": [{"price": "45004", "volume": "2"}]
                }
            },
            "perp": {
                "instrument": 1,
                "positions": [
                    {"position": {"instrument": 1, "size": "-1", "state": "Open"}},
                    {"position": {"instrument": 2, "size": "3", "state": "Open"}},
                    {"position": {"instrument": 1, "size": "0", "state": "Closed"}}
                ],
                "account": {"available": "0.5"}
            }
        }))
        .unwrap();
        let backend = state.backend.as_ref().unwrap();
        assert!(backend.is_trading());
        assert_eq!(backend.cutoff_time(), Some(1798185000000));
        let closed: BackendSnap = serde_json::from_value(json!({
            "product": "spot",
            "phase": "closed",
            "tradingStatus": "CLOSED",
            "marketHours": {"status": "closed", "sessionPhase": "after_close"}
        }))
        .unwrap();
        assert!(!closed.is_trading());
        let closed_hours: BackendSnap = serde_json::from_value(json!({
            "product": "spot",
            "phase": "trading",
            "tradingStatus": "TRADING",
            "marketHours": {"status": "closed", "sessionPhase": "holiday"}
        }))
        .unwrap();
        assert!(!closed_hours.is_trading());
        let quote = parse_state_quote(&state).unwrap();
        assert_eq!(quote.best_bid, dec!(44985.9));
        assert_eq!(quote.best_ask, dec!(45004));
        assert_eq!(quote.price_tick, dec!(0.1));
        assert_eq!(quote.qty_step, dec!(1));
        assert_eq!(delivery_position(&state), dec!(-1));
        assert_eq!(delivery_available(&state), dec!(0.5));
        assert_eq!(delivery_base_asset(&state), "BTC");

        let state2: StateView = serde_json::from_value(json!({
            "backend": {"delivery_contract": 2},
            "perp": {
                "instrument": 2,
                "positions": [
                    {"position": {"instrument": 1, "size": "4", "state": "Open"}},
                    {"position": {"instrument": 2, "size": "0", "state": "Closed"}}
                ],
                "account": {"available": "0.1"}
            }
        }))
        .unwrap();
        assert_eq!(delivery_position(&state2), dec!(0));
    }
}
