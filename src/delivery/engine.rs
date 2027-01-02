use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::MissedTickBehavior,
};

use super::client::{
    BatchOrder, DeliveryClient, OrderStateOutcome, is_rejected, is_terminal, normalized_state,
};
use super::model::{
    BackendsResponse, DeliverySide, DeliveryState, DepthLevel, DeskOrder, EngineOrder,
    MarkView as DeliveryMarkView, OrdersView, PerpState, PositionEntry, PositionView,
};
use crate::quoting::DepthScales;
use crate::strategy::DepthMotion;
use crate::venue::book::BookTicker;
use crate::venue::private_ws::{
    AccountUpdate, DeskPrivateEvent, SharedEventCursor, StreamHealth, run_desk_private_stream,
    ws_root_from_url,
};
use crate::venue::ws::{MarkPriceEvent, MarketDataEvent, TradeEvent, run_market_data_stream};
use crate::venue_write_lock::{VenueWriteLock, default_venue_lock_path};

#[derive(Clone, Debug)]
pub struct DeliveryConfig {
    pub rest_url: String,
    pub ws_url: String,
    pub user_id: u64,
    pub targets: Vec<String>,
    pub trading_enabled: bool,
    pub leverage: u32,
    pub order_size: Decimal,
    pub max_position: Decimal,
    pub half_spread_bps: Decimal,
    pub inventory_skew_bps: Decimal,
    pub depth_levels: usize,
    pub level_step_bps: Decimal,
    pub level_size_growth: Decimal,
    pub depth_size_jitter: Decimal,
    pub depth_refresh_ms: u64,
    pub refresh_ms: u64,
    pub wait_ms: u64,
    pub mark_max_age_ms: u64,
    pub max_mark_jump_bps: Decimal,
    pub cutoff_buffer_ms: u64,
    pub recovery_initial_ms: u64,
    pub recovery_max_ms: u64,
    pub reconcile_every: u64,
}

impl DeliveryConfig {
    pub fn from_env() -> Result<Self> {
        let config = Self {
            rest_url: env_or("DELIVERY_REST_URL", "http://127.0.0.1:8080"),
            ws_url: env_or("DELIVERY_WS_URL", ""),
            user_id: parse_env("DELIVERY_USER_ID", "9001")?,
            targets: parse_list_env("DELIVERY_TARGETS"),
            trading_enabled: parse_bool_env("DELIVERY_TRADING_ENABLED", false)?,
            leverage: parse_env("DELIVERY_LEVERAGE", "5")?,
            order_size: parse_env("DELIVERY_ORDER_SIZE", "1")?,
            max_position: parse_env("DELIVERY_MAX_POSITION", "10")?,
            half_spread_bps: parse_env("DELIVERY_HALF_SPREAD_BPS", "2")?,
            inventory_skew_bps: parse_env("DELIVERY_INVENTORY_SKEW_BPS", "5")?,
            depth_levels: parse_env("DELIVERY_DEPTH_LEVELS", "5")?,
            level_step_bps: parse_env("DELIVERY_DEPTH_STEP_BPS", "2")?,
            level_size_growth: parse_env("DELIVERY_DEPTH_SIZE_GROWTH", "1.35")?,
            depth_size_jitter: parse_env("DELIVERY_DEPTH_SIZE_JITTER", "0.15")?,
            depth_refresh_ms: parse_env("DELIVERY_DEPTH_REFRESH_MS", "4000")?,
            refresh_ms: parse_env("DELIVERY_REFRESH_MS", "1000")?,
            wait_ms: parse_env("DELIVERY_WAIT_MS", "1000")?,
            mark_max_age_ms: parse_env("DELIVERY_MARK_MAX_AGE_MS", "15000")?,
            max_mark_jump_bps: parse_env("DELIVERY_MAX_MARK_JUMP_BPS", "1000")?,
            cutoff_buffer_ms: parse_env::<u64>("DELIVERY_CUTOFF_SECS", "300")?
                .checked_mul(1000)
                .context("DELIVERY_CUTOFF_SECS is too large")?,
            recovery_initial_ms: parse_env("DELIVERY_RECOVERY_INITIAL_MS", "1000")?,
            recovery_max_ms: parse_env("DELIVERY_RECOVERY_MAX_MS", "30000")?,
            reconcile_every: parse_env("DELIVERY_RECONCILE_EVERY", "5")?,
        };
        if config.user_id == 0
            || config.leverage == 0
            || config.order_size <= Decimal::ZERO
            || config.max_position <= Decimal::ZERO
            || config.half_spread_bps <= Decimal::ZERO
            || config.inventory_skew_bps < Decimal::ZERO
            || !(1..=20).contains(&config.depth_levels)
            || config.level_step_bps <= Decimal::ZERO
            || config.level_size_growth < Decimal::ONE
            || config.depth_size_jitter < Decimal::ZERO
            || config.depth_size_jitter >= Decimal::ONE
            || config.depth_refresh_ms == 0
            || config.refresh_ms == 0
            || config.wait_ms == 0
            || config.wait_ms > 2_000
            || config.mark_max_age_ms == 0
            || config.max_mark_jump_bps <= Decimal::ZERO
            || config.recovery_initial_ms == 0
            || config.recovery_max_ms < config.recovery_initial_ms
            || config.reconcile_every == 0
        {
            bail!("invalid delivery market-maker configuration");
        }
        Ok(config)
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

#[derive(Clone, Debug, PartialEq)]
pub struct QuoteLevel {
    pub price: Decimal,
    pub quantity: Decimal,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QuotePlan {
    pub fair_price: Decimal,
    pub reservation_price: Decimal,
    pub bids: Vec<QuoteLevel>,
    pub asks: Vec<QuoteLevel>,
}

#[derive(Clone, Debug)]
pub struct DeliveryLadderConfig {
    pub order_size: Decimal,
    pub max_position: Decimal,
    pub half_spread_bps: Decimal,
    pub inventory_skew_bps: Decimal,
    pub depth_levels: usize,
    pub level_step_bps: Decimal,
    pub level_size_growth: Decimal,
}

impl DeliveryConfig {
    pub fn ladder_config(&self) -> DeliveryLadderConfig {
        DeliveryLadderConfig {
            order_size: self.order_size,
            max_position: self.max_position,
            half_spread_bps: self.half_spread_bps,
            inventory_skew_bps: self.inventory_skew_bps,
            depth_levels: self.depth_levels,
            level_step_bps: self.level_step_bps,
            level_size_growth: self.level_size_growth,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn plan_delivery_quotes(
    fair_price: Decimal,
    position: Decimal,
    tick: Decimal,
    lot: Decimal,
    config: &DeliveryLadderConfig,
    best_bid: Decimal,
    best_ask: Decimal,
    scales: &DepthScales,
) -> Option<QuotePlan> {
    if fair_price <= Decimal::ZERO
        || tick <= Decimal::ZERO
        || lot <= Decimal::ZERO
        || config.order_size < lot
        || config.max_position <= Decimal::ZERO
        || config.half_spread_bps <= Decimal::ZERO
        || config.inventory_skew_bps < Decimal::ZERO
        || config.depth_levels == 0
        || config.level_step_bps <= Decimal::ZERO
        || config.level_size_growth < Decimal::ONE
    {
        return None;
    }
    let ratio = (position / config.max_position)
        .max(Decimal::NEGATIVE_ONE)
        .min(Decimal::ONE);
    let skew = fair_price * ratio * config.inventory_skew_bps / Decimal::from(10_000);
    let reservation_price = fair_price - skew;
    let half = (fair_price * config.half_spread_bps / Decimal::from(10_000)).max(tick);
    let step = (fair_price * config.level_step_bps / Decimal::from(10_000)).max(tick);

    let mut raw_bids: Vec<(Decimal, Decimal)> = Vec::with_capacity(config.depth_levels);
    let mut raw_asks: Vec<(Decimal, Decimal)> = Vec::with_capacity(config.depth_levels);
    let mut bid_offset = half;
    let mut ask_offset = half;
    let mut size = config.order_size;
    for level in 0..config.depth_levels {
        if level > 0 {
            bid_offset += (step * scales.bid_gap(level)).max(tick);
            ask_offset += (step * scales.ask_gap(level)).max(tick);
        }
        let mut bid_price = floor_to_tick(reservation_price - bid_offset, tick);
        let mut ask_price = ceil_to_tick(reservation_price + ask_offset, tick);
        if best_ask > Decimal::ZERO && bid_price > Decimal::ZERO && bid_price >= best_ask {
            bid_price = floor_to_tick(best_ask - tick, tick);
        }
        if best_bid > Decimal::ZERO && ask_price > Decimal::ZERO && ask_price <= best_bid {
            ask_price = ceil_to_tick(best_bid + tick, tick);
        }
        if let Some(previous_bid) = raw_bids.last().map(|(price, _)| *price)
            && bid_price >= previous_bid
        {
            bid_price = floor_to_tick(previous_bid - tick, tick);
        }
        if let Some(previous_ask) = raw_asks.last().map(|(price, _)| *price)
            && ask_price <= previous_ask
        {
            ask_price = ceil_to_tick(previous_ask + tick, tick);
        }
        if bid_price > Decimal::ZERO {
            raw_bids.push((bid_price, size * scales.bid(level)));
        }
        raw_asks.push((ask_price, size * scales.ask(level)));
        size *= config.level_size_growth;
    }

    if let (Some((bid, _)), Some((ask, _))) = (raw_bids.first(), raw_asks.first())
        && bid >= ask
    {
        return None;
    }

    let bid_capacity = (config.max_position - position).max(Decimal::ZERO);
    let ask_capacity = (config.max_position + position).max(Decimal::ZERO);
    let bids = cap_ladder_to_capacity(raw_bids, bid_capacity, lot);
    let asks = cap_ladder_to_capacity(raw_asks, ask_capacity, lot);
    if bids.is_empty() && asks.is_empty() {
        return None;
    }
    Some(QuotePlan {
        fair_price,
        reservation_price,
        bids,
        asks,
    })
}

/// Floors each level to the venue lot and fills capacity from the best level outward,
/// so the inside quote is preserved before deeper levels are truncated.
fn cap_ladder_to_capacity(
    levels: Vec<(Decimal, Decimal)>,
    capacity: Decimal,
    lot: Decimal,
) -> Vec<QuoteLevel> {
    if capacity < lot || lot <= Decimal::ZERO {
        return Vec::new();
    }
    let mut remaining = capacity;
    let mut capped = Vec::with_capacity(levels.len());
    for (price, desired) in levels {
        if remaining < lot {
            break;
        }
        let quantity = ((desired.min(remaining) / lot).floor() * lot).min(remaining);
        if quantity >= lot {
            capped.push(QuoteLevel { price, quantity });
            remaining -= quantity;
        }
    }
    capped
}

fn floor_to_tick(price: Decimal, tick: Decimal) -> Decimal {
    (price / tick).floor() * tick
}

fn ceil_to_tick(price: Decimal, tick: Decimal) -> Decimal {
    (price / tick).ceil() * tick
}

fn ladder_summary(levels: &[QuoteLevel]) -> String {
    match (levels.first(), levels.last()) {
        (Some(first), Some(last)) if levels.len() > 1 => format!(
            "{}x{}..{}x{}",
            first.quantity.normalize(),
            first.price.normalize(),
            last.quantity.normalize(),
            last.price.normalize()
        ),
        (Some(only), _) => format!("{}x{}", only.quantity.normalize(), only.price.normalize()),
        _ => "-".to_string(),
    }
}

fn mark_jump_bps(previous: Decimal, current: Decimal) -> Option<Decimal> {
    (previous > Decimal::ZERO && current > Decimal::ZERO)
        .then(|| ((current - previous).abs() / previous) * Decimal::from(10_000))
}

pub fn select_delivery_targets(backends: &BackendsResponse, pinned: &[String]) -> Vec<String> {
    let mut discovered: Vec<String> = backends
        .targets
        .iter()
        .filter(|target| target.is_delivery() && !target.id.trim().is_empty())
        .map(|target| target.id.trim().to_string())
        .collect();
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

#[derive(Clone, Debug)]
struct LiveQuote {
    price: Decimal,
    quantity: Decimal,
    sequence: u64,
}

#[derive(Clone, Debug)]
struct PendingQuote {
    intent_id: String,
    price: Decimal,
    quantity: Decimal,
    created: Instant,
}

#[derive(Clone, Debug, Default)]
struct SideState {
    live: Option<LiveQuote>,
    pending: Option<PendingQuote>,
}

#[derive(Clone, Debug, Default)]
struct TargetRuntime {
    bid: Vec<SideState>,
    ask: Vec<SideState>,
    failures: u32,
    retry_at: Option<Instant>,
    last_warn: Option<Instant>,
    suppressed_warns: u64,
    last_summary: Option<String>,
    last_summary_log: Option<Instant>,
    last_mark: Option<Decimal>,
    last_mark_at: Option<Instant>,
    last_mark_warn: Option<Instant>,
    suppressed_mark_warns: u64,
}

impl TargetRuntime {
    fn ensure_levels(&mut self, levels: usize) {
        self.bid.resize_with(levels, SideState::default);
        self.ask.resize_with(levels, SideState::default);
    }

    fn sides(&self, side: DeliverySide) -> &[SideState] {
        match side {
            DeliverySide::Buy => &self.bid,
            DeliverySide::Sell => &self.ask,
        }
    }

    fn sides_mut(&mut self, side: DeliverySide) -> &mut Vec<SideState> {
        match side {
            DeliverySide::Buy => &mut self.bid,
            DeliverySide::Sell => &mut self.ask,
        }
    }

    fn slot(&self, side: DeliverySide, level: usize) -> Option<&SideState> {
        self.sides(side).get(level)
    }

    fn slot_mut(&mut self, side: DeliverySide, level: usize) -> Option<&mut SideState> {
        self.sides_mut(side).get_mut(level)
    }

    fn has_pending(&self, side: DeliverySide) -> bool {
        self.sides(side).iter().any(|state| state.pending.is_some())
    }
}

#[derive(Default)]
struct StepStats {
    actions: usize,
    bids: Vec<QuoteLevel>,
    asks: Vec<QuoteLevel>,
    plan: Option<QuotePlan>,
}

#[derive(Clone, Debug, Default)]
struct DeliveryTargetLive {
    state: DeliveryState,
    initialized: bool,
    market_connected: bool,
    private_connected: bool,
    force_reconcile: bool,
}

impl DeliveryTargetLive {
    fn streams_ready(&self) -> bool {
        self.market_connected && self.private_connected
    }
}

type SharedLives = Arc<Mutex<HashMap<String, DeliveryTargetLive>>>;

struct TargetStreams {
    shutdown: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

fn live_value(lives: &SharedLives, target: &str) -> DeliveryTargetLive {
    lives
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(target)
        .cloned()
        .unwrap_or_default()
}

fn with_live<F>(lives: &SharedLives, target: &str, mutate: F)
where
    F: FnOnce(&mut DeliveryTargetLive),
{
    let mut guard = lives
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    mutate(guard.entry(target.to_string()).or_default());
}

fn json_decimal(value: &Value) -> Option<Decimal> {
    value
        .as_str()
        .map(ToOwned::to_owned)
        .or_else(|| value.as_i64().map(|inner| inner.to_string()))
        .or_else(|| value.as_u64().map(|inner| inner.to_string()))
        .and_then(|text| text.trim().parse::<Decimal>().ok())
}

fn parse_delivery_mark(value: &Value) -> Option<DeliveryMarkView> {
    let object = value.as_object()?;
    let mark = object
        .get("mark")
        .and_then(json_decimal)
        .map(|value| value.normalize().to_string())?;
    let index = object
        .get("index")
        .and_then(json_decimal)
        .map(|value| value.normalize().to_string())
        .unwrap_or_else(|| mark.clone());
    let timestamp_ms = object
        .get("timestampMs")
        .or_else(|| object.get("timestamp_ms"))
        .and_then(|value| {
            value
                .as_u64()
                .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
        })
        .unwrap_or(0);
    Some(DeliveryMarkView {
        mark,
        index,
        timestamp_ms,
    })
}

fn apply_delivery_account_update(live: &mut DeliveryTargetLive, update: &AccountUpdate) {
    let perp = live.state.perp.get_or_insert_with(PerpState::default);
    let account = perp.account.get_or_insert_with(Default::default);
    if let Some(available) = update.available() {
        account.available = available.normalize().to_string();
    }
    if let Some(held) = update.held() {
        account.held = held.normalize().to_string();
    }
    if let Some(mark) = update.mark.as_ref().and_then(parse_delivery_mark) {
        perp.mark = Some(mark);
    }
    let fallback_instrument = perp.instrument;
    let positions: Vec<PositionEntry> = update
        .positions()
        .iter()
        .filter_map(|position| {
            let size = position.size_decimal()?;
            Some(PositionEntry {
                position: PositionView {
                    instrument: position.instrument.or(fallback_instrument),
                    size: size.normalize().to_string(),
                    entry_price: String::new(),
                    state: if size.is_zero() {
                        "Closed".to_string()
                    } else {
                        "Open".to_string()
                    },
                },
            })
        })
        .collect();
    perp.positions = positions;
}

fn apply_delivery_market_event(live: &mut DeliveryTargetLive, event: &MarketDataEvent) {
    match event {
        MarketDataEvent::Connected => {
            live.market_connected = true;
            live.force_reconcile = true;
        }
        MarketDataEvent::Disconnected(_) => {
            live.market_connected = false;
            live.force_reconcile = true;
        }
        MarketDataEvent::Quote(ticker) => apply_book_ticker(live, ticker),
        MarketDataEvent::Trade(trade) => apply_trade(live, trade),
        MarketDataEvent::MarkPrice(mark) => apply_mark_price(live, mark),
        MarketDataEvent::Snapshot(_) | MarketDataEvent::Depth(_) | MarketDataEvent::Resync(_) => {}
    }
}

fn apply_book_ticker(live: &mut DeliveryTargetLive, ticker: &BookTicker) {
    let book = live.state.book.get_or_insert_with(Default::default);
    let bid_ok = ticker
        .bid_price
        .parse::<Decimal>()
        .is_ok_and(|price| price > Decimal::ZERO);
    let ask_ok = ticker
        .ask_price
        .parse::<Decimal>()
        .is_ok_and(|price| price > Decimal::ZERO);
    book.depth.bids = if bid_ok {
        vec![DepthLevel {
            price: ticker.bid_price.clone(),
            volume: ticker.bid_quantity.clone(),
        }]
    } else {
        Vec::new()
    };
    book.depth.asks = if ask_ok {
        vec![DepthLevel {
            price: ticker.ask_price.clone(),
            volume: ticker.ask_quantity.clone(),
        }]
    } else {
        Vec::new()
    };
}

fn apply_trade(live: &mut DeliveryTargetLive, trade: &TradeEvent) {
    let book = live.state.book.get_or_insert_with(Default::default);
    book.last_trade_price = Some(trade.price.clone());
}

fn apply_mark_price(live: &mut DeliveryTargetLive, mark: &MarkPriceEvent) {
    let perp = live.state.perp.get_or_insert_with(PerpState::default);
    perp.mark = Some(DeliveryMarkView {
        mark: mark.mark_price.clone(),
        index: mark
            .index_price
            .clone()
            .unwrap_or_else(|| mark.mark_price.clone()),
        timestamp_ms: mark.event_time_ms.unwrap_or_else(now_ms),
    });
}

async fn run_delivery_private_consumer(
    mut receiver: mpsc::Receiver<DeskPrivateEvent>,
    target: String,
    lives: SharedLives,
    cursor: SharedEventCursor,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    return;
                }
            }
            event = receiver.recv() => match event {
                Some(DeskPrivateEvent::Connected) => {
                    with_live(&lives, &target, |live| {
                        live.private_connected = true;
                        live.force_reconcile = true;
                    });
                }
                Some(DeskPrivateEvent::Disconnected(reason)) => {
                    with_live(&lives, &target, |live| {
                        live.private_connected = false;
                        live.force_reconcile = true;
                    });
                    log::warn!("delivery {target} private updates degraded; falling back to REST: {reason}");
                }
                Some(DeskPrivateEvent::Assets(_)) => {}
                Some(DeskPrivateEvent::Events(page)) => {
                    let next = page
                        .next_after
                        .or_else(|| page.events.last().and_then(|event| event.event_id))
                        .or(page.last_event_id);
                    if let Some(next) = next {
                        let current = cursor.get();
                        if current.is_none_or(|current| next > current) {
                            cursor.set(Some(next));
                        }
                    }
                }
                Some(DeskPrivateEvent::OrderUpdate(update)) => {
                    let Some(sequence) = update.sequence else {
                        continue;
                    };
                    let terminal = update.remaining == Some(Decimal::ZERO)
                        || (matches!(
                            update.kind.as_deref(),
                            Some("cancelled" | "expired" | "rejected" | "fill")
                        ) && update.remaining.is_none_or(|remaining| remaining.is_zero()))
                        || matches!(
                            update.status.as_deref(),
                            Some("CANCELED" | "CANCELLED" | "EXPIRED" | "REJECTED" | "FILLED")
                        );
                    with_live(&lives, &target, |live| {
                        let Some(orders) = live.state.orders.as_mut() else {
                            return;
                        };
                        if terminal {
                            orders.items.retain(|entry| entry.order.sequence != sequence);
                        } else if let Some(remaining) = update.remaining {
                            for entry in &mut orders.items {
                                if entry.order.sequence == sequence {
                                    entry.order.volume = remaining.normalize().to_string();
                                }
                            }
                        }
                        orders.total = orders.items.len() as u64;
                    });
                }
                Some(DeskPrivateEvent::AccountUpdate(update)) => {
                    with_live(&lives, &target, |live| {
                        apply_delivery_account_update(live, &update);
                    });
                }
                Some(DeskPrivateEvent::Resync { reason }) => {
                    if reason == "tail" {
                        log::debug!("delivery {target} private stream started at retained tail");
                    } else {
                        with_live(&lives, &target, |live| {
                            live.force_reconcile = true;
                        });
                        cursor.set(None);
                        log::warn!("delivery {target} private resync requested ({reason}); reconciling over REST");
                    }
                }
                None => {
                    with_live(&lives, &target, |live| {
                        live.private_connected = false;
                        live.force_reconcile = true;
                    });
                    log::warn!("delivery {target} private stream ended; falling back to REST");
                    return;
                }
            }
        }
    }
}

async fn run_delivery_market_consumer(
    mut receiver: mpsc::Receiver<MarketDataEvent>,
    target: String,
    lives: SharedLives,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    return;
                }
            }
            event = receiver.recv() => match event {
                Some(event) => {
                    if matches!(event, MarketDataEvent::Connected) {
                        log::info!("delivery {target} market data WebSocket connected");
                    }
                    if matches!(event, MarketDataEvent::Disconnected(_)) {
                        log::warn!("delivery {target} market data degraded; falling back to REST state");
                    }
                    with_live(&lives, &target, |live| {
                        apply_delivery_market_event(live, &event);
                    });
                }
                None => {
                    with_live(&lives, &target, |live| {
                        live.market_connected = false;
                        live.force_reconcile = true;
                    });
                    log::warn!("delivery {target} market data stream ended; falling back to REST");
                    return;
                }
            }
        }
    }
}

pub struct DeliveryMarketMaker {
    config: DeliveryConfig,
    client: DeliveryClient,
    targets: Vec<String>,
    runtimes: HashMap<String, TargetRuntime>,
    depth: DepthMotion,
    cycles: u64,
    sequence: u64,
    lives: SharedLives,
    streams: HashMap<String, TargetStreams>,
    ws_root: Option<String>,
    market_ws_url: Option<String>,
}

impl DeliveryMarketMaker {
    pub fn new(config: DeliveryConfig, client: DeliveryClient) -> Self {
        let depth = DepthMotion::new(config.depth_levels.max(1), config.depth_size_jitter);
        let ws_root = ws_root_from_url(&config.rest_url).ok();
        let market_ws_url = if !config.ws_url.trim().is_empty() {
            Some(config.ws_url.trim().to_string())
        } else {
            ws_root.as_ref().map(|root| format!("{root}/md/ws"))
        };
        Self {
            config,
            client,
            targets: Vec::new(),
            runtimes: HashMap::new(),
            depth,
            cycles: 0,
            sequence: 0,
            lives: Arc::new(Mutex::new(HashMap::new())),
            streams: HashMap::new(),
            ws_root,
            market_ws_url,
        }
    }

    async fn sync_target_streams(&mut self) {
        let active: HashSet<String> = self.targets.iter().cloned().collect();
        let dead: Vec<String> = self
            .streams
            .iter()
            .filter(|(_, handle)| handle.tasks.iter().any(|task| task.is_finished()))
            .map(|(target, _)| target.clone())
            .collect();
        for target in dead {
            if let Some(handle) = self.streams.remove(&target) {
                let _ = handle.shutdown.send(true);
                for task in handle.tasks {
                    task.abort();
                }
            }
            log::warn!("delivery {target} stream task ended unexpectedly; restarting");
            with_live(&self.lives, &target, |live| {
                live.market_connected = false;
                live.private_connected = false;
                live.force_reconcile = true;
            });
        }
        let removed: Vec<String> = self
            .streams
            .keys()
            .filter(|target| !active.contains(*target))
            .cloned()
            .collect();
        for target in removed {
            if let Some(handle) = self.streams.remove(&target) {
                let _ = handle.shutdown.send(true);
                for task in handle.tasks {
                    task.abort();
                }
            }
            self.lives
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&target);
        }
        let missing: Vec<String> = self
            .targets
            .iter()
            .filter(|target| !self.streams.contains_key(*target))
            .cloned()
            .collect();
        for target in missing {
            let state = match self.client.state(&target, 5).await {
                Ok(state) => Some(state),
                Err(error) => {
                    log::warn!("delivery {target} initial REST state failed: {error:#}");
                    None
                }
            };
            with_live(&self.lives, &target, |live| {
                if let Some(state) = state {
                    live.state = state;
                    live.initialized = true;
                }
                live.force_reconcile = true;
            });
            let (Some(ws_root), Some(market_ws)) =
                (self.ws_root.clone(), self.market_ws_url.clone())
            else {
                continue;
            };
            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            let mut tasks = Vec::new();
            let (event_tx, event_rx) = mpsc::channel(512);
            let cursor = SharedEventCursor::default();
            let health = StreamHealth::default();
            tasks.push(tokio::spawn(run_desk_private_stream(
                ws_root,
                target.clone(),
                self.config.user_id,
                cursor.clone(),
                health,
                event_tx,
                shutdown_rx.clone(),
            )));
            tasks.push(tokio::spawn(run_delivery_private_consumer(
                event_rx,
                target.clone(),
                Arc::clone(&self.lives),
                cursor,
                shutdown_rx.clone(),
            )));
            let (market_tx, market_rx) = mpsc::channel(512);
            tasks.push(tokio::spawn(run_market_data_stream(
                market_ws,
                target.clone(),
                market_tx,
                shutdown_rx.clone(),
            )));
            tasks.push(tokio::spawn(run_delivery_market_consumer(
                market_rx,
                target.clone(),
                Arc::clone(&self.lives),
                shutdown_rx,
            )));
            self.streams.insert(
                target,
                TargetStreams {
                    shutdown: shutdown_tx,
                    tasks,
                },
            );
        }
    }

    fn stop_streams(&mut self) {
        for (_, handle) in self.streams.drain() {
            let _ = handle.shutdown.send(true);
            for task in handle.tasks {
                task.abort();
            }
        }
    }

    fn cache_put_order(
        &self,
        target: &str,
        side: DeliverySide,
        price: Decimal,
        quantity: Decimal,
        sequence: u64,
    ) {
        let user_id = self.config.user_id;
        with_live(&self.lives, target, |live| {
            let mut items = live
                .state
                .orders
                .take()
                .map(|orders| orders.items)
                .unwrap_or_default();
            items.retain(|entry| entry.order.sequence != sequence);
            items.push(DeskOrder {
                order: EngineOrder {
                    side: side.as_str().to_string(),
                    price: price.normalize().to_string(),
                    volume: quantity.normalize().to_string(),
                    sequence,
                    owner_id: Some(user_id),
                    timestamp: Some(now_ms()),
                },
            });
            let total = items.len() as u64;
            live.state.orders = Some(OrdersView { total, items });
        });
    }

    fn cache_remove_order(&self, target: &str, sequence: u64) {
        with_live(&self.lives, target, |live| {
            let Some(orders) = live.state.orders.as_mut() else {
                return;
            };
            orders
                .items
                .retain(|entry| entry.order.sequence != sequence);
            orders.total = orders.items.len() as u64;
        });
    }

    fn cache_replace_order(
        &self,
        target: &str,
        old_sequence: u64,
        side: DeliverySide,
        price: Decimal,
        quantity: Decimal,
        new_sequence: u64,
    ) {
        self.cache_remove_order(target, old_sequence);
        self.cache_put_order(target, side, price, quantity, new_sequence);
    }

    async fn refresh_targets(&mut self) -> Result<()> {
        match self.client.backends().await {
            Ok(backends) => {
                let targets = select_delivery_targets(&backends, &self.config.targets);
                if targets != self.targets {
                    log::info!(
                        "delivery targets updated: count={} targets={:?}",
                        targets.len(),
                        targets
                    );
                    self.targets = targets;
                    let active: HashSet<&str> = self.targets.iter().map(String::as_str).collect();
                    self.runtimes
                        .retain(|target, _| active.contains(target.as_str()));
                }
                Ok(())
            }
            Err(error) => {
                if self.targets.is_empty() && !self.config.targets.is_empty() {
                    self.targets = self.config.targets.clone();
                    log::warn!(
                        "delivery backend discovery failed ({error}); using DELIVERY_TARGETS={:?}",
                        self.targets
                    );
                    return Ok(());
                }
                Err(error).context("discover delivery targets")
            }
        }
    }

    async fn startup(&mut self) -> Result<()> {
        log::info!(
            "delivery market maker: url={} user={} targets={:?} trading_enabled={} leverage={} order_size={} max_position={} half_spread_bps={} inventory_skew_bps={} depth_levels={} level_step_bps={} level_size_growth={} depth_size_jitter={} depth_refresh_ms={} refresh_ms={}",
            self.config.rest_url,
            self.config.user_id,
            self.config.targets,
            self.config.trading_enabled,
            self.config.leverage,
            self.config.order_size,
            self.config.max_position,
            self.config.half_spread_bps,
            self.config.inventory_skew_bps,
            self.config.depth_levels,
            self.config.level_step_bps,
            self.config.level_size_growth,
            self.config.depth_size_jitter,
            self.config.depth_refresh_ms,
            self.config.refresh_ms
        );
        self.refresh_targets().await?;
        if !self.targets.is_empty() {
            log::info!(
                "delivery market maker discovered {} target(s): {:?}",
                self.targets.len(),
                self.targets
            );
        }
        if self.config.trading_enabled {
            self.sweep_all_orders("startup").await;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        self.sync_target_streams().await;
        Ok(())
    }

    async fn sweep_all_orders(&mut self, reason: &str) {
        for target in self.targets.clone() {
            let state = match self.client.state(&target, 20).await {
                Ok(state) => state,
                Err(error) => {
                    log::debug!("delivery sweep {reason} state {target} failed: {error}");
                    continue;
                }
            };
            let orders = state.open_orders(self.config.user_id);
            if orders.is_empty() {
                continue;
            }
            let _lock = match VenueWriteLock::acquire(
                default_venue_lock_path(&target),
                Duration::from_secs(10),
            )
            .await
            {
                Ok(lock) => lock,
                Err(error) => {
                    log::warn!("delivery {reason} sweep lock unavailable for {target}: {error:#}");
                    continue;
                }
            };
            log::info!(
                "delivery {reason} sweep cancelling {} order(s) on {target}",
                orders.len()
            );
            for order in orders {
                let Some(side) = DeliverySide::parse(&order.side) else {
                    continue;
                };
                let Ok(price) = order.price.trim().parse::<Decimal>() else {
                    continue;
                };
                let request_id = format!(
                    "delivery-mm-{reason}-cancel-{target}-{}-{}",
                    order.sequence,
                    now_ms()
                );
                match self
                    .client
                    .cancel(&target, side, price, order.sequence, &request_id)
                    .await
                {
                    Ok(outcome) => {
                        if let Some(error) = outcome.error {
                            log::warn!(
                                "delivery {reason} cancel {target} seq={} failed: {error}",
                                order.sequence
                            );
                        } else {
                            self.cache_remove_order(&target, order.sequence);
                        }
                    }
                    Err(error) if error.is_not_found() => {
                        self.cache_remove_order(&target, order.sequence);
                    }
                    Err(error) => log::warn!(
                        "delivery {reason} cancel {target} seq={} failed: {error}",
                        order.sequence
                    ),
                }
            }
            if let Some(runtime) = self.runtimes.get_mut(&target) {
                runtime.bid.clear();
                runtime.ask.clear();
            }
        }
    }

    async fn run(mut self) -> Result<()> {
        self.startup().await?;
        let mut tick = tokio::time::interval(Duration::from_millis(self.config.refresh_ms));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let shutdown = shutdown_signal();
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    log::info!("delivery market maker stopping");
                    self.stop_streams();
                    if self.config.trading_enabled {
                        self.sweep_all_orders("shutdown").await;
                    }
                    return Ok(());
                }
                _ = tick.tick() => {
                    self.cycles = self.cycles.saturating_add(1);
                    if self.cycles.is_multiple_of(self.config.reconcile_every) {
                        if let Err(error) = self.refresh_targets().await {
                            log::warn!("delivery target refresh failed: {error:#}");
                        }
                        self.sync_target_streams().await;
                    }
                    for target in self.targets.clone() {
                        self.step_with_recovery(&target).await;
                    }
                }
            }
        }
    }

    async fn step_with_recovery(&mut self, target: &str) {
        if self
            .runtimes
            .get(target)
            .and_then(|runtime| runtime.retry_at)
            .is_some_and(|retry_at| Instant::now() < retry_at)
        {
            return;
        }
        let lock = if self.config.trading_enabled {
            match VenueWriteLock::acquire(default_venue_lock_path(target), Duration::from_secs(10))
                .await
            {
                Ok(lock) => Some(lock),
                Err(error) => {
                    self.record_cycle_failure(target, error);
                    return;
                }
            }
        } else {
            None
        };
        let result = self.step_target(target).await;
        drop(lock);
        match result {
            Ok(stats) => {
                if let Some(runtime) = self.runtimes.get_mut(target) {
                    runtime.failures = 0;
                    runtime.retry_at = None;
                }
                self.log_summary(target, &stats);
            }
            Err(error) => self.record_cycle_failure(target, error),
        }
    }

    fn record_cycle_failure(&mut self, target: &str, error: anyhow::Error) {
        let runtime = self.runtimes.entry(target.to_string()).or_default();
        runtime.failures = runtime.failures.saturating_add(1);
        let exponent = runtime.failures.saturating_sub(1).min(10);
        let delay_ms = self
            .config
            .recovery_initial_ms
            .saturating_mul(1u64 << exponent)
            .min(self.config.recovery_max_ms);
        runtime.retry_at = Some(Instant::now() + Duration::from_millis(delay_ms));
        let now = Instant::now();
        let due = runtime
            .last_warn
            .is_none_or(|at| now.saturating_duration_since(at) >= Duration::from_secs(30));
        if due {
            let suppressed = runtime.suppressed_warns;
            runtime.suppressed_warns = 0;
            runtime.last_warn = Some(now);
            log::warn!(
                "delivery {target} cycle failed (retrying in {delay_ms}ms, suppressed={suppressed}): {error:#}"
            );
        } else {
            runtime.suppressed_warns = runtime.suppressed_warns.saturating_add(1);
        }
    }

    fn log_summary(&mut self, target: &str, stats: &StepStats) {
        let summary = stats.plan.as_ref().map(|plan| {
            format!(
                "target={target} fair={} reservation={} bids={} asks={}",
                plan.fair_price.normalize(),
                plan.reservation_price.normalize(),
                ladder_summary(&stats.bids),
                ladder_summary(&stats.asks),
            )
        });
        let (changed, due) = {
            let runtime = self.runtimes.entry(target.to_string()).or_default();
            let changed = runtime.last_summary != summary;
            if changed {
                runtime.last_summary = summary.clone();
            }
            let due = runtime
                .last_summary_log
                .is_none_or(|at| at.elapsed() >= Duration::from_secs(60));
            if due {
                runtime.last_summary_log = Some(Instant::now());
            }
            (changed, due)
        };
        let Some(summary) = &summary else {
            return;
        };
        if changed && !due {
            log::debug!(
                "delivery ladder {summary} actions={} trading_enabled={}",
                stats.actions,
                self.config.trading_enabled
            );
        }
        if due {
            log::info!(
                "delivery ladder {summary} actions={} trading_enabled={}",
                stats.actions,
                self.config.trading_enabled
            );
        }
    }

    async fn step_target(&mut self, target: &str) -> Result<StepStats> {
        let cached = live_value(&self.lives, target);
        let reconcile_cycle = self.cycles.is_multiple_of(self.config.reconcile_every);
        let need_rest = !cached.initialized
            || !cached.streams_ready()
            || cached.force_reconcile
            || reconcile_cycle;
        let state = if need_rest {
            match self.client.state(target, 5).await {
                Ok(state) => {
                    with_live(&self.lives, target, |live| {
                        live.state = state.clone();
                        live.initialized = true;
                        live.force_reconcile = false;
                    });
                    state
                }
                Err(error) => {
                    if cached.initialized && cached.streams_ready() {
                        log::warn!(
                            "delivery {target} REST state unavailable ({error:#}); using live WS state"
                        );
                        cached.state
                    } else {
                        return Err(error)
                            .with_context(|| format!("read delivery state for {target}"));
                    }
                }
            }
        } else {
            cached.state
        };
        let levels = self.config.depth_levels;
        self.runtimes
            .entry(target.to_string())
            .or_default()
            .ensure_levels(levels);
        let mut stats = StepStats::default();
        let trading_enabled = self.config.trading_enabled;
        if trading_enabled {
            for side in [DeliverySide::Buy, DeliverySide::Sell] {
                for level in 0..levels {
                    self.resolve_pending(target, side, level).await?;
                }
            }

            let own = state.open_orders(self.config.user_id);
            let own_buy: Vec<_> = own
                .iter()
                .filter(|order| DeliverySide::parse(&order.side) == Some(DeliverySide::Buy))
                .cloned()
                .collect();
            let own_sell: Vec<_> = own
                .iter()
                .filter(|order| DeliverySide::parse(&order.side) == Some(DeliverySide::Sell))
                .cloned()
                .collect();
            stats.actions += self
                .reconcile_side(target, DeliverySide::Buy, own_buy)
                .await?;
            stats.actions += self
                .reconcile_side(target, DeliverySide::Sell, own_sell)
                .await?;
        }

        let backend = &state.backend;
        let now = now_ms();
        let cutoff_expired = backend
            .cutoff_time()
            .is_some_and(|cutoff| now.saturating_add(self.config.cutoff_buffer_ms) >= cutoff);
        let mark = state.mark().or_else(|| {
            let bid = state.best_bid();
            let ask = state.best_ask();
            if bid > Decimal::ZERO && ask > Decimal::ZERO {
                Some((bid + ask) / Decimal::TWO)
            } else if bid > Decimal::ZERO {
                Some(bid)
            } else if ask > Decimal::ZERO {
                Some(ask)
            } else {
                state.last_trade()
            }
        });
        let mark_age_ok = state
            .mark_timestamp_ms()
            .is_none_or(|timestamp| now.saturating_sub(timestamp) <= self.config.mark_max_age_ms);

        let mark_suspect = if let Some(current) = mark {
            let runtime = self.runtimes.entry(target.to_string()).or_default();
            let prev = runtime.last_mark;
            let prev_at = runtime.last_mark_at;
            let comparable = prev.is_some_and(|previous| previous > Decimal::ZERO)
                && prev_at.is_some_and(|at| at.elapsed() <= Duration::from_secs(60));
            if comparable && let (Some(previous), Some(current_value)) = (prev, Some(current)) {
                let jump_bps = mark_jump_bps(previous, current_value).unwrap_or(Decimal::ZERO);
                if jump_bps > self.config.max_mark_jump_bps {
                    if runtime
                        .last_mark_warn
                        .is_none_or(|at| at.elapsed() >= Duration::from_secs(30))
                    {
                        let suppressed = runtime.suppressed_mark_warns;
                        runtime.suppressed_mark_warns = 0;
                        runtime.last_mark_warn = Some(Instant::now());
                        log::warn!(
                            "delivery {target}: suspicious mark swing {} -> {} ({} bps > {} bps); pausing quotes",
                            previous,
                            current_value,
                            jump_bps.round_dp(1),
                            self.config.max_mark_jump_bps
                        );
                        log::debug!("delivery {target}: suppressed {suppressed} mark warnings");
                    } else {
                        runtime.suppressed_mark_warns =
                            runtime.suppressed_mark_warns.saturating_add(1);
                    }
                    true
                } else {
                    runtime.last_mark = Some(current_value);
                    runtime.last_mark_at = Some(Instant::now());
                    false
                }
            } else {
                runtime.last_mark = Some(current);
                runtime.last_mark_at = Some(Instant::now());
                false
            }
        } else {
            false
        };

        let mut desired_bids = Vec::new();
        let mut desired_asks = Vec::new();
        let can_quote = backend.is_trading() && !cutoff_expired;
        if can_quote {
            if mark_suspect {
                log::debug!(
                    "delivery {target}: suspect mark swing; cancelling quotes until the mark normalizes"
                );
            } else if !mark_age_ok || mark.is_none() {
                log::debug!("delivery {target}: stale or missing mark; cancelling quotes");
            } else if let (Some(mark_price), Some(tick), Some(lot)) =
                (mark, state.price_tick(), state.quantity_step())
            {
                let position = state.position();
                let best_bid = state.best_bid();
                let best_ask = state.best_ask();
                self.depth.refresh_if_due(
                    levels,
                    self.config.depth_size_jitter,
                    self.config.depth_refresh_ms,
                );
                let ladder_config = self.config.ladder_config();
                if let Some(plan) = plan_delivery_quotes(
                    mark_price,
                    position,
                    tick,
                    lot,
                    &ladder_config,
                    best_bid,
                    best_ask,
                    self.depth.scales(),
                ) {
                    desired_bids = plan.bids.clone();
                    desired_asks = plan.asks.clone();
                    stats.bids = desired_bids.clone();
                    stats.asks = desired_asks.clone();
                    stats.plan = Some(plan);
                }
            }
        } else if cutoff_expired {
            log::debug!("delivery {target}: inside pre-expiry cutoff; cancelling quotes");
        } else if !backend.is_trading() {
            log::debug!(
                "delivery {target}: phase={} status={}; cancelling quotes",
                backend.phase,
                backend.trading_status
            );
        }

        if trading_enabled {
            let mut placements = Vec::new();
            for level in 0..levels {
                stats.actions += self
                    .sync_side(
                        target,
                        DeliverySide::Buy,
                        level,
                        desired_bids.get(level).cloned(),
                        &mut placements,
                    )
                    .await?;
            }
            for level in 0..levels {
                stats.actions += self
                    .sync_side(
                        target,
                        DeliverySide::Sell,
                        level,
                        desired_asks.get(level).cloned(),
                        &mut placements,
                    )
                    .await?;
            }
            stats.actions += self.submit_placements(target, placements).await?;
        }
        Ok(stats)
    }

    async fn resolve_pending(
        &mut self,
        target: &str,
        side: DeliverySide,
        level: usize,
    ) -> Result<()> {
        let pending = self
            .runtimes
            .get(target)
            .and_then(|runtime| runtime.slot(side, level))
            .and_then(|state| state.pending.clone());
        let Some(pending) = pending else {
            return Ok(());
        };
        match self.client.order_status(&pending.intent_id, target).await {
            Ok(status) => {
                let normalized = normalized_state(&status.state);
                if is_terminal(&normalized) || is_rejected(&normalized) {
                    if let Some(runtime) = self.runtimes.get_mut(target)
                        && let Some(state) = runtime.slot_mut(side, level)
                    {
                        state.pending = None;
                        state.live = None;
                    }
                } else if let Some(sequence) = status.engine_sequence
                    && !status.amend_pending
                    && !status.cancel_pending
                {
                    let runtime = self.runtimes.entry(target.to_string()).or_default();
                    runtime.ensure_levels(self.config.depth_levels);
                    if let Some(state) = runtime.slot_mut(side, level) {
                        state.pending = None;
                        state.live = Some(LiveQuote {
                            price: pending.price,
                            quantity: pending.quantity,
                            sequence,
                        });
                    }
                    self.cache_put_order(target, side, pending.price, pending.quantity, sequence);
                } else if pending.created.elapsed() >= Duration::from_secs(10) {
                    log::warn!(
                        "delivery {target} {} level={} pending intent {} timed out; resyncing",
                        side.as_str(),
                        level + 1,
                        pending.intent_id
                    );
                    if let Some(runtime) = self.runtimes.get_mut(target)
                        && let Some(state) = runtime.slot_mut(side, level)
                    {
                        state.pending = None;
                        state.live = None;
                    }
                }
            }
            Err(error) if error.is_not_found() => {
                if let Some(runtime) = self.runtimes.get_mut(target)
                    && let Some(state) = runtime.slot_mut(side, level)
                {
                    state.pending = None;
                    state.live = None;
                }
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    async fn reconcile_side(
        &mut self,
        target: &str,
        side: DeliverySide,
        mut own_orders: Vec<super::model::EngineOrder>,
    ) -> Result<usize> {
        let levels = self.config.depth_levels;
        if let Some(runtime) = self.runtimes.get_mut(target) {
            runtime.ensure_levels(levels);
        }
        let has_pending = self
            .runtimes
            .get(target)
            .is_some_and(|runtime| runtime.has_pending(side));

        for level in 0..levels {
            let live_sequence = self
                .runtimes
                .get(target)
                .and_then(|runtime| runtime.slot(side, level))
                .and_then(|state| state.live.as_ref())
                .map(|live| live.sequence);
            let Some(live_sequence) = live_sequence else {
                continue;
            };
            if let Some(index) = own_orders
                .iter()
                .position(|order| order.sequence == live_sequence)
            {
                let order = own_orders.remove(index);
                if let (Ok(price), Ok(quantity)) = (
                    order.price.trim().parse::<Decimal>(),
                    order.volume.trim().parse::<Decimal>(),
                ) && let Some(live) = self
                    .runtimes
                    .get_mut(target)
                    .and_then(|runtime| runtime.slot_mut(side, level))
                    .and_then(|state| state.live.as_mut())
                {
                    live.price = price;
                    live.quantity = quantity;
                }
            } else if let Some(runtime) = self.runtimes.get_mut(target)
                && let Some(state) = runtime.slot_mut(side, level)
            {
                state.live = None;
            }
        }

        if !has_pending {
            for level in 0..levels {
                let free = self
                    .runtimes
                    .get(target)
                    .and_then(|runtime| runtime.slot(side, level))
                    .is_some_and(|state| state.live.is_none() && state.pending.is_none());
                if !free || own_orders.is_empty() {
                    continue;
                }
                let order = own_orders.remove(0);
                if let (Ok(price), Ok(quantity)) = (
                    order.price.trim().parse::<Decimal>(),
                    order.volume.trim().parse::<Decimal>(),
                ) {
                    let runtime = self.runtimes.entry(target.to_string()).or_default();
                    runtime.ensure_levels(levels);
                    if let Some(state) = runtime.slot_mut(side, level) {
                        state.live = Some(LiveQuote {
                            price,
                            quantity,
                            sequence: order.sequence,
                        });
                    }
                    log::debug!(
                        "delivery {target} adopted untracked {} order level={} seq={} {}x{}",
                        side.as_str(),
                        level + 1,
                        order.sequence,
                        quantity.normalize(),
                        price.normalize()
                    );
                }
            }
        }

        let mut actions = 0;
        if !has_pending {
            for order in own_orders {
                let Ok(price) = order.price.trim().parse::<Decimal>() else {
                    continue;
                };
                let request_id = format!(
                    "delivery-mm-orphan-cancel-{target}-{}-{}",
                    order.sequence,
                    now_ms()
                );
                match self
                    .client
                    .cancel(target, side, price, order.sequence, &request_id)
                    .await
                {
                    Ok(outcome) => {
                        actions += 1;
                        match outcome.outcome {
                            OrderStateOutcome::Pending { .. } => {
                                log::debug!(
                                    "delivery {target} extra {} order seq={} cancel pending",
                                    side.as_str(),
                                    order.sequence
                                );
                            }
                            _ => {
                                if let Some(error) = outcome.error
                                    && !error.contains("order_not_found")
                                    && !error.contains("terminal")
                                {
                                    return Err(anyhow::anyhow!(
                                        "delivery cancel {target} extra order failed: {error}"
                                    ));
                                }
                                self.cache_remove_order(target, order.sequence);
                                log::debug!(
                                    "delivery {target} cancelled extra {} order seq={} @ {}",
                                    side.as_str(),
                                    order.sequence,
                                    price.normalize()
                                );
                            }
                        }
                    }
                    Err(error) if error.is_not_found() => {
                        self.cache_remove_order(target, order.sequence);
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Ok(actions)
    }

    async fn submit_placements(
        &mut self,
        target: &str,
        placements: Vec<(DeliverySide, usize, QuoteLevel)>,
    ) -> Result<usize> {
        if placements.is_empty() {
            return Ok(0);
        }
        let orders: Vec<BatchOrder> = placements
            .iter()
            .map(|(side, _, desired)| BatchOrder {
                side: *side,
                price: desired.price,
                volume: desired.quantity,
                leverage: self.config.leverage,
                reduce_only: false,
                post_only: true,
                client_order_id: self.next_request_id("order", target, *side),
            })
            .collect();
        let outcomes = match self.client.place_batch(target, &orders).await {
            Ok(outcomes) => outcomes,
            Err(error) if error.is_retryable_halt() => return Err(error.into()),
            Err(error) => return Err(error.into()),
        };
        let mut actions = 0;
        let mut first_error = None;
        for ((side, level, desired), outcome) in placements.into_iter().zip(outcomes) {
            if let Some(error) = outcome.error {
                if first_error.is_none() {
                    first_error = Some(format!("delivery place {target} failed: {error}"));
                }
                continue;
            }
            match outcome.outcome {
                OrderStateOutcome::Active { sequence, .. } => {
                    if let Some(runtime) = self.runtimes.get_mut(target)
                        && let Some(state) = runtime.slot_mut(side, level)
                    {
                        state.live = Some(LiveQuote {
                            price: desired.price,
                            quantity: desired.quantity,
                            sequence,
                        });
                    }
                    log::debug!(
                        "delivery {target} placed {} level={} {} @ {} seq={}",
                        side.as_str(),
                        level + 1,
                        desired.quantity.normalize(),
                        desired.price.normalize(),
                        sequence
                    );
                    self.cache_put_order(target, side, desired.price, desired.quantity, sequence);
                    actions += 1;
                }
                OrderStateOutcome::Terminal { state } => {
                    if normalized_state(&state) == "filled" {
                        actions += 1;
                        continue;
                    }
                    if first_error.is_none() {
                        first_error =
                            Some(format!("delivery place {target} rejected state={state}"));
                    }
                }
                OrderStateOutcome::Pending { intent_id, state } => {
                    if let Some(runtime) = self.runtimes.get_mut(target)
                        && let Some(slot) = runtime.slot_mut(side, level)
                    {
                        slot.pending = Some(PendingQuote {
                            intent_id,
                            price: desired.price,
                            quantity: desired.quantity,
                            created: Instant::now(),
                        });
                    }
                    log::debug!(
                        "delivery {target} {} level={} place pending state={state}",
                        side.as_str(),
                        level + 1
                    );
                    actions += 1;
                }
            }
        }
        if let Some(error) = first_error {
            return Err(anyhow::anyhow!(error));
        }
        Ok(actions)
    }

    async fn sync_side(
        &mut self,
        target: &str,
        side: DeliverySide,
        level: usize,
        desired: Option<QuoteLevel>,
        placements: &mut Vec<(DeliverySide, usize, QuoteLevel)>,
    ) -> Result<usize> {
        let slot_state = self
            .runtimes
            .get(target)
            .and_then(|runtime| runtime.slot(side, level));
        let Some(slot_state) = slot_state else {
            return Ok(0);
        };
        if slot_state.pending.is_some() {
            return Ok(0);
        }
        let live = slot_state.live.clone();
        match (live, desired) {
            (None, None) => Ok(0),
            (Some(live), Some(desired)) => {
                if live.price == desired.price && live.quantity == desired.quantity {
                    return Ok(0);
                }
                let request_id = self.next_request_id("amend", target, side);
                let outcome = match self
                    .client
                    .amend(
                        target,
                        side,
                        live.price,
                        live.sequence,
                        desired.price,
                        desired.quantity,
                        &request_id,
                    )
                    .await
                {
                    Ok(outcome) => outcome,
                    Err(error) if error.is_amend_pending() => {
                        log::debug!(
                            "delivery {target} {} level={} amend still pending seq={}",
                            side.as_str(),
                            level + 1,
                            live.sequence
                        );
                        return Ok(0);
                    }
                    Err(error) if error.is_not_found() => {
                        if let Some(runtime) = self.runtimes.get_mut(target)
                            && let Some(state) = runtime.slot_mut(side, level)
                        {
                            state.live = None;
                        }
                        self.cache_remove_order(target, live.sequence);
                        return Ok(1);
                    }
                    Err(error) => return Err(error.into()),
                };
                if let Some(error) = outcome.error {
                    if error.contains("amend_pending") {
                        log::debug!(
                            "delivery {target} {} level={} amend pending seq={}",
                            side.as_str(),
                            level + 1,
                            live.sequence
                        );
                        return Ok(0);
                    }
                    if error.contains("order_not_found") || error.contains("terminal") {
                        if let Some(runtime) = self.runtimes.get_mut(target)
                            && let Some(state) = runtime.slot_mut(side, level)
                        {
                            state.live = None;
                        }
                        self.cache_remove_order(target, live.sequence);
                        return Ok(1);
                    }
                    if is_rejected(&error) || error.contains("amend_rejected") {
                        if let Some(runtime) = self.runtimes.get_mut(target)
                            && let Some(state) = runtime.slot_mut(side, level)
                        {
                            state.live = None;
                        }
                        self.cache_remove_order(target, live.sequence);
                        log::warn!(
                            "delivery amend {target} {} level={} seq={} rejected: {error}; resyncing",
                            side.as_str(),
                            level + 1,
                            live.sequence
                        );
                        return Ok(1);
                    }
                    return Err(anyhow::anyhow!("delivery amend {target} failed: {error}"));
                }
                match outcome.outcome {
                    OrderStateOutcome::Active { sequence, .. } => {
                        if let Some(runtime) = self.runtimes.get_mut(target)
                            && let Some(state) = runtime.slot_mut(side, level)
                        {
                            state.live = Some(LiveQuote {
                                price: desired.price,
                                quantity: desired.quantity,
                                sequence,
                            });
                        }
                        self.cache_replace_order(
                            target,
                            live.sequence,
                            side,
                            desired.price,
                            desired.quantity,
                            sequence,
                        );
                        log::debug!(
                            "delivery {target} amended {} level={} {} @ {} seq={}",
                            side.as_str(),
                            level + 1,
                            desired.quantity.normalize(),
                            desired.price.normalize(),
                            sequence
                        );
                        Ok(1)
                    }
                    OrderStateOutcome::Terminal { state } => {
                        if let Some(runtime) = self.runtimes.get_mut(target)
                            && let Some(slot) = runtime.slot_mut(side, level)
                        {
                            slot.live = None;
                        }
                        self.cache_remove_order(target, live.sequence);
                        if normalized_state(&state) == "filled" {
                            return Ok(1);
                        }
                        log::warn!(
                            "delivery amend {target} {} level={} seq={} ended in state {state}; resyncing",
                            side.as_str(),
                            level + 1,
                            live.sequence
                        );
                        Ok(1)
                    }
                    OrderStateOutcome::Pending { intent_id, state } => {
                        if let Some(runtime) = self.runtimes.get_mut(target)
                            && let Some(slot) = runtime.slot_mut(side, level)
                        {
                            slot.live = None;
                            slot.pending = Some(PendingQuote {
                                intent_id,
                                price: desired.price,
                                quantity: desired.quantity,
                                created: Instant::now(),
                            });
                        }
                        self.cache_remove_order(target, live.sequence);
                        log::debug!(
                            "delivery {target} {} level={} amend pending state={state}",
                            side.as_str(),
                            level + 1
                        );
                        Ok(1)
                    }
                }
            }
            (None, Some(desired)) => {
                placements.push((side, level, desired));
                Ok(0)
            }
            (Some(live), None) => {
                let request_id = self.next_request_id("cancel", target, side);
                match self
                    .client
                    .cancel(target, side, live.price, live.sequence, &request_id)
                    .await
                {
                    Ok(outcome) => {
                        if let Some(error) = outcome.error
                            && !error.contains("order_not_found")
                            && !error.contains("terminal")
                        {
                            return Err(anyhow::anyhow!(
                                "delivery cancel {target} failed: {error}"
                            ));
                        }
                        if let OrderStateOutcome::Pending { .. } = outcome.outcome {
                            log::debug!(
                                "delivery {target} cancel pending {} order level={} seq={}",
                                side.as_str(),
                                level + 1,
                                live.sequence
                            );
                            return Ok(1);
                        }
                    }
                    Err(error) if error.is_not_found() => {}
                    Err(error) => return Err(error.into()),
                }
                if let Some(runtime) = self.runtimes.get_mut(target)
                    && let Some(state) = runtime.slot_mut(side, level)
                {
                    state.live = None;
                }
                self.cache_remove_order(target, live.sequence);
                log::debug!(
                    "delivery {target} cancelled {} order level={} seq={} @ {}",
                    side.as_str(),
                    level + 1,
                    live.sequence,
                    live.price.normalize()
                );
                Ok(1)
            }
        }
    }

    fn next_request_id(&mut self, kind: &str, target: &str, side: DeliverySide) -> String {
        self.sequence = self.sequence.saturating_add(1);
        format!(
            "delivery-mm-{kind}-{target}-{}-{}-{}",
            side.as_str().to_ascii_lowercase(),
            now_ms(),
            self.sequence
        )
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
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

pub async fn run() -> Result<()> {
    let config = DeliveryConfig::from_env()?;
    let client = DeliveryClient::new(&config.rest_url, config.user_id, config.wait_ms)?;
    DeliveryMarketMaker::new(config, client).run().await
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::super::model::{DeliveryState, TargetInfo};
    use super::*;

    fn ladder_config(levels: usize) -> DeliveryLadderConfig {
        DeliveryLadderConfig {
            order_size: dec!(2),
            max_position: dec!(10),
            half_spread_bps: dec!(2),
            inventory_skew_bps: dec!(5),
            depth_levels: levels,
            level_step_bps: dec!(2),
            level_size_growth: dec!(1.35),
        }
    }

    fn plan_with(
        config: &DeliveryLadderConfig,
        scales: &DepthScales,
        position: Decimal,
        best_bid: Decimal,
        best_ask: Decimal,
    ) -> Option<QuotePlan> {
        plan_delivery_quotes(
            dec!(45000),
            position,
            dec!(0.1),
            dec!(1),
            config,
            best_bid,
            best_ask,
            scales,
        )
    }

    fn plan(position: Decimal, best_bid: Decimal, best_ask: Decimal) -> Option<QuotePlan> {
        let config = ladder_config(1);
        let scales = DepthScales::identity(config.depth_levels);
        plan_with(&config, &scales, position, best_bid, best_ask)
    }

    #[test]
    fn delivery_quotes_are_rounded_and_skewed() {
        let flat = plan(Decimal::ZERO, dec!(0), dec!(0)).unwrap();
        let flat_bid = flat.bids.first().unwrap();
        let flat_ask = flat.asks.first().unwrap();
        assert_eq!(flat_bid.price, dec!(44991.0));
        assert_eq!(flat_ask.price, dec!(45009.0));
        assert_eq!(flat_bid.quantity, dec!(2));
        assert_eq!(flat_ask.quantity, dec!(2));

        let long = plan(dec!(5), dec!(0), dec!(0)).unwrap();
        assert!(long.reservation_price < flat.reservation_price);
        assert!(long.bids.first().unwrap().price < flat_bid.price);
        assert!(long.asks.first().unwrap().price < flat_ask.price);

        let short = plan(dec!(-5), dec!(0), dec!(0)).unwrap();
        assert!(short.reservation_price > flat.reservation_price);
    }

    #[test]
    fn delivery_quotes_do_not_cross_live_book() {
        let bid_plan = plan(Decimal::ZERO, dec!(0), dec!(44990)).unwrap();
        assert!(bid_plan.bids.first().unwrap().price < dec!(44990));
        assert_eq!(bid_plan.bids.first().unwrap().price, dec!(44989.9));

        let ask_plan = plan(Decimal::ZERO, dec!(45012), dec!(0)).unwrap();
        let ask = ask_plan.asks.first().unwrap();
        assert!(ask.price > dec!(45012));
        assert_eq!(ask.price, dec!(45012.1));
    }

    #[test]
    fn delivery_quotes_cap_inventory_and_lot_size() {
        let near_long = plan(dec!(9.5), dec!(0), dec!(0)).unwrap();
        assert!(near_long.bids.is_empty());
        assert_eq!(near_long.asks.first().unwrap().quantity, dec!(2));

        let near_short = plan(dec!(-9.5), dec!(0), dec!(0)).unwrap();
        assert!(near_short.asks.is_empty());
        assert_eq!(near_short.bids.first().unwrap().quantity, dec!(2));

        let config = plan(Decimal::ZERO, dec!(0), dec!(0)).unwrap();
        assert!(!config.bids.is_empty());
        let mut ask_only = plan(Decimal::ZERO, dec!(0), dec!(0)).unwrap();
        ask_only.bids.clear();
        assert!(!ask_only.asks.is_empty());
    }

    #[test]
    fn delivery_quotes_build_multi_level_depth_with_capacity_cap() {
        let mut config = ladder_config(5);
        config.order_size = dec!(1);
        config.max_position = dec!(20);
        let scales = DepthScales::identity(config.depth_levels);
        let plan = plan_with(&config, &scales, Decimal::ZERO, dec!(0), dec!(0)).unwrap();
        assert_eq!(plan.bids.len(), 5);
        assert_eq!(plan.asks.len(), 5);
        assert_eq!(plan.bids[0].price, dec!(44991.0));
        assert_eq!(plan.asks[0].price, dec!(45009.0));
        for pair in plan.bids.windows(2) {
            assert!(pair[1].price < pair[0].price);
            assert!(pair[1].quantity >= pair[0].quantity);
        }
        for pair in plan.asks.windows(2) {
            assert!(pair[1].price > pair[0].price);
            assert!(pair[1].quantity >= pair[0].quantity);
        }
        assert!(plan.bids.iter().map(|l| l.quantity).sum::<Decimal>() <= dec!(20));
        assert!(plan.asks.iter().map(|l| l.quantity).sum::<Decimal>() <= dec!(20));

        // Deep levels stop at the remaining position capacity.
        let capped = plan_with(&config, &scales, dec!(16), dec!(0), dec!(0)).unwrap();
        assert_eq!(
            capped.bids.iter().map(|l| l.quantity).sum::<Decimal>(),
            dec!(4)
        );
        assert!(capped.bids.len() <= 4);

        // Deep levels stay inside the live best opposite quote.
        let crossed = plan_with(&config, &scales, Decimal::ZERO, dec!(0), dec!(44991.5)).unwrap();
        assert!(crossed.bids.iter().all(|level| level.price < dec!(44991.5)));
    }

    #[test]
    fn delivery_mark_jump_guard_detects_mock_index_spikes() {
        let normal = mark_jump_bps(dec!(45011.9), dec!(45048.7)).unwrap();
        assert!(normal > Decimal::ZERO && normal < dec!(100));
        assert!(mark_jump_bps(dec!(45011.9), dec!(60000)).unwrap() > dec!(1000));
        assert!(mark_jump_bps(dec!(1480.48), dec!(3000)).unwrap() > dec!(1000));
        assert!(mark_jump_bps(dec!(1480.48), dec!(1483)).unwrap() < dec!(100));
        assert!(mark_jump_bps(Decimal::ZERO, dec!(100)).is_none());
        assert!(mark_jump_bps(dec!(100), dec!(0)).is_none());
    }

    #[test]
    fn delivery_target_selection_filters_and_dedups() {
        let backends = BackendsResponse {
            targets: vec![
                TargetInfo {
                    id: "btcusd-261225".into(),
                    product: "delivery".into(),
                    ..Default::default()
                },
                TargetInfo {
                    id: "btcusd-261225".into(),
                    product: "delivery".into(),
                    ..Default::default()
                },
                TargetInfo {
                    id: "ethusd-261225".into(),
                    product: "delivery".into(),
                    ..Default::default()
                },
                TargetInfo {
                    id: "gbpusd".into(),
                    product: "spot".into(),
                    ..Default::default()
                },
            ],
        };
        assert_eq!(
            select_delivery_targets(&backends, &[]),
            vec!["btcusd-261225", "ethusd-261225"]
        );
        assert_eq!(
            select_delivery_targets(&backends, &["ethusd-261225".into()]),
            vec!["ethusd-261225"]
        );
    }

    #[test]
    fn delivery_state_parses_mixed_snake_and_camel_fields() {
        let state: DeliveryState = serde_json::from_value(serde_json::json!({
            "backend": {
                "id": "btcusd-261225",
                "symbol": "BTCUSD-261225",
                "product": "delivery",
                "phase": "trading",
                "tradingStatus": "TRADING",
                "price_tick": "0.1",
                "quantity_step": "1",
                "delivery_contract": 1,
                "delivery_display_alias": "BTCUSD_QUARTER",
                "delivery_last_trade_ts": 1798185600000_i64,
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
                    "asks": [{"price": "45004", "volume": "1"}]
                }
            },
            "perp": {
                "instrument": 1,
                "mark": {"index": "44992.73", "mark": "44992.73", "timestamp_ms": 1797862807171_i64},
                "positions": [
                    {"position": {"instrument": 1, "size": "-1", "entry_price": "45000", "state": "Open"}},
                    {"position": {"instrument": 2, "size": "5", "entry_price": "44000", "state": "Open"}}
                ],
                "account": {"available": "0.999", "held": "0.001"}
            }
        }))
        .unwrap();
        assert!(state.backend.is_trading());
        assert_eq!(state.backend.cutoff_time(), Some(1798185000000));
        assert_eq!(state.mark(), Some(dec!(44992.73)));
        assert_eq!(state.price_tick(), Some(dec!(0.1)));
        assert_eq!(state.quantity_step(), Some(dec!(1)));
        assert_eq!(state.position(), dec!(-1));
        assert_eq!(state.account_available(), dec!(0.999));
        assert_eq!(state.best_bid(), dec!(44985.9));
        assert_eq!(state.best_ask(), dec!(45004));
    }

    #[test]
    fn delivery_private_and_market_updates_refresh_live_state() {
        let mut live = DeliveryTargetLive {
            initialized: true,
            ..Default::default()
        };
        live.state.perp = Some(PerpState {
            instrument: Some(7),
            ..Default::default()
        });
        let account: AccountUpdate = serde_json::from_value(serde_json::json!({
            "e": "ACCOUNT_UPDATE",
            "acct": {"available": "9.5", "held": "0.5"},
            "mark": {"mark": "45000.5", "index": "44999.5", "timestampMs": 1234},
            "a": {
                "P": [
                    {"s": "btcusd-270326", "pa": "-2", "i": 7},
                    {"s": "btcusd-270326", "pa": "0", "i": 8}
                ]
            }
        }))
        .unwrap();
        apply_delivery_account_update(&mut live, &account);
        assert_eq!(live.state.account_available(), dec!(9.5));
        assert_eq!(live.state.position(), dec!(-2));
        assert_eq!(live.state.mark(), Some(dec!(45000.5)));
        assert_eq!(live.state.mark_timestamp_ms(), Some(1234));

        apply_delivery_market_event(
            &mut live,
            &MarketDataEvent::Quote(BookTicker {
                event_time_ms: Some(1),
                update_id: 1,
                bid_price: "44990.0".into(),
                bid_quantity: "2".into(),
                ask_price: "45010.0".into(),
                ask_quantity: "3".into(),
            }),
        );
        apply_delivery_market_event(
            &mut live,
            &MarketDataEvent::Trade(TradeEvent {
                event_time_ms: Some(2),
                symbol: "btcusd-270326".into(),
                ordinal: None,
                log_index: None,
                price: "45001.0".into(),
                quantity: "1".into(),
                trade_time_ms: None,
                buyer_is_maker: false,
            }),
        );
        apply_delivery_market_event(
            &mut live,
            &MarketDataEvent::MarkPrice(MarkPriceEvent {
                event_time_ms: Some(5678),
                symbol: "btcusd-270326".into(),
                mark_price: "45020.0".into(),
                index_price: Some("45019.0".into()),
                funding_rate: None,
                next_funding_ms: None,
                healthy: Some(true),
            }),
        );
        assert_eq!(live.state.best_bid(), dec!(44990));
        assert_eq!(live.state.best_ask(), dec!(45010));
        assert_eq!(live.state.last_trade(), Some(dec!(45001)));
        assert_eq!(live.state.mark(), Some(dec!(45020)));
        assert_eq!(live.state.mark_timestamp_ms(), Some(5678));
    }
}
