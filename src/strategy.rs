use std::{
    collections::HashMap,
    fmt::Debug,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use nautilus_common::{actor::DataActor, timer::TimeEvent};
use nautilus_core::DurationNanos;
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, TimeInForce},
    events::{
        OrderAccepted, OrderCancelRejected, OrderCanceled, OrderExpired, OrderFilled,
        OrderModifyDenied, OrderModifyRejected, OrderRejected, OrderUpdated,
    },
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    types::{Price, Quantity},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};
use rust_decimal::Decimal;

use crate::{
    quoting::{
        AccountSnapshot, DepthScales, QuoteConfig, QuoteDecision, QuoteTarget, compute_quotes,
    },
    recovery::{RecoveryBackoff, RecoveryGate},
    reference::ReferencePrice,
};

const REQUOTE_TIMER: &str = "SPOT_MM_REQUOTE";

#[derive(Clone, Debug)]
pub struct SpotMarketMakerConfig {
    pub base: StrategyConfig,
    pub instrument_id: InstrumentId,
    pub quote: QuoteConfig,
    pub trading_enabled: bool,
    pub requote_interval_ms: u64,
    /// Fractional size variation applied to depth levels on each refresh.
    pub depth_size_jitter: Decimal,
    /// How often depth sizes are regenerated.
    pub depth_refresh_ms: u64,
    /// Mark-price reference for mark-enabled markets (perps and spot symbols
    /// with an external mark source). When a fresh value is present it
    /// replaces the local book mid as fair value.
    pub reference_price: Option<ReferencePrice>,
    /// Fixed fair value that pins quoting to a constant anchor instead of
    /// following the local quote mid (useful for a target with no external
    /// mark source, where the book would otherwise feed back on itself).
    pub static_fair_price: Option<Decimal>,
    /// Latest venue-reported signed position for perpetual markets. The local
    /// Nautilus portfolio can drift from the ledger after venue restarts or
    /// missed fills; quoting caps/skew should follow the authoritative venue.
    pub venue_position: Option<Arc<Mutex<Option<Decimal>>>>,
    /// Submit missing quote levels in one Nautilus order list so spot targets
    /// use the venue's `/orders/batch` path instead of serial single POSTs.
    pub batch_placements: bool,
    /// Initial delay before retrying after a venue halt/rejection.
    pub recovery_initial_ms: u64,
    /// Maximum exponential recovery delay.
    pub recovery_max_ms: u64,
    /// Rotate a resting order once its cached event history reaches this many
    /// events (0 disables rotation).
    pub order_rotate_events: usize,
    /// Shared live market-open flag for symbols with an exchange calendar.
    /// When false the strategy cancels its quotes and waits for reopening.
    pub market_open: Option<Arc<AtomicBool>>,
}

impl SpotMarketMakerConfig {
    pub fn new(instrument_id: InstrumentId, quote: QuoteConfig, trading_enabled: bool) -> Self {
        Self {
            base: StrategyConfig {
                strategy_id: Some(StrategyId::from("SPOT_MM-001")),
                order_id_tag: Some("001".to_string()),
                ..Default::default()
            },
            instrument_id,
            quote,
            trading_enabled,
            requote_interval_ms: 500,
            depth_size_jitter: Decimal::new(15, 2),
            depth_refresh_ms: 4_000,
            reference_price: None,
            static_fair_price: None,
            venue_position: None,
            batch_placements: false,
            recovery_initial_ms: 1_000,
            recovery_max_ms: 30_000,
            order_rotate_events: 4_096,
            market_open: None,
        }
    }
}

fn market_session_open(flag: Option<&Arc<AtomicBool>>) -> bool {
    flag.is_none_or(|flag| flag.load(Ordering::Relaxed))
}

fn normalized_reason(reason: &str) -> String {
    reason.trim().to_ascii_lowercase()
}

pub(crate) fn is_target_closed_reason(reason: &str) -> bool {
    let reason = normalized_reason(reason);
    reason.contains("target_closed")
        || reason.contains("target closed")
        || reason.contains("close-only")
        || reason.contains("close_only")
}

pub(crate) fn is_retryable_venue_halt_reason(reason: &str) -> bool {
    let reason = normalized_reason(reason);
    reason.contains("new risk is halted")
        || reason.contains("mark is older")
        || reason.contains("mark is unhealthy")
        || reason.contains("no fresh index")
        || reason.contains("service unavailable")
        || reason.contains("venue unavailable")
        || reason.contains("connection refused")
        || reason.contains("write lock unavailable")
        || reason.contains("connection reset")
        || reason.contains("connection closed")
        || reason.contains("unexpected eof")
        || reason.contains("broken pipe")
        || reason.contains("gateway")
        || reason.contains("timeout")
        || reason.contains("timed out")
        || reason.contains("<html")
        || reason.contains("(502")
        || reason.contains("(503")
        || reason.contains("(504")
        || reason.contains("transport")
        || reason.contains("unresolved")
        || reason.contains("error sending request")
}

pub(crate) fn is_vanished_order_reason(reason: &str) -> bool {
    let reason = normalized_reason(reason);
    reason.contains("already terminal")
        || reason.contains("order_terminal")
        || reason.contains("no perp order")
        || reason.contains("no spot order")
        || reason.contains("no options order")
        || reason.contains("no ledger intent")
        || reason.contains("order_not_found")
        || reason.contains("order not found")
        || reason.contains("unknown order")
        || reason.contains("unknown_sequence")
}

/// A venue amend can only set the new total quantity above the quantity
/// already filled. Once fills reach the target size, keep the order's
/// authoritative remainder and amend only its price.
fn amend_quantity_changed(cached: Decimal, filled: Decimal, target: Decimal) -> bool {
    target > filled && cached != target
}

#[derive(Clone, Copy, Debug)]
struct ActiveOrder {
    client_order_id: ClientOrderId,
    rotation_pending: bool,
}

/// Nautilus `OrderCore` retains every event for a live order forever. Rotating
/// long-lived quotes onto fresh orders bounds that history and keeps RSS flat.
fn order_needs_rotation(event_count: usize, threshold: usize) -> bool {
    threshold > 0 && event_count >= threshold
}

/// Smoothly varies per-level sizes so the visible depth keeps changing.
pub(crate) struct DepthMotion {
    rng: u64,
    last_refresh: Instant,
    scales: DepthScales,
}

impl DepthMotion {
    pub(crate) fn new(levels: usize, band: Decimal) -> Self {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0x9E37_79B9_7F4A_7C15, |duration| {
                duration.as_nanos() as u64 ^ u64::from(std::process::id()) << 32
            })
            .max(1);
        let mut motion = Self {
            rng: seed,
            last_refresh: Instant::now(),
            scales: DepthScales::identity(levels),
        };
        motion.randomize(levels, band);
        motion
    }

    pub(crate) fn refresh_if_due(&mut self, levels: usize, band: Decimal, refresh_ms: u64) -> bool {
        if self.last_refresh.elapsed() < Duration::from_millis(refresh_ms.max(1)) {
            return false;
        }
        self.last_refresh = Instant::now();
        self.regenerate(levels, band);
        true
    }

    pub(crate) fn scales(&self) -> &DepthScales {
        &self.scales
    }

    /// Draws the whole ladder once so the initial book is already varied.
    pub(crate) fn randomize(&mut self, levels: usize, band: Decimal) {
        let draw = |motion: &mut Self| Decimal::ONE + band * motion.bipolar();
        self.scales = DepthScales {
            bids: (0..levels).map(|_| draw(self)).collect(),
            asks: (0..levels).map(|_| draw(self)).collect(),
            bid_gaps: (0..levels).map(|_| draw(self)).collect(),
            ask_gaps: (0..levels).map(|_| draw(self)).collect(),
        };
    }

    /// Nudges each multiplier along a bounded random walk, so sizes and
    /// level spacing drift gradually instead of jumping.
    fn regenerate(&mut self, levels: usize, band: Decimal) {
        if self.scales.bids.len() != levels {
            self.scales = DepthScales::identity(levels);
        }
        let mut scales = std::mem::take(&mut self.scales);
        let step = band / Decimal::from(5);
        for values in [
            &mut scales.bids,
            &mut scales.asks,
            &mut scales.bid_gaps,
            &mut scales.ask_gaps,
        ] {
            for value in values.iter_mut() {
                let drift = *value + step * self.bipolar();
                *value = drift.clamp(Decimal::ONE - band, Decimal::ONE + band);
            }
        }
        self.scales = scales;
    }

    /// Uniform sample in `[-1, 1)`.
    fn bipolar(&mut self) -> Decimal {
        let sample = (self.next() % 2_001) as i64 - 1_000;
        Decimal::from(sample) / Decimal::from(1_000)
    }

    fn next(&mut self) -> u64 {
        let mut value = self.rng;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        self.rng = value;
        value
    }
}

pub struct SpotMarketMaker {
    core: StrategyCore,
    config: SpotMarketMakerConfig,
    instrument: Option<InstrumentAny>,
    last_mid: Option<Decimal>,
    last_decision: Option<QuoteDecision>,
    recovery: RecoveryBackoff,
    venue_halted: bool,
    bid_orders: Vec<Option<ActiveOrder>>,
    ask_orders: Vec<Option<ActiveOrder>>,
    depth: DepthMotion,
    amend_cooldowns: HashMap<ClientOrderId, AmendCooldown>,
    market_closed: bool,
}

#[derive(Clone, Copy, Debug)]
struct AmendCooldown {
    attempts: u32,
    until: Instant,
}

pub(crate) fn is_pending_amend_reason(reason: &str) -> bool {
    let reason = normalized_reason(reason);
    reason.contains("pending cancel or amend")
        || reason.contains("amend_pending")
        || reason.contains("amend is pending")
        || reason.contains("amend already in flight")
}

pub(crate) fn is_inflight_timeout_reason(reason: &str) -> bool {
    normalized_reason(reason).contains("inflight_timeout")
}

pub(crate) fn amend_cooldown_delay(attempts: u32, initial: Duration, max: Duration) -> Duration {
    let shift = attempts.saturating_sub(1).min(3);
    initial.saturating_mul(1u32 << shift).min(max)
}

impl SpotMarketMaker {
    pub fn new(config: SpotMarketMakerConfig) -> Self {
        let levels = config.quote.depth_levels.max(1);
        let depth = DepthMotion::new(levels, config.depth_size_jitter);
        let recovery = RecoveryBackoff::new(
            Duration::from_millis(config.recovery_initial_ms),
            Duration::from_millis(config.recovery_max_ms),
        );
        Self {
            core: StrategyCore::new(config.base.clone()),
            config,
            instrument: None,
            last_mid: None,
            last_decision: None,
            recovery,
            venue_halted: false,
            bid_orders: vec![None; levels],
            ask_orders: vec![None; levels],
            depth,
            amend_cooldowns: HashMap::new(),
            market_closed: false,
        }
    }

    fn levels(&self) -> usize {
        self.config.quote.depth_levels.max(1)
    }

    fn remove_order(&mut self, client_order_id: ClientOrderId) {
        self.amend_cooldowns.remove(&client_order_id);
        for orders in [&mut self.bid_orders, &mut self.ask_orders] {
            for slot in orders {
                if slot.is_some_and(|order| order.client_order_id == client_order_id) {
                    *slot = None;
                }
            }
        }
    }

    fn active(&self, side: OrderSide, level: usize) -> Option<ActiveOrder> {
        let orders = match side {
            OrderSide::Buy => &self.bid_orders,
            OrderSide::Sell => &self.ask_orders,
        };
        orders.get(level).copied().flatten()
    }

    fn set_active(&mut self, side: OrderSide, level: usize, order: Option<ActiveOrder>) {
        let orders = match side {
            OrderSide::Buy => &mut self.bid_orders,
            OrderSide::Sell => &mut self.ask_orders,
        };
        if let Some(slot) = orders.get_mut(level) {
            *slot = order;
        }
    }

    fn begin_recovery(&mut self, reason: &str) {
        let (backoff, freshly_armed) = self.recovery.record_failure(Instant::now());
        if freshly_armed {
            log::warn!(
                "venue temporarily unavailable ({reason}); retrying in {}ms",
                backoff.as_millis()
            );
        }
    }

    fn halt_on_target_closed(&mut self, reason: &str) {
        if self.venue_halted {
            return;
        }
        self.venue_halted = true;
        log::error!(
            "venue target is close-only ({reason}); cancelling resting orders and halting until restart"
        );
        if let Err(error) =
            self.cancel_all_orders(self.config.instrument_id, None, None, true, None)
        {
            log::warn!("failed to cancel orders while halting: {error}");
        }
    }

    fn record_recovery_success(&mut self) {
        self.recovery.record_success();
    }

    fn requote(&mut self, mid: Option<Decimal>) -> anyhow::Result<()> {
        let instrument = self
            .instrument
            .clone()
            .ok_or_else(|| anyhow::anyhow!("instrument is not resolved"))?;
        if !market_session_open(self.config.market_open.as_ref()) {
            if !self.market_closed {
                self.market_closed = true;
                log::info!(
                    "market session closed for {}; cancelling resting quotes and pausing",
                    self.config.instrument_id
                );
            }
            // Keep cancelling any still-active slots until their canceled
            // events arrive. Cancels remain allowed outside the session.
            let mut pending = Vec::new();
            self.reconcile_side(OrderSide::Buy, &[], &instrument, &mut pending)?;
            self.reconcile_side(OrderSide::Sell, &[], &instrument, &mut pending)?;
            return Ok(());
        }
        if self.market_closed {
            self.market_closed = false;
            self.record_recovery_success();
            log::info!(
                "market session open for {}; resuming quotes",
                self.config.instrument_id
            );
        }
        if self.venue_halted {
            // Close-only is terminal for this process. Keep cancelling any
            // remaining slots, but never submit new risk.
            let mut pending = Vec::new();
            self.reconcile_side(OrderSide::Buy, &[], &instrument, &mut pending)?;
            self.reconcile_side(OrderSide::Sell, &[], &instrument, &mut pending)?;
            return Ok(());
        }
        match self.recovery.poll(Instant::now()) {
            RecoveryGate::Ready { retried } => {
                if retried {
                    log::info!(
                        "venue recovery retry (attempt {})",
                        self.recovery.attempts()
                    );
                }
            }
            RecoveryGate::Wait { .. } => return Ok(()),
        }
        let previous_mid = self.last_mid;
        let reference = self.config.static_fair_price.or_else(|| {
            self.config
                .reference_price
                .as_ref()
                .and_then(ReferencePrice::get)
        });
        let mid = reference.or(mid);
        if let Some(mid) = mid {
            self.last_mid = Some(mid);
        }
        // When fair value rises, move asks up before bids: amending a bid
        // upward while the old ask is still resting would cross our own quote
        // and be rejected as post-only. A falling fair value already starts
        // with the bids moving down, so only the up move needs the ask pass
        // first.
        let asks_first = previous_mid
            .zip(mid)
            .is_some_and(|(previous, next)| next > previous);
        let account = self.account_snapshot(&instrument)?;

        let levels = self.levels();
        self.depth.refresh_if_due(
            levels,
            self.config.depth_size_jitter,
            self.config.depth_refresh_ms,
        );
        let decision = compute_quotes(
            self.last_mid,
            account,
            &self.config.quote,
            &self.depth.scales,
        )?;

        if self.last_decision.as_ref() != Some(&decision) {
            log::debug!(
                "ladder: fair={} reservation={} bids={} asks={} trading_enabled={}",
                decision.fair_price,
                decision.reservation_price,
                ladder_summary(&decision.bids),
                ladder_summary(&decision.asks),
                self.config.trading_enabled
            );
            self.last_decision = Some(decision.clone());
        }
        if !self.config.trading_enabled {
            return Ok(());
        }

        let mut pending = Vec::new();
        if asks_first {
            self.reconcile_side(OrderSide::Sell, &decision.asks, &instrument, &mut pending)?;
            self.reconcile_side(OrderSide::Buy, &decision.bids, &instrument, &mut pending)?;
        } else {
            self.reconcile_side(OrderSide::Buy, &decision.bids, &instrument, &mut pending)?;
            self.reconcile_side(OrderSide::Sell, &decision.asks, &instrument, &mut pending)?;
        }
        self.submit_pending_orders(pending)
    }

    fn submit_pending_orders(
        &mut self,
        pending: Vec<(OrderSide, usize, OrderAny)>,
    ) -> anyhow::Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        if self.config.batch_placements && pending.len() > 1 {
            let placements: Vec<(OrderSide, usize, ClientOrderId)> = pending
                .iter()
                .map(|(side, level, order)| (*side, *level, order.client_order_id()))
                .collect();
            let orders: Vec<OrderAny> = pending.into_iter().map(|(_, _, order)| order).collect();
            self.submit_order_list(orders, None, None, None)?;
            for (side, level, client_order_id) in placements {
                self.set_active(
                    side,
                    level,
                    Some(ActiveOrder {
                        client_order_id,
                        rotation_pending: false,
                    }),
                );
            }
            return Ok(());
        }
        for (side, level, order) in pending {
            let client_order_id = order.client_order_id();
            self.submit_order(order, None, None, None)?;
            self.set_active(
                side,
                level,
                Some(ActiveOrder {
                    client_order_id,
                    rotation_pending: false,
                }),
            );
        }
        Ok(())
    }

    fn account_snapshot(&self, instrument: &InstrumentAny) -> anyhow::Result<AccountSnapshot> {
        let account_id = AccountId::from("MATCHENGINE-001");
        let (free_base, free_quote) = {
            let cache = self.cache();
            let account = cache.account(&account_id);
            let free_for = |currency| {
                account
                    .as_ref()
                    .and_then(|account| account.balance(Some(currency)))
                    .map_or(Decimal::ZERO, |balance| balance.free.as_decimal())
            };
            let free_base = instrument.base_currency().map_or_else(
                || Ok(Decimal::ZERO),
                |currency| Ok::<_, anyhow::Error>(free_for(currency)),
            )?;
            let free_quote = free_for(instrument.quote_currency());
            (free_base, free_quote)
        };
        let local_position = self.portfolio().net_position(&self.config.instrument_id);
        let net_position = self
            .config
            .venue_position
            .as_ref()
            .and_then(|sync| sync.lock().ok().and_then(|guard| *guard))
            .unwrap_or(local_position);
        Ok(AccountSnapshot {
            net_position,
            free_base,
            free_quote,
        })
    }

    fn reconcile_side(
        &mut self,
        side: OrderSide,
        targets: &[QuoteTarget],
        instrument: &InstrumentAny,
        pending: &mut Vec<(OrderSide, usize, OrderAny)>,
    ) -> anyhow::Result<()> {
        for level in 0..self.levels() {
            self.reconcile_level(
                side,
                level,
                targets.get(level).copied(),
                instrument,
                pending,
            )?;
        }
        Ok(())
    }

    fn reconcile_level(
        &mut self,
        side: OrderSide,
        level: usize,
        target: Option<QuoteTarget>,
        instrument: &InstrumentAny,
        pending: &mut Vec<(OrderSide, usize, OrderAny)>,
    ) -> anyhow::Result<()> {
        let Some(current) = self.active(side, level) else {
            return self.stage_level(side, level, target, instrument, pending);
        };

        let state = {
            let cache = self.cache();
            cache.order(&current.client_order_id).map(|order| {
                (
                    order.is_closed(),
                    order.is_pending_update() || order.is_pending_cancel(),
                    order.venue_order_id().is_none(),
                    order.price().map(|price| price.as_decimal()),
                    order.quantity().as_decimal(),
                    order.filled_qty().as_decimal(),
                    order.event_count(),
                )
            })
        };
        let cached = match state {
            None | Some((true, _, _, _, _, _, _)) => {
                self.set_active(side, level, None);
                return self.stage_level(side, level, target, instrument, pending);
            }
            Some((_, true, _, _, _, _, _)) | Some((_, _, true, _, _, _, _)) => return Ok(()),
            Some((false, false, false, price, quantity, filled, event_count)) => {
                if order_needs_rotation(event_count, self.config.order_rotate_events) {
                    if !current.rotation_pending {
                        log::info!(
                            "rotating order {} after {} cached events",
                            current.client_order_id,
                            event_count
                        );
                        self.set_active(
                            side,
                            level,
                            Some(ActiveOrder {
                                rotation_pending: true,
                                ..current
                            }),
                        );
                    }
                    // Keep the slot until the canceled event clears it so a
                    // fresh order cannot overlap the old one on the book.
                    self.cancel_order(current.client_order_id, None, None)?;
                    return Ok(());
                }
                (price, quantity, filled)
            }
        };

        match target {
            Some(target) => {
                let (price, quantity) = self.normalize(side, target, instrument)?;
                // Compare against the authoritative cached order, not local
                // bookkeeping: a rejected amend leaves the venue size/price
                // unchanged and must be retried with fresh values. Only send
                // the fields that changed so a price-only amend preserves the
                // venue's authoritative remaining volume after partial fills.
                let price_changed = cached.0 != Some(price.as_decimal());
                let quantity_changed =
                    amend_quantity_changed(cached.1, cached.2, quantity.as_decimal());
                if price_changed || quantity_changed {
                    if self
                        .amend_cooldowns
                        .get(&current.client_order_id)
                        .is_some_and(|cooldown| cooldown.until > Instant::now())
                    {
                        return Ok(());
                    }
                    self.modify_order(
                        current.client_order_id,
                        quantity_changed.then_some(quantity),
                        price_changed.then_some(price),
                        None,
                        None,
                        None,
                    )?;
                }
            }
            None => {
                // Keep the slot until the canceled event arrives. If the
                // cancel is rejected or unresolved, the next requote retries
                // it instead of forgetting a potentially live venue order.
                self.cancel_order(current.client_order_id, None, None)?;
            }
        }
        Ok(())
    }

    fn stage_level(
        &mut self,
        side: OrderSide,
        level: usize,
        target: Option<QuoteTarget>,
        instrument: &InstrumentAny,
        pending: &mut Vec<(OrderSide, usize, OrderAny)>,
    ) -> anyhow::Result<()> {
        let Some(target) = target else {
            return Ok(());
        };
        let (price, quantity) = self.normalize(side, target, instrument)?;
        let order = self.order().limit(
            self.config.instrument_id,
            side,
            quantity,
            price,
            Some(TimeInForce::Gtc),
            None,
            Some(true),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        pending.push((side, level, order));
        Ok(())
    }

    fn normalize(
        &self,
        side: OrderSide,
        target: QuoteTarget,
        instrument: &InstrumentAny,
    ) -> anyhow::Result<(Price, Quantity)> {
        let price = instrument
            .next_price_from_decimal(side, target.price, 0)
            .ok_or_else(|| anyhow::anyhow!("cannot normalize quote price"))?;
        let quantity = Quantity::from_decimal_dp(target.quantity, instrument.size_precision())?;
        Ok((price, quantity))
    }
}

fn ladder_summary(levels: &[QuoteTarget]) -> String {
    match (levels.first(), levels.last()) {
        (Some(first), Some(last)) => format!(
            "{}x{}..{}x{}",
            first.quantity, first.price, last.quantity, last.price
        ),
        _ => "empty".to_string(),
    }
}

nautilus_strategy!(SpotMarketMaker, {
    fn on_order_accepted(&mut self, _event: OrderAccepted) {
        if self.venue_halted {
            return;
        }
        let attempts = self.recovery.attempts();
        self.record_recovery_success();
        if attempts > 0 {
            log::info!("venue recovered after {attempts} failed attempt(s)");
        }
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        let reason = event.reason.as_str();
        log::debug!("order rejected {}: {reason}", event.client_order_id);
        self.remove_order(event.client_order_id);
        if self.venue_halted {
            return;
        }
        if is_target_closed_reason(reason) {
            self.halt_on_target_closed(reason);
        } else if is_retryable_venue_halt_reason(reason) {
            self.begin_recovery(reason);
        }
    }

    fn on_order_cancel_rejected(&mut self, event: OrderCancelRejected) {
        let reason = event.reason.as_str();
        if self.venue_halted {
            return;
        }
        if is_target_closed_reason(reason) {
            self.halt_on_target_closed(reason);
            return;
        }
        if is_vanished_order_reason(reason) {
            log::debug!(
                "dropping vanished order {} after cancel rejected: {reason}",
                event.client_order_id
            );
            self.remove_order(event.client_order_id);
        } else if is_retryable_venue_halt_reason(reason) {
            self.begin_recovery(reason);
        } else {
            log::debug!(
                "cancel rejected for {} ({reason}); retrying on next requote",
                event.client_order_id
            );
        }
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        self.remove_order(event.client_order_id);
    }

    fn on_order_expired(&mut self, event: OrderExpired) {
        self.remove_order(event.client_order_id);
    }

    fn on_order_filled(&mut self, event: &OrderFilled) {
        let closed = self
            .cache()
            .order(&event.client_order_id)
            .is_some_and(|order| order.is_closed());
        if closed {
            self.remove_order(event.client_order_id);
        }
    }

    fn on_order_updated(&mut self, event: OrderUpdated) {
        self.amend_cooldowns.remove(&event.client_order_id);
    }

    fn on_order_modify_denied(&mut self, event: OrderModifyDenied) {
        let reason = event.reason.as_str();
        if is_vanished_order_reason(reason) || normalized_reason(reason).contains("already closed")
        {
            log::debug!(
                "dropping closed order {} after modify denied: {reason}",
                event.client_order_id
            );
            self.remove_order(event.client_order_id);
        }
    }

    fn on_order_modify_rejected(&mut self, event: OrderModifyRejected) {
        let reason = event.reason.as_str();
        if self.venue_halted {
            return;
        }
        if is_target_closed_reason(reason) {
            self.halt_on_target_closed(reason);
            return;
        }
        if is_pending_amend_reason(reason) || is_inflight_timeout_reason(reason) {
            // A venue-side pending amend can outlive the client's own request
            // state. Back off per order instead of hammering the BFF every
            // requote with immediate `pending cancel or amend` rejections.
            let attempts = self
                .amend_cooldowns
                .get(&event.client_order_id)
                .map_or(0, |cooldown| cooldown.attempts)
                .saturating_add(1);
            let base = Duration::from_millis(self.config.recovery_initial_ms.max(250));
            let max = Duration::from_millis(self.config.recovery_max_ms.max(250));
            let delay = amend_cooldown_delay(attempts, base, max);
            log::debug!(
                "backing off order {} after modify rejection ({reason}) for {}ms",
                event.client_order_id,
                delay.as_millis()
            );
            self.amend_cooldowns.insert(
                event.client_order_id,
                AmendCooldown {
                    attempts,
                    until: Instant::now() + delay,
                },
            );
        } else if is_vanished_order_reason(reason) {
            // The venue order is gone (for example filled before an amend was
            // applied). Drop the stale slot so the next requote submits a
            // replacement instead of retrying the terminal order forever.
            log::warn!(
                "dropping vanished order {}: {reason}",
                event.client_order_id
            );
            self.remove_order(event.client_order_id);
        } else if is_retryable_venue_halt_reason(reason) {
            self.begin_recovery(reason);
        } else {
            // A post-only amend can cross after the market moves or after the
            // opposite side is still resting. Cancel and let the next requote
            // replace the quote instead of retrying the same rejected amend
            // every event-poll interval forever.
            log::debug!(
                "modify rejected {} ({reason}); cancelling to requote",
                event.client_order_id
            );
            if let Err(error) = self.cancel_order(event.client_order_id, None, None) {
                log::warn!(
                    "cancel after modify rejection failed for {}: {error}",
                    event.client_order_id
                );
            }
        }
    }
});

impl Debug for SpotMarketMaker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpotMarketMaker")
            .field("instrument_id", &self.config.instrument_id)
            .field("trading_enabled", &self.config.trading_enabled)
            .field("last_decision", &self.last_decision)
            .finish()
    }
}

impl DataActor for SpotMarketMaker {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let instrument_id = self.config.instrument_id;
        self.instrument = Some(self.cache().try_instrument(&instrument_id)?);
        self.subscribe_quotes(instrument_id, None, None);
        self.clock().set_timer_ns(
            REQUOTE_TIMER,
            DurationNanos::from_millis(self.config.requote_interval_ms),
            None,
            None,
            None,
            None,
            None,
        )?;
        self.requote(None)
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        self.clock().cancel_timer(REQUOTE_TIMER);
        let instrument_id = self.config.instrument_id;
        self.cancel_all_orders(instrument_id, None, None, true, None)?;
        self.unsubscribe_quotes(instrument_id, None, None);
        Ok(())
    }

    fn on_reset(&mut self) -> anyhow::Result<()> {
        self.instrument = None;
        self.last_mid = None;
        self.last_decision = None;
        self.market_closed = false;
        self.venue_halted = false;
        self.recovery = RecoveryBackoff::new(
            Duration::from_millis(self.config.recovery_initial_ms),
            Duration::from_millis(self.config.recovery_max_ms),
        );
        self.bid_orders.fill(None);
        self.ask_orders.fill(None);
        self.depth = DepthMotion::new(self.levels(), self.config.depth_size_jitter);
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        // Own quote updates are echoed back as venue quote ticks. Only update
        // the reference here and let the requote timer drive ladder changes,
        // otherwise the maker amends itself on every tick and floods the
        // ledger with pending-amend rejections.
        self.last_mid =
            Some((quote.bid_price.as_decimal() + quote.ask_price.as_decimal()) / Decimal::TWO);
        Ok(())
    }

    fn on_time_event(&mut self, _event: &TimeEvent) -> anyhow::Result<()> {
        self.requote(self.last_mid)
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_ne;
    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn depth_scales_stay_within_jitter_bounds() {
        let mut motion = DepthMotion::new(4, dec!(0.15));
        for _ in 0..200 {
            motion.regenerate(4, dec!(0.15));
            for scale in motion
                .scales
                .bids
                .iter()
                .chain(motion.scales.asks.iter())
                .chain(motion.scales.bid_gaps.iter())
                .chain(motion.scales.ask_gaps.iter())
            {
                assert!(*scale >= dec!(0.85), "scale {scale} below bound");
                assert!(*scale <= dec!(1.15), "scale {scale} above bound");
            }
        }
    }

    #[test]
    fn depth_scales_drift_smoothly_between_refreshes() {
        let mut motion = DepthMotion::new(4, dec!(0.15));
        let first = motion.scales.clone();
        motion.regenerate(4, dec!(0.15));
        assert_ne!(first, motion.scales);
        for (before, after) in first.bids.iter().zip(motion.scales.bids.iter()) {
            assert!((*after - *before).abs() <= dec!(0.03));
        }
    }

    #[test]
    fn skips_quantity_amend_once_fills_reach_target_size() {
        // Partially filled order at total 1.07 with 1.00 filled, while depth
        // jitter lowers the target total to 0.98: a quantity amend would ask
        // the venue to reduce below the filled quantity and loop forever.
        assert!(!amend_quantity_changed(dec!(1.07), dec!(1.00), dec!(0.98)));
        assert!(!amend_quantity_changed(dec!(1.07), dec!(1.00), dec!(1.00)));
        // Above the filled quantity, normal size updates still amend.
        assert!(amend_quantity_changed(dec!(1.07), dec!(1.00), dec!(1.01)));
        assert!(!amend_quantity_changed(dec!(1.01), dec!(1.00), dec!(1.01)));
    }

    #[test]
    fn order_rotation_triggers_at_event_threshold() {
        assert!(!order_needs_rotation(0, 4_096));
        assert!(!order_needs_rotation(4_095, 4_096));
        assert!(order_needs_rotation(4_096, 4_096));
        assert!(order_needs_rotation(10_000, 4_096));
        assert!(!order_needs_rotation(usize::MAX, 0));
    }

    #[test]
    pub(crate) fn amend_cooldown_delay_doubles_to_the_cap() {
        let initial = Duration::from_secs(1);
        let max = Duration::from_secs(5);
        assert_eq!(
            amend_cooldown_delay(1, initial, max),
            Duration::from_secs(1)
        );
        assert_eq!(
            amend_cooldown_delay(2, initial, max),
            Duration::from_secs(2)
        );
        assert_eq!(
            amend_cooldown_delay(3, initial, max),
            Duration::from_secs(4)
        );
        assert_eq!(
            amend_cooldown_delay(4, initial, max),
            Duration::from_secs(5)
        );
        assert_eq!(
            amend_cooldown_delay(9, initial, max),
            Duration::from_secs(5)
        );
    }

    #[test]
    fn market_session_gate_defaults_open_and_follows_shared_flag() {
        assert!(market_session_open(None));
        let flag = Arc::new(AtomicBool::new(true));
        assert!(market_session_open(Some(&flag)));
        flag.store(false, Ordering::Relaxed);
        assert!(!market_session_open(Some(&flag)));
        flag.store(true, Ordering::Relaxed);
        assert!(market_session_open(Some(&flag)));
    }

    #[test]
    fn classifies_target_closed_and_vanished_reasons() {
        assert!(is_target_closed_reason("target_closed"));
        assert!(is_target_closed_reason("ledger_rejected: target_closed"));
        assert!(is_target_closed_reason("venue is close-only"));
        assert!(!is_retryable_venue_halt_reason("target_closed"));
        assert!(!is_retryable_venue_halt_reason("venue is close-only"));
        assert!(is_retryable_venue_halt_reason(
            "perp mark is older than 5000 ms, new risk is halted"
        ));
        assert!(is_retryable_venue_halt_reason(
            "venue API error (502 Bad Gateway): <html><body>502 Bad Gateway</body></html>"
        ));
        assert!(is_retryable_venue_halt_reason(
            "venue API error (503 Service Unavailable): <html>"
        ));
        assert!(is_retryable_venue_halt_reason(
            "venue transport error: connection reset by peer"
        ));
        assert!(is_retryable_venue_halt_reason(
            "venue write lock unavailable: timed out"
        ));
        assert!(!is_retryable_venue_halt_reason("amend_pending"));
        assert!(is_pending_amend_reason(
            "order 42 has a pending cancel or amend"
        ));
        assert!(is_pending_amend_reason("amend_pending"));
        assert!(!is_pending_amend_reason("amend_would_cross"));
        assert!(is_inflight_timeout_reason("INFLIGHT_TIMEOUT"));
        assert!(is_vanished_order_reason("order 42 is already terminal"));
        assert!(is_vanished_order_reason("order_terminal"));
        assert!(is_vanished_order_reason("no perp order for sequence 61532"));
        assert!(is_vanished_order_reason(
            "no ledger intent for engine sequence 5"
        ));
        assert!(!is_vanished_order_reason(
            "order 42 has a pending cancel or amend"
        ));
    }
}
