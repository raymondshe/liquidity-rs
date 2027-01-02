//! Perpetual scalping strategy.
//!
//! The scalper works in a single flat -> open -> flat cycle:
//! - Flat: post one tight post-only bid and ask around the venue mark.
//! - Open: cancel the remaining entry quote and place a reduce-only
//!   take-profit quote at a fixed BPS target.
//! - Risk exit: when the market crosses the stop distance or the position has
//!   been open longer than `max_hold_ms`, cancel the passive target and send a
//!   marketable IOC reduce-only order. If the take-profit target is already
//!   crossed by the live book, the IOC is sent directly.
//!
//! The strategy never flattens a position on stop; it only cancels its own
//! orders, matching the market maker's shutdown contract.

use std::{
    collections::HashMap,
    fmt::Debug,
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
    orders::Order,
    types::{Price, Quantity},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};
use rust_decimal::Decimal;

use crate::{
    config::ScalpConfig as ScalpSettings,
    recovery::{RecoveryBackoff, RecoveryGate},
    reference::{ReferencePrice, VenuePosition},
    strategy::{
        amend_cooldown_delay, is_inflight_timeout_reason, is_pending_amend_reason,
        is_retryable_venue_halt_reason, is_target_closed_reason, is_vanished_order_reason,
    },
};

const SCALP_TIMER: &str = "PERP_SCALP_REQUOTE";

#[derive(Clone, Debug)]
pub struct ScalpStrategyConfig {
    pub base: StrategyConfig,
    pub instrument_id: InstrumentId,
    pub tick: Decimal,
    pub lot: Decimal,
    pub order_size: Decimal,
    pub max_position: Decimal,
    pub half_spread_bps: Decimal,
    pub take_profit_bps: Decimal,
    pub stop_loss_bps: Decimal,
    pub max_hold_ms: u64,
    pub refresh_ms: u64,
    pub cooldown_ms: u64,
    pub leverage: u32,
    pub trading_enabled: bool,
    pub fallback_fair_price: Decimal,
    pub reference_price: Option<ReferencePrice>,
    /// Venue position read at startup so an existing position is managed
    /// instead of ignored until the next fill.
    pub initial_position: Option<Decimal>,
    /// Venue-reported entry price for `initial_position`, when available.
    pub initial_entry_price: Option<Decimal>,
    /// Latest REST position snapshot from the execution client's sync task.
    pub venue_position: Option<VenuePosition>,
    pub recovery_initial_ms: u64,
    pub recovery_max_ms: u64,
}

impl ScalpStrategyConfig {
    pub fn new(
        instrument_id: InstrumentId,
        tick: Decimal,
        lot: Decimal,
        fallback_fair_price: Decimal,
        scalp: ScalpSettings,
        trading_enabled: bool,
    ) -> Self {
        Self {
            base: StrategyConfig {
                strategy_id: Some(StrategyId::from("PERP_SCALP-001")),
                // Distinct from the perp maker's `001` so both can share the
                // perpetual account without colliding client order IDs.
                order_id_tag: Some("002".to_string()),
                ..Default::default()
            },
            instrument_id,
            tick,
            lot,
            order_size: scalp.order_size,
            max_position: scalp.max_position,
            half_spread_bps: scalp.half_spread_bps,
            take_profit_bps: scalp.take_profit_bps,
            stop_loss_bps: scalp.stop_loss_bps,
            max_hold_ms: scalp.max_hold_ms,
            refresh_ms: scalp.refresh_ms,
            cooldown_ms: scalp.cooldown_ms,
            leverage: scalp.leverage,
            trading_enabled,
            fallback_fair_price,
            reference_price: None,
            initial_position: None,
            initial_entry_price: None,
            venue_position: None,
            recovery_initial_ms: 1_000,
            recovery_max_ms: 30_000,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExitTrigger {
    TakeProfit,
    StopLoss,
    Timeout,
}

impl ExitTrigger {
    fn as_str(self) -> &'static str {
        match self {
            Self::TakeProfit => "take_profit",
            Self::StopLoss => "stop_loss",
            Self::Timeout => "max_hold",
        }
    }
}

/// Round `price` down to a valid tick.
pub(crate) fn floor_to_tick(price: Decimal, tick: Decimal) -> Decimal {
    if tick <= Decimal::ZERO {
        return price;
    }
    (price / tick).floor() * tick
}

/// Round `price` up to a valid tick.
pub(crate) fn ceil_to_tick(price: Decimal, tick: Decimal) -> Decimal {
    if tick <= Decimal::ZERO {
        return price;
    }
    (price / tick).ceil() * tick
}

fn normalize_down(quantity: Decimal, lot: Decimal) -> Decimal {
    if lot <= Decimal::ZERO {
        return quantity;
    }
    (quantity / lot).floor() * lot
}

fn bps_distance(price: Decimal, bps: Decimal) -> Decimal {
    price * bps / Decimal::from(10_000)
}

/// Build the non-crossing post-only entry quotes around `mark`.
pub(crate) fn entry_quotes(
    mark: Decimal,
    half_spread_bps: Decimal,
    tick: Decimal,
    best_bid: Option<Decimal>,
    best_ask: Option<Decimal>,
) -> Option<(Decimal, Decimal)> {
    if mark <= Decimal::ZERO || half_spread_bps <= Decimal::ZERO || tick <= Decimal::ZERO {
        return None;
    }
    if let (Some(bid), Some(ask)) = (best_bid, best_ask)
        && bid > Decimal::ZERO
        && ask > Decimal::ZERO
        && bid >= ask
    {
        return None;
    }
    let distance = bps_distance(mark, half_spread_bps);
    let mut bid = floor_to_tick(mark - distance, tick);
    let mut ask = ceil_to_tick(mark + distance, tick);
    if let Some(ask) = best_ask
        && ask > tick
        && bid >= ask
    {
        bid = ask - tick;
    }
    if let Some(bid) = best_bid
        && bid > Decimal::ZERO
        && ask <= bid
    {
        ask = bid + tick;
    }
    (bid > Decimal::ZERO && bid < ask).then_some((bid, ask))
}

/// Take-profit price for a long position (a sell quote), rounded up so the
/// target is never smaller than the configured distance.
pub(crate) fn long_take_profit_price(
    entry: Decimal,
    take_profit_bps: Decimal,
    tick: Decimal,
) -> Decimal {
    let distance = bps_distance(entry, take_profit_bps).max(tick);
    ceil_to_tick(entry + distance, tick)
}

/// Take-profit price for a short position (a buy quote), rounded down so the
/// target is never smaller than the configured distance.
pub(crate) fn short_take_profit_price(
    entry: Decimal,
    take_profit_bps: Decimal,
    tick: Decimal,
) -> Decimal {
    let distance = bps_distance(entry, take_profit_bps).max(tick);
    floor_to_tick(entry - distance, tick).max(tick)
}

fn stop_distance(entry: Decimal, stop_loss_bps: Decimal, tick: Decimal) -> Decimal {
    bps_distance(entry, stop_loss_bps).max(tick)
}

/// Evaluate the exit trigger for an open position.
#[allow(clippy::too_many_arguments)]
pub(crate) fn exit_trigger(
    position: Decimal,
    entry_price: Decimal,
    best_bid: Decimal,
    best_ask: Decimal,
    take_profit_bps: Decimal,
    stop_loss_bps: Decimal,
    elapsed_ms: u64,
    max_hold_ms: u64,
    tick: Decimal,
) -> Option<ExitTrigger> {
    if position == Decimal::ZERO || entry_price <= Decimal::ZERO || tick <= Decimal::ZERO {
        return None;
    }
    if elapsed_ms >= max_hold_ms {
        return Some(ExitTrigger::Timeout);
    }
    if best_bid <= Decimal::ZERO || best_ask <= Decimal::ZERO || best_bid >= best_ask {
        return None;
    }
    if position > Decimal::ZERO {
        let target = long_take_profit_price(entry_price, take_profit_bps, tick);
        if best_bid >= target {
            return Some(ExitTrigger::TakeProfit);
        }
        let stop = entry_price - stop_distance(entry_price, stop_loss_bps, tick);
        if best_bid <= stop.max(tick) {
            return Some(ExitTrigger::StopLoss);
        }
    } else {
        let target = short_take_profit_price(entry_price, take_profit_bps, tick);
        if best_ask <= target {
            return Some(ExitTrigger::TakeProfit);
        }
        let stop = entry_price + stop_distance(entry_price, stop_loss_bps, tick);
        if best_ask >= stop {
            return Some(ExitTrigger::StopLoss);
        }
    }
    None
}

#[derive(Clone, Copy, Debug)]
struct ManagedOrder {
    client_order_id: ClientOrderId,
    submitted_at: Instant,
}

#[derive(Clone, Copy, Debug)]
struct AmendCooldown {
    attempts: u32,
    until: Instant,
}

#[derive(Clone, Copy, Debug)]
struct OrderSnapshot {
    closed: bool,
    pending: bool,
    has_venue_id: bool,
    price: Option<Decimal>,
    quantity: Decimal,
    filled: Decimal,
}

pub struct PerpScalper {
    core: StrategyCore,
    config: ScalpStrategyConfig,
    instrument: Option<InstrumentAny>,
    last_quote: Option<(Decimal, Decimal)>,
    last_mid: Option<Decimal>,
    recovery: RecoveryBackoff,
    venue_halted: bool,
    entry_bid: Option<ManagedOrder>,
    entry_ask: Option<ManagedOrder>,
    exit_order: Option<ManagedOrder>,
    exit_is_ioc: bool,
    exit_submitted_at: Option<Instant>,
    position: Decimal,
    entry_price: Option<Decimal>,
    opened_at: Option<Instant>,
    last_fill_at: Option<Instant>,
    cooldown_until: Option<Instant>,
    reject_backoff_until: Option<Instant>,
    invalid_order_rejections: u32,
    position_mismatch_seen: Option<Instant>,
    amend_cooldowns: HashMap<ClientOrderId, AmendCooldown>,
    last_status: Option<String>,
}

impl PerpScalper {
    pub fn new(config: ScalpStrategyConfig) -> Self {
        let recovery = RecoveryBackoff::new(
            Duration::from_millis(config.recovery_initial_ms),
            Duration::from_millis(config.recovery_max_ms),
        );
        let initial_position = config.initial_position.unwrap_or(Decimal::ZERO);
        let initial_entry_price = config
            .initial_entry_price
            .filter(|price| *price > Decimal::ZERO);
        let fallback_fair_price = config.fallback_fair_price;
        Self {
            core: StrategyCore::new(config.base.clone()),
            config,
            instrument: None,
            last_quote: None,
            last_mid: (fallback_fair_price > Decimal::ZERO).then_some(fallback_fair_price),
            recovery,
            venue_halted: false,
            entry_bid: None,
            entry_ask: None,
            exit_order: None,
            exit_is_ioc: false,
            exit_submitted_at: None,
            position: initial_position,
            entry_price: initial_entry_price,
            opened_at: (initial_position != Decimal::ZERO).then(Instant::now),
            last_fill_at: None,
            cooldown_until: None,
            reject_backoff_until: None,
            invalid_order_rejections: 0,
            position_mismatch_seen: None,
            amend_cooldowns: HashMap::new(),
            last_status: None,
        }
    }

    fn order_snapshot(&self, client_order_id: ClientOrderId) -> Option<OrderSnapshot> {
        let cache = self.cache();
        cache.order(&client_order_id).map(|order| OrderSnapshot {
            closed: order.is_closed(),
            pending: order.is_pending_update() || order.is_pending_cancel(),
            has_venue_id: order.venue_order_id().is_some(),
            price: order.price().map(|price| price.as_decimal()),
            quantity: order.quantity().as_decimal(),
            filled: order.filled_qty().as_decimal(),
        })
    }

    fn set_entry(&mut self, is_bid: bool, order: Option<ManagedOrder>) {
        if is_bid {
            self.entry_bid = order;
        } else {
            self.entry_ask = order;
        }
    }

    fn remove_order(&mut self, client_order_id: ClientOrderId) {
        self.amend_cooldowns.remove(&client_order_id);
        if self
            .entry_bid
            .is_some_and(|order| order.client_order_id == client_order_id)
        {
            self.entry_bid = None;
        }
        if self
            .entry_ask
            .is_some_and(|order| order.client_order_id == client_order_id)
        {
            self.entry_ask = None;
        }
        if self
            .exit_order
            .is_some_and(|order| order.client_order_id == client_order_id)
        {
            self.exit_order = None;
            self.exit_is_ioc = false;
            self.exit_submitted_at = None;
        }
    }

    fn begin_recovery(&mut self, reason: &str) {
        let (backoff, freshly_armed) = self.recovery.record_failure(Instant::now());
        if freshly_armed {
            log::warn!(
                "scalp venue temporarily unavailable ({reason}); retrying in {}ms",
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
            "scalp venue target is close-only ({reason}); cancelling resting orders and halting until restart"
        );
        if let Err(error) =
            self.cancel_all_orders(self.config.instrument_id, None, None, true, None)
        {
            log::warn!("scalp failed to cancel orders while halting: {error}");
        }
    }

    fn record_recovery_success(&mut self) {
        self.recovery.record_success();
    }

    fn normalize_price(
        &self,
        side: OrderSide,
        price: Decimal,
        instrument: &InstrumentAny,
    ) -> anyhow::Result<Price> {
        instrument
            .next_price_from_decimal(side, price, 0)
            .ok_or_else(|| anyhow::anyhow!("cannot normalize scalp price {price}"))
    }

    fn normalize_quantity(
        &self,
        quantity: Decimal,
        instrument: &InstrumentAny,
    ) -> anyhow::Result<Quantity> {
        Quantity::from_decimal_dp(quantity, instrument.size_precision()).map_err(Into::into)
    }

    fn cancel_order_if_not_pending(
        &mut self,
        client_order_id: ClientOrderId,
    ) -> anyhow::Result<()> {
        let Some(snapshot) = self.order_snapshot(client_order_id) else {
            self.remove_order(client_order_id);
            return Ok(());
        };
        if snapshot.closed {
            self.remove_order(client_order_id);
            return Ok(());
        }
        // A just-submitted order has no venue order id until accepted.
        // Cancelling it now is denied locally on every tick; wait for the
        // acceptance event (or the unresolved-submission reconciliation).
        if snapshot.pending || !snapshot.has_venue_id {
            return Ok(());
        }
        self.cancel_order(client_order_id, None, None)
    }

    fn available_entry_quantity(&self, instrument: &InstrumentAny, mark: Decimal) -> Decimal {
        if mark <= Decimal::ZERO || self.config.lot <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let account_id = AccountId::from("MATCHENGINE-001");
        let free_quote = {
            let cache = self.cache();
            let account = cache.account(&account_id);
            account
                .as_ref()
                .and_then(|account| account.balance(Some(instrument.quote_currency())))
                .map_or(Decimal::ZERO, |balance| balance.free.as_decimal())
        };
        if free_quote <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        // Keep a small cushion for fees and mark moves. Both sides are
        // margined from quote collateral on the perpetual ledger.
        let buying_power =
            free_quote * Decimal::from(self.config.leverage) / mark * Decimal::new(95, 2);
        let desired = self
            .config
            .order_size
            .min(self.config.max_position)
            .min(buying_power);
        normalize_down(desired, self.config.lot)
    }

    fn reconcile_entry_order(
        &mut self,
        is_bid: bool,
        desired: Option<(Decimal, Decimal)>,
        instrument: &InstrumentAny,
    ) -> anyhow::Result<()> {
        let current = if is_bid {
            self.entry_bid
        } else {
            self.entry_ask
        };
        let Some(active) = current else {
            if let Some((price, quantity)) = desired {
                self.place_entry_order(is_bid, price, quantity, instrument)?;
            }
            return Ok(());
        };
        let Some(snapshot) = self.order_snapshot(active.client_order_id) else {
            self.set_entry(is_bid, None);
            if let Some((price, quantity)) = desired {
                self.place_entry_order(is_bid, price, quantity, instrument)?;
            }
            return Ok(());
        };
        if snapshot.closed {
            self.set_entry(is_bid, None);
            if let Some((price, quantity)) = desired {
                self.place_entry_order(is_bid, price, quantity, instrument)?;
            }
            return Ok(());
        }
        if snapshot.pending || !snapshot.has_venue_id {
            return Ok(());
        }
        match desired {
            None => self.cancel_order_if_not_pending(active.client_order_id),
            Some((price, quantity)) => {
                let side = if is_bid {
                    OrderSide::Buy
                } else {
                    OrderSide::Sell
                };
                let normalized_price = self.normalize_price(side, price, instrument)?;
                let normalized_quantity = self.normalize_quantity(quantity, instrument)?;
                let price_changed = snapshot.price != Some(normalized_price.as_decimal());
                let quantity_changed = snapshot.quantity != normalized_quantity.as_decimal()
                    && normalized_quantity.as_decimal() > snapshot.filled;
                if !(price_changed || quantity_changed) {
                    return Ok(());
                }
                if self
                    .amend_cooldowns
                    .get(&active.client_order_id)
                    .is_some_and(|cooldown| cooldown.until > Instant::now())
                {
                    return Ok(());
                }
                self.modify_order(
                    active.client_order_id,
                    quantity_changed.then_some(normalized_quantity),
                    price_changed.then_some(normalized_price),
                    None,
                    None,
                    None,
                )
            }
        }
    }

    fn place_entry_order(
        &mut self,
        is_bid: bool,
        price: Decimal,
        quantity: Decimal,
        instrument: &InstrumentAny,
    ) -> anyhow::Result<()> {
        let side = if is_bid {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let price = self.normalize_price(side, price, instrument)?;
        let quantity = self.normalize_quantity(quantity, instrument)?;
        if !self.config.trading_enabled {
            return Ok(());
        }
        let order = self.order().limit(
            self.config.instrument_id,
            side,
            quantity,
            price,
            Some(TimeInForce::Gtc),
            None,
            Some(true),
            Some(false),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let client_order_id = order.client_order_id();
        self.submit_order(order, None, None, None)?;
        self.set_entry(
            is_bid,
            Some(ManagedOrder {
                client_order_id,
                submitted_at: Instant::now(),
            }),
        );
        log::debug!("scalp entry quote {side:?} {quantity} @ {price} id={client_order_id}");
        Ok(())
    }

    fn cancel_entry_orders(&mut self) -> anyhow::Result<bool> {
        self.reconcile_entry_order(true, None, &self.instrument.clone().unwrap())?;
        self.reconcile_entry_order(false, None, &self.instrument.clone().unwrap())?;
        Ok(self.entry_bid.is_some() || self.entry_ask.is_some())
    }

    fn reconcile_exit_order(&mut self) -> anyhow::Result<()> {
        let Some(active) = self.exit_order else {
            return Ok(());
        };
        let Some(snapshot) = self.order_snapshot(active.client_order_id) else {
            self.remove_order(active.client_order_id);
            return Ok(());
        };
        if snapshot.closed {
            self.remove_order(active.client_order_id);
            return Ok(());
        }
        if self.exit_is_ioc && active.submitted_at.elapsed() > Duration::from_secs(4) {
            log::warn!(
                "scalp IOC exit {} did not settle within 4s; cancelling to reconcile",
                active.client_order_id
            );
            self.exit_submitted_at = Some(Instant::now());
            self.cancel_order_if_not_pending(active.client_order_id)?;
        }
        Ok(())
    }

    fn submit_ioc_exit(
        &mut self,
        side: OrderSide,
        price: Decimal,
        quantity: Decimal,
        instrument: &InstrumentAny,
        trigger: ExitTrigger,
    ) -> anyhow::Result<()> {
        if !self.config.trading_enabled {
            return Ok(());
        }
        let quantity = normalize_down(quantity, self.config.lot);
        if quantity < self.config.lot {
            return Ok(());
        }
        let price = self.normalize_price(side, price, instrument)?;
        let quantity = self.normalize_quantity(quantity, instrument)?;
        let order = self.order().limit(
            self.config.instrument_id,
            side,
            quantity,
            price,
            Some(TimeInForce::Ioc),
            None,
            Some(false),
            Some(true),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let client_order_id = order.client_order_id();
        self.submit_order(order, None, None, None)?;
        self.exit_order = Some(ManagedOrder {
            client_order_id,
            submitted_at: Instant::now(),
        });
        self.exit_is_ioc = true;
        self.exit_submitted_at = Some(Instant::now());
        log::debug!(
            "scalp exit {side:?} IOC reduce-only {quantity} @ {price} reason={} id={client_order_id}",
            trigger.as_str()
        );
        Ok(())
    }

    fn place_take_profit_order(
        &mut self,
        side: OrderSide,
        price: Decimal,
        quantity: Decimal,
        instrument: &InstrumentAny,
    ) -> anyhow::Result<()> {
        if !self.config.trading_enabled {
            return Ok(());
        }
        let quantity = normalize_down(quantity, self.config.lot);
        if quantity < self.config.lot {
            return Ok(());
        }
        let price = self.normalize_price(side, price, instrument)?;
        let quantity = self.normalize_quantity(quantity, instrument)?;
        let order = self.order().limit(
            self.config.instrument_id,
            side,
            quantity,
            price,
            Some(TimeInForce::Gtc),
            None,
            Some(true),
            Some(true),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let client_order_id = order.client_order_id();
        self.submit_order(order, None, None, None)?;
        self.exit_order = Some(ManagedOrder {
            client_order_id,
            submitted_at: Instant::now(),
        });
        self.exit_is_ioc = false;
        self.exit_submitted_at = Some(Instant::now());
        log::debug!(
            "scalp take-profit quote {side:?} reduce-only {quantity} @ {price} id={client_order_id}"
        );
        Ok(())
    }

    /// Recover from a private-stream/cancel race where a partial or terminal
    /// fill was not delivered locally. The venue REST position sync is the
    /// authority once it observed the position after our latest local fill and
    /// pending strategy orders have settled.
    fn reconcile_venue_position(&mut self, now: Instant) -> anyhow::Result<()> {
        let Some(snapshot) = self
            .config
            .venue_position
            .as_ref()
            .and_then(VenuePosition::get)
        else {
            return Ok(());
        };
        if snapshot.position == self.position {
            self.position_mismatch_seen = None;
            return Ok(());
        }
        if self
            .last_fill_at
            .is_some_and(|at| snapshot.observed_at < at)
        {
            return Ok(());
        }
        // Do not overwrite state while an order whose lifecycle could still
        // deliver a fill is in flight. If that order has outlived the expected
        // IOC/quote lifetime, cancel it; the resulting terminal event clears
        // the slot and lets the next refresh reconcile.
        let stale_slots: Vec<ManagedOrder> = [self.entry_bid, self.entry_ask, self.exit_order]
            .into_iter()
            .flatten()
            .filter(|order| {
                order.submitted_at.elapsed() > Duration::from_secs(3)
                    && snapshot.observed_at >= order.submitted_at
            })
            .collect();
        if !stale_slots.is_empty() {
            for order in stale_slots {
                log::warn!(
                    "scalp stale order {} blocks position reconciliation; cancelling",
                    order.client_order_id
                );
                self.cancel_order_if_not_pending(order.client_order_id)?;
            }
            return Ok(());
        }
        if self.entry_bid.is_some() || self.entry_ask.is_some() || self.exit_order.is_some() {
            return Ok(());
        }
        // Require two distinct REST snapshots to confirm a drift before
        // overriding fills, so one stale read racing a fast entry cannot
        // overwrite the local position.
        if self.position_mismatch_seen == Some(snapshot.observed_at) {
            return Ok(());
        }
        if self.position_mismatch_seen.is_none() {
            self.position_mismatch_seen = Some(snapshot.observed_at);
            return Ok(());
        }
        self.position_mismatch_seen = Some(snapshot.observed_at);
        let old = self.position;
        let old_entry = self.entry_price;
        self.position = snapshot.position;
        if snapshot.position == Decimal::ZERO {
            if old != Decimal::ZERO {
                log::warn!(
                    "scalp reconciled flat from venue (local position {old}); pausing before re-entry"
                );
                self.cooldown_until = Some(now + Duration::from_millis(self.config.cooldown_ms));
            }
            self.entry_price = None;
            self.opened_at = None;
        } else {
            let same_sign = (old > Decimal::ZERO && snapshot.position > Decimal::ZERO)
                || (old < Decimal::ZERO && snapshot.position < Decimal::ZERO);
            if !same_sign || old_entry.is_none() {
                self.entry_price = snapshot.entry_price.or(old_entry);
            }
            if !same_sign || self.opened_at.is_none() {
                self.opened_at = Some(now);
            }
            log::warn!(
                "scalp reconciled position from venue: local={old} venue={} entry={:?}",
                snapshot.position,
                self.entry_price
            );
        }
        self.reject_backoff_until = None;
        self.invalid_order_rejections = 0;
        Ok(())
    }

    fn tick(&mut self) -> anyhow::Result<()> {
        let Some(instrument) = self.instrument.clone() else {
            return Ok(());
        };
        let now = Instant::now();
        if self.venue_halted {
            // Close-only is terminal for this process. Keep cancelling any
            // remaining managed orders, but never submit new risk.
            self.cancel_entry_orders()?;
            if let Some(active) = self.exit_order {
                self.cancel_order_if_not_pending(active.client_order_id)?;
            }
            return Ok(());
        }
        self.reconcile_venue_position(now)?;
        match self.recovery.poll(now) {
            RecoveryGate::Ready { retried } => {
                if retried {
                    log::info!(
                        "scalp venue recovery retry (attempt {})",
                        self.recovery.attempts()
                    );
                }
            }
            RecoveryGate::Wait { .. } => return Ok(()),
        }
        if let Some(backoff) = self.reject_backoff_until
            && now < backoff
        {
            return Ok(());
        }
        let quote = self
            .last_quote
            .filter(|(bid, ask)| *bid > Decimal::ZERO && *ask > *bid);
        let mark = self
            .config
            .reference_price
            .as_ref()
            .and_then(ReferencePrice::get)
            .or(self.last_mid);
        if self.position != Decimal::ZERO {
            self.manage_open_position(&instrument, quote, mark, now)
        } else {
            self.manage_flat(&instrument, quote, mark, now)
        }
    }

    fn manage_open_position(
        &mut self,
        instrument: &InstrumentAny,
        quote: Option<(Decimal, Decimal)>,
        mark: Option<Decimal>,
        now: Instant,
    ) -> anyhow::Result<()> {
        if self.cancel_entry_orders()? {
            return Ok(());
        }
        if self.entry_price.is_none() {
            let adopted = mark
                .or_else(|| quote.map(|(bid, ask)| (bid + ask) / Decimal::TWO))
                .unwrap_or(Decimal::ZERO);
            if adopted > Decimal::ZERO {
                log::info!(
                    "scalp adopting existing position {} at reference {}",
                    self.position,
                    adopted
                );
                self.entry_price = Some(adopted);
                self.opened_at = Some(now);
            }
        }
        self.reconcile_exit_order()?;
        if self.exit_is_ioc && self.exit_order.is_some() {
            return Ok(());
        }
        let Some(entry_price) = self.entry_price else {
            return Ok(());
        };
        let elapsed_ms = self
            .opened_at
            .map_or(0, |at| now.duration_since(at).as_millis() as u64);
        let trigger = quote.and_then(|(bid, ask)| {
            exit_trigger(
                self.position,
                entry_price,
                bid,
                ask,
                self.config.take_profit_bps,
                self.config.stop_loss_bps,
                elapsed_ms,
                self.config.max_hold_ms,
                self.config.tick,
            )
        });
        if let Some(trigger) = trigger {
            if let Some(active) = self.exit_order {
                log::debug!(
                    "scalp {} hit; cancelling passive exit {} before closing",
                    trigger.as_str(),
                    active.client_order_id
                );
                self.cancel_order_if_not_pending(active.client_order_id)?;
                return Ok(());
            }
            let Some((bid, ask)) = quote else {
                return Ok(());
            };
            let (side, price) = if self.position > Decimal::ZERO {
                (OrderSide::Sell, bid)
            } else {
                (OrderSide::Buy, ask)
            };
            self.submit_ioc_exit(side, price, self.position.abs(), instrument, trigger)?;
            return Ok(());
        }
        if self.exit_order.is_some() {
            return Ok(());
        }
        let Some((bid, ask)) = quote else {
            return Ok(());
        };
        if self.position > Decimal::ZERO {
            let target =
                long_take_profit_price(entry_price, self.config.take_profit_bps, self.config.tick);
            if target <= bid {
                return Ok(());
            }
            self.place_take_profit_order(OrderSide::Sell, target, self.position, instrument)?;
        } else {
            let target =
                short_take_profit_price(entry_price, self.config.take_profit_bps, self.config.tick);
            if target >= ask {
                return Ok(());
            }
            self.place_take_profit_order(OrderSide::Buy, target, -self.position, instrument)?;
        }
        Ok(())
    }

    fn manage_flat(
        &mut self,
        instrument: &InstrumentAny,
        quote: Option<(Decimal, Decimal)>,
        mark: Option<Decimal>,
        now: Instant,
    ) -> anyhow::Result<()> {
        // Remove any lingering exit order after a flat transition.
        if let Some(active) = self.exit_order {
            match self.order_snapshot(active.client_order_id) {
                Some(snapshot) if snapshot.closed => self.remove_order(active.client_order_id),
                Some(snapshot) if snapshot.pending => return Ok(()),
                Some(_) if self.exit_is_ioc => return Ok(()),
                Some(_) => {
                    self.cancel_order_if_not_pending(active.client_order_id)?;
                    return Ok(());
                }
                None => self.remove_order(active.client_order_id),
            }
        }
        if self.entry_price.is_some() || self.opened_at.is_some() {
            self.entry_price = None;
            self.opened_at = None;
            self.cooldown_until = Some(now + Duration::from_millis(self.config.cooldown_ms));
        }
        if self.cooldown_until.is_some_and(|until| until > now) {
            self.cancel_entry_orders()?;
            return Ok(());
        }
        if !self.config.trading_enabled {
            if let Some(mark) = mark {
                let quote = quote.unwrap_or((Decimal::ZERO, Decimal::ZERO));
                let desired = entry_quotes(
                    mark,
                    self.config.half_spread_bps,
                    self.config.tick,
                    (quote.0 > Decimal::ZERO).then_some(quote.0),
                    (quote.1 > Decimal::ZERO).then_some(quote.1),
                );
                if let Some((bid, ask)) = desired {
                    let status = format!(
                        "scalp dry-run mark={mark} bid={bid} ask={ask} position={} trading_enabled=false",
                        self.position
                    );
                    if self.last_status.as_deref() != Some(status.as_str()) {
                        log::info!("{status}");
                        self.last_status = Some(status);
                    }
                }
            }
            return Ok(());
        }
        let Some(mark) = mark else {
            self.cancel_entry_orders()?;
            return Ok(());
        };
        let desired_quotes = entry_quotes(
            mark,
            self.config.half_spread_bps,
            self.config.tick,
            quote.map(|(bid, _)| bid),
            quote.map(|(_, ask)| ask),
        );
        let Some((bid, ask)) = desired_quotes else {
            self.cancel_entry_orders()?;
            return Ok(());
        };
        let quantity = self.available_entry_quantity(instrument, mark);
        if quantity < self.config.lot {
            self.cancel_entry_orders()?;
            return Ok(());
        }
        self.reconcile_entry_order(true, Some((bid, quantity)), instrument)?;
        self.reconcile_entry_order(false, Some((ask, quantity)), instrument)?;
        Ok(())
    }

    fn handle_fill(&mut self, event: &OrderFilled) {
        let quantity = event.last_qty.as_decimal();
        let price = event.last_px.as_decimal();
        let old = self.position;
        let signed = if event.is_buy() { quantity } else { -quantity };
        let new = old + signed;
        let now = Instant::now();
        let same_sign = |a: Decimal, b: Decimal| {
            (a > Decimal::ZERO && b > Decimal::ZERO) || (a < Decimal::ZERO && b < Decimal::ZERO)
        };
        let mut realized = None;
        if old == Decimal::ZERO || same_sign(old, signed) {
            if old == Decimal::ZERO {
                self.entry_price = Some(price);
                self.opened_at = Some(now);
            } else if let Some(entry) = self.entry_price {
                let old_abs = old.abs();
                let add_abs = quantity;
                if old_abs + add_abs > Decimal::ZERO {
                    self.entry_price =
                        Some((entry * old_abs + price * add_abs) / (old_abs + add_abs));
                }
            }
        } else if new == Decimal::ZERO {
            if let Some(entry) = self.entry_price {
                realized = Some(if old > Decimal::ZERO {
                    (price - entry) * quantity
                } else {
                    (entry - price) * quantity
                });
            }
            self.entry_price = None;
            self.opened_at = None;
            self.cooldown_until = Some(now + Duration::from_millis(self.config.cooldown_ms));
        } else if !same_sign(old, new) {
            // reduce-only should prevent flips, but keep local accounting sane.
            self.entry_price = Some(price);
            self.opened_at = Some(now);
        }
        self.position = new;
        self.last_fill_at = Some(now);
        self.position_mismatch_seen = None;
        self.invalid_order_rejections = 0;
        self.reject_backoff_until = None;
        let closed = self
            .cache()
            .order(&event.client_order_id)
            .is_some_and(|order| order.is_closed());
        if closed {
            self.remove_order(event.client_order_id);
        }
        log::info!(
            "scalp fill {} {:?} {quantity} @ {price} position={old}->{new}{}",
            event.client_order_id,
            event.order_side,
            realized.map_or_else(String::new, |pnl| format!(" realized_pnl={pnl}"))
        );
    }
}

nautilus_strategy!(PerpScalper, {
    fn on_order_accepted(&mut self, _event: OrderAccepted) {
        if self.venue_halted {
            return;
        }
        let attempts = self.recovery.attempts();
        self.record_recovery_success();
        if attempts > 0 {
            log::info!("scalp venue recovered after {attempts} failed attempt(s)");
        }
    }

    fn on_order_rejected(&mut self, event: OrderRejected) {
        let reason = event.reason.as_str();
        self.remove_order(event.client_order_id);
        if self.venue_halted {
            return;
        }
        if is_target_closed_reason(reason) {
            self.halt_on_target_closed(reason);
            return;
        }
        if reason.eq_ignore_ascii_case("invalid_order") {
            self.invalid_order_rejections = self.invalid_order_rejections.saturating_add(1);
            if self.invalid_order_rejections == 1 {
                log::warn!(
                    "scalp order rejected {}: invalid_order; awaiting venue position reconciliation",
                    event.client_order_id
                );
            } else {
                log::debug!(
                    "scalp order rejected {}: invalid_order (attempt {})",
                    event.client_order_id,
                    self.invalid_order_rejections
                );
            }
            let backoff_ms =
                (500u64.saturating_mul(u64::from(self.invalid_order_rejections))).min(5_000);
            self.reject_backoff_until = Some(Instant::now() + Duration::from_millis(backoff_ms));
            return;
        }
        log::debug!("scalp order rejected {}: {reason}", event.client_order_id);
        if is_retryable_venue_halt_reason(reason) {
            self.begin_recovery(reason);
        } else {
            self.reject_backoff_until = Some(Instant::now() + Duration::from_secs(1));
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
                "scalp dropping vanished order {} after cancel rejected: {reason}",
                event.client_order_id
            );
            self.remove_order(event.client_order_id);
        } else if is_retryable_venue_halt_reason(reason) {
            self.begin_recovery(reason);
        } else {
            log::debug!(
                "scalp cancel rejected {}: {reason}; retrying on next refresh",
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
        self.handle_fill(event);
    }

    fn on_order_updated(&mut self, event: OrderUpdated) {
        self.amend_cooldowns.remove(&event.client_order_id);
    }

    fn on_order_modify_denied(&mut self, event: OrderModifyDenied) {
        let reason = event.reason.as_str();
        let normalized = reason.trim().to_ascii_lowercase();
        if is_vanished_order_reason(reason) || normalized.contains("already closed") {
            log::debug!(
                "scalp dropping closed order {} after modify denied: {reason}",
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
            let attempts = self
                .amend_cooldowns
                .get(&event.client_order_id)
                .map_or(0, |cooldown| cooldown.attempts)
                .saturating_add(1);
            let base = Duration::from_millis(self.config.recovery_initial_ms.max(250));
            let max = Duration::from_millis(self.config.recovery_max_ms.max(250));
            let delay = amend_cooldown_delay(attempts, base, max);
            log::debug!(
                "scalp backing off order {} after modify rejection ({reason}) for {}ms",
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
            log::warn!(
                "scalp dropping vanished order {}: {reason}",
                event.client_order_id
            );
            self.remove_order(event.client_order_id);
        } else if is_retryable_venue_halt_reason(reason) {
            self.begin_recovery(reason);
        } else {
            // A post-only entry amend can cross after the mark moves. Cancel
            // and replace the quote on a later refresh instead of looping on
            // the rejected amend.
            log::debug!(
                "scalp modify rejected {} ({reason}); cancelling to requote",
                event.client_order_id
            );
            if let Err(error) = self.cancel_order_if_not_pending(event.client_order_id) {
                log::warn!("scalp cancel after modify rejection failed: {error}");
            }
        }
    }
});

impl Debug for PerpScalper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PerpScalper")
            .field("instrument_id", &self.config.instrument_id)
            .field("trading_enabled", &self.config.trading_enabled)
            .field("position", &self.position)
            .field("entry_price", &self.entry_price)
            .finish()
    }
}

impl DataActor for PerpScalper {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let instrument_id = self.config.instrument_id;
        self.instrument = Some(self.cache().try_instrument(&instrument_id)?);
        self.subscribe_quotes(instrument_id, None, None);
        self.clock().set_timer_ns(
            SCALP_TIMER,
            DurationNanos::from_millis(self.config.refresh_ms),
            None,
            None,
            None,
            None,
            None,
        )?;
        self.tick()
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        self.clock().cancel_timer(SCALP_TIMER);
        let instrument_id = self.config.instrument_id;
        self.cancel_all_orders(instrument_id, None, None, true, None)?;
        self.unsubscribe_quotes(instrument_id, None, None);
        Ok(())
    }

    fn on_reset(&mut self) -> anyhow::Result<()> {
        self.instrument = None;
        self.last_quote = None;
        self.last_mid = None;
        self.entry_bid = None;
        self.entry_ask = None;
        self.exit_order = None;
        self.exit_is_ioc = false;
        self.exit_submitted_at = None;
        self.position = self.config.initial_position.unwrap_or(Decimal::ZERO);
        self.entry_price = self
            .config
            .initial_entry_price
            .filter(|price| *price > Decimal::ZERO);
        self.opened_at = (self.position != Decimal::ZERO).then(Instant::now);
        self.last_fill_at = None;
        self.cooldown_until = None;
        self.reject_backoff_until = None;
        self.invalid_order_rejections = 0;
        self.position_mismatch_seen = None;
        self.amend_cooldowns.clear();
        self.last_status = None;
        self.venue_halted = false;
        self.recovery = RecoveryBackoff::new(
            Duration::from_millis(self.config.recovery_initial_ms),
            Duration::from_millis(self.config.recovery_max_ms),
        );
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        let bid = quote.bid_price.as_decimal();
        let ask = quote.ask_price.as_decimal();
        if bid > Decimal::ZERO && ask > Decimal::ZERO && bid < ask {
            self.last_quote = Some((bid, ask));
            self.last_mid = Some((bid + ask) / Decimal::TWO);
        }
        Ok(())
    }

    fn on_time_event(&mut self, _event: &TimeEvent) -> anyhow::Result<()> {
        self.tick()
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn entry_quotes_bracket_mark_without_crossing_the_book() {
        let (bid, ask) = entry_quotes(
            dec!(48400),
            dec!(0.5),
            dec!(0.01),
            Some(dec!(48390)),
            Some(dec!(48410)),
        )
        .unwrap();
        assert_eq!(bid, dec!(48397.58));
        assert_eq!(ask, dec!(48402.42));

        let (bid, ask) = entry_quotes(
            dec!(48400),
            dec!(2),
            dec!(0.01),
            Some(dec!(48399)),
            Some(dec!(48401)),
        )
        .unwrap();
        assert_eq!(bid, dec!(48390.32));
        assert_eq!(ask, dec!(48409.68));

        // A stale mark above the live ask must not make the bid cross it.
        let (bid, ask) = entry_quotes(
            dec!(48400),
            dec!(0.5),
            dec!(0.01),
            Some(dec!(48390)),
            Some(dec!(48397.58)),
        )
        .unwrap();
        assert_eq!(bid, dec!(48397.57));
        assert_eq!(ask, dec!(48402.42));
        assert!(bid < ask);
    }

    #[test]
    fn entry_quotes_reject_crossed_or_invalid_inputs() {
        assert!(entry_quotes(dec!(0), dec!(1), dec!(0.01), None, None).is_none());
        assert!(
            entry_quotes(
                dec!(100),
                dec!(1),
                dec!(0.01),
                Some(dec!(101)),
                Some(dec!(101))
            )
            .is_none()
        );
    }

    #[test]
    fn take_profit_and_stop_trigger_for_long_and_short() {
        let args = |position, bid, ask, elapsed| {
            exit_trigger(
                position,
                dec!(100),
                bid,
                ask,
                dec!(1),
                dec!(1),
                elapsed,
                5_000,
                dec!(0.01),
            )
        };
        // 1 bps of 100 is 0.01; target long is 100.01, stop 99.99.
        assert_eq!(
            args(dec!(0.001), dec!(100.01), dec!(100.02), 0),
            Some(ExitTrigger::TakeProfit)
        );
        assert_eq!(
            args(dec!(0.001), dec!(99.99), dec!(100.00), 0),
            Some(ExitTrigger::StopLoss)
        );
        assert_eq!(args(dec!(0.001), dec!(100.00), dec!(100.01), 0), None);
        assert_eq!(
            args(dec!(0.001), dec!(100.00), dec!(100.01), 5_000),
            Some(ExitTrigger::Timeout)
        );
        // Short profits when ask falls to 99.99 and stops when ask rises to 100.01.
        assert_eq!(
            args(dec!(-0.001), dec!(99.98), dec!(99.99), 0),
            Some(ExitTrigger::TakeProfit)
        );
        assert_eq!(
            args(dec!(-0.001), dec!(100.00), dec!(100.01), 0),
            Some(ExitTrigger::StopLoss)
        );
    }

    #[test]
    fn take_profit_price_rounds_in_the_profitable_direction() {
        assert_eq!(
            long_take_profit_price(dec!(100), dec!(1), dec!(0.01)),
            dec!(100.01)
        );
        assert_eq!(
            short_take_profit_price(dec!(100), dec!(1), dec!(0.01)),
            dec!(99.99)
        );
        assert_eq!(
            long_take_profit_price(dec!(100), dec!(0), dec!(0.01)),
            dec!(100.01)
        );
        assert_eq!(
            short_take_profit_price(dec!(0.01), dec!(100), dec!(0.01)),
            dec!(0.01)
        );
    }
}
