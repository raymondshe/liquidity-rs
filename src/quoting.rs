use rust_decimal::Decimal;
use thiserror::Error;

#[derive(Clone, Debug)]
pub struct QuoteConfig {
    pub tick: Decimal,
    pub lot: Decimal,
    pub order_size: Decimal,
    pub max_position: Decimal,
    pub half_spread: Decimal,
    pub inventory_skew: Decimal,
    pub fallback_fair_price: Decimal,
    /// Total price levels per side, including the best quote.
    pub depth_levels: usize,
    /// Extra distance between consecutive depth levels, in basis points of fair value.
    pub level_step_bps: Decimal,
    /// Size multiplier applied for each deeper level (>= 1).
    pub level_size_growth: Decimal,
    /// Set for margin products (perpetuals): both sides may open a position
    /// against quote collateral, so free base is not required to quote asks.
    pub margin: Option<MarginConfig>,
}

#[derive(Clone, Copy, Debug)]
pub struct MarginConfig {
    pub leverage: Decimal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuoteTarget {
    pub price: Decimal,
    pub quantity: Decimal,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QuoteDecision {
    pub fair_price: Decimal,
    pub reservation_price: Decimal,
    pub bids: Vec<QuoteTarget>,
    pub asks: Vec<QuoteTarget>,
}

#[derive(Clone, Copy, Debug)]
pub struct AccountSnapshot {
    pub net_position: Decimal,
    pub free_base: Decimal,
    pub free_quote: Decimal,
}

/// Per-level multipliers used to vary the depth between refreshes.
///
/// Sizes and gaps walk within a bounded band so the book evolves smoothly
/// instead of jumping between unrelated ladders.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DepthScales {
    pub bids: Vec<Decimal>,
    pub asks: Vec<Decimal>,
    /// Spacing multiplier for the gap between level `level - 1` and `level`.
    /// Index 0 is unused (the best quote sits at the half-spread).
    pub bid_gaps: Vec<Decimal>,
    pub ask_gaps: Vec<Decimal>,
}

impl DepthScales {
    pub fn identity(levels: usize) -> Self {
        Self {
            bids: vec![Decimal::ONE; levels],
            asks: vec![Decimal::ONE; levels],
            bid_gaps: vec![Decimal::ONE; levels],
            ask_gaps: vec![Decimal::ONE; levels],
        }
    }

    pub(crate) fn bid(&self, level: usize) -> Decimal {
        self.bids.get(level).copied().unwrap_or(Decimal::ONE)
    }

    pub(crate) fn ask(&self, level: usize) -> Decimal {
        self.asks.get(level).copied().unwrap_or(Decimal::ONE)
    }

    pub(crate) fn bid_gap(&self, level: usize) -> Decimal {
        self.bid_gaps.get(level).copied().unwrap_or(Decimal::ONE)
    }

    pub(crate) fn ask_gap(&self, level: usize) -> Decimal {
        self.ask_gaps.get(level).copied().unwrap_or(Decimal::ONE)
    }
}

#[derive(Debug, Error)]
pub enum QuoteError {
    #[error("quote configuration and market prices must be positive")]
    NonPositiveInput,
}

pub fn compute_quotes(
    mid: Option<Decimal>,
    account: AccountSnapshot,
    config: &QuoteConfig,
    scales: &DepthScales,
) -> Result<QuoteDecision, QuoteError> {
    let fair_price = mid.unwrap_or(config.fallback_fair_price);
    if fair_price <= Decimal::ZERO
        || config.tick <= Decimal::ZERO
        || config.lot <= Decimal::ZERO
        || config.order_size < config.lot
        || config.max_position <= Decimal::ZERO
        || config.half_spread <= Decimal::ZERO
        || config.depth_levels == 0
        || config.level_step_bps <= Decimal::ZERO
        || config.level_size_growth < Decimal::ONE
        || config
            .margin
            .is_some_and(|margin| margin.leverage <= Decimal::ZERO)
    {
        return Err(QuoteError::NonPositiveInput);
    }

    let reservation_price = fair_price - account.net_position * config.inventory_skew;
    let step = (fair_price * config.level_step_bps / Decimal::from(10_000)).max(config.tick);
    let levels = config.depth_levels;

    let mut bid_levels = Vec::with_capacity(levels);
    let mut ask_levels = Vec::with_capacity(levels);
    let mut bid_offset = config.half_spread;
    let mut ask_offset = config.half_spread;
    let mut size = config.order_size;
    for level in 0..levels {
        if level > 0 {
            // The best quote keeps the configured half-spread; deeper gaps
            // vary so the ladder does not look perfectly geometric.
            bid_offset += (step * scales.bid_gap(level)).max(config.tick);
            ask_offset += (step * scales.ask_gap(level)).max(config.tick);
        }
        let bid_price = floor_to_tick(reservation_price - bid_offset, config.tick);
        let ask_price = ceil_to_tick(reservation_price + ask_offset, config.tick);
        if bid_price > Decimal::ZERO {
            bid_levels.push((bid_price, size * scales.bid(level)));
        }
        ask_levels.push((ask_price, size * scales.ask(level)));
        size *= config.level_size_growth;
    }

    let bid_capacity = (config.max_position - account.net_position).max(Decimal::ZERO);
    let ask_capacity = (config.max_position + account.net_position).max(Decimal::ZERO);
    let (bid_affordable, ask_affordable) = match config.margin {
        // Perpetual: both sides are opened against quote collateral, so size
        // the ladder from buying power rather than free base inventory.
        Some(margin) => {
            let buying_power = account.free_quote * margin.leverage;
            (buying_power, buying_power / fair_price)
        }
        None => (account.free_quote, account.free_base),
    };
    cap_ladder(
        &mut bid_levels,
        bid_capacity,
        bid_affordable,
        config.lot,
        true,
    );
    cap_ladder(
        &mut ask_levels,
        ask_capacity,
        ask_affordable,
        config.lot,
        false,
    );

    if let (Some(bid), Some(ask)) = (bid_levels.first(), ask_levels.first())
        && bid.0 >= ask.0
    {
        bid_levels.clear();
        ask_levels.clear();
    }

    Ok(QuoteDecision {
        fair_price,
        reservation_price,
        bids: bid_levels
            .into_iter()
            .map(|(price, quantity)| QuoteTarget { price, quantity })
            .collect(),
        asks: ask_levels
            .into_iter()
            .map(|(price, quantity)| QuoteTarget { price, quantity })
            .collect(),
    })
}

/// Scales a ladder so total quantity fits position capacity and
/// `affordable` (quote notional for bids, base quantity for asks).
fn cap_ladder(
    levels: &mut Vec<(Decimal, Decimal)>,
    position_capacity: Decimal,
    affordable: Decimal,
    lot: Decimal,
    is_bid: bool,
) {
    if levels.is_empty() || position_capacity < lot || affordable <= Decimal::ZERO {
        levels.clear();
        return;
    }
    let total_quantity: Decimal = levels.iter().map(|(_, quantity)| *quantity).sum();
    let mut scale = if total_quantity > Decimal::ZERO {
        (position_capacity / total_quantity).min(Decimal::ONE)
    } else {
        Decimal::ZERO
    };
    if scale <= Decimal::ZERO {
        levels.clear();
        return;
    }

    let affordable_limit = if is_bid {
        let total_cost: Decimal = levels
            .iter()
            .map(|(price, quantity)| *price * *quantity)
            .sum();
        if total_cost > affordable {
            affordable / total_cost
        } else {
            Decimal::ONE
        }
    } else {
        (affordable / total_quantity).min(Decimal::ONE)
    };
    scale = scale.min(affordable_limit).min(Decimal::ONE);

    levels.retain_map(|(price, quantity)| {
        let scaled = (quantity * scale / lot).floor() * lot;
        (scaled >= lot).then_some((*price, scaled))
    });
}

trait RetainMap<T> {
    fn retain_map(&mut self, f: impl FnMut(&T) -> Option<T>);
}

impl<T> RetainMap<T> for Vec<T> {
    fn retain_map(&mut self, mut f: impl FnMut(&T) -> Option<T>) {
        let drained = std::mem::take(self);
        *self = drained.into_iter().filter_map(|value| f(&value)).collect();
    }
}

fn floor_to_tick(price: Decimal, tick: Decimal) -> Decimal {
    (price / tick).floor() * tick
}

fn ceil_to_tick(price: Decimal, tick: Decimal) -> Decimal {
    (price / tick).ceil() * tick
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use rust_decimal_macros::dec;

    use super::*;

    fn config() -> QuoteConfig {
        QuoteConfig {
            tick: dec!(0.00001),
            lot: dec!(0.01),
            order_size: dec!(10),
            max_position: dec!(100),
            half_spread: dec!(0.001),
            inventory_skew: dec!(0.00001),
            fallback_fair_price: dec!(1.3),
            depth_levels: 4,
            level_step_bps: dec!(5),
            level_size_growth: dec!(1.5),
            margin: None,
        }
    }

    fn account() -> AccountSnapshot {
        AccountSnapshot {
            net_position: dec!(0),
            free_base: dec!(1000),
            free_quote: dec!(1000),
        }
    }

    fn scales() -> DepthScales {
        DepthScales::identity(4)
    }

    #[test]
    fn empty_book_uses_fallback_price_with_a_ladder() {
        let decision = compute_quotes(None, account(), &config(), &scales()).unwrap();
        assert_eq!(decision.bids.len(), 4);
        assert_eq!(decision.asks.len(), 4);
        assert_eq!(decision.bids[0].price, dec!(1.29900));
        assert_eq!(decision.asks[0].price, dec!(1.30100));
        assert_eq!(decision.bids[0].quantity, dec!(10));
        assert_eq!(decision.bids[1].quantity, dec!(15));
        assert_eq!(decision.bids[1].price, dec!(1.29835));
        assert!(decision.bids[1].price < decision.bids[0].price);
        assert!(decision.asks[1].price > decision.asks[0].price);
    }

    #[test]
    fn inventory_skews_quotes_down() {
        let decision = compute_quotes(
            Some(dec!(1.3)),
            AccountSnapshot {
                net_position: dec!(50),
                ..account()
            },
            &config(),
            &scales(),
        )
        .unwrap();
        assert_eq!(decision.reservation_price, dec!(1.29950));
        assert_eq!(decision.bids[0].price, dec!(1.29850));
        assert_eq!(decision.asks[0].price, dec!(1.30050));
    }

    #[test]
    fn balances_and_position_limit_size_the_whole_ladder() {
        let decision = compute_quotes(
            None,
            AccountSnapshot {
                net_position: dec!(99.995),
                free_base: dec!(0.004),
                free_quote: dec!(0.01),
            },
            &config(),
            &scales(),
        )
        .unwrap();
        assert!(decision.bids.is_empty());
        assert!(decision.asks.is_empty());
    }

    #[test]
    fn depth_scales_change_level_sizes() {
        let mut depth_scales = scales();
        depth_scales.bids[1] = dec!(0.5);
        depth_scales.asks[1] = dec!(2);
        let decision = compute_quotes(None, account(), &config(), &depth_scales).unwrap();
        assert_eq!(decision.bids[1].quantity, dec!(7.5));
        assert_eq!(decision.asks[1].quantity, dec!(30));
    }

    #[test]
    fn depth_gaps_widen_levels_without_moving_the_best_quote() {
        let mut depth_scales = scales();
        depth_scales.bid_gaps[1] = dec!(2);
        depth_scales.ask_gaps[1] = dec!(0.5);
        depth_scales.bid_gaps[2] = dec!(0.5);
        depth_scales.ask_gaps[2] = dec!(2);
        let decision = compute_quotes(None, account(), &config(), &depth_scales).unwrap();

        assert_eq!(decision.bids[0].price, dec!(1.29900));
        assert_eq!(decision.asks[0].price, dec!(1.30100));
        // Level 1 move is doubled on the bid, halved on the ask.
        assert_eq!(decision.bids[1].price, dec!(1.29770));
        assert_eq!(decision.asks[1].price, dec!(1.30133));

        let bids: Vec<_> = decision.bids.iter().map(|level| level.price).collect();
        let asks: Vec<_> = decision.asks.iter().map(|level| level.price).collect();
        assert!(bids.windows(2).all(|pair| pair[0] > pair[1]));
        assert!(asks.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn margin_account_quotes_both_sides_without_base_inventory() {
        let mut config = config();
        config.margin = Some(MarginConfig { leverage: dec!(10) });
        let decision = compute_quotes(
            None,
            AccountSnapshot {
                net_position: dec!(0),
                free_base: dec!(0),
                free_quote: dec!(100_000),
            },
            &config,
            &scales(),
        )
        .unwrap();
        assert_eq!(decision.bids.len(), 4);
        assert_eq!(decision.asks.len(), 4);
    }

    #[test]
    fn margin_buying_power_caps_the_ladder() {
        let mut config = config();
        config.margin = Some(MarginConfig { leverage: dec!(2) });
        config.max_position = dec!(10);
        let decision = compute_quotes(
            None,
            AccountSnapshot {
                net_position: dec!(0),
                free_base: dec!(0),
                free_quote: dec!(100),
            },
            &config,
            &scales(),
        )
        .unwrap();
        // 100 USDT at 2x buys 200 / 1.3 = 153 base units; position cap is 10.
        let total_bid: Decimal = decision.bids.iter().map(|level| level.quantity).sum();
        assert!(total_bid <= dec!(10));
        assert_eq!(decision.asks.len(), 4);
    }

    #[test]
    fn degenerate_gaps_never_produce_duplicate_levels() {
        let mut depth_scales = scales();
        depth_scales.bid_gaps.fill(dec!(0.01));
        depth_scales.ask_gaps.fill(dec!(0.01));
        let decision = compute_quotes(None, account(), &config(), &depth_scales).unwrap();
        let bids: Vec<_> = decision.bids.iter().map(|level| level.price).collect();
        let asks: Vec<_> = decision.asks.iter().map(|level| level.price).collect();
        assert!(bids.windows(2).all(|pair| pair[0] > pair[1]));
        assert!(asks.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn position_capacity_scales_all_levels_proportionally() {
        let decision = compute_quotes(
            None,
            AccountSnapshot {
                net_position: dec!(98),
                ..account()
            },
            &config(),
            &scales(),
        )
        .unwrap();
        let total_bid: Decimal = decision.bids.iter().map(|level| level.quantity).sum();
        assert!(total_bid <= dec!(2));
        assert!(!decision.bids.is_empty());
        assert_eq!(decision.asks.len(), 4);
    }
}
