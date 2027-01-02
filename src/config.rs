use std::env;

use anyhow::{Context, Result, bail};
use rust_decimal::Decimal;

#[derive(Clone, Debug)]
pub struct VenueConfig {
    pub rest_url: String,
    pub ws_url: String,
    pub target: String,
    pub user_id: u64,
}

#[derive(Clone, Debug)]
pub struct MarketMakerConfig {
    pub trading_enabled: bool,
    pub order_size: Decimal,
    pub max_position: Decimal,
    pub half_spread: Decimal,
    pub inventory_skew: Decimal,
    pub fallback_fair_price: Option<Decimal>,
    /// Optional fixed fair value that overrides live quote/mark feedback
    /// (used by targets with no external reference source).
    pub static_fair_price: Option<Decimal>,
    pub requote_interval_ms: u64,
    pub depth_levels: usize,
    pub level_step_bps: Decimal,
    pub level_size_growth: Decimal,
    pub depth_size_jitter: Decimal,
    pub depth_refresh_ms: u64,
    /// Cancel any resting orders for this user before quoting starts.
    pub cancel_stale_on_start: bool,
    /// Initial delay before retrying after a venue halt/rejection.
    pub recovery_initial_ms: u64,
    /// Maximum exponential recovery delay.
    pub recovery_max_ms: u64,
    /// Rotate a resting order once its cached event history reaches this many
    /// events (0 disables rotation).
    pub order_rotate_events: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StrategyMode {
    /// Passive multi-level market maker (the original spot/perp bot).
    Maker,
    /// Tight-spread perpetual scalper with take-profit/stop-loss exits.
    Scalp,
}

impl StrategyMode {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "maker" | "mm" | "market_maker" | "market-maker" => Ok(Self::Maker),
            "scalp" | "scalper" | "scalping" => Ok(Self::Scalp),
            other => bail!("invalid MM_STRATEGY {other:?}; expected maker or scalp"),
        }
    }
}

/// Perpetual scalping parameters. Quotes are passive post-only entries around
/// the venue mark; filled positions exit through a passive take-profit order,
/// an active reduce-only stop/timeout IOC close, or a marketable IOC close when
/// the target is already crossed.
#[derive(Clone, Debug)]
pub struct ScalpConfig {
    pub order_size: Decimal,
    pub max_position: Decimal,
    /// Half-spread from the mark for the resting entry quotes, in basis points.
    pub half_spread_bps: Decimal,
    /// Distance from the fill price to the passive take-profit target, in bps.
    pub take_profit_bps: Decimal,
    /// Adverse move from the fill price that triggers a reduce-only close, in bps.
    pub stop_loss_bps: Decimal,
    /// Maximum time a position may stay open before a reduce-only timeout close.
    pub max_hold_ms: u64,
    /// Strategy review/requote cadence.
    pub refresh_ms: u64,
    /// Pause after a completed round trip before quoting entries again.
    pub cooldown_ms: u64,
    /// Leverage sent with perpetual orders.
    pub leverage: u32,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub venue: VenueConfig,
    pub market_maker: MarketMakerConfig,
    pub strategy: StrategyMode,
    pub scalp: ScalpConfig,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let rest_url = env_or("DEMO_REST_URL", "http://127.0.0.1:8080");
        let ws_url = env_or("DEMO_WS_URL", "ws://127.0.0.1:8080/md/ws");
        let target = env_or("DEMO_TARGET", "gbpusd");
        let strategy = StrategyMode::parse(&env_or("MM_STRATEGY", "maker"))?;
        let default_user_id = if strategy == StrategyMode::Scalp {
            "6"
        } else if target.to_ascii_lowercase().contains("perp") {
            "2"
        } else {
            "1"
        };
        let user_id = parse_env("DEMO_USER_ID", default_user_id)?;
        let order_size = parse_env("MM_ORDER_SIZE", "1")?;
        let max_position = parse_env("MM_MAX_POSITION", "100")?;
        let half_spread = parse_env("MM_HALF_SPREAD", "0.001")?;
        let inventory_skew = parse_env("MM_INVENTORY_SKEW", "0.00001")?;
        let depth_levels = parse_env("MM_DEPTH_LEVELS", "5")?;
        let level_step_bps = parse_env("MM_DEPTH_STEP_BPS", "4")?;
        let level_size_growth = parse_env("MM_DEPTH_SIZE_GROWTH", "1.35")?;
        let depth_size_jitter = parse_env("MM_DEPTH_SIZE_JITTER", "0.15")?;
        let depth_refresh_ms = parse_env("MM_DEPTH_REFRESH_MS", "4000")?;
        let recovery_initial_ms = parse_env("MM_RECOVERY_INITIAL_MS", "1000")?;
        let recovery_max_ms = parse_env("MM_RECOVERY_MAX_MS", "30000")?;
        let order_rotate_events = parse_env("MM_ORDER_ROTATE_EVENTS", "4096")?;
        let scalp_order_size = parse_env("SCALP_ORDER_SIZE", "0.001")?;
        let scalp_max_position = parse_env("SCALP_MAX_POSITION", "0.01")?;
        let scalp_half_spread_bps = parse_env("SCALP_HALF_SPREAD_BPS", "0.5")?;
        let scalp_take_profit_bps = parse_env("SCALP_TAKE_PROFIT_BPS", "1.5")?;
        let scalp_stop_loss_bps = parse_env("SCALP_STOP_LOSS_BPS", "3.0")?;
        let scalp_max_hold_ms = parse_env("SCALP_MAX_HOLD_MS", "5000")?;
        let scalp_refresh_ms = parse_env("SCALP_REFRESH_MS", "200")?;
        let scalp_cooldown_ms = parse_env("SCALP_COOLDOWN_MS", "500")?;
        let scalp_leverage = parse_env("SCALP_LEVERAGE", "5")?;
        if order_size <= Decimal::ZERO
            || max_position < order_size
            || half_spread <= Decimal::ZERO
            || inventory_skew < Decimal::ZERO
            || !(1..=20).contains(&depth_levels)
            || level_step_bps <= Decimal::ZERO
            || level_size_growth < Decimal::ONE
            || depth_size_jitter < Decimal::ZERO
            || depth_size_jitter >= Decimal::ONE
            || depth_refresh_ms == 0
            || recovery_initial_ms == 0
            || recovery_max_ms < recovery_initial_ms
        {
            bail!("invalid market-maker limits");
        }
        let static_fair_price = optional_decimal_env("MM_STATIC_FAIR_PRICE")?;
        if static_fair_price.is_some_and(|price| price <= Decimal::ZERO) {
            bail!("MM_STATIC_FAIR_PRICE must be positive");
        }
        if scalp_order_size <= Decimal::ZERO
            || scalp_max_position < scalp_order_size
            || scalp_half_spread_bps <= Decimal::ZERO
            || scalp_take_profit_bps <= Decimal::ZERO
            || scalp_stop_loss_bps <= Decimal::ZERO
            || scalp_max_hold_ms == 0
            || scalp_refresh_ms == 0
            || scalp_cooldown_ms > 60_000
            || !(1..=20).contains(&scalp_leverage)
        {
            bail!("invalid scalping limits");
        }

        Ok(Self {
            venue: VenueConfig {
                rest_url,
                ws_url,
                target,
                user_id,
            },
            market_maker: MarketMakerConfig {
                trading_enabled: parse_bool_env("MM_TRADING_ENABLED", false)?,
                order_size,
                max_position,
                half_spread,
                inventory_skew,
                fallback_fair_price: optional_decimal_env("MM_FALLBACK_FAIR_PRICE")?,
                static_fair_price,
                requote_interval_ms: parse_env("MM_REQUOTE_INTERVAL_MS", "500")?,
                depth_levels,
                level_step_bps,
                level_size_growth,
                depth_size_jitter,
                depth_refresh_ms,
                cancel_stale_on_start: parse_bool_env("MM_CANCEL_STALE_ON_START", true)?,
                recovery_initial_ms,
                recovery_max_ms,
                order_rotate_events,
            },
            strategy,
            scalp: ScalpConfig {
                order_size: scalp_order_size,
                max_position: scalp_max_position,
                half_spread_bps: scalp_half_spread_bps,
                take_profit_bps: scalp_take_profit_bps,
                stop_loss_bps: scalp_stop_loss_bps,
                max_hold_ms: scalp_max_hold_ms,
                refresh_ms: scalp_refresh_ms,
                cooldown_ms: scalp_cooldown_ms,
                leverage: scalp_leverage,
            },
        })
    }
}

fn env_or(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

fn parse_env<T>(name: &str, default: &str) -> Result<T>
where
    T: std::str::FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    env_or(name, default)
        .parse()
        .with_context(|| format!("invalid {name}"))
}

fn optional_decimal_env(name: &str) -> Result<Option<Decimal>> {
    match env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(Some(
            value.parse().with_context(|| format!("invalid {name}"))?,
        )),
        _ => Ok(None),
    }
}

fn parse_bool_env(name: &str, default: bool) -> Result<bool> {
    match env::var(name) {
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => bail!("invalid {name}; expected true/false"),
        },
        Err(_) => Ok(default),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strategy_mode_parser_accepts_maker_and_scalper_aliases() {
        assert_eq!(StrategyMode::parse("maker").unwrap(), StrategyMode::Maker);
        assert_eq!(StrategyMode::parse("MM").unwrap(), StrategyMode::Maker);
        assert_eq!(StrategyMode::parse("scalp").unwrap(), StrategyMode::Scalp);
        assert_eq!(
            StrategyMode::parse("scalping").unwrap(),
            StrategyMode::Scalp
        );
        assert!(StrategyMode::parse("unknown").is_err());
    }

    #[test]
    fn boolean_parser_accepts_common_forms() {
        unsafe { env::set_var("MM_TEST_BOOL", "yes") };
        assert!(parse_bool_env("MM_TEST_BOOL", false).unwrap());
        unsafe { env::set_var("MM_TEST_BOOL", "off") };
        assert!(!parse_bool_env("MM_TEST_BOOL", true).unwrap());
        unsafe { env::remove_var("MM_TEST_BOOL") };
    }
}
