use anyhow::{Context, Result, bail};
use log::LevelFilter;
use nautilus_common::{enums::Environment, logging::logger::LoggerConfig};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_live::node::LiveNode;
use nautilus_model::{identifiers::TraderId, instruments::Instrument};

use liquidity_rs::{
    adapter::{
        config::DemoClientConfig,
        factories::{DemoDataClientFactory, DemoExecutionClientFactory},
        instrument::instrument_from_config,
    },
    config::Config,
    quoting::QuoteConfig,
    strategy::{SpotMarketMaker, SpotMarketMakerConfig},
    venue::http::DemoHttpClient,
};

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let config = Config::from_env()?;
    let bootstrap = DemoHttpClient::new(
        &config.venue.rest_url,
        &config.venue.target,
        config.venue.user_id,
    )?;
    let state = bootstrap.state(20).await?;
    let ts_init = get_atomic_clock_realtime().get_time_ns();
    let instrument = instrument_from_config(&state.symbol.config, &config.venue.target, ts_init)?;
    let instrument_id = instrument.id();

    let fallback_fair_price = match config.market_maker.fallback_fair_price {
        Some(price) => Some(price),
        None => state
            .book
            .last_trade_price
            .as_deref()
            .map(str::parse)
            .transpose()
            .context("invalid last_trade_price")?
            .or_else(|| {
                let bid = state
                    .book
                    .depth
                    .bids
                    .first()?
                    .price
                    .parse::<rust_decimal::Decimal>()
                    .ok()?;
                let ask = state
                    .book
                    .depth
                    .asks
                    .first()?
                    .price
                    .parse::<rust_decimal::Decimal>()
                    .ok()?;
                Some((bid + ask) / rust_decimal::Decimal::TWO)
            }),
    };
    let Some(fallback_fair_price) = fallback_fair_price else {
        bail!("no fallback fair price available; set MM_FALLBACK_FAIR_PRICE")
    };

    let quote = QuoteConfig {
        tick: state.symbol.config.price_tick.parse()?,
        lot: state.symbol.config.base_lot.parse()?,
        order_size: config.market_maker.order_size,
        max_position: config.market_maker.max_position,
        half_spread: config.market_maker.half_spread,
        inventory_skew: config.market_maker.inventory_skew,
        fallback_fair_price,
        depth_levels: config.market_maker.depth_levels,
        level_step_bps: config.market_maker.level_step_bps,
        level_size_growth: config.market_maker.level_size_growth,
    };
    let mut strategy_config =
        SpotMarketMakerConfig::new(instrument_id, quote, config.market_maker.trading_enabled);
    strategy_config.requote_interval_ms = config.market_maker.requote_interval_ms;
    strategy_config.depth_size_jitter = config.market_maker.depth_size_jitter;
    strategy_config.depth_refresh_ms = config.market_maker.depth_refresh_ms;

    let client_config =
        DemoClientConfig::new(config.venue.clone(), config.market_maker.trading_enabled);
    let stdout_level = std::env::var("LIQUIDITY_LOG_LEVEL")
        .ok()
        .and_then(|level| level.parse().ok())
        .unwrap_or(LevelFilter::Info);
    let logging = LoggerConfig {
        stdout_level,
        use_tracing: true,
        ..Default::default()
    };
    let mut node = LiveNode::builder(TraderId::from("LIQUIDITY-001"), Environment::Live)?
        .with_name("LIQUIDITY-RS-001")
        .with_logging(logging)
        .add_data_client(
            None,
            Box::new(DemoDataClientFactory),
            Box::new(client_config.clone()),
        )?
        .add_exec_client(
            None,
            Box::new(DemoExecutionClientFactory),
            Box::new(client_config),
        )?
        .with_reconciliation(false)
        .with_delay_post_stop_secs(2)
        .build()?;

    log::info!(
        "starting {} on {}: order_size={} max_position={} fallback={} trading_enabled={}",
        instrument_id,
        config.venue.target,
        config.market_maker.order_size,
        config.market_maker.max_position,
        fallback_fair_price,
        config.market_maker.trading_enabled
    );
    node.add_strategy(SpotMarketMaker::new(strategy_config))?;
    node.run().await?;
    Ok(())
}
