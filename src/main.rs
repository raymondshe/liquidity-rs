use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use anyhow::{Result, bail};
use log::LevelFilter;
use nautilus_common::{enums::Environment, logging::logger::LoggerConfig};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_live::{config::LiveExecutionEngineConfig, node::LiveNode};
use nautilus_model::{
    identifiers::{StrategyId, TraderId},
    instruments::Instrument,
};
use rust_decimal::Decimal;

use liquidity_rs::{
    adapter::{
        config::DemoClientConfig,
        factories::{DemoDataClientFactory, DemoExecutionClientFactory},
        instrument::{instrument_from_config, is_perpetual},
    },
    config::{Config, StrategyMode},
    quoting::{MarginConfig, QuoteConfig},
    reference::{ReferencePrice, VenuePosition},
    scalper::{PerpScalper, ScalpStrategyConfig},
    strategy::{SpotMarketMaker, SpotMarketMakerConfig},
    venue::{
        http::DemoHttpClient,
        model::{is_maker_owned_client_id_for_tag, is_pending_cancel_order_status},
    },
};

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let config = Config::from_env()?;
    let bootstrap = DemoHttpClient::new(
        &config.venue.rest_url,
        &config.venue.target,
        config.venue.user_id,
    )?;
    let mut retry = Duration::from_millis(config.market_maker.recovery_initial_ms);
    let max_retry = Duration::from_millis(config.market_maker.recovery_max_ms);
    let state = loop {
        match bootstrap.state(20).await {
            Ok(state) => break state,
            Err(error) => {
                eprintln!(
                    "venue state unavailable: {error}; retrying in {}ms",
                    retry.as_millis()
                );
                tokio::time::sleep(retry).await;
                retry = retry.saturating_mul(2).min(max_retry);
            }
        }
    };
    let perpetual = is_perpetual(&state.product);
    if config.strategy == StrategyMode::Scalp && !perpetual {
        bail!(
            "MM_STRATEGY=scalp requires a perpetual target; {} is {}",
            config.venue.target,
            state.product
        );
    }
    let market_session = state.market_session.clone();
    let market_open = Arc::new(AtomicBool::new(market_session.open));
    if market_session.market_hours.is_some() {
        log::info!("market hours session: {}", market_session.describe());
        let flag = Arc::clone(&market_open);
        let client = bootstrap.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut last = flag.load(Ordering::Relaxed);
            loop {
                interval.tick().await;
                match client.market_session().await {
                    Ok(session) => {
                        if session.open != last {
                            log::info!("market session changed -> {}", session.describe());
                            last = session.open;
                        }
                        flag.store(session.open, Ordering::Relaxed);
                    }
                    Err(error) => log::debug!("market session poll failed: {error}"),
                }
            }
        });
    }
    let reference_price = ReferencePrice::new(Duration::from_secs(15));
    let ts_init = get_atomic_clock_realtime().get_time_ns();
    let instrument = instrument_from_config(
        &state.symbol.config,
        &config.venue.target,
        &state.product,
        ts_init,
    )?;
    let instrument_id = instrument.id();

    let venue_mark = state
        .perp
        .as_ref()
        .and_then(|perp| perp.fair_price())
        .and_then(|price| price.parse::<Decimal>().ok());
    if let Some(mark) = venue_mark {
        reference_price.set(mark);
    }
    let fallback_fair_price = match config.market_maker.fallback_fair_price {
        Some(price) => Some(price),
        None => venue_mark.or_else(|| {
            let last_trade = state
                .book
                .last_trade_price
                .as_deref()
                .and_then(|price| price.parse::<Decimal>().ok());
            last_trade.or_else(|| {
                let bid = state
                    .book
                    .depth
                    .bids
                    .first()?
                    .price
                    .parse::<Decimal>()
                    .ok()?;
                let ask = state
                    .book
                    .depth
                    .asks
                    .first()?
                    .price
                    .parse::<Decimal>()
                    .ok()?;
                Some((bid + ask) / Decimal::TWO)
            })
        }),
    };
    let Some(fallback_fair_price) = fallback_fair_price else {
        bail!("no fallback fair price available; set MM_FALLBACK_FAIR_PRICE")
    };

    let maker_order_tag = match config.strategy {
        StrategyMode::Maker => "001",
        StrategyMode::Scalp => "002",
    };
    if config.market_maker.trading_enabled && config.market_maker.cancel_stale_on_start {
        cancel_stale_orders(&bootstrap, maker_order_tag).await;
    }

    let quote_tick: Decimal = state.symbol.config.price_tick.parse()?;
    let quote_lot: Decimal = state.symbol.config.base_lot.parse()?;
    let quote = QuoteConfig {
        tick: quote_tick,
        lot: quote_lot,
        order_size: config.market_maker.order_size,
        max_position: config.market_maker.max_position,
        half_spread: config.market_maker.half_spread,
        inventory_skew: config.market_maker.inventory_skew,
        fallback_fair_price,
        depth_levels: config.market_maker.depth_levels,
        level_step_bps: config.market_maker.level_step_bps,
        level_size_growth: config.market_maker.level_size_growth,
        margin: perpetual.then_some(MarginConfig {
            leverage: Decimal::from(10),
        }),
    };
    let initial_position = state
        .perp
        .as_ref()
        .and_then(|perp| perp.net_position(config.venue.user_id));
    let initial_entry_price = state
        .perp
        .as_ref()
        .and_then(|perp| perp.entry_price(config.venue.user_id));
    let maker_strategy = (config.strategy == StrategyMode::Maker).then(|| {
        let mut strategy_config =
            SpotMarketMakerConfig::new(instrument_id, quote, config.market_maker.trading_enabled);
        strategy_config.requote_interval_ms = config.market_maker.requote_interval_ms;
        strategy_config.depth_size_jitter = config.market_maker.depth_size_jitter;
        strategy_config.depth_refresh_ms = config.market_maker.depth_refresh_ms;
        strategy_config.batch_placements = true;
        strategy_config.recovery_initial_ms = config.market_maker.recovery_initial_ms;
        strategy_config.recovery_max_ms = config.market_maker.recovery_max_ms;
        strategy_config.order_rotate_events = config.market_maker.order_rotate_events;
        if market_session.market_hours.is_some() {
            strategy_config.market_open = Some(Arc::clone(&market_open));
        }
        // Mark-enabled markets (perps and external-reference spot symbols such
        // as SPYI/USD) follow the venue mark stream; silent streams leave the
        // reference empty so spot makers keep using their local/book fallback.
        strategy_config.reference_price = Some(reference_price.clone());
        strategy_config.static_fair_price = config.market_maker.static_fair_price;
        if perpetual {
            strategy_config.base.strategy_id = Some(StrategyId::from("PERP_MM-001"));
            let venue_position = Arc::new(Mutex::new(initial_position));
            strategy_config.venue_position = Some(Arc::clone(&venue_position));
            let position_http = bootstrap.clone();
            let user_id = config.venue.user_id;
            let position_state = venue_position;
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(2));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    interval.tick().await;
                    match position_http.state(20).await {
                        Ok(venue) => {
                            let position = venue
                                .perp
                                .as_ref()
                                .and_then(|perp| perp.net_position(user_id));
                            if let Some(position) = position {
                                let mut guard =
                                    position_state.lock().expect("venue position sync poisoned");
                                if *guard != Some(position) {
                                    let previous = *guard;
                                    *guard = Some(position);
                                    log::debug!(
                                        "venue perp position sync: {} -> {position}",
                                        previous.map_or_else(
                                            || "unknown".to_string(),
                                            |value| value.to_string()
                                        )
                                    );
                                }
                            }
                        }
                        Err(error) => log::debug!("venue perp position sync failed: {error}"),
                    }
                }
            });
        }
        strategy_config
    });
    let scalp_strategy = (config.strategy == StrategyMode::Scalp).then(|| {
        let mut strategy_config = ScalpStrategyConfig::new(
            instrument_id,
            quote_tick,
            quote_lot,
            fallback_fair_price,
            config.scalp.clone(),
            config.market_maker.trading_enabled,
        );
        strategy_config.reference_price = Some(reference_price.clone());
        strategy_config.initial_position = initial_position;
        strategy_config.initial_entry_price = initial_entry_price;
        strategy_config.recovery_initial_ms = config.market_maker.recovery_initial_ms;
        strategy_config.recovery_max_ms = config.market_maker.recovery_max_ms;
        let venue_position = VenuePosition::new();
        if let Some(position) = initial_position {
            venue_position.set(position, initial_entry_price);
        }
        strategy_config.venue_position = Some(venue_position.clone());
        let position_http = bootstrap.clone();
        let user_id = config.venue.user_id;
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(2));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                match position_http.state(20).await {
                    Ok(venue) => {
                        let Some(perp) = venue.perp.as_ref() else {
                            continue;
                        };
                        let Some(position) = perp.net_position(user_id) else {
                            continue;
                        };
                        venue_position.set(position, perp.entry_price(user_id));
                    }
                    Err(error) => log::debug!("scalp venue position sync failed: {error}"),
                }
            }
        });
        strategy_config
    });

    let mut client_config = DemoClientConfig::new(
        config.venue.clone(),
        config.market_maker.trading_enabled,
        perpetual,
    );
    client_config.leverage =
        (config.strategy == StrategyMode::Scalp).then_some(config.scalp.leverage);
    client_config.maker_order_tag = Some(maker_order_tag.to_string());
    client_config.reference_price = reference_price;
    let stdout_level = std::env::var("LIQUIDITY_LOG_LEVEL")
        .ok()
        .and_then(|level| level.parse().ok())
        .unwrap_or(LevelFilter::Info);
    // Nautilus 0.69.0's risk engine uses saturating subtraction while sizing
    // quantity-reduction deltas, producing benign warnings on every size
    // decrease. The trading, execution and portfolio modules log every event,
    // account update and command at INFO, which dominates multi-GB bot logs.
    // Suppress those by default; NAUTILUS_LOG overrides the full spec.
    let default_log_spec = format!(
        "stdout={stdout_level};nautilus_model::types::quantity=Off;nautilus_common::cache=Warn;nautilus_trading::strategy=Warn;nautilus_execution::engine=Warn;nautilus_portfolio::portfolio=Warn"
    );
    let log_spec = std::env::var("NAUTILUS_LOG").unwrap_or(default_log_spec);
    let mut logging = LoggerConfig::from_spec(&log_spec).unwrap_or_else(|error| {
        eprintln!(
            "invalid NAUTILUS_LOG spec ({error}); falling back to LIQUIDITY_LOG_LEVEL={stdout_level}"
        );
        LoggerConfig {
            stdout_level,
            ..Default::default()
        }
    });
    logging.use_tracing = true;
    // Live orders are rotated by the strategy; purge terminal orders and
    // account events so closed-order history cannot grow without bound.
    let exec_engine_config = LiveExecutionEngineConfig {
        purge_closed_orders_interval_mins: Some(5),
        purge_closed_orders_buffer_mins: Some(1),
        purge_account_events_interval_mins: Some(5),
        purge_account_events_lookback_mins: Some(60),
        ..Default::default()
    };
    let mut node = LiveNode::builder(TraderId::from("LIQUIDITY-001"), Environment::Live)?
        .with_name("LIQUIDITY-RS-001")
        .with_logging(logging)
        .with_exec_engine_config(exec_engine_config)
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

    let (order_size, max_position, mode) = match config.strategy {
        StrategyMode::Maker => (
            config.market_maker.order_size,
            config.market_maker.max_position,
            "maker",
        ),
        StrategyMode::Scalp => (config.scalp.order_size, config.scalp.max_position, "scalp"),
    };
    log::info!(
        "starting {} on {} ({}): mode={} order_size={} max_position={} fallback={} trading_enabled={}",
        instrument_id,
        config.venue.target,
        state.product,
        mode,
        order_size,
        max_position,
        fallback_fair_price,
        config.market_maker.trading_enabled
    );
    if let Some(strategy) = maker_strategy {
        node.add_strategy(SpotMarketMaker::new(strategy))?;
    }
    if let Some(strategy) = scalp_strategy {
        node.add_strategy(PerpScalper::new(strategy))?;
    }
    node.run().await?;
    Ok(())
}

/// Cancels resting orders left behind by a previous process before quoting
/// starts. Without this a restart would stack a second ladder on the book.
///
/// Runs before `LiveNode` initializes logging, so it reports on stderr.
async fn cancel_stale_orders(client: &DemoHttpClient, maker_order_tag: &str) {
    for attempt in 0..4 {
        let state = match client.state(20).await {
            Ok(state) => state,
            Err(error) => {
                eprintln!("unable to inspect stale orders: {error}");
                return;
            }
        };
        let stale: Vec<_> = state
            .orders
            .items
            .iter()
            .filter(|desk_order| {
                desk_order
                    .order
                    .owner_id
                    .is_none_or(|owner| owner == client.user_id())
            })
            // Only this strategy's own Nautilus client ids. Simulators
            // sharing the account use `trade-sim-*`, and another strategy
            // sharing the account has a different order tag; legacy `seq-*` /
            // `shard-*` rows are not ours to cancel. Pending cancels are
            // already in flight.
            .filter(|desk_order| {
                is_maker_owned_client_id_for_tag(
                    desk_order.client_order_id.as_deref(),
                    maker_order_tag,
                )
            })
            .filter(|desk_order| {
                !desk_order
                    .status
                    .as_deref()
                    .is_some_and(is_pending_cancel_order_status)
            })
            .collect();
        if stale.is_empty() {
            if attempt > 0 {
                eprintln!("stale orders cleared; starting quotes");
            }
            return;
        }
        eprintln!(
            "cancelling {} stale resting orders before startup",
            stale.len()
        );
        let mut intents = Vec::new();
        for desk_order in stale {
            let order = &desk_order.order;
            let client_request_id = format!(
                "mm-startup-cancel-{}-{}",
                order.sequence,
                get_atomic_clock_realtime().get_time_ns()
            );
            match client
                .cancel(&order.side, &order.price, order.sequence, client_request_id)
                .await
            {
                Ok(response) => {
                    if let Some(reason) = response.rejection_reason() {
                        eprintln!("startup cancel for {} rejected: {reason}", order.sequence);
                    } else if let Some(intent_id) = response.intent_id {
                        intents.push(intent_id);
                    }
                }
                Err(error) => {
                    eprintln!("startup cancel for {} failed: {error}", order.sequence);
                }
            }
        }
        for intent_id in intents {
            for _ in 0..50 {
                match client.order_intent(&intent_id).await {
                    Ok(intent)
                        if matches!(intent.state.as_str(), "cancelled" | "canceled")
                            || intent.cancel.as_deref() == Some("done") =>
                    {
                        break;
                    }
                    Ok(intent)
                        if matches!(
                            intent.cancel.as_deref(),
                            Some("rejected" | "failed" | "error")
                        ) =>
                    {
                        eprintln!(
                            "startup cancel intent {intent_id} rejected: {:?}",
                            intent.cancel
                        );
                        break;
                    }
                    Ok(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                    Err(error) => {
                        eprintln!("unable to poll startup cancel intent {intent_id}: {error}");
                        break;
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    eprintln!("warning: stale orders remain after four cancel rounds");
}
