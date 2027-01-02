use std::{
    cell::RefCell,
    rc::Rc,
    sync::{Arc, Mutex},
};

use anyhow::{Result, bail};
use async_trait::async_trait;
use nautilus_common::{
    clients::DataClient,
    clock::Clock,
    live::{runner::get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            SubscribeBookDeltas, SubscribeBookDepth, SubscribeQuotes, SubscribeTrades,
            UnsubscribeBookDeltas, UnsubscribeBookDepth, UnsubscribeQuotes, UnsubscribeTrades,
        },
    },
};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{Data, QuoteTick, TradeTick},
    enums::AggressorSide,
    identifiers::{ClientId, InstrumentId, TradeId, Venue},
    instruments::Instrument,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};

use super::{MATCHENGINE_VENUE, config::DemoClientConfig, instrument::instrument_from_config};
use crate::{
    reference::ReferencePrice,
    venue::{
        book::{BookTicker, LocalBook},
        http::DemoHttpClient,
        ws::{MarketDataEvent, TradeEvent, run_market_data_stream},
    },
};

#[derive(Debug, Default)]
struct DataState {
    instrument_id: Option<InstrumentId>,
    price_precision: u8,
    size_precision: u8,
    quotes_subscribed: bool,
    trades_subscribed: bool,
    book: LocalBook,
    last_quote: Option<(Decimal, Decimal, Decimal, Decimal)>,
}

pub struct DemoDataClient {
    client_id: ClientId,
    config: DemoClientConfig,
    http: DemoHttpClient,
    clock: Rc<RefCell<dyn Clock>>,
    sender: Option<EventSender<DataEvent>>,
    state: Arc<Mutex<DataState>>,
    shutdown: Option<watch::Sender<bool>>,
    stream_task: Option<JoinHandle<()>>,
    processor_task: Option<JoinHandle<()>>,
    connected: bool,
    started: bool,
}

impl std::fmt::Debug for DemoDataClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DemoDataClient")
            .field("client_id", &self.client_id)
            .field("connected", &self.connected)
            .finish()
    }
}

impl DemoDataClient {
    pub fn new(
        client_id: ClientId,
        config: DemoClientConfig,
        clock: Rc<RefCell<dyn Clock>>,
    ) -> Result<Self> {
        let http = DemoHttpClient::new(
            &config.venue.rest_url,
            &config.venue.target,
            config.venue.user_id,
        )?;
        Ok(Self {
            client_id,
            config,
            http,
            clock,
            sender: None,
            state: Arc::new(Mutex::new(DataState::default())),
            shutdown: None,
            stream_task: None,
            processor_task: None,
            connected: false,
            started: false,
        })
    }

    fn stop_tasks(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }
        if let Some(task) = self.stream_task.take() {
            task.abort();
        }
        if let Some(task) = self.processor_task.take() {
            task.abort();
        }
        self.connected = false;
        self.state.lock().expect("data state poisoned").book = LocalBook::new();
    }
}

#[async_trait(?Send)]
impl DataClient for DemoDataClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(*MATCHENGINE_VENUE)
    }

    fn start(&mut self) -> Result<()> {
        if self.started {
            return Ok(());
        }
        self.sender = Some(get_data_event_sender());
        self.started = true;
        Ok(())
    }

    fn stop(&mut self) -> Result<()> {
        self.stop_tasks();
        self.started = false;
        Ok(())
    }

    fn reset(&mut self) -> Result<()> {
        self.stop_tasks();
        self.state.lock().expect("data state poisoned").last_quote = None;
        Ok(())
    }

    fn dispose(&mut self) -> Result<()> {
        self.stop()
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    fn is_disconnected(&self) -> bool {
        !self.connected
    }

    async fn connect(&mut self) -> Result<()> {
        if self.connected {
            return Ok(());
        }
        let state = self.http.state(20).await?;
        let instrument = instrument_from_config(
            &state.symbol.config,
            &self.config.venue.target,
            &state.product,
            self.clock.borrow().timestamp_ns(),
        )?;
        let reference_price = self.config.reference_price.clone();
        let sender = self.sender.clone().unwrap_or_else(get_data_event_sender);
        let instrument_id = instrument.id();
        let price_precision = instrument.price_precision();
        let size_precision = instrument.size_precision();
        sender.send(DataEvent::Data(Data::Instrument(Box::new(instrument))))?;
        {
            let mut state = self.state.lock().expect("data state poisoned");
            state.instrument_id = Some(instrument_id);
            state.price_precision = price_precision;
            state.size_precision = size_precision;
        }

        let (event_tx, event_rx) = mpsc::channel(2048);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let stream = tokio::spawn(run_market_data_stream(
            self.config.venue.ws_url.clone(),
            self.config.venue.target.clone(),
            event_tx,
            shutdown_rx,
        ));
        let processor = tokio::spawn(process_market_data(
            event_rx,
            sender,
            Arc::clone(&self.state),
            self.config.venue.target.clone(),
            reference_price,
        ));
        self.shutdown = Some(shutdown_tx);
        self.stream_task = Some(stream);
        self.processor_task = Some(processor);
        self.connected = true;
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.stop_tasks();
        Ok(())
    }

    fn subscribe_quotes(&mut self, _cmd: SubscribeQuotes) -> Result<()> {
        self.state
            .lock()
            .expect("data state poisoned")
            .quotes_subscribed = true;
        Ok(())
    }

    fn unsubscribe_quotes(&mut self, _cmd: &UnsubscribeQuotes) -> Result<()> {
        self.state
            .lock()
            .expect("data state poisoned")
            .quotes_subscribed = false;
        Ok(())
    }

    fn subscribe_trades(&mut self, _cmd: SubscribeTrades) -> Result<()> {
        self.state
            .lock()
            .expect("data state poisoned")
            .trades_subscribed = true;
        Ok(())
    }

    fn unsubscribe_trades(&mut self, _cmd: &UnsubscribeTrades) -> Result<()> {
        self.state
            .lock()
            .expect("data state poisoned")
            .trades_subscribed = false;
        Ok(())
    }

    fn subscribe_book_deltas(&mut self, _cmd: SubscribeBookDeltas) -> Result<()> {
        bail!("order-book delta subscriptions are not implemented yet")
    }

    fn unsubscribe_book_deltas(&mut self, _cmd: &UnsubscribeBookDeltas) -> Result<()> {
        Ok(())
    }

    fn subscribe_book_depth(&mut self, _cmd: SubscribeBookDepth) -> Result<()> {
        bail!("order-book depth subscriptions are not implemented yet")
    }

    fn unsubscribe_book_depth(&mut self, _cmd: &UnsubscribeBookDepth) -> Result<()> {
        Ok(())
    }
}

async fn process_market_data(
    mut receiver: mpsc::Receiver<MarketDataEvent>,
    sender: EventSender<DataEvent>,
    state: Arc<Mutex<DataState>>,
    target: String,
    reference_price: ReferencePrice,
) {
    let mut mark_healthy: Option<bool> = None;
    while let Some(event) = receiver.recv().await {
        match event {
            MarketDataEvent::Connected => log::info!("matchengine market data ready"),
            MarketDataEvent::Snapshot(snapshot) => {
                let ts_event = snapshot.event_time_ms;
                let mut state = state.lock().expect("data state poisoned");
                if let Err(error) = state.book.apply_snapshot(snapshot) {
                    log::warn!("failed to apply depth snapshot: {error}");
                    continue;
                }
                emit_book_quote(&sender, &mut state, &target, ts_event);
            }
            MarketDataEvent::Depth(update) => {
                let ts_event = update.event_time_ms;
                let mut state = state.lock().expect("data state poisoned");
                match state.book.apply_update(update) {
                    Ok(_) => emit_book_quote(&sender, &mut state, &target, ts_event),
                    Err(error) => {
                        log::warn!("depth synchronization failed: {error}");
                        state.last_quote = None;
                    }
                }
            }
            MarketDataEvent::Quote(ticker) => {
                let mut state = state.lock().expect("data state poisoned");
                emit_ticker_quote(&sender, &mut state, &target, ticker);
            }
            MarketDataEvent::Trade(trade) => {
                let state = state.lock().expect("data state poisoned");
                if !state.trades_subscribed {
                    continue;
                }
                let Some(tick) = trade_tick(&state, &target, trade) else {
                    continue;
                };
                if let Err(error) = sender.send(DataEvent::Data(Data::Trade(tick))) {
                    log::warn!("failed to publish trade: {error}");
                    break;
                }
            }
            MarketDataEvent::MarkPrice(mark) => {
                if mark.healthy == Some(false) {
                    // Keep the last positive reference until its normal
                    // staleness bound expires. A single transient unhealthy
                    // frame during an upstream poll hiccup must not make the
                    // maker fall back to the local book mid (which feeds back
                    // on its own quotes). Disconnect still clears it.
                    if mark_healthy != Some(false) {
                        log::warn!(
                            "venue mark price is unhealthy for {target}; retaining last reference until it expires"
                        );
                    } else {
                        log::debug!("venue mark price remains unhealthy for {target}");
                    }
                    mark_healthy = Some(false);
                    continue;
                }
                match mark.mark_price.parse::<Decimal>() {
                    Ok(price) if price > Decimal::ZERO => {
                        if mark_healthy == Some(false) {
                            log::info!("venue mark price recovered for {target}: {price}");
                        }
                        mark_healthy = Some(true);
                        reference_price.set(price);
                    }
                    _ => log::warn!("invalid mark price for {target}: {}", mark.mark_price),
                }
            }
            MarketDataEvent::Resync(reason) => {
                // Routine depth-stream resets only invalidate the local book;
                // the separate mark-price reference remains valid until its
                // normal staleness bound or a mark/disconnect event.
                if reason.eq_ignore_ascii_case("reset") {
                    log::debug!("venue requested depth resync: {reason}");
                } else {
                    log::warn!("venue requested depth resync: {reason}");
                }
                let mut state = state.lock().expect("data state poisoned");
                state.book = LocalBook::new();
                state.last_quote = None;
            }
            MarketDataEvent::Disconnected(reason) => {
                log::warn!("market data disconnected: {reason}");
                reference_price.clear();
                mark_healthy = None;
                let mut state = state.lock().expect("data state poisoned");
                state.book = LocalBook::new();
                state.last_quote = None;
            }
        }
    }
}

fn emit_book_quote(
    sender: &EventSender<DataEvent>,
    state: &mut DataState,
    target: &str,
    ts_event: Option<u64>,
) {
    if !state.quotes_subscribed {
        return;
    }
    let (Some((bid_price, bid_size)), Some((ask_price, ask_size))) =
        (state.book.best_bid(), state.book.best_ask())
    else {
        return;
    };
    emit_quote(
        sender, state, target, bid_price, bid_size, ask_price, ask_size, ts_event,
    );
}

fn emit_ticker_quote(
    sender: &EventSender<DataEvent>,
    state: &mut DataState,
    target: &str,
    ticker: BookTicker,
) {
    if !state.quotes_subscribed {
        return;
    }
    let Ok(bid_price) = ticker.bid_price.parse::<Decimal>() else {
        return;
    };
    let Ok(bid_size) = ticker.bid_quantity.parse::<Decimal>() else {
        return;
    };
    let Ok(ask_price) = ticker.ask_price.parse::<Decimal>() else {
        return;
    };
    let Ok(ask_size) = ticker.ask_quantity.parse::<Decimal>() else {
        return;
    };
    if bid_price <= Decimal::ZERO || ask_price <= Decimal::ZERO {
        return;
    }
    emit_quote(
        sender,
        state,
        target,
        bid_price,
        bid_size,
        ask_price,
        ask_size,
        ticker.event_time_ms,
    );
}

#[allow(clippy::too_many_arguments)]
fn emit_quote(
    sender: &EventSender<DataEvent>,
    state: &mut DataState,
    target: &str,
    bid_price: Decimal,
    bid_size: Decimal,
    ask_price: Decimal,
    ask_size: Decimal,
    ts_event: Option<u64>,
) {
    let values = (bid_price, bid_size, ask_price, ask_size);
    if state.last_quote == Some(values) {
        return;
    }
    let ts_init = get_atomic_clock_realtime().get_time_ns();
    let Some(instrument_id) = state.instrument_id else {
        return;
    };
    let (Ok(bid_price), Ok(ask_price), Ok(bid_size), Ok(ask_size)) = (
        Price::from_decimal_dp(bid_price, state.price_precision),
        Price::from_decimal_dp(ask_price, state.price_precision),
        Quantity::from_decimal_dp(bid_size, state.size_precision),
        Quantity::from_decimal_dp(ask_size, state.size_precision),
    ) else {
        log::warn!("unable to normalize quote for {target}");
        return;
    };
    let tick = QuoteTick::new(
        instrument_id,
        bid_price,
        ask_price,
        bid_size,
        ask_size,
        ts_event.map_or(ts_init, |millis| UnixNanos::from(millis * 1_000_000)),
        ts_init,
    );
    if let Err(error) = sender.send(DataEvent::Data(Data::Quote(tick))) {
        log::warn!("failed to publish quote: {error}");
        return;
    }
    state.last_quote = Some(values);
    log::debug!("quote published for {target}: {bid_price}/{ask_price}");
}

fn trade_tick(state: &DataState, _target: &str, trade: TradeEvent) -> Option<TradeTick> {
    let instrument_id = state.instrument_id?;
    let ts_init = get_atomic_clock_realtime().get_time_ns();
    let ts_event = trade
        .trade_time_ms
        .or(trade.event_time_ms)
        .map_or(ts_init, |millis| UnixNanos::from(millis * 1_000_000));
    let trade_id = TradeId::from(format!(
        "{}-{}",
        trade.log_index.unwrap_or_default(),
        trade.ordinal.unwrap_or_default()
    ));
    Some(TradeTick::new(
        instrument_id,
        Price::from_decimal_dp(trade.price.parse().ok()?, state.price_precision).ok()?,
        Quantity::from_decimal_dp(trade.quantity.parse().ok()?, state.size_precision).ok()?,
        if trade.buyer_is_maker {
            AggressorSide::Sell
        } else {
            AggressorSide::Buy
        },
        trade_id,
        ts_event,
        ts_init,
    ))
}
