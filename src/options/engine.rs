use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use futures_util::{StreamExt, stream};
use rust_decimal::Decimal;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::MissedTickBehavior,
};

use super::{
    client::{OptionsClient, is_not_trading, is_unknown_contract},
    model::{
        ChainRow, Contract, OptionSymbol, OrderView, OverviewResponse, PlaceTicket, Right, Side,
    },
    now_ms,
};
use crate::venue::private_ws::{
    OptionsOverviewFields, OptionsPrivateEvent, SharedSeqCursor, StreamHealth,
    run_options_private_stream, ws_root_from_url,
};

#[derive(Clone, Debug)]
pub struct OptionsConfig {
    pub rest_url: String,
    pub underlying: String,
    /// Optional expiry allowlist. Empty means discover every active chain.
    pub expiries: Vec<u64>,
    /// Nearest-N cap when discovering chains; zero means no cap.
    pub max_expiries: usize,
    pub expiry_horizon_ms: u64,
    pub expiry_cutoff_ms: u64,
    pub user_id: u64,
    pub order_size: Decimal,
    pub max_position: Decimal,
    pub edge_bps: Decimal,
    pub inventory_skew_bps: Decimal,
    pub tick: Decimal,
    pub cross_buffer_ticks: u32,
    pub multiplier: Decimal,
    pub refresh_ms: u64,
    pub leverage: u32,
    pub margin_buffer_bps: u32,
    pub min_buffer: Decimal,
    pub trading_enabled: bool,
    pub max_actions_per_cycle: usize,
    pub deposit_usd: Option<Decimal>,
    pub max_open_orders: usize,
    pub reconcile_every: u64,
}

impl OptionsConfig {
    pub fn from_env() -> Result<Self> {
        // An explicit allowlist pins the chains; otherwise every chain listed
        // by the venue is discovered and rolled automatically.
        let expiries = match std::env::var("OPTIONS_EXPIRIES") {
            Ok(value) if !value.trim().is_empty() => value
                .split(',')
                .filter(|value| !value.trim().is_empty())
                .map(|value| {
                    value
                        .trim()
                        .parse::<u64>()
                        .with_context(|| format!("invalid OPTIONS_EXPIRIES value {value}"))
                })
                .collect::<Result<Vec<_>>>()?,
            _ => Vec::new(),
        };
        let max_expiries: usize = parse_env("OPTIONS_MAX_EXPIRIES", "0")?;
        let horizon_days: u64 = parse_env("OPTIONS_EXPIRY_HORIZON_DAYS", "120")?;
        let cutoff_secs: u64 = parse_env("OPTIONS_EXPIRY_CUTOFF_SECS", "300")?;
        if horizon_days == 0 {
            bail!("OPTIONS_EXPIRY_HORIZON_DAYS must be positive");
        }
        let expiry_horizon_ms = horizon_days
            .checked_mul(86_400_000)
            .context("OPTIONS_EXPIRY_HORIZON_DAYS is too large")?;
        let expiry_cutoff_ms = cutoff_secs
            .checked_mul(1000)
            .context("OPTIONS_EXPIRY_CUTOFF_SECS is too large")?;
        let config = Self {
            rest_url: std::env::var("OPTIONS_REST_URL")
                .unwrap_or_else(|_| "http://127.0.0.1:8080".into()),
            underlying: std::env::var("OPTIONS_UNDERLYING").unwrap_or_else(|_| "QQQ".into()),
            expiries,
            max_expiries,
            expiry_horizon_ms,
            expiry_cutoff_ms,
            user_id: parse_env("OPTIONS_USER_ID", "4")?,
            order_size: parse_env("OPTIONS_ORDER_SIZE", "1")?,
            max_position: parse_env("OPTIONS_MAX_POSITION", "2")?,
            edge_bps: parse_env("OPTIONS_EDGE_BPS", "30")?,
            inventory_skew_bps: parse_env("OPTIONS_INVENTORY_SKEW_BPS", "20")?,
            tick: parse_env("OPTIONS_TICK", "0.01")?,
            cross_buffer_ticks: parse_env("OPTIONS_CROSS_BUFFER_TICKS", "3")?,
            multiplier: parse_env("OPTIONS_MULTIPLIER", "100")?,
            refresh_ms: parse_env("OPTIONS_REFRESH_MS", "1000")?,
            leverage: parse_env("OPTIONS_LEVERAGE", "5")?,
            margin_buffer_bps: parse_env("OPTIONS_MARGIN_BUFFER_BPS", "500")?,
            min_buffer: parse_env("OPTIONS_MIN_BUFFER", "5000")?,
            trading_enabled: parse_bool_env("OPTIONS_TRADING_ENABLED", false)?,
            max_actions_per_cycle: parse_env("OPTIONS_MAX_ACTIONS_PER_CYCLE", "60")?,
            deposit_usd: optional_decimal_env("OPTIONS_DEPOSIT_USD")?,
            max_open_orders: parse_env("OPTIONS_MAX_OPEN_ORDERS", "400")?,
            reconcile_every: parse_env("OPTIONS_RECONCILE_EVERY", "5")?,
        };
        if config.user_id == 0
            || config.order_size <= Decimal::ZERO
            || config.max_position < config.order_size
            || config.edge_bps < Decimal::ZERO
            || config.tick <= Decimal::ZERO
            || config.cross_buffer_ticks == 0
            || config.multiplier <= Decimal::ZERO
            || config.refresh_ms == 0
            || config.leverage == 0
            || config.max_actions_per_cycle == 0
            || config.max_open_orders == 0
            || config.reconcile_every == 0
        {
            bail!("invalid options market-maker configuration");
        }
        Ok(config)
    }
}

#[derive(Clone, Debug)]
struct QuoteState {
    order_id: String,
    price: Decimal,
}

#[derive(Clone, Debug)]
struct ContractState {
    contract: Contract,
    bid: Option<QuoteState>,
    ask: Option<QuoteState>,
    position: Decimal,
}

#[derive(Clone, Debug)]
struct KnownContract {
    symbol: String,
    expiry_ts: u64,
}

#[derive(Clone, Debug)]
struct ClosingContract {
    symbol: String,
    expiry_ts: u64,
    since_ms: u64,
    last_warn_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClosingWarning {
    NearExpiry,
    Overdue,
}

/// Rate-limit closing warnings per contract: once per 10s while within the
/// final 10s before expiry, then once per 5 minutes after expiry. Previously
/// an expired contract with a stuck venue cancel logged every second forever.
fn closing_warning_due(expiry_ts: u64, now_ms: u64, last_warn_ms: u64) -> Option<ClosingWarning> {
    if expiry_ts == 0 {
        return None;
    }
    let since_warn = now_ms.saturating_sub(last_warn_ms);
    if now_ms >= expiry_ts {
        (last_warn_ms == 0 || since_warn >= 300_000).then_some(ClosingWarning::Overdue)
    } else if now_ms.saturating_add(10_000) >= expiry_ts {
        (last_warn_ms == 0 || since_warn >= 10_000).then_some(ClosingWarning::NearExpiry)
    } else {
        None
    }
}

#[derive(Clone, Debug)]
enum Action {
    Place {
        symbol: String,
        side: Side,
        price: Decimal,
    },
    Amend {
        symbol: String,
        side: Side,
        order_id: String,
        price: Decimal,
        current_price: Decimal,
    },
    Cancel {
        symbol: String,
        side: Side,
        order_id: String,
    },
}

#[derive(Clone, Copy, Debug)]
struct PlaceBackoff {
    attempts: u32,
    retry_at_ms: u64,
    last_log_ms: u64,
}

const PLACE_BACKOFF_INITIAL_MS: u64 = 2_000;
const PLACE_BACKOFF_MAX_MS: u64 = 30_000;
const PLACE_FAILURE_LOG_INTERVAL_MS: u64 = 60_000;

#[derive(Clone, Debug)]
struct ActionResult {
    symbol: String,
    side: Side,
    kind: ActionKind,
    order_id: Option<String>,
    price: Option<Decimal>,
    error: Option<String>,
    not_trading: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ActionKind {
    Place,
    Amend,
    Cancel,
}

#[derive(Clone, Debug, Default)]
struct OptionsLiveCache {
    has_snapshot: bool,
    needs_resync: bool,
    seq: u64,
    available: Decimal,
    held: Decimal,
    positions: HashMap<u64, Decimal>,
    orders: HashMap<String, OrderView>,
    /// Orders observed in a terminal state. Kept so the engine can drop a
    /// tracked quote before attempting an amend the venue will reject with
    /// `options_unknown_order`.
    terminal_orders: HashSet<String>,
    updated_at: Option<Instant>,
}

impl OptionsLiveCache {
    fn apply_snapshot(&mut self, state: OptionsOverviewFields) {
        if let Some(account) = state.account {
            self.available = account.available.parse().unwrap_or(Decimal::ZERO);
            self.held = account.held.parse().unwrap_or(Decimal::ZERO);
        }
        self.positions = state
            .positions
            .iter()
            .map(|entry| {
                (
                    entry.position.contract,
                    entry.position.size.parse().unwrap_or(Decimal::ZERO),
                )
            })
            .collect();
        self.orders.clear();
        self.terminal_orders.clear();
        for entry in state.orders {
            let order = entry.order;
            if order.is_open() {
                self.orders.insert(order.id.clone(), order);
            } else {
                self.terminal_orders.insert(order.id);
            }
        }
        self.seq = state.seq;
        self.has_snapshot = true;
        self.needs_resync = false;
        self.updated_at = Some(Instant::now());
    }

    fn apply_patch(&mut self, patch: &crate::venue::private_ws::OptionsPatchFrame) {
        if patch.seq > 0 && self.seq > 0 && patch.seq <= self.seq && self.has_snapshot {
            return;
        }
        if let Some(account) = &patch.account {
            self.available = account.available.parse().unwrap_or(Decimal::ZERO);
            self.held = account.held.parse().unwrap_or(Decimal::ZERO);
        }
        if let Some(positions) = &patch.positions {
            for entry in positions {
                self.positions.insert(
                    entry.position.contract,
                    entry.position.size.parse().unwrap_or(Decimal::ZERO),
                );
            }
        }
        for contract in &patch.removed_positions {
            self.positions.remove(contract);
        }
        if let Some(orders) = &patch.orders {
            for entry in orders {
                let order = entry.order.clone();
                if order.is_open() {
                    self.terminal_orders.remove(&order.id);
                    self.orders.insert(order.id.clone(), order);
                } else {
                    self.orders.remove(&order.id);
                    self.terminal_orders.insert(order.id);
                }
            }
        }
        for removed in &patch.removed_orders {
            self.orders.remove(removed);
        }
        self.orders.retain(|_, order| order.is_open());
        // Bound the tombstone set; a tracked quote is always one of the most
        // recent orders, so dropping ancient entries cannot hide its terminal
        // state for long.
        if self.terminal_orders.len() > 4096 {
            self.terminal_orders.clear();
        }
        if patch.seq > 0 {
            self.seq = self.seq.max(patch.seq);
        }
        self.needs_resync = false;
        self.updated_at = Some(Instant::now());
    }
}

/// Removes tracked quotes whose order already reached a terminal state in the
/// private user stream. The stream's order window is not authoritative for
/// open-order reconciliation (older open rows can be trimmed), so absence from
/// the window is ignored; only an explicit terminal state clears a slot.
fn drop_terminal_quotes(
    contracts: &mut HashMap<String, ContractState>,
    terminal_orders: &HashSet<String>,
) -> usize {
    if terminal_orders.is_empty() {
        return 0;
    }
    let mut dropped = 0usize;
    for state in contracts.values_mut() {
        if state
            .bid
            .as_ref()
            .is_some_and(|quote| terminal_orders.contains(&quote.order_id))
        {
            state.bid = None;
            dropped += 1;
        }
        if state
            .ask
            .as_ref()
            .is_some_and(|quote| terminal_orders.contains(&quote.order_id))
        {
            state.ask = None;
            dropped += 1;
        }
    }
    dropped
}

struct Engine {
    config: OptionsConfig,
    client: OptionsClient,
    contracts: HashMap<String, ContractState>,
    active_expiries: BTreeSet<u64>,
    known_contracts: HashMap<u64, KnownContract>,
    closing_contracts: HashMap<u64, ClosingContract>,
    available: Decimal,
    held: Decimal,
    underlying_price: Decimal,
    overview_symbol: Option<String>,
    cycles: u64,
    last_summary_at: Option<Instant>,
    startup_sweep_done: bool,
    pending_cancels: Vec<Action>,
    place_backoff: HashMap<(String, Side), PlaceBackoff>,
    amend_backoff: HashMap<String, PlaceBackoff>,
    live: Arc<Mutex<OptionsLiveCache>>,
    health: StreamHealth,
    seq_cursor: SharedSeqCursor,
    private_shutdown: Option<watch::Sender<bool>>,
    private_tasks: Vec<JoinHandle<()>>,
}

impl Engine {
    fn new(config: OptionsConfig, client: OptionsClient) -> Self {
        Self {
            config,
            client,
            contracts: HashMap::new(),
            active_expiries: BTreeSet::new(),
            known_contracts: HashMap::new(),
            closing_contracts: HashMap::new(),
            available: Decimal::ZERO,
            held: Decimal::ZERO,
            underlying_price: Decimal::ZERO,
            overview_symbol: None,
            cycles: 0,
            last_summary_at: None,
            startup_sweep_done: false,
            pending_cancels: Vec::new(),
            place_backoff: HashMap::new(),
            amend_backoff: HashMap::new(),
            live: Arc::new(Mutex::new(OptionsLiveCache::default())),
            health: StreamHealth::default(),
            seq_cursor: SharedSeqCursor::new(0),
            private_shutdown: None,
            private_tasks: Vec::new(),
        }
    }

    fn start_private_stream(&mut self) {
        let ws_root = match ws_root_from_url(&self.config.rest_url) {
            Ok(root) => root,
            Err(error) => {
                log::warn!("options private stream disabled (invalid REST URL): {error}");
                return;
            }
        };
        let (sender, receiver) = mpsc::channel(512);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let worker = tokio::spawn(run_options_private_stream(
            self.config.rest_url.clone(),
            ws_root,
            self.config.user_id,
            self.seq_cursor.clone(),
            self.health.clone(),
            sender,
            shutdown_rx.clone(),
        ));
        let consumer = tokio::spawn(run_options_private_consumer(
            receiver,
            Arc::clone(&self.live),
            self.seq_cursor.clone(),
            shutdown_rx,
        ));
        self.private_shutdown = Some(shutdown_tx);
        self.private_tasks = vec![worker, consumer];
    }

    fn stop_private_stream(&mut self) {
        if let Some(shutdown) = self.private_shutdown.take() {
            let _ = shutdown.send(true);
        }
        for task in self.private_tasks.drain(..) {
            task.abort();
        }
        self.health = StreamHealth::default();
    }

    fn ensure_private_stream_health(&mut self) {
        if self.private_shutdown.is_some()
            && self.private_tasks.iter().any(|task| task.is_finished())
        {
            log::warn!("options private stream task ended unexpectedly; restarting");
            self.stop_private_stream();
            self.start_private_stream();
        }
    }

    fn private_ready(&self) -> bool {
        if !self.health.is_connected() {
            return false;
        }
        let cache = self
            .live
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cache.has_snapshot && !cache.needs_resync
    }

    fn apply_private_overview(&mut self) -> bool {
        if !self.private_ready() {
            return false;
        }
        let (available, held, positions) = {
            let cache = self
                .live
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (cache.available, cache.held, cache.positions.clone())
        };
        self.available = available;
        self.held = held;
        for state in self.contracts.values_mut() {
            state.position = positions
                .get(&state.contract.contract_id)
                .copied()
                .unwrap_or(Decimal::ZERO);
        }
        true
    }

    fn drop_terminal_quotes_from_private(&mut self) -> usize {
        if !self.private_ready() {
            return 0;
        }
        let live = Arc::clone(&self.live);
        let cache = live.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let dropped = drop_terminal_quotes(&mut self.contracts, &cache.terminal_orders);
        drop(cache);
        if dropped > 0 {
            log::debug!("options dropped {dropped} quote(s) whose private order state is terminal");
        }
        dropped
    }
}

async fn run_options_private_consumer(
    mut receiver: mpsc::Receiver<OptionsPrivateEvent>,
    live: Arc<Mutex<OptionsLiveCache>>,
    cursor: SharedSeqCursor,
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
                Some(OptionsPrivateEvent::Connected) => {
                    let mut cache = live.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    cache.needs_resync = true;
                }
                Some(OptionsPrivateEvent::Disconnected(reason)) => {
                    let mut cache = live.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    cache.needs_resync = true;
                    log::warn!("options private updates degraded; using REST fallback: {reason}");
                }
                Some(OptionsPrivateEvent::Snapshot(state)) => {
                    let mut cache = live.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    let was_ready = cache.has_snapshot && !cache.needs_resync;
                    cache.apply_snapshot(state);
                    cursor.set(cache.seq);
                    log::info!(
                        "options private state {} seq={} orders={} positions={}",
                        if was_ready { "updated" } else { "synced" },
                        cache.seq,
                        cache.orders.len(),
                        cache.positions.len()
                    );
                }
                Some(OptionsPrivateEvent::Patch(patch)) => {
                    let mut cache = live.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    cache.apply_patch(&patch);
                    if cache.has_snapshot && !cache.needs_resync {
                        cursor.set(cache.seq);
                    }
                }
                Some(OptionsPrivateEvent::Resync { seq }) => {
                    let mut cache = live.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    cache.needs_resync = true;
                    log::warn!(
                        "options private stream resync requested at seq={seq}; waiting for snapshot"
                    );
                }
                Some(OptionsPrivateEvent::ListenKeyExpired) => {
                    let mut cache = live.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    cache.needs_resync = true;
                    log::info!("options private listen key expired; refreshing key and resyncing");
                }
                None => {
                    let mut cache = live.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                    cache.needs_resync = true;
                    log::warn!("options private stream ended; using REST fallback");
                    return;
                }
            }
        }
    }
}

impl Engine {
    async fn startup(&mut self) -> Result<()> {
        log::info!(
            "options market maker: underlying={} expiry_mode={} allowlist={:?} max_expiries={} horizon_days={} cutoff_secs={} trading_enabled={} order_size={} max_position={}",
            self.config.underlying,
            if self.config.expiries.is_empty() {
                "auto"
            } else {
                "allowlist"
            },
            self.config.expiries,
            self.config.max_expiries,
            self.config.expiry_horizon_ms / 86_400_000,
            self.config.expiry_cutoff_ms / 1000,
            self.config.trading_enabled,
            self.config.order_size,
            self.config.max_position
        );
        self.refresh_contracts().await?;
        if let Some(amount) = self.config.deposit_usd {
            match self.deposit_target() {
                Some(target) => {
                    log::info!("depositing {amount} USD from spot into options via {target}");
                    self.client.deposit(&target, amount).await?;
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    self.refresh_contracts().await?;
                }
                None => log::warn!(
                    "no trading {} contract is available for the options deposit",
                    self.config.underlying
                ),
            }
        }
        self.sync_overview().await;
        self.refresh_underlying().await;
        if self.config.trading_enabled {
            self.startup_sweep_done = self.sweep_open_orders().await;
            // Let the venue books settle after cancelling the previous
            // ladder; otherwise the first placement can cross a book that is
            // still publishing the cancelled quotes.
            tokio::time::sleep(Duration::from_secs(3)).await;
            self.refresh_contracts().await?;
            self.sync_overview().await;
            self.refresh_underlying().await;
        }
        self.log_summary(0);
        Ok(())
    }

    fn deposit_target(&self) -> Option<String> {
        self.overview_symbol.clone().or_else(|| {
            self.contracts
                .values()
                .find(|state| state.contract.is_trading())
                .map(|state| state.contract.symbol.clone())
        })
    }

    async fn run(mut self) -> Result<()> {
        self.start_private_stream();
        if let Err(error) = self.startup().await {
            self.stop_private_stream();
            return Err(error);
        }
        let mut tick = tokio::time::interval(Duration::from_millis(self.config.refresh_ms));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let shutdown = shutdown_signal();
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    log::info!("options market maker stopping");
                    self.shutdown().await;
                    self.stop_private_stream();
                    return Ok(());
                }
                _ = tick.tick() => {
                    self.ensure_private_stream_health();
                    self.cycles += 1;
                    if let Err(error) = self.step().await {
                        log::warn!("options cycle failed: {error:#}");
                    }
                }
            }
        }
    }

    async fn step(&mut self) -> Result<()> {
        self.refresh_contracts().await?;
        self.close_expiring_orders().await;
        if self.config.trading_enabled && !self.startup_sweep_done {
            self.startup_sweep_done = self.sweep_open_orders().await;
        }
        self.sync_overview().await;
        self.refresh_underlying().await;
        self.drop_terminal_quotes_from_private();
        if self.private_ready() || self.cycles.is_multiple_of(self.config.reconcile_every) {
            self.reconcile_all().await;
        }
        let actions = if self.config.trading_enabled && !self.startup_sweep_done {
            Vec::new()
        } else {
            self.plan_actions()
        };
        let action_count = actions.len();
        if !actions.is_empty() {
            let results = self.execute_actions(actions).await;
            self.apply_results(results);
        }
        if !self.pending_cancels.is_empty() {
            let cancels = std::mem::take(&mut self.pending_cancels);
            let results = self.execute_actions(cancels).await;
            self.apply_results(results);
        }
        if self.cycles.is_multiple_of(10) || action_count > 0 {
            self.log_summary(action_count);
        }
        Ok(())
    }

    async fn refresh_contracts(&mut self) -> Result<()> {
        let now = now_ms();
        // Enforce the cutoff locally even if exchangeInfo is unavailable so
        // expiring ladders are always pulled before settlement.
        self.enforce_expiry_cutoff(now);
        let info = match self.client.exchange_info().await {
            Ok(info) => info,
            Err(error) => {
                log::warn!("unable to read options exchange info: {error}");
                return Ok(());
            }
        };
        let symbols: Vec<OptionSymbol> = info
            .option_symbols
            .into_iter()
            .filter(|symbol| {
                symbol_matches_underlying(
                    &symbol.symbol,
                    &symbol.underlying,
                    &self.config.underlying,
                )
            })
            .collect();
        if symbols.is_empty() {
            log::warn!(
                "options exchange info lists no {} contracts; closing current quotes while waiting for the next listing",
                self.config.underlying
            );
            self.active_expiries.clear();
            self.retire_rotated_contracts(&HashSet::new(), &HashSet::new(), &HashSet::new());
            self.rotate_overview_symbol();
            return Ok(());
        }

        let selected = select_expiries(
            &symbols,
            &self.config.expiries,
            now,
            self.config.expiry_horizon_ms,
            self.config.expiry_cutoff_ms,
            self.config.max_expiries,
        );
        let next: BTreeSet<u64> = selected.iter().copied().collect();
        if next != self.active_expiries {
            let added: Vec<u64> = next.difference(&self.active_expiries).copied().collect();
            let dropped: Vec<u64> = self.active_expiries.difference(&next).copied().collect();
            log::info!(
                "options expiry rotation: active={selected:?} added={added:?} dropped={dropped:?}"
            );
            self.active_expiries = next;
        }
        let active_symbols: Vec<&OptionSymbol> = symbols
            .iter()
            .filter(|symbol| self.active_expiries.contains(&symbol.expiry_date))
            .collect();
        let listed: HashSet<String> = active_symbols
            .iter()
            .map(|symbol| symbol.symbol.clone())
            .collect();
        let statuses: HashMap<String, String> = active_symbols
            .iter()
            .map(|symbol| (symbol.symbol.clone(), symbol.status.to_ascii_lowercase()))
            .collect();

        let expiries: Vec<u64> = self.active_expiries.iter().copied().collect();
        let mut rows = Vec::new();
        let mut fetched = HashSet::new();
        for expiry in expiries {
            match self.client.chain(&self.config.underlying, expiry).await {
                Ok(page) => {
                    fetched.insert(expiry);
                    rows.extend(page.contracts);
                }
                Err(error) => log::warn!("unable to read options chain {expiry}: {error}"),
            }
        }

        let mut seen = HashSet::new();
        let mut stopped_trading = Vec::new();
        for row in rows {
            self.known_contracts.insert(
                row.contract,
                KnownContract {
                    symbol: row.symbol.clone(),
                    expiry_ts: row.expiry_ts,
                },
            );
            let status = statuses
                .get(&row.symbol)
                .cloned()
                .or_else(|| {
                    self.contracts
                        .get(&row.symbol)
                        .map(|state| state.contract.status.clone())
                })
                .unwrap_or_else(|| "listed".to_string());
            let Some(right) = Right::parse(&row.right) else {
                continue;
            };
            let contract = contract_from_row(&row, right, status);
            seen.insert(contract.symbol.clone());
            if let Some(state) = self.contracts.get_mut(&contract.symbol) {
                if state.contract.is_trading() && !contract.is_trading() {
                    state.bid = None;
                    state.ask = None;
                    stopped_trading.push((
                        contract.contract_id,
                        contract.symbol.clone(),
                        contract.expiry_ts,
                    ));
                }
                state.contract = contract;
            } else {
                self.contracts.insert(
                    contract.symbol.clone(),
                    ContractState {
                        contract,
                        bid: None,
                        ask: None,
                        position: Decimal::ZERO,
                    },
                );
            }
        }
        // exchangeInfo is authoritative for trading status even when the
        // pricer chain momentarily omits the contract row.
        for state in self.contracts.values_mut() {
            let Some(status) = statuses.get(&state.contract.symbol) else {
                continue;
            };
            if state.contract.status.eq_ignore_ascii_case(status) {
                continue;
            }
            if state.contract.is_trading() && !status.eq_ignore_ascii_case("trading") {
                state.bid = None;
                state.ask = None;
                stopped_trading.push((
                    state.contract.contract_id,
                    state.contract.symbol.clone(),
                    state.contract.expiry_ts,
                ));
            }
            state.contract.status = status.clone();
        }
        for (contract_id, symbol, expiry_ts) in stopped_trading {
            self.track_closing_contract(contract_id, symbol, expiry_ts, "contract stopped trading");
        }
        self.retire_rotated_contracts(&seen, &fetched, &listed);
        self.rotate_overview_symbol();
        Ok(())
    }

    fn track_closing_contract(
        &mut self,
        contract_id: u64,
        symbol: String,
        expiry_ts: u64,
        reason: &str,
    ) {
        self.known_contracts
            .entry(contract_id)
            .or_insert_with(|| KnownContract {
                symbol: symbol.clone(),
                expiry_ts,
            });
        if let Some(existing) = self.closing_contracts.get_mut(&contract_id) {
            if expiry_ts > 0 && (existing.expiry_ts == 0 || existing.symbol != symbol) {
                existing.symbol = symbol;
                existing.expiry_ts = expiry_ts;
            }
            return;
        }
        log::info!(
            "options expiry close tracking contract={contract_id} symbol={symbol} expiry={expiry_ts} reason={reason}"
        );
        self.closing_contracts.insert(
            contract_id,
            ClosingContract {
                symbol,
                expiry_ts,
                since_ms: now_ms(),
                last_warn_ms: 0,
            },
        );
    }

    /// Resolve stale contract ids (for example an order left open on a chain
    /// that expired before this process started) through the retained catalog.
    async fn resolve_known_contracts(&mut self, ids: &HashSet<u64>) {
        let missing: Vec<u64> = ids
            .iter()
            .copied()
            .filter(|id| !self.known_contracts.contains_key(id))
            .collect();
        if missing.is_empty() {
            return;
        }
        match self.client.contracts(&self.config.underlying).await {
            Ok(rows) => {
                for row in rows {
                    self.known_contracts.insert(
                        row.contract_id,
                        KnownContract {
                            symbol: row.symbol,
                            expiry_ts: row.expiry_ts,
                        },
                    );
                }
                for (contract_id, entry) in self.closing_contracts.iter_mut() {
                    if let Some(known) = self.known_contracts.get(contract_id)
                        && known.expiry_ts > 0
                    {
                        entry.symbol = known.symbol.clone();
                        entry.expiry_ts = known.expiry_ts;
                    }
                }
                let still_missing: Vec<u64> = missing
                    .into_iter()
                    .filter(|id| !self.known_contracts.contains_key(id))
                    .collect();
                if !still_missing.is_empty() {
                    log::warn!(
                        "options contract catalog has no entry for contract(s) {still_missing:?}"
                    );
                }
            }
            Err(error) => {
                log::warn!(
                    "unable to resolve options contract catalog for {}: {error}",
                    self.config.underlying
                );
            }
        }
    }

    /// Cancel every open order on an expiry that is leaving the selected
    /// chains and verify the ledger reports none left. The sweep runs before
    /// new quotes are planned so the expiring ladder is flat before expiry.
    async fn close_expiring_orders(&mut self) {
        let active_trading_ids: HashSet<u64> = self
            .contracts
            .values()
            .filter(|state| state.contract.is_trading())
            .map(|state| state.contract.contract_id)
            .collect();
        let reactivated: Vec<(u64, String)> = self
            .closing_contracts
            .iter()
            .filter(|(contract_id, _)| active_trading_ids.contains(contract_id))
            .map(|(contract_id, entry)| (*contract_id, entry.symbol.clone()))
            .collect();
        for (contract_id, symbol) in reactivated {
            if self.closing_contracts.remove(&contract_id).is_some() {
                log::info!(
                    "options expiry close cleared for reactivated contract {symbol} (contract={contract_id})"
                );
            }
        }
        let periodic_scan = self
            .cycles
            .is_multiple_of(self.config.reconcile_every.max(1));
        if self.closing_contracts.is_empty() && !periodic_scan {
            return;
        }
        let open = match self.client.all_open_orders(&self.config.underlying).await {
            Ok(rows) => rows,
            Err(error) => {
                log::warn!("unable to verify expiring options orders: {error}");
                return;
            }
        };
        let active_ids: HashSet<u64> = self
            .contracts
            .values()
            .map(|state| state.contract.contract_id)
            .collect();
        let mut still_open = HashSet::new();
        let mut inactive_contracts = HashSet::new();
        for order in open.iter().filter(|order| order.is_open()) {
            let tracked = self.closing_contracts.contains_key(&order.contract);
            if active_ids.contains(&order.contract) && !tracked {
                continue;
            }
            still_open.insert(order.contract);
            if !tracked {
                inactive_contracts.insert(order.contract);
            }
        }
        if !inactive_contracts.is_empty() {
            self.resolve_known_contracts(&inactive_contracts).await;
        }
        let mut adopt = Vec::new();
        for order in open
            .iter()
            .filter(|order| order.is_open() && inactive_contracts.contains(&order.contract))
        {
            if self.closing_contracts.contains_key(&order.contract) {
                continue;
            }
            let known = self.known_contracts.get(&order.contract).cloned();
            let Some(symbol) = known
                .as_ref()
                .map(|contract| contract.symbol.clone())
                .filter(|symbol| !symbol.is_empty())
            else {
                log::warn!(
                    "open options order {} on contract {} has no symbol hint",
                    order.id,
                    order.contract
                );
                continue;
            };
            adopt.push((
                order.contract,
                symbol,
                known.as_ref().map_or(0, |contract| contract.expiry_ts),
            ));
        }
        for (contract_id, symbol, expiry_ts) in adopt {
            self.track_closing_contract(
                contract_id,
                symbol,
                expiry_ts,
                "open order on inactive contract",
            );
        }

        let mut requested = 0usize;
        for order in open.iter().filter(|order| order.is_open()) {
            if !still_open.contains(&order.contract) {
                continue;
            }
            if order.cancel_pending || order.state.eq_ignore_ascii_case("pendingcancel") {
                continue;
            }
            let Some(entry) = self.closing_contracts.get(&order.contract) else {
                continue;
            };
            let symbol = entry.symbol.clone();
            if symbol.is_empty() {
                continue;
            }
            match self.client.cancel(&order.id, &symbol).await {
                Ok(_) => requested += 1,
                Err(error) => {
                    if !is_unknown_order_message(&error.to_string()) {
                        log::warn!("cancel expiring options order {} failed: {error}", order.id);
                    }
                }
            }
        }
        if requested > 0 {
            log::info!(
                "options expiry close requested {requested} cancel(s) across {} closing contract(s)",
                self.closing_contracts.len()
            );
        }

        let now = now_ms();
        let ids: Vec<u64> = self.closing_contracts.keys().copied().collect();
        for contract_id in ids {
            if still_open.contains(&contract_id) {
                if let Some(entry) = self.closing_contracts.get_mut(&contract_id)
                    && let Some(warning) =
                        closing_warning_due(entry.expiry_ts, now, entry.last_warn_ms)
                {
                    entry.last_warn_ms = now;
                    match warning {
                        ClosingWarning::NearExpiry => log::warn!(
                            "options contract {} (contract={contract_id}) still has open orders within 10s of expiry {}",
                            entry.symbol,
                            entry.expiry_ts
                        ),
                        ClosingWarning::Overdue => log::warn!(
                            "options contract {} (contract={contract_id}) expired at {} and still has open orders after {}ms; venue cancel may be stuck",
                            entry.symbol,
                            entry.expiry_ts,
                            now.saturating_sub(entry.since_ms)
                        ),
                    }
                }
                continue;
            }
            if let Some(entry) = self.closing_contracts.remove(&contract_id) {
                log::info!(
                    "options expiry close verified: {} (contract={contract_id}, expiry={}) has no open orders after {}ms",
                    entry.symbol,
                    entry.expiry_ts,
                    now.saturating_sub(entry.since_ms)
                );
            }
        }
    }

    /// Remove chains that are inside the pre-expiry cutoff window even when
    /// the exchange-info refresh is failing or stale. Retired contracts stay
    /// in `closing_contracts` until `close_expiring_orders` verifies the
    /// ledger has no open orders for them.
    fn enforce_expiry_cutoff(&mut self, now: u64) {
        let cutoff_end = now.saturating_add(self.config.expiry_cutoff_ms);
        let expired: BTreeSet<u64> = self
            .contracts
            .values()
            .filter(|state| state.contract.expiry_ts > 0 && state.contract.expiry_ts <= cutoff_end)
            .map(|state| state.contract.expiry_ts)
            .collect();
        if expired.is_empty() {
            return;
        }
        for expiry in &expired {
            self.active_expiries.remove(expiry);
        }
        log::info!(
            "options expiry cutoff reached for expiries={expired:?}; retiring contracts before settlement"
        );
        self.retire_rotated_contracts(&HashSet::new(), &HashSet::new(), &HashSet::new());
    }

    /// Drop contracts whose expiry left the active set, or that the venue's
    /// exchange info no longer lists while the expiry itself was fetched
    /// successfully. A transient omission from a chain response (pricer
    /// gaps/stale snapshots) must never retire an actively listed contract.
    fn retire_rotated_contracts(
        &mut self,
        _seen: &HashSet<String>,
        fetched: &HashSet<u64>,
        listed: &HashSet<String>,
    ) {
        let retired: Vec<(String, u64, u64)> = self
            .contracts
            .values()
            .filter(|state| {
                let expiry = state.contract.expiry_ts;
                !self.active_expiries.contains(&expiry)
                    || (fetched.contains(&expiry) && !listed.contains(&state.contract.symbol))
            })
            .map(|state| {
                (
                    state.contract.symbol.clone(),
                    state.contract.contract_id,
                    state.contract.expiry_ts,
                )
            })
            .collect();
        if retired.is_empty() {
            return;
        }
        let count = retired.len();
        for (symbol, contract_id, expiry_ts) in retired {
            self.contracts.remove(&symbol);
            self.track_closing_contract(contract_id, symbol, expiry_ts, "expiry rotated out");
        }
        log::info!(
            "options expiry rotation retired {count} contracts no longer in the active chains"
        );
    }

    fn rotate_overview_symbol(&mut self) {
        let has_trading = self
            .contracts
            .values()
            .any(|state| state.contract.is_trading());
        let current_ok = self.overview_symbol.as_ref().is_some_and(|symbol| {
            self.contracts
                .get(symbol)
                .is_some_and(|state| state.contract.is_trading() || !has_trading)
        });
        if current_ok {
            return;
        }
        let next = self.preferred_overview_symbol();
        if next != self.overview_symbol {
            log::info!(
                "options overview symbol rotated from {:?} to {:?}",
                self.overview_symbol,
                next
            );
            self.overview_symbol = next;
        }
    }

    /// The overview read only needs one valid contract. Prefer the nearest
    /// trading expiry and strike so the collateral view follows the front
    /// chain instead of pinning the first symbol ever seen.
    fn preferred_overview_symbol(&self) -> Option<String> {
        self.contracts
            .values()
            .filter(|state| state.contract.is_trading())
            .min_by_key(|state| {
                (
                    state.contract.expiry_ts,
                    (state.contract.strike - self.underlying_price).abs(),
                    state.contract.right as u8,
                )
            })
            .or_else(|| {
                self.contracts.values().min_by_key(|state| {
                    (
                        state.contract.expiry_ts,
                        state.contract.strike,
                        state.contract.right as u8,
                    )
                })
            })
            .map(|state| state.contract.symbol.clone())
    }

    async fn sync_overview(&mut self) {
        let used_private = self.apply_private_overview();
        if !used_private || self.cycles.is_multiple_of(self.config.reconcile_every) {
            self.refresh_overview().await;
        }
    }

    async fn refresh_overview(&mut self) {
        for attempt in 0..2 {
            let Some(symbol) = self.overview_symbol.clone() else {
                return;
            };
            match self.client.overview(&symbol).await {
                Ok(response) => {
                    self.apply_overview(response);
                    return;
                }
                Err(error) => {
                    if attempt == 0 && is_unknown_contract(&error) {
                        log::warn!(
                            "options overview symbol {symbol} is no longer listed; rotating"
                        );
                        self.overview_symbol = None;
                        self.rotate_overview_symbol();
                        if self.overview_symbol.is_some() {
                            continue;
                        }
                    }
                    log::warn!("unable to read options overview: {error}");
                    return;
                }
            }
        }
    }

    fn apply_overview(&mut self, response: OverviewResponse) {
        let overview = response.overview;
        self.available = overview.account.available.parse().unwrap_or(Decimal::ZERO);
        self.held = overview.account.held.parse().unwrap_or(Decimal::ZERO);
        let positions: HashMap<u64, Decimal> = overview
            .positions
            .iter()
            .map(|entry| {
                (
                    entry.position.contract,
                    entry.position.size.parse().unwrap_or(Decimal::ZERO),
                )
            })
            .collect();
        for state in self.contracts.values_mut() {
            state.position = positions
                .get(&state.contract.contract_id)
                .copied()
                .unwrap_or(Decimal::ZERO);
        }
    }

    async fn refresh_underlying(&mut self) {
        let reference = if self.underlying_price > Decimal::ZERO {
            self.underlying_price
        } else {
            let mut strikes: Vec<Decimal> = self
                .contracts
                .values()
                .filter(|state| state.contract.is_trading())
                .map(|state| state.contract.strike)
                .collect();
            if strikes.is_empty() {
                return;
            }
            strikes.sort();
            strikes[strikes.len() / 2]
        };
        let symbol = self
            .contracts
            .values()
            .filter(|state| state.contract.is_trading())
            .min_by_key(|state| (state.contract.strike - reference).abs())
            .or_else(|| self.contracts.values().next())
            .map(|state| state.contract.symbol.clone());
        let Some(symbol) = symbol else {
            return;
        };
        if let Ok(mark) = self.client.mark(&symbol).await
            && let Ok(price) = mark.underlying_price.parse::<Decimal>()
            && price > Decimal::ZERO
        {
            self.underlying_price = price;
        }
    }

    async fn reconcile_all(&mut self) {
        if self.contracts.is_empty() {
            return;
        }
        // Authoritative open-order reconciliation stays on REST: the private
        // options SNAPSHOT/OVERVIEW_PATCH window carries only the most recent
        // 50 orders, so an older still-open order can appear in removedOrders
        // without being terminal. Run every reconcile cycle (or immediately
        // when the private stream is unhealthy) and cancel any untracked
        // orders so replaced/failed-amend quotes cannot accumulate on the book.
        if self.private_ready() && !self.cycles.is_multiple_of(self.config.reconcile_every) {
            return;
        }
        let orders = match self.client.all_open_orders(&self.config.underlying).await {
            Ok(orders) => orders,
            Err(error) => {
                log::debug!("unable to reconcile options orders: {error}");
                return;
            }
        };
        let open: HashMap<String, OrderView> = orders
            .iter()
            .filter(|order| order.is_open())
            .map(|order| (order.id.clone(), order.clone()))
            .collect();
        for state in self.contracts.values_mut() {
            for side in [Side::Buy, Side::Sell] {
                let quote = match side {
                    Side::Buy => state.bid.as_mut(),
                    Side::Sell => state.ask.as_mut(),
                };
                let Some(quote) = quote else {
                    continue;
                };
                match open.get(&quote.order_id) {
                    Some(order) => {
                        if let Ok(price) = order.price.parse::<Decimal>() {
                            quote.price = price;
                        }
                    }
                    None => {
                        let cleared = match side {
                            Side::Buy => state.bid.take(),
                            Side::Sell => state.ask.take(),
                        };
                        if let Some(cleared) = cleared {
                            log::debug!(
                                "dropping stale quote {} {} {}",
                                state.contract.symbol,
                                side.as_str(),
                                cleared.order_id
                            );
                        }
                    }
                }
            }
        }
        if !self.config.trading_enabled || !self.startup_sweep_done || open.is_empty() {
            return;
        }
        let tracked: HashSet<String> = self
            .contracts
            .values()
            .flat_map(|state| {
                [state.bid.as_ref(), state.ask.as_ref()]
                    .into_iter()
                    .flatten()
                    .map(|quote| quote.order_id.clone())
            })
            .collect();
        let untracked: Vec<&OrderView> = open
            .values()
            .filter(|order| !tracked.contains(&order.id))
            .filter(|order| !order.cancel_pending)
            .filter(|order| !order.state.eq_ignore_ascii_case("pendingcancel"))
            .collect();
        if untracked.is_empty() {
            return;
        }
        let contract_ids: HashSet<u64> = untracked.iter().map(|order| order.contract).collect();
        self.resolve_known_contracts(&contract_ids).await;
        let targets: Vec<(String, String)> = untracked
            .iter()
            .filter_map(|order| {
                let symbol = self
                    .known_contracts
                    .get(&order.contract)
                    .map(|contract| contract.symbol.clone())
                    .or_else(|| {
                        self.contracts
                            .values()
                            .find(|state| state.contract.contract_id == order.contract)
                            .map(|state| state.contract.symbol.clone())
                    })
                    .filter(|symbol| !symbol.is_empty())?;
                Some((order.id.clone(), symbol))
            })
            .collect();
        let mut requested = 0usize;
        for (order_id, symbol) in targets {
            match self.client.cancel(&order_id, &symbol).await {
                Ok(_) => requested += 1,
                Err(error) => {
                    if !is_unknown_order_message(&error.to_string()) {
                        log::warn!(
                            "reconcile cancel untracked options order {order_id} failed: {error}"
                        );
                    }
                }
            }
        }
        if requested > 0 {
            log::info!(
                "options reconcile requested {requested} cancel(s) for untracked open orders"
            );
        }
    }

    fn plan_actions(&self) -> Vec<Action> {
        if !self.config.trading_enabled || self.cycles <= 1 {
            return Vec::new();
        }
        let now = now_ms();
        let mut states: Vec<&ContractState> = self.contracts.values().collect();
        states.sort_by_key(|state| {
            (
                !state.contract.is_trading(),
                (state.contract.strike - self.underlying_price).abs(),
                state.contract.expiry_ts,
                state.contract.right as u8,
            )
        });
        let buffer = (self.available * Decimal::from(self.config.margin_buffer_bps)
            / Decimal::from(10_000))
        .max(self.config.min_buffer);
        let mut projected = self.available;
        let mut open_orders = self
            .contracts
            .values()
            .map(|state| usize::from(state.bid.is_some()) + usize::from(state.ask.is_some()))
            .sum::<usize>();
        let mut actions = Vec::new();
        for state in states {
            let contract = &state.contract;
            if !contract.is_trading() || contract.mark <= Decimal::ZERO {
                if state.bid.is_some() || state.ask.is_some() {
                    if let Some(quote) = &state.bid {
                        actions.push(Action::Cancel {
                            symbol: contract.symbol.clone(),
                            side: Side::Buy,
                            order_id: quote.order_id.clone(),
                        });
                    }
                    if let Some(quote) = &state.ask {
                        actions.push(Action::Cancel {
                            symbol: contract.symbol.clone(),
                            side: Side::Sell,
                            order_id: quote.order_id.clone(),
                        });
                    }
                }
                continue;
            }
            let (bid, ask) = self.desired_quotes(state);
            let tick = self.config.tick;

            // Bids: long premium.
            match (bid, &state.bid) {
                (None, Some(quote)) => actions.push(Action::Cancel {
                    symbol: contract.symbol.clone(),
                    side: Side::Buy,
                    order_id: quote.order_id.clone(),
                }),
                (Some(price), Some(quote))
                    if (price - quote.price).abs() >= tick
                        && !self.amend_backoff_active(&quote.order_id, now) =>
                {
                    actions.push(Action::Amend {
                        symbol: contract.symbol.clone(),
                        side: Side::Buy,
                        order_id: quote.order_id.clone(),
                        price,
                        current_price: quote.price,
                    });
                }
                (Some(price), None)
                    if open_orders < self.config.max_open_orders
                        && projected - price * self.config.multiplier >= buffer
                        && !self.place_backoff_active(&contract.symbol, Side::Buy, now) =>
                {
                    projected -= price * self.config.multiplier;
                    open_orders += 1;
                    actions.push(Action::Place {
                        symbol: contract.symbol.clone(),
                        side: Side::Buy,
                        price,
                    });
                }
                _ => {}
            }

            // Asks: short stress margin.
            match (ask, &state.ask) {
                (None, Some(quote)) => actions.push(Action::Cancel {
                    symbol: contract.symbol.clone(),
                    side: Side::Sell,
                    order_id: quote.order_id.clone(),
                }),
                (Some(price), Some(quote))
                    if (price - quote.price).abs() >= tick
                        && !self.amend_backoff_active(&quote.order_id, now) =>
                {
                    actions.push(Action::Amend {
                        symbol: contract.symbol.clone(),
                        side: Side::Sell,
                        order_id: quote.order_id.clone(),
                        price,
                        current_price: quote.price,
                    });
                }
                (Some(price), None)
                    if open_orders < self.config.max_open_orders
                        && projected - contract.stress_im >= buffer
                        && !self.place_backoff_active(&contract.symbol, Side::Sell, now) =>
                {
                    projected -= contract.stress_im;
                    open_orders += 1;
                    actions.push(Action::Place {
                        symbol: contract.symbol.clone(),
                        side: Side::Sell,
                        price,
                    });
                }
                _ => {}
            }
        }
        // Cancels first to release margin, then repricing, then new orders.
        actions.sort_by_key(|action| match action {
            Action::Cancel { .. } => 0,
            Action::Amend { .. } => 1,
            Action::Place { .. } => 2,
        });
        actions.truncate(self.config.max_actions_per_cycle);
        actions
    }

    fn place_backoff_active(&self, symbol: &str, side: Side, now_ms: u64) -> bool {
        self.place_backoff
            .get(&(symbol.to_string(), side))
            .is_some_and(|backoff| backoff.retry_at_ms > now_ms)
    }

    fn amend_backoff_active(&self, order_id: &str, now_ms: u64) -> bool {
        self.amend_backoff
            .get(order_id)
            .is_some_and(|backoff| backoff.retry_at_ms > now_ms)
    }

    fn desired_quotes(&self, state: &ContractState) -> (Option<Decimal>, Option<Decimal>) {
        let contract = &state.contract;
        let tick = self.config.tick;
        let mark = contract.mark;
        if mark <= Decimal::ZERO {
            return (None, None);
        }
        let skew = state.position * mark * self.config.inventory_skew_bps / Decimal::from(10_000);
        let fair = (mark - skew).max(tick);
        let edge = (fair * self.config.edge_bps / Decimal::from(10_000)).max(tick);
        let mut bid = round_down(fair - edge, tick).max(tick);
        let mut ask = round_up(fair + edge, tick).max(bid + tick);

        // Keep a configurable buffer from the opposite side so a fast mark
        // move cannot turn the next amend into a post-only crossing rejection.
        let buffer = tick * Decimal::from(self.config.cross_buffer_ticks);
        let mut allow_bid = true;
        if contract.best_ask > Decimal::ZERO {
            if contract.best_ask <= tick {
                allow_bid = false;
            } else {
                // Penny options often have a one-tick market. In that case the
                // only valid post-only bid is one tick (clamp the buffer instead
                // of disabling the bid side entirely).
                let ceiling = (contract.best_ask - buffer).max(tick);
                if bid > ceiling {
                    bid = round_down(ceiling, tick);
                }
            }
        }
        if contract.best_bid > Decimal::ZERO {
            let floor = contract.best_bid + buffer;
            if ask < floor {
                ask = round_up(floor, tick);
            }
        }
        if !allow_bid || bid <= Decimal::ZERO {
            allow_bid = false;
        }
        if ask <= bid {
            ask = bid + tick;
        }
        let bid = (allow_bid && state.position < self.config.max_position).then_some(bid);
        let ask = (state.position > -self.config.max_position).then_some(ask);
        (bid, ask)
    }

    async fn execute_actions(&self, actions: Vec<Action>) -> Vec<ActionResult> {
        let mut results: Vec<Option<ActionResult>> = (0..actions.len()).map(|_| None).collect();
        let mut places = Vec::new();
        let mut others = Vec::new();
        for (index, action) in actions.into_iter().enumerate() {
            match action {
                Action::Place {
                    symbol,
                    side,
                    price,
                } => places.push((index, symbol, side, price)),
                other => others.push((index, other)),
            }
        }

        if !places.is_empty() {
            let client = self.client.clone();
            let config = self.config.clone();
            let prepared: Vec<_> = stream::iter(places.into_iter().map(
                move |(index, symbol, side, desired)| {
                    let client = client.clone();
                    let config = config.clone();
                    async move {
                        let safe = live_safe_price(&client, &config, &symbol, side, desired).await;
                        (index, symbol, side, safe)
                    }
                },
            ))
            .buffer_unordered(8)
            .collect()
            .await;

            let mut tickets = Vec::new();
            let mut ticket_meta = Vec::new();
            for (index, symbol, side, safe) in prepared {
                match safe {
                    Some(price) => {
                        tickets.push(PlaceTicket {
                            user_id: self.config.user_id,
                            target: symbol.clone(),
                            symbol: symbol.clone(),
                            side: side.as_str().to_string(),
                            price: price.to_string(),
                            volume: self.config.order_size.to_string(),
                            margin_mode: Some("margin".to_string()),
                            leverage: Some(self.config.leverage),
                            tif: "GTC".to_string(),
                            post_only: true,
                            client_order_id: format!(
                                "opt-mm-{}-{}-{}-{}",
                                symbol.to_ascii_lowercase(),
                                side.as_str().to_ascii_lowercase(),
                                now_ms(),
                                index
                            ),
                            wait_ms: 500,
                        });
                        ticket_meta.push((index, symbol, side, price));
                    }
                    None => {
                        results[index] = Some(ActionResult {
                            symbol,
                            side,
                            kind: ActionKind::Place,
                            order_id: None,
                            price: None,
                            error: Some("no safe live price".to_string()),
                            not_trading: false,
                        });
                    }
                }
            }

            if !tickets.is_empty() {
                match self.client.place_batch(&tickets).await {
                    Ok(items) if items.len() == ticket_meta.len() => {
                        for ((index, symbol, side, price), item) in
                            ticket_meta.into_iter().zip(items)
                        {
                            results[index] = Some(match item {
                                Ok(response) => ActionResult {
                                    symbol,
                                    side,
                                    kind: ActionKind::Place,
                                    order_id: Some(response.order_id),
                                    price: Some(price),
                                    error: None,
                                    not_trading: false,
                                },
                                Err(error) => ActionResult {
                                    symbol,
                                    side,
                                    kind: ActionKind::Place,
                                    order_id: None,
                                    price: Some(price),
                                    error: Some(error.to_string()),
                                    not_trading: is_not_trading(&error),
                                },
                            });
                        }
                    }
                    Ok(items) => {
                        let message = format!(
                            "options batch returned {} results for {} tickets",
                            items.len(),
                            ticket_meta.len()
                        );
                        for (index, symbol, side, price) in ticket_meta {
                            results[index] = Some(ActionResult {
                                symbol,
                                side,
                                kind: ActionKind::Place,
                                order_id: None,
                                price: Some(price),
                                error: Some(message.clone()),
                                not_trading: false,
                            });
                        }
                    }
                    Err(error) => {
                        let message = error.to_string();
                        let not_trading = is_not_trading(&error);
                        for (index, symbol, side, price) in ticket_meta {
                            results[index] = Some(ActionResult {
                                symbol,
                                side,
                                kind: ActionKind::Place,
                                order_id: None,
                                price: Some(price),
                                error: Some(message.clone()),
                                not_trading,
                            });
                        }
                    }
                }
            }
        }

        if !others.is_empty() {
            let client = self.client.clone();
            let config = self.config.clone();
            let executed: Vec<(usize, ActionResult)> =
                stream::iter(others.into_iter().map(move |(index, action)| {
                    let client = client.clone();
                    let config = config.clone();
                    async move { (index, execute_action(&client, &config, action).await) }
                }))
                .buffer_unordered(8)
                .collect()
                .await;
            for (index, result) in executed {
                results[index] = Some(result);
            }
        }
        results
            .into_iter()
            .map(|result| result.expect("every action must produce a result"))
            .collect()
    }

    fn apply_results(&mut self, results: Vec<ActionResult>) {
        let mut cancels = Vec::new();
        for result in results {
            if result.kind == ActionKind::Place {
                match &result.error {
                    None => {
                        self.place_backoff
                            .remove(&(result.symbol.clone(), result.side));
                    }
                    Some(error) if !crossing_error(error) => {
                        let now = now_ms();
                        let key = (result.symbol.clone(), result.side);
                        let backoff = self.place_backoff.entry(key).or_insert(PlaceBackoff {
                            attempts: 0,
                            retry_at_ms: 0,
                            last_log_ms: 0,
                        });
                        backoff.attempts = backoff.attempts.saturating_add(1);
                        let shift = backoff.attempts.saturating_sub(1).min(4);
                        let delay = PLACE_BACKOFF_INITIAL_MS
                            .saturating_mul(1u64 << shift)
                            .min(PLACE_BACKOFF_MAX_MS);
                        backoff.retry_at_ms = now.saturating_add(delay);
                        let should_log = !result.not_trading
                            && (backoff.attempts == 1
                                || now.saturating_sub(backoff.last_log_ms)
                                    >= PLACE_FAILURE_LOG_INTERVAL_MS);
                        if should_log {
                            backoff.last_log_ms = now;
                            log::warn!(
                                "options place failed {} {} (attempt {}, retry in {}ms): {error}",
                                result.symbol,
                                result.side.as_str(),
                                backoff.attempts,
                                delay
                            );
                        } else {
                            log::debug!(
                                "options place failed {} {} (attempt {}, retry in {}ms): {error}",
                                result.symbol,
                                result.side.as_str(),
                                backoff.attempts,
                                delay
                            );
                        }
                    }
                    Some(_) => {}
                }
            }
            if result.kind == ActionKind::Amend {
                match (&result.error, result.order_id.as_deref()) {
                    (None, Some(order_id)) => {
                        self.amend_backoff.remove(order_id);
                    }
                    (Some(error), Some(order_id))
                        if crossing_error(error) || is_unknown_order_message(error) =>
                    {
                        self.amend_backoff.remove(order_id);
                    }
                    (Some(error), Some(order_id)) => {
                        let now = now_ms();
                        let backoff = self.amend_backoff.entry(order_id.to_string()).or_insert(
                            PlaceBackoff {
                                attempts: 0,
                                retry_at_ms: 0,
                                last_log_ms: 0,
                            },
                        );
                        backoff.attempts = backoff.attempts.saturating_add(1);
                        let shift = backoff.attempts.saturating_sub(1).min(4);
                        let delay = PLACE_BACKOFF_INITIAL_MS
                            .saturating_mul(1u64 << shift)
                            .min(PLACE_BACKOFF_MAX_MS);
                        backoff.retry_at_ms = now.saturating_add(delay);
                        let should_log = backoff.attempts == 1
                            || now.saturating_sub(backoff.last_log_ms)
                                >= PLACE_FAILURE_LOG_INTERVAL_MS;
                        if should_log {
                            backoff.last_log_ms = now;
                            log::warn!(
                                "options amend failed {} {} order {order_id} (attempt {}, retry in {delay}ms): {error}",
                                result.symbol,
                                result.side.as_str(),
                                backoff.attempts
                            );
                        } else {
                            log::debug!(
                                "options amend failed {} {} order {order_id} (attempt {}, retry in {delay}ms): {error}",
                                result.symbol,
                                result.side.as_str(),
                                backoff.attempts
                            );
                        }
                    }
                    _ => {}
                }
            }
            let Some(state) = self.contracts.get_mut(&result.symbol) else {
                continue;
            };
            if result.not_trading {
                state.contract.status = "listed".to_string();
            }
            match result.kind {
                ActionKind::Place => match result.error {
                    None => {
                        if let (Some(order_id), Some(price)) = (result.order_id, result.price) {
                            let quote = QuoteState { order_id, price };
                            match result.side {
                                Side::Buy => state.bid = Some(quote),
                                Side::Sell => state.ask = Some(quote),
                            }
                        }
                    }
                    Some(error) => {
                        if crossing_error(&error) {
                            log::debug!(
                                "options place crossed {} {}; retrying next cycle",
                                result.symbol,
                                result.side.as_str()
                            );
                        }
                    }
                },
                ActionKind::Amend => match result.error {
                    None => {
                        let quote = match result.side {
                            Side::Buy => state.bid.as_mut(),
                            Side::Sell => state.ask.as_mut(),
                        };
                        if let (Some(quote), Some(price)) = (quote, result.price) {
                            quote.price = price;
                        }
                    }
                    Some(error) => {
                        if crossing_error(&error) {
                            // The venue kept the old order; cancel it and let
                            // the next cycle place a buffered replacement.
                            let cleared = match result.side {
                                Side::Buy => state.bid.take(),
                                Side::Sell => state.ask.take(),
                            };
                            if let Some(quote) = cleared {
                                cancels.push(Action::Cancel {
                                    symbol: result.symbol.clone(),
                                    side: result.side,
                                    order_id: quote.order_id,
                                });
                            }
                            log::debug!(
                                "options amend crossed {} {}: {error}",
                                result.symbol,
                                result.side.as_str()
                            );
                        } else if is_unknown_order_message(&error) {
                            match result.side {
                                Side::Buy => state.bid = None,
                                Side::Sell => state.ask = None,
                            }
                            log::debug!(
                                "options amend vanished {} {}: {error}",
                                result.symbol,
                                result.side.as_str()
                            );
                        }
                    }
                },
                ActionKind::Cancel => {
                    if result.error.is_none() {
                        match result.side {
                            Side::Buy => state.bid = None,
                            Side::Sell => state.ask = None,
                        }
                    }
                }
            }
        }
        let tracked: HashSet<String> = self
            .contracts
            .values()
            .flat_map(|state| [state.bid.as_ref(), state.ask.as_ref()])
            .flatten()
            .map(|quote| quote.order_id.clone())
            .collect();
        self.amend_backoff
            .retain(|order_id, _| tracked.contains(order_id));
        self.pending_cancels.extend(cancels);
    }

    /// Cancel open orders that are not tracked by this engine (left behind by
    /// a previous process or an interrupted outage) and keep retrying until a
    /// ledger snapshot has none left. Tracked quotes and contracts already
    /// being closed before expiry are left to their normal handling.
    async fn sweep_open_orders(&mut self) -> bool {
        let orders = match self.client.all_open_orders(&self.config.underlying).await {
            Ok(orders) => orders,
            Err(error) => {
                log::warn!("unable to read open orders for startup sweep: {error}");
                return false;
            }
        };
        let tracked_ids: HashSet<&str> = self
            .contracts
            .values()
            .flat_map(|state| {
                [state.bid.as_ref(), state.ask.as_ref()]
                    .into_iter()
                    .flatten()
                    .map(|quote| quote.order_id.as_str())
            })
            .collect();
        let untracked: Vec<&OrderView> = orders
            .iter()
            .filter(|order| order.is_open())
            .filter(|order| !tracked_ids.contains(order.id.as_str()))
            .filter(|order| !self.closing_contracts.contains_key(&order.contract))
            .collect();
        if untracked.is_empty() {
            log::info!("options startup sweep: no untracked open orders");
            return true;
        }
        let contract_ids: HashSet<u64> = untracked.iter().map(|order| order.contract).collect();
        self.resolve_known_contracts(&contract_ids).await;
        let actionable: Vec<&&OrderView> = untracked
            .iter()
            .filter(|order| {
                !order.cancel_pending && !order.state.eq_ignore_ascii_case("pendingcancel")
            })
            .collect();
        if actionable.is_empty() {
            log::info!(
                "options startup sweep complete: {} untracked order(s) already pending cancel",
                untracked.len()
            );
            return true;
        }

        let targets: Vec<(String, String)> = actionable
            .iter()
            .filter_map(|order| {
                let symbol = self
                    .known_contracts
                    .get(&order.contract)
                    .map(|contract| contract.symbol.clone())
                    .filter(|symbol| !symbol.is_empty());
                if symbol.is_none() {
                    log::warn!(
                        "startup sweep cannot resolve symbol for contract {} order {}",
                        order.contract,
                        order.id
                    );
                }
                Some((order.id.clone(), symbol?))
            })
            .collect();
        let client = self.client.clone();
        let results = stream::iter(targets.into_iter().map(move |(order_id, symbol)| {
            let client = client.clone();
            async move {
                let result = client.cancel(&order_id, &symbol).await;
                (order_id, result)
            }
        }))
        .buffer_unordered(8)
        .collect::<Vec<_>>()
        .await;
        let mut requested = 0usize;
        for (order_id, result) in results {
            match result {
                Ok(_) => requested += 1,
                Err(error) => {
                    if !is_unknown_order_message(&error.to_string()) {
                        log::warn!("startup sweep cancel {order_id} failed: {error}");
                    }
                }
            }
        }
        log::info!(
            "options startup sweep: requested {requested} cancel(s) among {} untracked/{} open orders",
            untracked.len(),
            orders.len()
        );
        // Require one more snapshot so async cancels can mark the stale
        // orders pending or terminal before new quotes are planned.
        false
    }

    async fn shutdown(&mut self) {
        let mut actions = Vec::new();
        for state in self.contracts.values() {
            if let Some(quote) = &state.bid {
                actions.push(Action::Cancel {
                    symbol: state.contract.symbol.clone(),
                    side: Side::Buy,
                    order_id: quote.order_id.clone(),
                });
            }
            if let Some(quote) = &state.ask {
                actions.push(Action::Cancel {
                    symbol: state.contract.symbol.clone(),
                    side: Side::Sell,
                    order_id: quote.order_id.clone(),
                });
            }
        }
        if actions.is_empty() {
            return;
        }
        log::info!("cancelling {} options quotes on shutdown", actions.len());
        let _ = self.execute_actions(actions).await;
    }

    fn log_summary(&mut self, actions: usize) {
        let now = Instant::now();
        if self
            .last_summary_at
            .is_some_and(|at| now.saturating_duration_since(at) < Duration::from_secs(60))
        {
            return;
        }
        self.last_summary_at = Some(now);
        let total = self.contracts.len();
        let trading = self
            .contracts
            .values()
            .filter(|state| state.contract.is_trading())
            .count();
        let bids = self
            .contracts
            .values()
            .filter(|state| state.bid.is_some())
            .count();
        let asks = self
            .contracts
            .values()
            .filter(|state| state.ask.is_some())
            .count();
        let idle = total.saturating_sub(trading);
        log::info!(
            "options: expiries={} contracts={total} trading={trading} idle={idle} closing={} bids={bids} asks={asks} available={} held={} underlying={} actions={actions}",
            self.active_expiries.len(),
            self.closing_contracts.len(),
            self.available,
            self.held,
            self.underlying_price
        );
    }
}

async fn execute_action(
    client: &OptionsClient,
    config: &OptionsConfig,
    action: Action,
) -> ActionResult {
    match action {
        Action::Place {
            symbol,
            side,
            price,
        } => {
            let Some(price) = live_safe_price(client, config, &symbol, side, price).await else {
                return ActionResult {
                    symbol,
                    side,
                    kind: ActionKind::Place,
                    order_id: None,
                    price: None,
                    error: Some("no safe live price".to_string()),
                    not_trading: false,
                };
            };
            let ticket = PlaceTicket {
                user_id: config.user_id,
                target: symbol.clone(),
                symbol: symbol.clone(),
                side: side.as_str().to_string(),
                price: price.to_string(),
                volume: config.order_size.to_string(),
                margin_mode: Some("margin".to_string()),
                leverage: Some(config.leverage),
                tif: "GTC".to_string(),
                post_only: true,
                client_order_id: format!(
                    "opt-mm-{}-{}-{}",
                    symbol.to_ascii_lowercase(),
                    side.as_str().to_ascii_lowercase(),
                    now_ms()
                ),
                wait_ms: 500,
            };
            match client.place(&ticket).await {
                Ok(response) => ActionResult {
                    symbol,
                    side,
                    kind: ActionKind::Place,
                    order_id: Some(response.order_id),
                    price: Some(price),
                    error: None,
                    not_trading: false,
                },
                Err(error) => ActionResult {
                    symbol,
                    side,
                    kind: ActionKind::Place,
                    order_id: None,
                    price: Some(price),
                    error: Some(error.to_string()),
                    not_trading: is_not_trading(&error),
                },
            }
        }
        Action::Amend {
            symbol,
            side,
            order_id,
            price,
            current_price,
        } => {
            let safe = live_safe_price(client, config, &symbol, side, price).await;
            let Some(safe) = safe else {
                return ActionResult {
                    symbol,
                    side,
                    kind: ActionKind::Amend,
                    order_id: Some(order_id),
                    price: Some(price),
                    error: Some("no safe live price".to_string()),
                    not_trading: false,
                };
            };
            if safe == current_price {
                return ActionResult {
                    symbol,
                    side,
                    kind: ActionKind::Amend,
                    order_id: Some(order_id),
                    price: Some(current_price),
                    error: Some("safe price unchanged".to_string()),
                    not_trading: false,
                };
            }
            let result = client
                .amend(
                    &order_id,
                    &symbol,
                    &safe.to_string(),
                    &config.order_size.to_string(),
                )
                .await;
            ActionResult {
                symbol,
                side,
                kind: ActionKind::Amend,
                order_id: Some(order_id),
                price: Some(safe),
                error: result.err().map(|error| error.to_string()),
                not_trading: false,
            }
        }
        Action::Cancel {
            symbol,
            side,
            order_id,
        } => {
            let result = client.cancel(&order_id, &symbol).await;
            ActionResult {
                symbol,
                side,
                kind: ActionKind::Cancel,
                order_id: Some(order_id),
                price: None,
                error: result.err().map(|error| error.to_string()),
                not_trading: false,
            }
        }
    }
}

async fn live_safe_price(
    client: &OptionsClient,
    config: &OptionsConfig,
    symbol: &str,
    side: Side,
    desired: Decimal,
) -> Option<Decimal> {
    let (bid, ask) = client
        .best_bid_ask(symbol)
        .await
        .unwrap_or((Decimal::ZERO, Decimal::ZERO));
    safe_price(
        side,
        desired,
        bid,
        ask,
        config.tick,
        config.cross_buffer_ticks,
    )
}

fn safe_price(
    side: Side,
    desired: Decimal,
    best_bid: Decimal,
    best_ask: Decimal,
    tick: Decimal,
    buffer_ticks: u32,
) -> Option<Decimal> {
    let buffer = tick * Decimal::from(buffer_ticks);
    match side {
        Side::Buy => {
            let mut price = desired;
            if best_ask > Decimal::ZERO {
                if best_ask <= tick {
                    return None;
                }
                let ceiling = (best_ask - buffer).max(tick);
                if price > ceiling {
                    price = round_down(ceiling, tick);
                }
            }
            (price > Decimal::ZERO).then_some(price)
        }
        Side::Sell => {
            let mut price = desired;
            if best_bid > Decimal::ZERO {
                let floor = best_bid + buffer;
                if price < floor {
                    price = round_up(floor, tick);
                }
            }
            (price > Decimal::ZERO).then_some(price)
        }
    }
}

fn is_unknown_order_message(message: &str) -> bool {
    message.contains("unknown options order")
        || message.contains("options_unknown_order")
        || message.contains("order_terminal")
        || message.contains("not found")
}

fn crossing_error(message: &str) -> bool {
    message.contains("amend_would_cross") || message.contains("would_cross")
}

fn symbol_matches_underlying(symbol: &str, symbol_underlying: &str, underlying: &str) -> bool {
    let prefix = format!("{underlying}-");
    symbol.starts_with(&prefix)
        || symbol_underlying.eq_ignore_ascii_case(underlying)
        || symbol_underlying.eq_ignore_ascii_case(&format!("{underlying}USD"))
}

/// Pick the chains the engine should track this cycle.
///
/// A chain stays active until its expiry is inside the cutoff window, so the
/// engine stops quoting shortly before settlement and drops the chain on the
/// next refresh. `allowlist` pins chains while they remain eligible; each
/// missing or expired placeholder is backfilled with the nearest eligible
/// chain so a long-running engine rolls to the next settlement date instead of
/// dying when its pinned chains expire. `max_expiries` keeps only the nearest
/// N. Pending chains are included so they start quoting as soon as the venue
/// flips their contracts to trading.
fn select_expiries(
    symbols: &[OptionSymbol],
    allowlist: &[u64],
    now_ms: u64,
    horizon_ms: u64,
    cutoff_ms: u64,
    max_expiries: usize,
) -> Vec<u64> {
    let earliest = now_ms.saturating_add(cutoff_ms);
    let latest = now_ms.saturating_add(horizon_ms);
    let mut eligible: Vec<u64> = symbols
        .iter()
        .map(|symbol| symbol.expiry_date)
        .filter(|expiry| *expiry > earliest && *expiry <= latest)
        .collect();
    eligible.sort_unstable();
    eligible.dedup();
    let mut expiries = if allowlist.is_empty() {
        eligible
    } else {
        let pinned_slots = allowlist.iter().copied().collect::<BTreeSet<_>>().len();
        let mut selected: Vec<u64> = eligible
            .iter()
            .copied()
            .filter(|expiry| allowlist.contains(expiry))
            .collect();
        if selected.len() < pinned_slots {
            for expiry in &eligible {
                if selected.len() >= pinned_slots {
                    break;
                }
                if !selected.contains(expiry) {
                    selected.push(*expiry);
                }
            }
        }
        selected.sort_unstable();
        selected
    };
    if max_expiries > 0 && expiries.len() > max_expiries {
        expiries.truncate(max_expiries);
    }
    expiries
}

fn contract_from_row(row: &ChainRow, right: Right, status: String) -> Contract {
    Contract {
        symbol: row.symbol.clone(),
        contract_id: row.contract,
        expiry_ts: row.expiry_ts,
        strike: row.strike.parse().unwrap_or(Decimal::ZERO),
        right,
        status,
        mark: row.mark.parse().unwrap_or(Decimal::ZERO),
        best_bid: row.bid.parse().unwrap_or(Decimal::ZERO),
        best_ask: row.ask.parse().unwrap_or(Decimal::ZERO),
        stress_im: row.stress_im_per_contract.parse().unwrap_or(Decimal::ZERO),
        ts_ms: row.ts_ms,
    }
}

fn round_down(value: Decimal, tick: Decimal) -> Decimal {
    (value / tick).floor() * tick
}

fn round_up(value: Decimal, tick: Decimal) -> Decimal {
    (value / tick).ceil() * tick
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

fn optional_decimal_env(name: &str) -> Result<Option<Decimal>> {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(Some(
            value.parse().with_context(|| format!("invalid {name}"))?,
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
    let config = OptionsConfig::from_env()?;
    let client = OptionsClient::new(&config.rest_url, config.user_id)?;
    Engine::new(config, client).run().await
}

#[cfg(test)]
mod tests {
    use crate::options::client::OptionsError;
    use rust_decimal_macros::dec;

    use super::*;

    fn contract() -> Contract {
        Contract {
            symbol: "QQQ-261225-640-C".into(),
            contract_id: 1,
            expiry_ts: 1_798_156_800_000,
            strike: dec!(640),
            right: Right::Call,
            status: "trading".into(),
            mark: dec!(11.60),
            best_bid: dec!(11.42),
            best_ask: dec!(11.77),
            stress_im: dec!(11689),
            ts_ms: 1,
        }
    }

    fn option_symbol(symbol: &str, expiry: u64, status: &str) -> OptionSymbol {
        OptionSymbol {
            symbol: symbol.into(),
            underlying: "QQQUSD".into(),
            expiry_date: expiry,
            side: "CALL".into(),
            strike_price: "600".into(),
            status: status.into(),
            unit: Some(100),
            contract_id: 1,
        }
    }

    fn engine() -> Engine {
        let config = OptionsConfig {
            rest_url: "http://127.0.0.1:8080".into(),
            underlying: "QQQ".into(),
            expiries: Vec::new(),
            max_expiries: 0,
            expiry_horizon_ms: 120 * 86_400_000,
            expiry_cutoff_ms: 300_000,
            user_id: 1,
            order_size: dec!(1),
            max_position: dec!(2),
            edge_bps: dec!(30),
            inventory_skew_bps: dec!(20),
            tick: dec!(0.01),
            cross_buffer_ticks: 3,
            multiplier: dec!(100),
            refresh_ms: 1000,
            leverage: 5,
            margin_buffer_bps: 500,
            min_buffer: dec!(5000),
            trading_enabled: true,
            max_actions_per_cycle: 60,
            deposit_usd: None,
            max_open_orders: 400,
            reconcile_every: 5,
        };
        let client = OptionsClient::new(&config.rest_url, 1).unwrap();
        Engine::new(config, client)
    }

    fn order_entry(id: &str, state: &str) -> crate::options::model::OrderEntry {
        crate::options::model::OrderEntry {
            order: OrderView {
                id: id.into(),
                contract: 1,
                state: state.into(),
                side: "Buy".into(),
                price: "1".into(),
                volume: "1".into(),
                filled_volume: String::new(),
                cancel_pending: false,
                engine_sequence: None,
            },
        }
    }

    #[test]
    fn private_cache_records_terminal_orders_without_clearing_on_window_removal() {
        let mut cache = OptionsLiveCache::default();
        cache.apply_snapshot(OptionsOverviewFields {
            account: None,
            orders: vec![
                order_entry("open-1", "Open"),
                order_entry("dead-1", "Cancelled"),
            ],
            positions: Vec::new(),
            seq: 1,
        });
        assert!(cache.orders.contains_key("open-1"));
        assert!(cache.terminal_orders.contains("dead-1"));

        cache.apply_patch(&crate::venue::private_ws::OptionsPatchFrame {
            event: "OVERVIEW_PATCH".into(),
            seq: 2,
            account: None,
            orders: Some(vec![
                order_entry("open-1", "Filled"),
                order_entry("open-2", "Open"),
            ]),
            removed_orders: Vec::new(),
            positions: None,
            removed_positions: Vec::new(),
        });
        assert!(!cache.orders.contains_key("open-1"));
        assert!(cache.terminal_orders.contains("open-1"));
        assert!(cache.orders.contains_key("open-2"));

        // Trimming an older open order out of the 50-row private window must
        // not mark it terminal; only an explicit terminal state may do that.
        cache.apply_patch(&crate::venue::private_ws::OptionsPatchFrame {
            event: "OVERVIEW_PATCH".into(),
            seq: 3,
            account: None,
            orders: None,
            removed_orders: vec!["open-2".into()],
            positions: None,
            removed_positions: Vec::new(),
        });
        assert!(!cache.orders.contains_key("open-2"));
        assert!(!cache.terminal_orders.contains("open-2"));
    }

    #[test]
    fn terminal_private_order_drops_only_the_matching_quote() {
        let mut contracts = HashMap::new();
        contracts.insert(
            "QQQ-261225-640-C".into(),
            ContractState {
                contract: contract(),
                bid: Some(QuoteState {
                    order_id: "dead-bid".into(),
                    price: dec!(1),
                }),
                ask: Some(QuoteState {
                    order_id: "open-ask".into(),
                    price: dec!(2),
                }),
                position: dec!(0),
            },
        );
        let terminal = HashSet::from(["dead-bid".to_string()]);
        assert_eq!(drop_terminal_quotes(&mut contracts, &terminal), 1);
        let state = &contracts["QQQ-261225-640-C"];
        assert!(state.bid.is_none());
        assert!(state.ask.is_some());
        assert_eq!(drop_terminal_quotes(&mut contracts, &terminal), 0);
    }

    #[test]
    fn quotes_round_around_the_mark_and_respect_the_bbo() {
        let engine = engine();
        let state = ContractState {
            contract: contract(),
            bid: None,
            ask: None,
            position: dec!(0),
        };
        let (bid, ask) = engine.desired_quotes(&state);
        let bid = bid.unwrap();
        let ask = ask.unwrap();
        assert!(bid < ask);
        assert!(bid < dec!(11.60));
        assert!(ask > dec!(11.60));
        assert!(bid <= dec!(11.77));
        assert!(ask >= dec!(11.42));
    }

    #[test]
    fn crossing_buffer_keeps_quotes_off_the_opposite_side() {
        let engine = engine();
        let mut contract = contract();
        contract.mark = dec!(11.16);
        contract.best_bid = dec!(11.10);
        contract.best_ask = dec!(11.14);
        let state = ContractState {
            contract,
            bid: None,
            ask: None,
            position: dec!(0),
        };
        let (bid, ask) = engine.desired_quotes(&state);
        let bid = bid.unwrap();
        let ask = ask.unwrap();
        assert!(
            bid <= dec!(11.12),
            "bid {bid} must stay two ticks below the ask"
        );
        assert!(
            ask >= dec!(11.12),
            "ask {ask} must stay two ticks above the bid"
        );
    }

    #[test]
    fn safe_price_keeps_buy_below_the_live_ask() {
        let price =
            safe_price(Side::Buy, dec!(1.33), dec!(1.34), dec!(1.35), dec!(0.01), 3).unwrap();
        assert_eq!(price, dec!(1.32));
    }

    #[test]
    fn safe_price_keeps_sell_above_the_live_bid() {
        let price = safe_price(
            Side::Sell,
            dec!(1.34),
            dec!(1.34),
            dec!(1.35),
            dec!(0.01),
            3,
        )
        .unwrap();
        assert_eq!(price, dec!(1.37));
    }

    #[test]
    fn safe_price_rejects_a_buy_when_the_ask_is_too_low() {
        assert_eq!(
            safe_price(Side::Buy, dec!(0.01), dec!(0.01), dec!(0.01), dec!(0.01), 3),
            None
        );
    }

    #[test]
    fn position_limits_disable_the_side() {
        let engine = engine();
        let state = ContractState {
            contract: contract(),
            bid: None,
            ask: None,
            position: dec!(2),
        };
        let (bid, ask) = engine.desired_quotes(&state);
        assert!(bid.is_none());
        assert!(ask.is_some());
    }

    #[test]
    fn round_helpers_snap_to_tick() {
        assert_eq!(round_down(dec!(11.567), dec!(0.01)), dec!(11.56));
        assert_eq!(round_up(dec!(11.561), dec!(0.01)), dec!(11.57));
    }

    #[test]
    fn expiry_selection_drops_expired_chains_and_keeps_pending() {
        let symbols = vec![
            option_symbol("QQQ-261214-600-C", 1_000, "TRADING"),
            option_symbol("QQQ-261215-600-C", 2_000, "TRADING"),
            option_symbol("QQQ-261216-600-C", 3_000, "PENDING"),
        ];
        assert_eq!(
            select_expiries(&symbols, &[], 1_500, 100_000, 0, 0),
            vec![2_000, 3_000]
        );
    }

    #[test]
    fn expiry_selection_honors_the_cutoff_and_horizon() {
        let symbols = vec![
            option_symbol("QQQ-261215-600-C", 1_400, "TRADING"),
            option_symbol("QQQ-261216-600-C", 2_000, "TRADING"),
            option_symbol("QQQ-261217-600-C", 3_000, "PENDING"),
        ];
        assert_eq!(
            select_expiries(&symbols, &[], 1_000, 1_500, 500, 0),
            vec![2_000]
        );
    }

    #[test]
    fn expiry_selection_respects_allowlist_and_nearest_cap() {
        let symbols = vec![
            option_symbol("QQQ-261215-600-C", 2_000, "TRADING"),
            option_symbol("QQQ-261216-600-C", 3_000, "TRADING"),
            option_symbol("QQQ-261225-600-C", 4_000, "TRADING"),
        ];
        assert_eq!(
            select_expiries(&symbols, &[2_000, 3_000, 4_000], 1_000, 100_000, 0, 2),
            vec![2_000, 3_000]
        );
    }

    #[test]
    fn expired_allowlist_slots_roll_to_the_next_chains() {
        let symbols = vec![
            option_symbol("QQQ-261216-600-C", 1_000, "TRADING"),
            option_symbol("QQQ-261217-600-C", 2_500, "PENDING"),
            option_symbol("QQQ-261218-600-C", 3_000, "PENDING"),
            option_symbol("QQQ-261225-600-C", 4_200, "TRADING"),
        ];
        // 1_000 is inside the cutoff (excluded); 4_200 remains pinned and its
        // freed slot rolls to the nearest eligible chain (2_500).
        assert_eq!(
            select_expiries(&symbols, &[1_000, 4_200], 1_000, 100_000, 500, 0),
            vec![2_500, 4_200]
        );
        // If every pinned expiry has expired, all slots roll to the nearest
        // active chains instead of leaving the engine idle.
        assert_eq!(
            select_expiries(&symbols, &[500, 1_000], 1_000, 100_000, 500, 0),
            vec![2_500, 3_000]
        );
    }

    #[test]
    fn active_allowlisted_expiries_keep_their_slots_without_extra_chains() {
        let symbols = vec![
            option_symbol("QQQ-261217-600-C", 2_500, "TRADING"),
            option_symbol("QQQ-261225-600-C", 4_200, "TRADING"),
            option_symbol("QQQ-261231-600-C", 5_000, "PENDING"),
        ];
        assert_eq!(
            select_expiries(&symbols, &[4_200, 5_000], 1_000, 100_000, 500, 0),
            vec![4_200, 5_000]
        );
    }

    #[test]
    fn symbol_matching_accepts_the_venue_underlying() {
        assert!(symbol_matches_underlying(
            "QQQ-261225-600-C",
            "QQQUSD",
            "QQQ"
        ));
        assert!(symbol_matches_underlying("QQQ-261225-600-C", "QQQ", "QQQ"));
        assert!(!symbol_matches_underlying(
            "SPY-261225-600-C",
            "SPYUSD",
            "QQQ"
        ));
    }

    #[test]
    fn overview_rotates_to_a_trading_contract() {
        let mut engine = engine();
        engine.contracts.insert(
            "QQQ-261214-600-C".into(),
            ContractState {
                contract: Contract {
                    symbol: "QQQ-261214-600-C".into(),
                    expiry_ts: 1_000,
                    status: "settled".into(),
                    ..contract()
                },
                bid: None,
                ask: None,
                position: dec!(0),
            },
        );
        engine.contracts.insert(
            "QQQ-261225-640-C".into(),
            ContractState {
                contract: contract(),
                bid: None,
                ask: None,
                position: dec!(0),
            },
        );
        engine.overview_symbol = Some("QQQ-261214-600-C".into());
        engine.rotate_overview_symbol();
        assert_eq!(engine.overview_symbol.as_deref(), Some("QQQ-261225-640-C"));
    }

    #[test]
    fn expiry_cutoff_retires_chains_before_settlement() {
        let mut engine = engine();
        engine.config.expiry_cutoff_ms = 500;
        engine.active_expiries = BTreeSet::from([1_500, 2_000]);
        let mut expiring = contract();
        expiring.symbol = "QQQ-261216-640-C".into();
        expiring.contract_id = 11;
        expiring.expiry_ts = 1_500;
        let mut next = contract();
        next.symbol = "QQQ-261225-640-C".into();
        next.contract_id = 22;
        next.expiry_ts = 2_000;
        for contract in [expiring, next] {
            engine.contracts.insert(
                contract.symbol.clone(),
                ContractState {
                    contract,
                    bid: None,
                    ask: None,
                    position: dec!(0),
                },
            );
        }
        engine.enforce_expiry_cutoff(1_000);
        assert_eq!(engine.active_expiries, BTreeSet::from([2_000]));
        assert!(!engine.contracts.contains_key("QQQ-261216-640-C"));
        assert!(engine.contracts.contains_key("QQQ-261225-640-C"));
        assert!(engine.closing_contracts.contains_key(&11));
        assert!(!engine.closing_contracts.contains_key(&22));
    }

    #[tokio::test]
    async fn expiring_orders_are_cancelled_and_verified_until_closed() {
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
        };

        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let open = Arc::new(AtomicBool::new(true));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let server_open = Arc::clone(&open);
        let server_requests = Arc::clone(&requests);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buffer = vec![0u8; 8192];
                let Ok(read) = stream.read(&mut buffer).await else {
                    continue;
                };
                let request = String::from_utf8_lossy(&buffer[..read]).to_string();
                let first_line = request.lines().next().unwrap_or_default().to_string();
                server_requests.lock().unwrap().push(first_line.clone());
                let (status, body) = if first_line.starts_with("GET /options/v1/orders") {
                    if server_open.load(Ordering::SeqCst) {
                        (
                            "200 OK",
                            r#"[{"order":{"id":"777","contract":11,"state":"Open","side":"Buy","price":"1.00","volume":"1","filled_volume":"0","cancel_pending":false}}]"#,
                        )
                    } else {
                        ("200 OK", "[]")
                    }
                } else if first_line.starts_with("DELETE /options/v1/orders/777") {
                    server_open.store(false, Ordering::SeqCst);
                    ("202 Accepted", "{}")
                } else {
                    ("404 Not Found", "{}")
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });

        let mut engine = engine();
        engine.client = OptionsClient::new(&format!("http://{addr}"), 1).unwrap();
        engine.track_closing_contract(11, "QQQ-261225-640-C".into(), 2_000, "test");

        // First cycle requests cancellation but keeps tracking because the
        // ledger snapshot still reports the order as open.
        engine.close_expiring_orders().await;
        assert!(engine.closing_contracts.contains_key(&11));
        // Next cycle sees the terminal ledger state and clears the tracker.
        engine.close_expiring_orders().await;
        assert!(!engine.closing_contracts.contains_key(&11));

        let requests = requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 3);
        assert!(requests[0].starts_with("GET /options/v1/orders"));
        assert!(requests[1].starts_with("DELETE /options/v1/orders/777"));
        assert!(requests[2].starts_with("GET /options/v1/orders"));
        server.abort();
    }

    #[tokio::test]
    async fn startup_sweep_cancels_only_untracked_orders_and_retries_until_clean() {
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
        };

        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stale_open = Arc::new(AtomicBool::new(true));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let server_stale = Arc::clone(&stale_open);
        let server_requests = Arc::clone(&requests);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buffer = vec![0u8; 8192];
                let Ok(read) = stream.read(&mut buffer).await else {
                    continue;
                };
                let request = String::from_utf8_lossy(&buffer[..read]).to_string();
                let first_line = request.lines().next().unwrap_or_default().to_string();
                server_requests.lock().unwrap().push(first_line.clone());
                let (status, body) = if first_line.starts_with("GET /options/v1/orders") {
                    if server_stale.load(Ordering::SeqCst) {
                        (
                            "200 OK",
                            r#"[{"order":{"id":"100","contract":1,"state":"Open","side":"Buy","price":"1.00","volume":"1","filled_volume":"0","cancel_pending":false}},{"order":{"id":"777","contract":2,"state":"Open","side":"Sell","price":"2.00","volume":"1","filled_volume":"0","cancel_pending":false}}]"#,
                        )
                    } else {
                        (
                            "200 OK",
                            r#"[{"order":{"id":"100","contract":1,"state":"Open","side":"Buy","price":"1.00","volume":"1","filled_volume":"0","cancel_pending":false}}]"#,
                        )
                    }
                } else if first_line.starts_with("DELETE /options/v1/orders/777") {
                    server_stale.store(false, Ordering::SeqCst);
                    ("202 Accepted", "{}")
                } else {
                    ("404 Not Found", "{}")
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });

        let mut engine = engine();
        engine.client = OptionsClient::new(&format!("http://{addr}"), 1).unwrap();
        engine.overview_symbol = Some("QQQ-261225-640-C".into());
        engine.known_contracts.insert(
            2,
            KnownContract {
                symbol: "QQQ-261225-660-C".into(),
                expiry_ts: 1_798_156_800_000,
            },
        );
        let mut tracked = contract();
        tracked.contract_id = 1;
        engine.contracts.insert(
            tracked.symbol.clone(),
            ContractState {
                contract: tracked,
                bid: Some(QuoteState {
                    order_id: "100".into(),
                    price: dec!(1),
                }),
                ask: None,
                position: dec!(0),
            },
        );

        assert!(!engine.sweep_open_orders().await);
        assert!(engine.sweep_open_orders().await);
        let requests = requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 3);
        assert!(requests[0].starts_with("GET /options/v1/orders"));
        assert!(requests[1].starts_with("DELETE /options/v1/orders/777"));
        assert!(requests[2].starts_with("GET /options/v1/orders"));
        server.abort();
    }

    #[test]
    fn rotation_retires_dropped_chains_but_keeps_failed_fetches() {
        let mut engine = engine();
        engine.active_expiries = BTreeSet::from([3_000]);
        let mut expired = contract();
        expired.symbol = "QQQ-261214-600-C".into();
        expired.contract_id = 11;
        expired.expiry_ts = 1_000;
        let mut kept = contract();
        kept.symbol = "QQQ-261216-640-C".into();
        kept.contract_id = 22;
        kept.expiry_ts = 3_000;
        for contract in [expired.clone(), kept.clone()] {
            engine.contracts.insert(
                contract.symbol.clone(),
                ContractState {
                    contract,
                    bid: None,
                    ask: None,
                    position: dec!(0),
                },
            );
        }
        let kept_symbols = HashSet::from([kept.symbol.clone()]);
        // The 12-16 expiry is no longer active: retire it even without a fetch.
        engine.retire_rotated_contracts(&HashSet::new(), &HashSet::new(), &kept_symbols);
        assert!(!engine.contracts.contains_key("QQQ-261214-600-C"));
        assert!(engine.contracts.contains_key("QQQ-261216-640-C"));
        assert!(engine.closing_contracts.contains_key(&11));
        assert!(!engine.closing_contracts.contains_key(&22));

        // A transient chain omission while the contract is still listed by
        // exchange info must keep the active contract.
        engine.retire_rotated_contracts(&HashSet::new(), &HashSet::from([3_000]), &kept_symbols);
        assert!(engine.contracts.contains_key("QQQ-261216-640-C"));
        assert!(!engine.closing_contracts.contains_key(&22));

        // Once exchange info no longer lists the contract, retire it.
        engine.retire_rotated_contracts(&HashSet::new(), &HashSet::from([3_000]), &HashSet::new());
        assert!(engine.contracts.is_empty());
        assert!(engine.closing_contracts.contains_key(&22));
    }

    #[test]
    fn penny_options_keep_a_post_only_bid() {
        let engine = engine();
        let mut penny = contract();
        penny.mark = dec!(0.015);
        penny.best_bid = dec!(0.01);
        penny.best_ask = dec!(0.02);
        let state = ContractState {
            contract: penny,
            bid: None,
            ask: None,
            position: dec!(-1),
        };
        let (bid, _) = engine.desired_quotes(&state);
        assert_eq!(bid, Some(dec!(0.01)));
        assert_eq!(
            safe_price(Side::Buy, dec!(0.03), dec!(0.01), dec!(0.02), dec!(0.01), 3),
            Some(dec!(0.01))
        );
    }

    #[test]
    fn failed_placements_back_off_instead_of_retrying_every_cycle() {
        let mut engine = engine();
        engine.cycles = 2;
        engine.available = dec!(10_000_000);
        let mut cheap = contract();
        cheap.symbol = "QQQ-261217-685-P".into();
        cheap.mark = dec!(0.015);
        cheap.best_bid = dec!(0.01);
        cheap.best_ask = dec!(0.02);
        engine.contracts.insert(
            cheap.symbol.clone(),
            ContractState {
                contract: cheap.clone(),
                bid: None,
                ask: None,
                position: dec!(-1),
            },
        );
        engine.apply_results(vec![ActionResult {
            symbol: cheap.symbol.clone(),
            side: Side::Sell,
            kind: ActionKind::Place,
            order_id: None,
            price: Some(dec!(0.04)),
            error: Some("options API error (400): options rejected: stale_risk".into()),
            not_trading: false,
        }]);
        let actions = engine.plan_actions();
        assert!(!actions.iter().any(|action| matches!(
            action,
            Action::Place {
                side: Side::Sell,
                ..
            }
        )));
        let backoff = engine
            .place_backoff
            .get(&(cheap.symbol, Side::Sell))
            .expect("sell backoff recorded");
        assert_eq!(backoff.attempts, 1);
        assert!(backoff.retry_at_ms > now_ms());
    }

    #[test]
    fn failed_amends_back_off_until_success() {
        let mut engine = engine();
        engine.cycles = 2;
        engine.available = dec!(10_000_000);
        let state = ContractState {
            contract: contract(),
            bid: Some(QuoteState {
                order_id: "order-bid".into(),
                price: dec!(0.01),
            }),
            ask: Some(QuoteState {
                order_id: "order-ask".into(),
                price: dec!(100),
            }),
            position: dec!(0),
        };
        let desired_bid = engine.desired_quotes(&state).0.expect("desired bid");
        let symbol = state.contract.symbol.clone();
        engine.contracts.insert(symbol.clone(), state);

        engine.apply_results(vec![ActionResult {
            symbol: symbol.clone(),
            side: Side::Buy,
            kind: ActionKind::Amend,
            order_id: Some("order-bid".into()),
            price: Some(desired_bid),
            error: Some("options API error (400): stale_risk".into()),
            not_trading: false,
        }]);
        let backoff = engine
            .amend_backoff
            .get("order-bid")
            .expect("bid amend backoff recorded");
        assert_eq!(backoff.attempts, 1);
        assert!(backoff.retry_at_ms > now_ms());
        let actions = engine.plan_actions();
        assert!(!actions.iter().any(|action| matches!(
            action,
            Action::Amend { order_id, .. } if order_id == "order-bid"
        )));

        engine.apply_results(vec![ActionResult {
            symbol: symbol.clone(),
            side: Side::Buy,
            kind: ActionKind::Amend,
            order_id: Some("order-bid".into()),
            price: Some(desired_bid),
            error: None,
            not_trading: false,
        }]);
        assert!(!engine.amend_backoff.contains_key("order-bid"));
        assert_eq!(
            engine.contracts[&symbol]
                .bid
                .as_ref()
                .map(|quote| quote.price),
            Some(desired_bid)
        );

        engine.apply_results(vec![ActionResult {
            symbol,
            side: Side::Sell,
            kind: ActionKind::Amend,
            order_id: Some("order-ask".into()),
            price: Some(dec!(99)),
            error: Some("options rejected: unknown_order (options_unknown_order)".to_string()),
            not_trading: false,
        }]);
        assert!(engine.contracts.values().next().unwrap().ask.is_none());
        assert!(engine.amend_backoff.is_empty());
    }

    #[test]
    fn pending_chains_are_not_quoted() {
        let mut engine = engine();
        engine.cycles = 2;
        let mut pending = contract();
        pending.status = "pending".into();
        engine.contracts.insert(
            pending.symbol.clone(),
            ContractState {
                contract: pending,
                bid: None,
                ask: None,
                position: dec!(0),
            },
        );
        assert!(engine.plan_actions().is_empty());
    }

    #[test]
    fn closing_warning_is_throttled_near_and_after_expiry() {
        assert_eq!(closing_warning_due(0, 50_000, 0), None);
        assert_eq!(closing_warning_due(100_000, 50_000, 0), None);
        assert_eq!(
            closing_warning_due(100_000, 95_000, 0),
            Some(ClosingWarning::NearExpiry)
        );
        assert_eq!(closing_warning_due(100_000, 95_000, 94_000), None);
        assert_eq!(
            closing_warning_due(100_000, 99_000, 88_000),
            Some(ClosingWarning::NearExpiry)
        );
        assert_eq!(
            closing_warning_due(100_000, 120_000, 0),
            Some(ClosingWarning::Overdue)
        );
        assert_eq!(closing_warning_due(100_000, 120_000, 119_000), None);
        assert_eq!(
            closing_warning_due(100_000, 420_000, 119_000),
            Some(ClosingWarning::Overdue)
        );
    }

    #[tokio::test]
    async fn unknown_contract_catalog_resolution_repairs_closing_metadata() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buffer = vec![0u8; 8192];
                let Ok(read) = stream.read(&mut buffer).await else {
                    continue;
                };
                let request = String::from_utf8_lossy(&buffer[..read]).to_string();
                let body = if request.starts_with("GET /options/v1/contracts") {
                    r#"[{"symbol":"QQQ-261216-680-P","contractId":685209127,"expiryTs":1797454800000}]"#
                } else {
                    "{}"
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });

        let mut engine = engine();
        engine.client = OptionsClient::new(&format!("http://{addr}"), 3).unwrap();
        engine.closing_contracts.insert(
            685209127,
            ClosingContract {
                symbol: "QQQ-261217-635-P".into(),
                expiry_ts: 0,
                since_ms: 0,
                last_warn_ms: 0,
            },
        );
        engine
            .resolve_known_contracts(&HashSet::from([685209127]))
            .await;
        let closing = engine.closing_contracts.get(&685209127).unwrap();
        assert_eq!(closing.symbol, "QQQ-261216-680-P");
        assert_eq!(closing.expiry_ts, 1_797_454_800_000);
        assert_eq!(
            engine.known_contracts.get(&685209127).unwrap().symbol,
            "QQQ-261216-680-P"
        );
        server.abort();
    }

    #[test]
    fn unknown_contract_errors_trigger_overview_rotation() {
        let error = OptionsError::Api {
            status: 404,
            message: "unknown options target \"QQQ-261214-620-C\"".into(),
        };
        assert!(is_unknown_contract(&error));
        let transient = OptionsError::Api {
            status: 503,
            message: "unknown options target".into(),
        };
        assert!(!is_unknown_contract(&transient));
    }

    #[test]
    fn private_option_snapshot_and_patches_update_live_cache() {
        let snapshot: crate::venue::private_ws::OptionsSnapshotFrame =
            serde_json::from_value(serde_json::json!({
                "e": "SNAPSHOT",
                "E": 1,
                "user": 3,
                "account": {"available": "1000", "held": "50", "seq": 10},
                "orders": [{
                    "client_order_id": "cid-1",
                    "amend": null,
                    "cancel": null,
                    "order": {
                        "id": "101",
                        "contract": 5,
                        "state": "Open",
                        "side": "Buy",
                        "price": "1.25",
                        "volume": "1"
                    }
                }],
                "positions": [{
                    "position": {"contract": 5, "size": "2", "entry_price": "1.1"}
                }],
                "seq": 10
            }))
            .unwrap();
        let mut cache = OptionsLiveCache::default();
        cache.apply_snapshot(snapshot.overview);
        assert!(cache.has_snapshot);
        assert!(!cache.needs_resync);
        assert_eq!(cache.seq, 10);
        assert_eq!(cache.available, dec!(1000));
        assert_eq!(cache.held, dec!(50));
        assert_eq!(cache.positions.get(&5), Some(&dec!(2)));
        assert_eq!(
            cache
                .orders
                .values()
                .filter(|order| order.is_open())
                .count(),
            1
        );

        let patch: crate::venue::private_ws::OptionsPatchFrame =
            serde_json::from_value(serde_json::json!({
                "e": "OVERVIEW_PATCH",
                "seq": 11,
                "account": {"available": "900", "held": "150", "seq": 11},
                "orders": [
                    {"order": {"id": "102", "contract": 6, "state": "Open", "side": "Sell", "price": "2", "volume": "1"}},
                    {"order": {"id": "101", "contract": 5, "state": "Canceled", "side": "Buy", "price": "1.25", "volume": "1"}}
                ],
                "positions": [{"position": {"contract": 6, "size": "-1", "entry_price": "2"}}],
                "removedPositions": [5]
            }))
            .unwrap();
        cache.apply_patch(&patch);
        assert_eq!(cache.seq, 11);
        assert_eq!(cache.available, dec!(900));
        assert_eq!(cache.held, dec!(150));
        assert_eq!(cache.positions.get(&5), None);
        assert_eq!(cache.positions.get(&6), Some(&dec!(-1)));
        let open: Vec<&OrderView> = cache
            .orders
            .values()
            .filter(|order| order.is_open())
            .collect();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].id, "102");

        // Duplicate/stale replay does not overwrite newer state.
        cache.apply_patch(&patch);
        assert_eq!(cache.available, dec!(900));
        let open: Vec<&OrderView> = cache
            .orders
            .values()
            .filter(|order| order.is_open())
            .collect();
        assert_eq!(open[0].id, "102");
    }
}
