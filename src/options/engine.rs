use std::{
    collections::{BTreeSet, HashMap, HashSet},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use futures_util::{StreamExt, stream};
use rust_decimal::Decimal;
use tokio::time::MissedTickBehavior;

use super::{
    client::{OptionsClient, is_not_trading, is_unknown_contract},
    model::{
        ChainRow, Contract, OptionSymbol, OrderView, OverviewResponse, PlaceTicket, Right, Side,
    },
    now_ms,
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
            user_id: parse_env("OPTIONS_USER_ID", "1")?,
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
        if config.order_size <= Decimal::ZERO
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

struct Engine {
    config: OptionsConfig,
    client: OptionsClient,
    contracts: HashMap<String, ContractState>,
    active_expiries: BTreeSet<u64>,
    available: Decimal,
    held: Decimal,
    underlying_price: Decimal,
    overview_symbol: Option<String>,
    cycles: u64,
    pending_cancels: Vec<Action>,
}

impl Engine {
    fn new(config: OptionsConfig, client: OptionsClient) -> Self {
        Self {
            config,
            client,
            contracts: HashMap::new(),
            active_expiries: BTreeSet::new(),
            available: Decimal::ZERO,
            held: Decimal::ZERO,
            underlying_price: Decimal::ZERO,
            overview_symbol: None,
            cycles: 0,
            pending_cancels: Vec::new(),
        }
    }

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
        self.refresh_overview().await;
        self.refresh_underlying().await;
        if self.config.trading_enabled {
            self.sweep_open_orders().await;
            // Let the venue books settle after cancelling the previous
            // ladder; otherwise the first placement can cross a book that is
            // still publishing the cancelled quotes.
            tokio::time::sleep(Duration::from_secs(3)).await;
            self.refresh_contracts().await?;
            self.refresh_overview().await;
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
        self.startup().await?;
        let mut tick = tokio::time::interval(Duration::from_millis(self.config.refresh_ms));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    log::info!("options market maker stopping");
                    self.shutdown().await;
                    return Ok(());
                }
                _ = tick.tick() => {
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
        self.refresh_overview().await;
        self.refresh_underlying().await;
        if self.cycles.is_multiple_of(self.config.reconcile_every) {
            self.reconcile_all().await;
        }
        let actions = self.plan_actions();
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
                "options exchange info lists no {} contracts; keeping the current chains",
                self.config.underlying
            );
            return Ok(());
        }

        let selected = select_expiries(
            &symbols,
            &self.config.expiries,
            now_ms(),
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
        let statuses: HashMap<String, String> = symbols
            .iter()
            .filter(|symbol| self.active_expiries.contains(&symbol.expiry_date))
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
        for row in rows {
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
            match self.contracts.get_mut(&contract.symbol) {
                Some(state) => {
                    state.contract = contract;
                }
                None => {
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
        }
        self.retire_rotated_contracts(&seen, &fetched);
        self.rotate_overview_symbol();
        Ok(())
    }

    /// Drop contracts whose chain left the active set, or whose expiry was
    /// fetched successfully but no longer lists the contract. A failed chain
    /// request keeps the previous state so a transient pricer failure cannot
    /// wipe the ladder.
    fn retire_rotated_contracts(&mut self, seen: &HashSet<String>, fetched: &HashSet<u64>) {
        let retired: Vec<String> = self
            .contracts
            .values()
            .filter(|state| {
                let expiry = state.contract.expiry_ts;
                !self.active_expiries.contains(&expiry)
                    || (fetched.contains(&expiry) && !seen.contains(&state.contract.symbol))
            })
            .map(|state| state.contract.symbol.clone())
            .collect();
        if retired.is_empty() {
            return;
        }
        for symbol in &retired {
            if let Some(state) = self.contracts.remove(symbol) {
                if let Some(quote) = state.bid {
                    self.pending_cancels.push(Action::Cancel {
                        symbol: symbol.clone(),
                        side: Side::Buy,
                        order_id: quote.order_id,
                    });
                }
                if let Some(quote) = state.ask {
                    self.pending_cancels.push(Action::Cancel {
                        symbol: symbol.clone(),
                        side: Side::Sell,
                        order_id: quote.order_id,
                    });
                }
            }
        }
        log::info!(
            "options expiry rotation retired {} contracts no longer in the active chains",
            retired.len()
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
        let Some(symbol) = self.overview_symbol.clone() else {
            return;
        };
        let orders = match self.client.open_orders(&symbol).await {
            Ok(orders) => orders,
            Err(error) => {
                log::debug!("unable to reconcile options orders: {error}");
                return;
            }
        };
        let open: HashMap<String, OrderView> = orders
            .into_iter()
            .filter(|order| order.is_open())
            .map(|order| (order.id.clone(), order))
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
    }

    fn plan_actions(&self) -> Vec<Action> {
        if !self.config.trading_enabled || self.cycles <= 1 {
            return Vec::new();
        }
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
                (Some(price), Some(quote)) if (price - quote.price).abs() >= tick => {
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
                        && projected - price * self.config.multiplier >= buffer =>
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
                (Some(price), Some(quote)) if (price - quote.price).abs() >= tick => {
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
                        && projected - contract.stress_im >= buffer =>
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
            let ceiling = contract.best_ask - buffer;
            if ceiling < tick {
                allow_bid = false;
            } else if bid > ceiling {
                bid = round_down(ceiling, tick);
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
        let client = self.client.clone();
        let config = self.config.clone();
        stream::iter(actions.into_iter().map(move |action| {
            let client = client.clone();
            let config = config.clone();
            async move { execute_action(&client, &config, action).await }
        }))
        .buffer_unordered(8)
        .collect()
        .await
    }

    fn apply_results(&mut self, results: Vec<ActionResult>) {
        let mut cancels = Vec::new();
        for result in results {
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
                        } else {
                            log::warn!(
                                "options place failed {} {}: {error}",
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
                        } else if is_unknown_order_message(&error) {
                            match result.side {
                                Side::Buy => state.bid = None,
                                Side::Sell => state.ask = None,
                            }
                        }
                        log::debug!(
                            "options amend failed {} {}: {error}",
                            result.symbol,
                            result.side.as_str()
                        );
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
        self.pending_cancels.extend(cancels);
    }

    async fn sweep_open_orders(&mut self) {
        let Some(symbol) = self.overview_symbol.clone() else {
            return;
        };
        log::info!("options startup sweep");
        match self.client.open_orders(&symbol).await {
            Ok(orders) => {
                let total = orders.len();
                let mut cancelled = 0;
                for order in orders {
                    if self.client.cancel(&order.id, &symbol).await.is_ok() {
                        cancelled += 1;
                    }
                }
                log::info!("options startup sweep cancelled {cancelled}/{total} open orders");
            }
            Err(error) => log::warn!("unable to read open orders for startup sweep: {error}"),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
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

    fn log_summary(&self, actions: usize) {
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
            "options: expiries={} contracts={total} trading={trading} idle={idle} bids={bids} asks={asks} available={} held={} underlying={} actions={actions}",
            self.active_expiries.len(),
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
                let ceiling = best_ask - buffer;
                if ceiling < tick {
                    return None;
                }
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
/// next refresh. `allowlist` (when set) pins the chains; `max_expiries` keeps
/// only the nearest N. Pending chains are included so they start quoting as
/// soon as the venue flips their contracts to trading.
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
    let mut expiries: Vec<u64> = symbols
        .iter()
        .map(|symbol| symbol.expiry_date)
        .filter(|expiry| *expiry > earliest && *expiry <= latest)
        .filter(|expiry| allowlist.is_empty() || allowlist.contains(expiry))
        .collect();
    expiries.sort_unstable();
    expiries.dedup();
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
    fn rotation_retires_dropped_chains_but_keeps_failed_fetches() {
        let mut engine = engine();
        engine.active_expiries = BTreeSet::from([3_000]);
        let mut expired = contract();
        expired.symbol = "QQQ-261214-600-C".into();
        expired.expiry_ts = 1_000;
        let mut kept = contract();
        kept.symbol = "QQQ-261216-640-C".into();
        kept.expiry_ts = 3_000;
        for contract in [expired, kept.clone()] {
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
        // The 12-16 chain read failed this cycle: keep its existing contract.
        engine.retire_rotated_contracts(&HashSet::new(), &HashSet::new());
        assert!(!engine.contracts.contains_key("QQQ-261214-600-C"));
        assert!(engine.contracts.contains_key("QQQ-261216-640-C"));

        // Once the read succeeds without the contract, it is delisted.
        engine.retire_rotated_contracts(&HashSet::new(), &HashSet::from([3_000]));
        assert!(engine.contracts.is_empty());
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
}
