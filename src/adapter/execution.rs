use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Result, bail};
use async_trait::async_trait;
use futures_util::future::join_all;
use nautilus_common::{
    clients::ExecutionClient,
    live::{runner::get_exec_event_sender, sender::EventSender},
    messages::{
        ExecutionEvent,
        execution::{
            CancelAllOrders, CancelOrder, GenerateFillReports, GenerateOrderStatusReport,
            GenerateOrderStatusReports, GeneratePositionStatusReports, ModifyOrder, QueryAccount,
            QueryOrder, SubmitOrder, SubmitOrderList,
        },
    },
};
use nautilus_core::{Params, UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::{ExecutionClientCore, ExecutionEventEmitter};
use nautilus_model::{
    accounts::AccountAny,
    enums::{AccountType, LiquiditySide, OmsType, OrderSide, OrderStatus, OrderType, TimeInForce},
    identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, TradeId, Venue, VenueOrderId},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::{
    sync::{Mutex as AsyncMutex, OwnedMutexGuard, mpsc, watch},
    task::JoinHandle,
};

use super::{MATCHENGINE_VENUE, config::DemoClientConfig, instrument::venue_currency};
use crate::{
    venue::{
        http::{DemoHttpClient, VenueError},
        model::{
            AssetsResponse, DeskOrder, EventId, EventsResponse, MatchEvent, NewLimitOrder,
            OpenOrderRow, OrderIntentResponse, OrdersView, WriteResponse, is_maker_owned_client_id,
            is_maker_owned_client_id_for_tag, is_pending_cancel_order_status,
            is_terminal_order_status,
        },
        private_ws::{
            DeskPrivateEvent, SharedEventCursor, StreamHealth, run_desk_private_stream,
            ws_root_from_url,
        },
    },
    venue_write_lock::{VenueWriteLock, default_venue_lock_path},
};

const VENUE_WRITE_LOCK_TIMEOUT: Duration = Duration::from_secs(15);
// A burst of FIFO local writers would otherwise hand the file lease directly
// from one task to the next, starving an external process that polls for it.
const WRITE_LOCK_HANDOFF_GAP: Duration = Duration::from_millis(5);
const EVENT_POLL_FALLBACK_MS: u64 = 250;
const EVENT_RECONCILE_MS: u64 = 1_000;
const ACCOUNT_RECONCILE_MS: u64 = 10_000;
const DISCONNECTED_ACCOUNT_RECONCILE_MS: u64 = 1_000;
const ORPHAN_SWEEP_MS: u64 = 30_000;
const AMBIGUOUS_SUBMIT_RECONCILE_TIMEOUT: Duration = Duration::from_secs(5);
const AMBIGUOUS_SUBMIT_POLL_INTERVAL: Duration = Duration::from_millis(150);
// Intent status is a read of the BFF/ledger. Polling it every 2ms generated
// tens of requests per second while an intent was still pending or dead; a
// bounded exponential delay keeps latency low for fast intents without
// flooding the terminal.
const INTENT_POLL_INITIAL_MS: u64 = 50;
const INTENT_POLL_MAX_MS: u64 = 250;
/// A submit that timed out or hit a 5xx remains pending until the venue
/// answers; after a venue outage that answer may never arrive through the
/// original HTTP request. Reconcile those orders by client id and close them
/// locally once the venue has been reachable and still does not know them.
const UNRESOLVED_SUBMIT_GRACE: Duration = Duration::from_secs(35);
const UNRESOLVED_SUBMIT_SWEEP_MS: u64 = 5_000;

type SharedState = Arc<Mutex<ExecutionState>>;

#[derive(Clone)]
struct OrderContext {
    order: OrderAny,
    client_order_id: ClientOrderId,
    venue_order_id: Option<VenueOrderId>,
    intent_id: Option<String>,
    amend_intent_id: Option<String>,
    current_price: Decimal,
    current_quantity: Decimal,
    filled_quantity: Decimal,
    accepted: bool,
    pending_amend: bool,
    amend_token: u64,
    amend_base_sequence: Option<u64>,
    last_event_id: Option<EventId>,
    updated_at: Instant,
}

#[derive(Default)]
struct ExecutionState {
    orders: HashMap<ClientOrderId, OrderContext>,
    sequences: HashMap<u64, ClientOrderId>,
    /// Engine sequences confirmed by an `amended` venue event.
    applied_amends: HashSet<u64>,
    next_amend_token: u64,
    cursor: SharedEventCursor,
    last_account_json: Option<String>,
    base_currency: Option<Currency>,
    quote_currency: Option<Currency>,
    open_orders_cache: Option<(Instant, OrdersView)>,
    query_order_failures: u32,
    query_order_backoff_until: Option<Instant>,
    /// Events observed for an engine sequence before the submit intent bound
    /// that sequence to a client order id. Immediate IOC fills can race ahead
    /// of the intent response, so they are replayed on `accept_order` instead
    /// of being lost with the cursor advance.
    pending_events: VecDeque<(u64, Instant, EventId, MatchEvent)>,
    /// Consecutive "order not found by client id" answers for submissions
    /// that are still waiting for their first venue acknowledgement. Two
    /// misses after the grace window let a stuck order slot recover.
    unresolved_submit_misses: HashMap<ClientOrderId, u8>,
}

fn clear_pending_amend(state: &SharedState, client_order_id: &ClientOrderId, token: u64) {
    let mut state = state.lock().expect("execution state poisoned");
    if let Some(context) = state.orders.get_mut(client_order_id)
        && context.amend_token == token
    {
        context.pending_amend = false;
        context.amend_intent_id = None;
        context.amend_base_sequence = None;
    }
}

fn owns_pending_amend(state: &SharedState, client_order_id: &ClientOrderId, token: u64) -> bool {
    state
        .lock()
        .expect("execution state poisoned")
        .orders
        .get(client_order_id)
        .is_some_and(|context| context.amend_token == token && context.pending_amend)
}

pub struct DemoExecutionClient {
    core: ExecutionClientCore,
    config: DemoClientConfig,
    http: DemoHttpClient,
    emitter: ExecutionEventEmitter,
    state: SharedState,
    write_lock: Option<PathBuf>,
    write_queue: Arc<AsyncMutex<()>>,
    shutdown: Option<watch::Sender<bool>>,
    poll_task: Option<JoinHandle<()>>,
    stream_task: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for DemoExecutionClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DemoExecutionClient")
            .field("client_id", &self.core.client_id)
            .finish()
    }
}

impl DemoExecutionClient {
    pub fn new(core: ExecutionClientCore, config: DemoClientConfig) -> Result<Self> {
        let http = DemoHttpClient::new(
            &config.venue.rest_url,
            &config.venue.target,
            config.venue.user_id,
        )?;
        let account_type = if config.perpetual {
            AccountType::Margin
        } else {
            AccountType::Cash
        };
        let emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            core.trader_id,
            core.account_id,
            account_type,
            None,
        );
        let write_lock = Some(default_venue_lock_path(&config.venue.target));
        Ok(Self {
            core,
            config,
            http,
            emitter,
            state: Arc::new(Mutex::new(ExecutionState::default())),
            write_lock,
            write_queue: Arc::new(AsyncMutex::new(())),
            shutdown: None,
            poll_task: None,
            stream_task: None,
        })
    }

    async fn acquire_write_access(
        queue: &Arc<AsyncMutex<()>>,
        path: &Option<PathBuf>,
    ) -> Result<(OwnedMutexGuard<()>, Option<VenueWriteLock>)> {
        // FIFO inside this process prevents local writer tasks from starving
        // each other on the cross-process lease file.
        let queue_guard = Arc::clone(queue).lock_owned().await;
        let file_lock = match path {
            Some(path) => {
                // Leave a short contention window after the previous local
                // writer releases the lease so external contenders are served.
                tokio::time::sleep(WRITE_LOCK_HANDOFF_GAP).await;
                Some(VenueWriteLock::acquire(path, VENUE_WRITE_LOCK_TIMEOUT).await?)
            }
            None => None,
        };
        Ok((queue_guard, file_lock))
    }

    pub fn set_event_sender(&mut self, sender: impl Into<EventSender<ExecutionEvent>>) {
        self.emitter.set_sender(sender);
    }

    fn spawn_task<F>(&self, description: &'static str, future: F)
    where
        F: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        tokio::spawn(async move {
            if let Err(error) = future.await {
                log::warn!("{description}: {error:#}");
            }
        });
    }

    fn stop_tasks(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }
        if let Some(task) = self.poll_task.take() {
            task.abort();
        }
        if let Some(task) = self.stream_task.take() {
            task.abort();
        }
        self.core.set_disconnected();
    }

    async fn refresh_account(
        http: DemoHttpClient,
        emitter: ExecutionEventEmitter,
        state: SharedState,
    ) -> Result<()> {
        let assets = http.assets().await?;
        Self::apply_assets(&emitter, &state, &assets)
    }

    fn apply_assets(
        emitter: &ExecutionEventEmitter,
        state: &SharedState,
        assets: &AssetsResponse,
    ) -> Result<()> {
        let fingerprint = serde_json::to_string(assets)?;
        {
            let state = state.lock().expect("execution state poisoned");
            if state.last_account_json.as_deref() == Some(fingerprint.as_str()) {
                return Ok(());
            }
        }
        let balances = account_balances(assets)?;
        if balances.is_empty() {
            log::warn!("matchengine returned no account balances");
        }
        let ts_event = get_atomic_clock_realtime().get_time_ns();
        emitter.try_emit_account_state(balances, Vec::new(), true, ts_event, None)?;
        state
            .lock()
            .expect("execution state poisoned")
            .last_account_json = Some(fingerprint);
        Ok(())
    }

    fn reject_submit(
        state: &SharedState,
        emitter: &ExecutionEventEmitter,
        client_order_id: ClientOrderId,
        reason: &str,
    ) {
        let order = state
            .lock()
            .expect("execution state poisoned")
            .orders
            .remove(&client_order_id)
            .map(|context| context.order);
        if let Some(order) = order {
            emitter.emit_order_rejected(
                &order,
                reason,
                get_atomic_clock_realtime().get_time_ns(),
                reason.contains("post_only"),
            );
        }
    }

    fn accept_order(
        state: &SharedState,
        emitter: &ExecutionEventEmitter,
        client_order_id: ClientOrderId,
        sequence: u64,
    ) {
        let context = {
            let mut state = state.lock().expect("execution state poisoned");
            let context = match state.orders.get_mut(&client_order_id) {
                Some(context) => context,
                None => return,
            };
            if context.accepted {
                return;
            }
            let venue_order_id = VenueOrderId::from(sequence.to_string());
            context.venue_order_id = Some(venue_order_id);
            context.accepted = true;
            context.updated_at = Instant::now();
            let context = context.clone();
            state.sequences.insert(sequence, client_order_id);
            context
        };
        emitter.emit_order_accepted(
            &context.order,
            VenueOrderId::from(sequence.to_string()),
            get_atomic_clock_realtime().get_time_ns(),
        );
        flush_pending_events(emitter, state, sequence);
    }

    #[allow(clippy::too_many_arguments)]
    async fn submit_order_task(
        http: DemoHttpClient,
        emitter: ExecutionEventEmitter,
        state: SharedState,
        context: OrderContext,
        derivative: bool,
        leverage: Option<u32>,
        write_lock: Option<PathBuf>,
        write_queue: Arc<AsyncMutex<()>>,
    ) -> Result<()> {
        let client_order_id = context.client_order_id;
        let request = NewLimitOrder {
            side: order_side_name(context.order.order_side())?.to_string(),
            price: context.current_price.to_string(),
            volume: context.current_quantity.to_string(),
            client_order_id: client_order_id.to_string(),
            tif: time_in_force_name(context.order.time_in_force())?.to_string(),
            post_only: context.order.is_post_only(),
            reduce_only: context.order.is_reduce_only(),
            leverage: derivative.then_some(leverage).flatten(),
            maker_fee_rate: "0".to_string(),
            taker_fee_rate: "0".to_string(),
            wait_ms: None,
        };
        let outcome = place_limit_with_reconcile_serialized(
            &http,
            request,
            derivative,
            &write_queue,
            &write_lock,
        )
        .await;
        apply_submit_outcome(
            &http,
            &emitter,
            &state,
            client_order_id,
            outcome,
            derivative,
        )
        .await;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn submit_order_list_task(
        http: DemoHttpClient,
        emitter: ExecutionEventEmitter,
        state: SharedState,
        contexts: Vec<OrderContext>,
        derivative: bool,
        leverage: Option<u32>,
        write_lock: Option<PathBuf>,
        write_queue: Arc<AsyncMutex<()>>,
    ) -> Result<()> {
        let reject_all = |reason: &str| {
            for context in &contexts {
                Self::reject_submit(&state, &emitter, context.client_order_id, reason);
            }
        };
        let mut requests = Vec::with_capacity(contexts.len());
        for context in &contexts {
            let side = match order_side_name(context.order.order_side()) {
                Ok(side) => side,
                Err(error) => {
                    reject_all(&format!("invalid order side: {error}"));
                    return Ok(());
                }
            };
            let tif = match time_in_force_name(context.order.time_in_force()) {
                Ok(tif) => tif,
                Err(error) => {
                    reject_all(&format!("invalid time in force: {error}"));
                    return Ok(());
                }
            };
            requests.push(NewLimitOrder {
                side: side.to_string(),
                price: context.current_price.to_string(),
                volume: context.current_quantity.to_string(),
                client_order_id: context.client_order_id.to_string(),
                tif: tif.to_string(),
                post_only: context.order.is_post_only(),
                reduce_only: context.order.is_reduce_only(),
                leverage: derivative.then_some(leverage).flatten(),
                maker_fee_rate: "0".to_string(),
                taker_fee_rate: "0".to_string(),
                wait_ms: None,
            });
        }

        let batch_result = {
            let (queue_guard, write_guard) =
                match Self::acquire_write_access(&write_queue, &write_lock).await {
                    Ok(access) => access,
                    Err(error) => {
                        reject_all(&format!("venue write lock unavailable: {error}"));
                        return Ok(());
                    }
                };
            let result = http.place_batch(requests.clone()).await;
            drop(write_guard);
            drop(queue_guard);
            result
        };
        let response = match batch_result {
            Ok(response) => response,
            Err(VenueError::Api {
                status, message, ..
            }) if status.is_client_error() || is_risk_halt(&message) => {
                reject_all(&message);
                return Ok(());
            }
            Err(error) => {
                log::warn!(
                    "ambiguous batch submit outcome: {error}; reconciling each order by client id"
                );
                let mut futures = Vec::with_capacity(contexts.len());
                for (client_order_id, request) in contexts
                    .iter()
                    .map(|context| context.client_order_id)
                    .zip(requests)
                {
                    let http = &http;
                    let emitter = &emitter;
                    let state = &state;
                    let queue = Arc::clone(&write_queue);
                    let path = write_lock.clone();
                    futures.push(async move {
                        let outcome = place_limit_with_reconcile_serialized(
                            http, request, derivative, &queue, &path,
                        )
                        .await;
                        apply_submit_outcome(
                            http,
                            emitter,
                            state,
                            client_order_id,
                            outcome,
                            derivative,
                        )
                        .await;
                    });
                }
                join_all(futures).await;
                return Ok(());
            }
        };
        if response.results.len() != contexts.len() {
            log::warn!(
                "batch submit response count mismatch: expected {}, got {}; reconciling",
                contexts.len(),
                response.results.len()
            );
            let mut futures = Vec::with_capacity(contexts.len());
            for (client_order_id, request) in contexts
                .iter()
                .map(|context| context.client_order_id)
                .zip(requests)
            {
                let http = &http;
                let emitter = &emitter;
                let state = &state;
                let queue = Arc::clone(&write_queue);
                let path = write_lock.clone();
                futures.push(async move {
                    let outcome = reconcile_order_or_resubmit_serialized(
                        http,
                        &request,
                        client_order_id,
                        derivative,
                        &queue,
                        &path,
                    )
                    .await;
                    apply_submit_outcome(
                        http,
                        emitter,
                        state,
                        client_order_id,
                        outcome,
                        derivative,
                    )
                    .await;
                });
            }
            join_all(futures).await;
            return Ok(());
        }

        let mut pending = Vec::new();
        for (context, result) in contexts.into_iter().zip(response.results) {
            let client_order_id = context.client_order_id;
            if let Some(reason) = result.rejection_reason() {
                Self::reject_submit(&state, &emitter, client_order_id, &reason);
                continue;
            }
            if let Some(sequence) = result.sequence {
                Self::accept_order(&state, &emitter, client_order_id, sequence);
                continue;
            }
            if let Some(intent_id) = result.intent_id {
                if let Some(stored) = state
                    .lock()
                    .expect("execution state poisoned")
                    .orders
                    .get_mut(&client_order_id)
                {
                    stored.intent_id = Some(intent_id.clone());
                }
                pending.push((client_order_id, intent_id));
            } else {
                match lookup_order_outcome(&http, client_order_id, derivative).await {
                    Some(outcome) => {
                        apply_submit_outcome(
                            &http,
                            &emitter,
                            &state,
                            client_order_id,
                            outcome,
                            derivative,
                        )
                        .await;
                    }
                    None => log::error!(
                        "batch submit for {client_order_id} returned neither an intent nor an engine sequence; leaving order pending"
                    ),
                }
            }
        }

        let waits = pending.into_iter().map(|(client_order_id, intent_id)| {
            let http = &http;
            let emitter = &emitter;
            let state = &state;
            async move {
                finish_pending_intent(
                    http,
                    emitter,
                    state,
                    client_order_id,
                    &intent_id,
                    derivative,
                )
                .await;
            }
        });
        join_all(waits).await;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn cancel_order_task(
        http: DemoHttpClient,
        emitter: ExecutionEventEmitter,
        state: SharedState,
        order: OrderAny,
        venue_order_id: VenueOrderId,
        causation_id: UUID4,
        write_lock: Option<PathBuf>,
        write_queue: Arc<AsyncMutex<()>>,
        maker_order_tag: Option<String>,
    ) -> Result<()> {
        let client_order_id = order.client_order_id();
        // A pending amend has already released the cross-process venue lease
        // while it polls its intent; wait here without blocking other orders.
        let (pending_amend, amend_intent_id, current_sequence) = {
            let state = state.lock().expect("execution state poisoned");
            let context = state.orders.get(&client_order_id);
            (
                context.is_some_and(|context| context.pending_amend),
                context.and_then(|context| context.amend_intent_id.clone()),
                context
                    .and_then(|context| context.venue_order_id)
                    .and_then(|id| id.as_str().parse().ok()),
            )
        };
        if pending_amend && let Some(intent_id) = amend_intent_id {
            let _ =
                wait_for_intent(&http, &intent_id, IntentOperation::Amend, current_sequence).await;
        }
        let (side, price, latest_venue_order_id) = {
            let state = state.lock().expect("execution state poisoned");
            let Some(context) = state.orders.get(&client_order_id) else {
                // The order became terminal while waiting; its terminal event
                // already settled the local cancellation.
                return Ok(());
            };
            (
                order_side_name(context.order.order_side())?.to_string(),
                context.current_price.to_string(),
                context.venue_order_id,
            )
        };
        let venue_order_id = latest_venue_order_id.unwrap_or(venue_order_id);
        let (queue_guard, write_guard) =
            match Self::acquire_write_access(&write_queue, &write_lock).await {
                Ok(access) => access,
                Err(error) => {
                    emitter.emit_order_cancel_rejected(
                        &order,
                        Some(venue_order_id),
                        &format!("venue write lock unavailable: {error}"),
                        get_atomic_clock_realtime().get_time_ns(),
                        Some(causation_id),
                    );
                    return Ok(());
                }
            };
        let cancel_result = http
            .cancel(
                &side,
                &price,
                venue_order_id.as_str().parse()?,
                format!("mm-cancel-{}", UUID4::new()),
            )
            .await;
        // Only the venue write needs the cross-process lease; polling the
        // cancel intent is a read.
        drop(write_guard);
        drop(queue_guard);
        let response = match cancel_result {
            Ok(response) => response,
            Err(VenueError::Api { message, .. }) if missing_ledger_intent(&message) => {
                forget_vanished_order(&state, &emitter, &order, venue_order_id, &message);
                schedule_orphan_cleanup(
                    http.clone(),
                    Arc::clone(&state),
                    &side,
                    &price,
                    maker_order_tag.clone(),
                );
                return Ok(());
            }
            Err(VenueError::Api { message, .. }) => {
                emitter.emit_order_cancel_rejected(
                    &order,
                    Some(venue_order_id),
                    &message,
                    get_atomic_clock_realtime().get_time_ns(),
                    Some(causation_id),
                );
                return Ok(());
            }
            Err(error) => {
                emitter.emit_order_cancel_rejected(
                    &order,
                    Some(venue_order_id),
                    &format!("cancel outcome unresolved: {error}"),
                    get_atomic_clock_realtime().get_time_ns(),
                    Some(causation_id),
                );
                return Ok(());
            }
        };

        if let Some(reason) = response.rejection_reason()
            && !response.is_pending()
        {
            if missing_ledger_intent(&reason) {
                forget_vanished_order(&state, &emitter, &order, venue_order_id, &reason);
                schedule_orphan_cleanup(
                    http.clone(),
                    Arc::clone(&state),
                    &side,
                    &price,
                    maker_order_tag.clone(),
                );
            } else {
                emitter.emit_order_cancel_rejected(
                    &order,
                    Some(venue_order_id),
                    &reason,
                    get_atomic_clock_realtime().get_time_ns(),
                    Some(causation_id),
                );
            }
            return Ok(());
        }
        if let Some(intent_id) = response.intent_id.as_deref() {
            match wait_for_intent(&http, intent_id, IntentOperation::Cancel, None).await {
                Ok(intent) if intent.state == "cancelled" || intent.state == "canceled" => {
                    let order = state
                        .lock()
                        .expect("execution state poisoned")
                        .orders
                        .remove(&client_order_id)
                        .map(|context| context.order)
                        .unwrap_or(order);
                    emitter.emit_order_canceled(
                        &order,
                        Some(venue_order_id),
                        get_atomic_clock_realtime().get_time_ns(),
                    );
                }
                Ok(intent) => {
                    let reason = intent.cancel.unwrap_or(intent.state);
                    emitter.emit_order_cancel_rejected(
                        &order,
                        Some(venue_order_id),
                        &reason,
                        get_atomic_clock_realtime().get_time_ns(),
                        Some(causation_id),
                    );
                }
                Err(error) => emitter.emit_order_cancel_rejected(
                    &order,
                    Some(venue_order_id),
                    &format!("cancel intent {intent_id} unresolved: {error}"),
                    get_atomic_clock_realtime().get_time_ns(),
                    Some(causation_id),
                ),
            }
        } else {
            emitter.emit_order_canceled(
                &order,
                Some(venue_order_id),
                get_atomic_clock_realtime().get_time_ns(),
            );
        }
        Ok(())
    }
}

#[async_trait(?Send)]
impl ExecutionClient for DemoExecutionClient {
    fn is_connected(&self) -> bool {
        self.core.is_connected()
    }

    fn client_id(&self) -> ClientId {
        self.core.client_id
    }

    fn account_id(&self) -> AccountId {
        self.core.account_id
    }

    fn venue(&self) -> Venue {
        *MATCHENGINE_VENUE
    }

    fn oms_type(&self) -> OmsType {
        self.core.oms_type
    }

    fn get_account(&self) -> Option<AccountAny> {
        self.core.cache().account_owned(&self.core.account_id)
    }

    fn retain_unresolved_submissions(&self) -> bool {
        true
    }

    fn provides_bulk_position_coverage(&self, _instrument_id: InstrumentId) -> bool {
        false
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> Result<()> {
        self.emitter
            .try_emit_account_state(balances, margins, reported, ts_event, info)
    }

    fn start(&mut self) -> Result<()> {
        if self.core.is_started() {
            return Ok(());
        }
        self.emitter.set_sender(get_exec_event_sender());
        self.core.set_started();
        Ok(())
    }

    fn stop(&mut self) -> Result<()> {
        if self.core.is_stopped() && self.poll_task.is_none() {
            return Ok(());
        }
        self.stop_tasks();
        self.core.set_stopped();
        Ok(())
    }

    fn reset(&mut self) -> Result<()> {
        self.stop_tasks();
        let mut state = self.state.lock().expect("execution state poisoned");
        state.cursor.set(None);
        state.open_orders_cache = None;
        state.query_order_failures = 0;
        state.query_order_backoff_until = None;
        state.pending_events.clear();
        Ok(())
    }

    fn dispose(&mut self) -> Result<()> {
        self.stop()
    }

    async fn connect(&mut self) -> Result<()> {
        if self.core.is_connected() {
            return Ok(());
        }
        Self::refresh_account(
            self.http.clone(),
            self.emitter.clone(),
            Arc::clone(&self.state),
        )
        .await?;

        let venue_state = self.http.state(1).await?;
        {
            let base_currency = venue_currency(&venue_state.symbol.config.base_asset)?;
            let quote_currency = venue_currency(&venue_state.symbol.config.quote_asset)?;
            let mut state = self.state.lock().expect("execution state poisoned");
            state.base_currency = Some(base_currency);
            state.quote_currency = Some(quote_currency);
        }

        let events = self.http.events(None, 1).await?;
        let cursor = self
            .state
            .lock()
            .expect("execution state poisoned")
            .cursor
            .clone();
        cursor.set(events.last_event_id);

        let ws_root = ws_root_from_url(&self.config.venue.ws_url)
            .or_else(|_| ws_root_from_url(&self.config.venue.rest_url))?;
        let (event_tx, event_rx) = mpsc::channel(1024);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        self.stream_task = Some(tokio::spawn(run_desk_private_stream(
            ws_root,
            self.config.venue.target.clone(),
            self.config.venue.user_id,
            cursor,
            StreamHealth::default(),
            event_tx,
            shutdown_rx.clone(),
        )));
        self.poll_task = Some(tokio::spawn(poll_execution_state(
            self.http.clone(),
            self.emitter.clone(),
            Arc::clone(&self.state),
            self.config.trading_enabled,
            self.config.perpetual,
            self.config.maker_order_tag.clone(),
            event_rx,
            shutdown_rx,
        )));
        self.shutdown = Some(shutdown_tx);
        self.core.set_connected();
        log::info!("Connected: client_id={}", self.core.client_id);
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.stop_tasks();
        Ok(())
    }

    fn submit_order(&self, cmd: SubmitOrder) -> Result<()> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        if !self.config.trading_enabled {
            self.emitter.emit_order_denied(
                &order,
                "trading is disabled; set MM_TRADING_ENABLED=true for the local demo",
            );
            return Ok(());
        }
        if order.is_closed() {
            return Ok(());
        }
        if order.order_type() != OrderType::Limit {
            self.emitter
                .emit_order_denied(&order, "only LIMIT orders are supported");
            return Ok(());
        }
        let Some(price) = order.price() else {
            self.emitter
                .emit_order_denied(&order, "limit order has no price");
            return Ok(());
        };
        if order.trigger_price().is_some() {
            self.emitter
                .emit_order_denied(&order, "trigger orders are not supported");
            return Ok(());
        }

        let context = OrderContext {
            client_order_id: cmd.client_order_id,
            order: order.clone(),
            venue_order_id: None,
            intent_id: None,
            amend_intent_id: None,
            current_price: price.as_decimal(),
            current_quantity: order.quantity().as_decimal(),
            filled_quantity: Decimal::ZERO,
            accepted: false,
            pending_amend: false,
            amend_token: 0,
            amend_base_sequence: None,
            last_event_id: None,
            updated_at: Instant::now(),
        };
        self.state
            .lock()
            .expect("execution state poisoned")
            .orders
            .insert(cmd.client_order_id, context.clone());
        self.emitter.emit_order_submitted(&order);
        let write_lock = self.write_lock.clone();
        let write_queue = self.write_queue.clone();
        self.spawn_task(
            "submit_order",
            Self::submit_order_task(
                self.http.clone(),
                self.emitter.clone(),
                Arc::clone(&self.state),
                context,
                self.config.perpetual,
                self.config.leverage,
                write_lock,
                write_queue,
            ),
        );
        Ok(())
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> Result<()> {
        let mut contexts = Vec::with_capacity(cmd.order_list.client_order_ids.len());
        for client_order_id in cmd.order_list.client_order_ids {
            let order = self.core.get_order(&client_order_id)?;
            if !self.config.trading_enabled {
                self.emitter.emit_order_denied(
                    &order,
                    "trading is disabled; set MM_TRADING_ENABLED=true for the local demo",
                );
                continue;
            }
            if order.is_closed() {
                continue;
            }
            if order.order_type() != OrderType::Limit {
                self.emitter
                    .emit_order_denied(&order, "only LIMIT orders are supported");
                continue;
            }
            let Some(price) = order.price() else {
                self.emitter
                    .emit_order_denied(&order, "limit order has no price");
                continue;
            };
            if order.trigger_price().is_some() {
                self.emitter
                    .emit_order_denied(&order, "trigger orders are not supported");
                continue;
            }
            let context = OrderContext {
                client_order_id,
                order: order.clone(),
                venue_order_id: None,
                intent_id: None,
                amend_intent_id: None,
                current_price: price.as_decimal(),
                current_quantity: order.quantity().as_decimal(),
                filled_quantity: Decimal::ZERO,
                accepted: false,
                pending_amend: false,
                amend_token: 0,
                amend_base_sequence: None,
                last_event_id: None,
                updated_at: Instant::now(),
            };
            self.state
                .lock()
                .expect("execution state poisoned")
                .orders
                .insert(client_order_id, context.clone());
            self.emitter.emit_order_submitted(&order);
            contexts.push(context);
        }
        if contexts.is_empty() {
            return Ok(());
        }
        let write_lock = self.write_lock.clone();
        let write_queue = self.write_queue.clone();
        self.spawn_task(
            "submit_order_list",
            Self::submit_order_list_task(
                self.http.clone(),
                self.emitter.clone(),
                Arc::clone(&self.state),
                contexts,
                self.config.perpetual,
                self.config.leverage,
                write_lock,
                write_queue,
            ),
        );
        Ok(())
    }

    fn cancel_order(&self, cmd: CancelOrder) -> Result<()> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        let Some(venue_order_id) = cmd.venue_order_id else {
            self.emitter.emit_order_cancel_denied(
                &order,
                "cancel requires a venue order ID",
                get_atomic_clock_realtime().get_time_ns(),
                Some(cmd.command_id),
            );
            return Ok(());
        };
        let write_lock = self.write_lock.clone();
        let write_queue = self.write_queue.clone();
        self.spawn_task(
            "cancel_order",
            Self::cancel_order_task(
                self.http.clone(),
                self.emitter.clone(),
                Arc::clone(&self.state),
                order,
                venue_order_id,
                cmd.command_id,
                write_lock,
                write_queue,
                self.config.maker_order_tag.clone(),
            ),
        );
        Ok(())
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> Result<()> {
        let orders: Vec<OrderContext> = self
            .state
            .lock()
            .expect("execution state poisoned")
            .orders
            .values()
            .filter(|context| context.order.instrument_id() == cmd.instrument_id)
            .filter(|context| {
                cmd.order_side
                    .is_none_or(|side| context.order.order_side() == side)
            })
            .cloned()
            .collect();
        let http = self.http.clone();
        let emitter = self.emitter.clone();
        let state = Arc::clone(&self.state);
        let write_lock = self.write_lock.clone();
        let write_queue = self.write_queue.clone();
        self.spawn_task("cancel_all_orders", async move {
            for context in orders {
                // Submit and amend intents can outlive their 202 response;
                // wait for them without holding the cross-process venue lease.
                let venue_order_id = match context.venue_order_id {
                    Some(venue_order_id) => venue_order_id,
                    None => {
                        let Some(intent_id) = context.intent_id.as_deref() else {
                            continue;
                        };
                        let sequence =
                            wait_for_intent(&http, intent_id, IntentOperation::Submit, None)
                                .await
                                .ok()
                                .and_then(|intent| intent.engine_sequence);
                        let Some(sequence) = sequence else {
                            continue;
                        };
                        VenueOrderId::from(sequence.to_string())
                    }
                };
                if context.pending_amend
                    && let Some(intent_id) = context.amend_intent_id.as_deref()
                {
                    let _ = wait_for_intent(
                        &http,
                        intent_id,
                        IntentOperation::Amend,
                        venue_order_id.as_str().parse().ok(),
                    )
                    .await;
                }
                let (side, price, latest_venue_order_id) = {
                    let state = state.lock().expect("execution state poisoned");
                    let Some(context) = state.orders.get(&context.client_order_id) else {
                        continue;
                    };
                    (
                        order_side_name(context.order.order_side())?.to_string(),
                        context.current_price,
                        context.venue_order_id,
                    )
                };
                let venue_order_id = latest_venue_order_id.unwrap_or(venue_order_id);
                let (queue_guard, write_guard) = match DemoExecutionClient::acquire_write_access(
                    &write_queue,
                    &write_lock,
                )
                .await
                {
                    Ok(access) => access,
                    Err(error) => {
                        log::warn!("cancel-all venue write lock unavailable: {error}");
                        continue;
                    }
                };
                let cancel_result = http
                    .cancel(
                        &side,
                        &price.to_string(),
                        venue_order_id.as_str().parse()?,
                        format!("mm-cancel-all-{}", UUID4::new()),
                    )
                    .await;
                drop(write_guard);
                drop(queue_guard);
                match cancel_result {
                    Ok(response) => {
                        if let Some(reason) = response.rejection_reason()
                            && !response.is_pending()
                        {
                            emitter.emit_order_cancel_rejected(
                                &context.order,
                                Some(venue_order_id),
                                &reason,
                                get_atomic_clock_realtime().get_time_ns(),
                                None,
                            );
                            continue;
                        }
                        let cancelled = match response.intent_id.as_deref() {
                            Some(intent_id) => {
                                wait_for_intent(&http, intent_id, IntentOperation::Cancel, None)
                                    .await
                                    .map(|intent| {
                                        matches!(intent.state.as_str(), "cancelled" | "canceled")
                                    })
                                    .unwrap_or(false)
                            }
                            None => true,
                        };
                        if cancelled {
                            emitter.emit_order_canceled(
                                &context.order,
                                Some(venue_order_id),
                                get_atomic_clock_realtime().get_time_ns(),
                            );
                            state
                                .lock()
                                .expect("execution state poisoned")
                                .orders
                                .remove(&context.client_order_id);
                        } else {
                            emitter.emit_order_cancel_rejected(
                                &context.order,
                                Some(venue_order_id),
                                "cancel was not confirmed",
                                get_atomic_clock_realtime().get_time_ns(),
                                None,
                            );
                        }
                    }
                    Err(error) => {
                        log::warn!("cancel-all failed for {}: {error}", context.client_order_id)
                    }
                }
            }
            Ok(())
        });
        Ok(())
    }

    fn modify_order(&self, cmd: ModifyOrder) -> Result<()> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        let Some(venue_order_id) = cmd.venue_order_id else {
            self.emitter.emit_order_modify_denied(
                &order,
                "modify requires a venue order ID",
                get_atomic_clock_realtime().get_time_ns(),
                Some(cmd.command_id),
            );
            return Ok(());
        };
        if cmd.price.is_none() && cmd.quantity.is_none() {
            self.emitter.emit_order_modify_denied(
                &order,
                "modify requires price or quantity",
                get_atomic_clock_realtime().get_time_ns(),
                Some(cmd.command_id),
            );
            return Ok(());
        }

        let mut duplicate_venue_order_id = None;
        let (token, latest_venue_order_id, tracked) = {
            let mut state = self.state.lock().expect("execution state poisoned");
            state.next_amend_token = state.next_amend_token.wrapping_add(1).max(1);
            let token = state.next_amend_token;
            if let Some(context) = state.orders.get_mut(&cmd.client_order_id) {
                let latest = context.venue_order_id.unwrap_or(venue_order_id);
                if context.pending_amend {
                    duplicate_venue_order_id = Some(latest);
                } else {
                    context.pending_amend = true;
                    context.amend_token = token;
                    context.amend_intent_id = None;
                    context.amend_base_sequence = latest.as_str().parse::<u64>().ok();
                }
                (token, latest, true)
            } else {
                (token, venue_order_id, false)
            }
        };
        if !tracked {
            // The venue/adapter context is already gone (terminal or
            // superseded). Returning Ok silently leaves Nautilus in
            // PendingUpdate until the inflight timeout repeatedly re-sends the
            // modify. Close the stale local order instead.
            log::warn!(
                "modify for untracked order {} rejected locally; closing stale order",
                cmd.client_order_id
            );
            let ts_event = get_atomic_clock_realtime().get_time_ns();
            if !order.is_closed() {
                self.emitter.emit_order_modify_rejected(
                    &order,
                    Some(venue_order_id),
                    "order is already terminal or no longer tracked",
                    ts_event,
                    Some(cmd.command_id),
                );
                self.emitter
                    .emit_order_canceled(&order, Some(venue_order_id), ts_event);
            }
            return Ok(());
        }
        if let Some(venue_order_id) = duplicate_venue_order_id {
            self.emitter.emit_order_modify_rejected(
                &order,
                Some(venue_order_id),
                "amend already in flight",
                get_atomic_clock_realtime().get_time_ns(),
                Some(cmd.command_id),
            );
            return Ok(());
        }

        let http = self.http.clone();
        let emitter = self.emitter.clone();
        let state = Arc::clone(&self.state);
        let write_lock = self.write_lock.clone();
        let write_queue = self.write_queue.clone();
        let maker_order_tag = self.config.maker_order_tag.clone();
        self.spawn_task("modify_order", async move {
            let (queue_guard, write_guard) =
                match DemoExecutionClient::acquire_write_access(&write_queue, &write_lock).await {
                    Ok(access) => access,
                    Err(error) => {
                        if owns_pending_amend(&state, &cmd.client_order_id, token) {
                            clear_pending_amend(&state, &cmd.client_order_id, token);
                            emitter.emit_order_modify_rejected(
                                &order,
                                Some(latest_venue_order_id),
                                &format!("venue write lock unavailable: {error}"),
                                get_atomic_clock_realtime().get_time_ns(),
                                Some(cmd.command_id),
                            );
                        }
                        return Ok(());
                    }
                };
            let (current_price, current_total, filled_quantity) = {
                let state = state.lock().expect("execution state poisoned");
                let Some(context) = state.orders.get(&cmd.client_order_id) else {
                    // Missing context means the order already reached a
                    // terminal state and its terminal event cleared any
                    // pending Nautilus command.
                    return Ok(());
                };
                if context.amend_token != token || !context.pending_amend {
                    // A newer amend took over, or the event poller already
                    // applied/rejected this one. That path emitted its own
                    // transition; do not emit a mismatched second rejection.
                    return Ok(());
                }
                (
                    context.current_price,
                    context.current_quantity,
                    context.filled_quantity,
                )
            };
            let desired_total = cmd.quantity.map_or(current_total, |q| q.as_decimal());
            if cmd.quantity.is_some() && desired_total <= filled_quantity {
                clear_pending_amend(&state, &cmd.client_order_id, token);
                emitter.emit_order_modify_rejected(
                    &order,
                    Some(latest_venue_order_id),
                    "amend quantity must exceed filled quantity",
                    get_atomic_clock_realtime().get_time_ns(),
                    Some(cmd.command_id),
                );
                return Ok(());
            }
            // The BFF/perp ledger amend `volume` is the new open/remaining
            // quantity, while Nautilus `ModifyOrder.quantity` is the new total
            // quantity. Convert between the two using the fill state; when
            // quantity is unchanged, omit it so the venue keeps its
            // authoritative remaining volume.
            let venue_new_volume = cmd
                .quantity
                .map(|_| (desired_total - filled_quantity).normalize().to_string());
            let requested_price = cmd
                .price
                .unwrap_or_else(|| Price::from(current_price.to_string().as_str()));
            let response = http
                .amend(
                    order_side_name(order.order_side())?,
                    &current_price.to_string(),
                    latest_venue_order_id.as_str().parse()?,
                    cmd.price.map(|price| price.as_decimal().to_string()),
                    venue_new_volume,
                    format!("mm-amend-{}", UUID4::new()),
                )
                .await;
            let settled_sequence = response.as_ref().ok().and_then(settled_response_sequence);
            let pending_intent_id = if settled_sequence.is_some() {
                None
            } else {
                match &response {
                    // The venue may answer `202 pending_amend`; the intent ID
                    // is still valid and must be polled until the amend
                    // completes, because the resting order only gets its new
                    // engine sequence at that point.
                    Ok(response) if response.rejection_reason().is_none() => {
                        response.intent_id.clone()
                    }
                    _ => None,
                }
            };
            if let Some(intent_id) = pending_intent_id.as_deref() {
                let mut state = state.lock().expect("execution state poisoned");
                if let Some(context) = state.orders.get_mut(&cmd.client_order_id)
                    && context.amend_token == token
                    && context.pending_amend
                {
                    context.amend_intent_id = Some(intent_id.to_string());
                }
            }
            // The venue write is complete once the amend POST returned.
            // Release the cross-process lease before polling the intent or
            // waiting for the local event poller; those are reads and must
            // not block other orders during a slow venue.
            drop(write_guard);
            drop(queue_guard);
            let intent = match pending_intent_id.as_deref() {
                Some(intent_id) => {
                    let previous_sequence = latest_venue_order_id.as_str().parse().ok();
                    match wait_for_intent(
                        &http,
                        intent_id,
                        IntentOperation::Amend,
                        previous_sequence,
                    )
                    .await
                    {
                        Ok(intent) => Some(intent),
                        Err(error) => {
                            if owns_pending_amend(&state, &cmd.client_order_id, token) {
                                clear_pending_amend(&state, &cmd.client_order_id, token);
                                emitter.emit_order_modify_rejected(
                                    &order,
                                    Some(latest_venue_order_id),
                                    &format!("amend intent {intent_id} unresolved: {error}"),
                                    get_atomic_clock_realtime().get_time_ns(),
                                    Some(cmd.command_id),
                                );
                            }
                            return Ok(());
                        }
                    }
                }
                None => None,
            };
            let mut resolved_sequence = None;
            if let Some(intent) = &intent
                && intent.amend.is_none()
                && !matches!(intent.state.as_str(), "rejected" | "failed" | "error")
                && let Some(expected) = intent.engine_sequence
            {
                // The perpetual ledger reports the replacement sequence as
                // soon as the intent is recorded, before the engine applies
                // it. Wait for the `amended` event so the next amend targets
                // a sequence the engine already knows.
                let applied = wait_for_amend_event(&state, expected, Duration::from_secs(2)).await;
                if !applied {
                    // The engine occasionally assigns a different sequence
                    // than the intent reported. Resolve the live sequence from
                    // the venue book instead of guessing.
                    resolved_sequence = resolve_venue_sequence(
                        &http,
                        order_side_name(order.order_side())?,
                        requested_price,
                        expected,
                    )
                    .await;
                    if resolved_sequence.is_none() {
                        log::warn!(
                            "amend for {} reported sequence {expected} without a venue event",
                            cmd.client_order_id
                        );
                    }
                }
                state
                    .lock()
                    .expect("execution state poisoned")
                    .applied_amends
                    .remove(&expected);
            }
            // A newer amend command may have superseded this task while it was
            // waiting for the venue, or the event poller may have settled the
            // amend. Both paths already emitted the order transition; leave
            // their state untouched.
            if !owns_pending_amend(&state, &cmd.client_order_id, token) {
                return Ok(());
            }
            match response {
                Ok(response) => {
                    if response.is_pending() && pending_intent_id.is_none() {
                        clear_pending_amend(&state, &cmd.client_order_id, token);
                        emitter.emit_order_modify_rejected(
                            &order,
                            Some(latest_venue_order_id),
                            "amend pending response had no intent id",
                            get_atomic_clock_realtime().get_time_ns(),
                            Some(cmd.command_id),
                        );
                        return Ok(());
                    }
                    if let Some(reason) = response.rejection_reason()
                        && !response.is_pending()
                    {
                        clear_pending_amend(&state, &cmd.client_order_id, token);
                        if missing_ledger_intent(&reason) {
                            // The venue no longer knows this order (typically a
                            // ledger reset). Close it locally so the strategy
                            // submits a fresh one instead of retrying forever.
                            forget_vanished_order(
                                &state,
                                &emitter,
                                &order,
                                latest_venue_order_id,
                                &reason,
                            );
                            schedule_orphan_cleanup(
                                http.clone(),
                                Arc::clone(&state),
                                order_side_name(order.order_side())?,
                                &requested_price.to_string(),
                                maker_order_tag.clone(),
                            );
                        } else {
                            emitter.emit_order_modify_rejected(
                                &order,
                                Some(latest_venue_order_id),
                                &reason,
                                get_atomic_clock_realtime().get_time_ns(),
                                Some(cmd.command_id),
                            );
                        }
                        return Ok(());
                    }
                    if let Some(intent) = &intent
                        && (is_failed_order_state(&intent.state)
                            || is_failed_outbox_state(intent.amend.as_deref()))
                    {
                        let reason = intent
                            .amend
                            .as_deref()
                            .filter(|value| is_failed_outbox_state(Some(value)))
                            .unwrap_or(intent.state.as_str());
                        clear_pending_amend(&state, &cmd.client_order_id, token);
                        emitter.emit_order_modify_rejected(
                            &order,
                            Some(latest_venue_order_id),
                            &format!("amend was rejected by the venue: {reason}"),
                            get_atomic_clock_realtime().get_time_ns(),
                            Some(cmd.command_id),
                        );
                        return Ok(());
                    }
                    let new_sequence = settled_sequence
                        .or(resolved_sequence)
                        .or_else(|| intent.as_ref().and_then(|intent| intent.engine_sequence))
                        .or(response.sequence)
                        .unwrap_or(latest_venue_order_id.as_str().parse()?);
                    let new_venue_id = VenueOrderId::from(new_sequence.to_string());
                    let already_applied = state
                        .lock()
                        .expect("execution state poisoned")
                        .orders
                        .get(&cmd.client_order_id)
                        .is_some_and(|context| {
                            context.venue_order_id == Some(new_venue_id)
                                && context.current_price == requested_price.as_decimal()
                                && context.current_quantity == desired_total
                        });
                    clear_pending_amend(&state, &cmd.client_order_id, token);
                    if already_applied {
                        // The event poller already applied and emitted this
                        // amended transition; avoid a duplicate OrderUpdated.
                        return Ok(());
                    }
                    let new_quantity =
                        Quantity::from(desired_total.normalize().to_string().as_str());
                    {
                        let mut state = state.lock().expect("execution state poisoned");
                        if let Some(context) = state.orders.get_mut(&cmd.client_order_id) {
                            context.current_price = requested_price.as_decimal();
                            context.current_quantity = desired_total;
                            context.venue_order_id = Some(new_venue_id);
                            context.pending_amend = false;
                            context.amend_intent_id = None;
                            context.amend_base_sequence = None;
                            context.updated_at = Instant::now();
                        }
                        state
                            .sequences
                            .retain(|_, mapped| *mapped != cmd.client_order_id);
                        state.sequences.insert(new_sequence, cmd.client_order_id);
                    }
                    emitter.emit_order_updated(
                        &order,
                        new_venue_id,
                        new_quantity,
                        Some(requested_price),
                        None,
                        None,
                        get_atomic_clock_realtime().get_time_ns(),
                    );
                }
                Err(VenueError::Api { message, .. }) if missing_ledger_intent(&message) => {
                    clear_pending_amend(&state, &cmd.client_order_id, token);
                    forget_vanished_order(
                        &state,
                        &emitter,
                        &order,
                        latest_venue_order_id,
                        &message,
                    );
                    schedule_orphan_cleanup(
                        http.clone(),
                        Arc::clone(&state),
                        order_side_name(order.order_side())?,
                        &requested_price.to_string(),
                        maker_order_tag,
                    );
                }
                Err(VenueError::Api { message, .. }) => {
                    clear_pending_amend(&state, &cmd.client_order_id, token);
                    emitter.emit_order_modify_rejected(
                        &order,
                        Some(latest_venue_order_id),
                        &message,
                        get_atomic_clock_realtime().get_time_ns(),
                        Some(cmd.command_id),
                    );
                }
                Err(error) => {
                    clear_pending_amend(&state, &cmd.client_order_id, token);
                    emitter.emit_order_modify_rejected(
                        &order,
                        Some(latest_venue_order_id),
                        &format!("modify outcome unresolved: {error}"),
                        get_atomic_clock_realtime().get_time_ns(),
                        Some(cmd.command_id),
                    );
                }
            }
            Ok(())
        });
        Ok(())
    }

    fn query_account(&self, _cmd: QueryAccount) -> Result<()> {
        self.spawn_task(
            "query_account",
            Self::refresh_account(
                self.http.clone(),
                self.emitter.clone(),
                Arc::clone(&self.state),
            ),
        );
        Ok(())
    }

    fn query_order(&self, cmd: QueryOrder) -> Result<()> {
        self.spawn_task(
            "query_order",
            query_order_task(
                self.http.clone(),
                self.emitter.clone(),
                Arc::clone(&self.state),
                cmd,
                self.config.perpetual,
            ),
        );
        Ok(())
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> Result<Option<OrderStatusReport>> {
        build_order_status_report(
            self.http.clone(),
            Arc::clone(&self.state),
            self.core.account_id,
            cmd.instrument_id,
            cmd.client_order_id,
            cmd.venue_order_id,
            cmd.ts_init,
            self.config.perpetual,
        )
        .await
    }

    async fn generate_order_status_reports(
        &self,
        _cmd: &GenerateOrderStatusReports,
    ) -> Result<Vec<OrderStatusReport>> {
        bail!("open-order reconciliation is not implemented")
    }

    async fn generate_fill_reports(&self, _cmd: GenerateFillReports) -> Result<Vec<FillReport>> {
        bail!("fill reconciliation is not implemented")
    }

    async fn generate_position_status_reports(
        &self,
        _cmd: &GeneratePositionStatusReports,
    ) -> Result<Vec<PositionStatusReport>> {
        Ok(Vec::new())
    }
}

async fn query_order_task(
    http: DemoHttpClient,
    emitter: ExecutionEventEmitter,
    state: SharedState,
    cmd: QueryOrder,
    derivative: bool,
) -> Result<()> {
    if let Some(report) = build_order_status_report(
        http,
        state,
        emitter.account_id(),
        Some(cmd.instrument_id),
        Some(cmd.client_order_id),
        cmd.venue_order_id,
        cmd.ts_init,
        derivative,
    )
    .await?
    {
        emitter.send_order_status_report(report);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn build_order_status_report(
    http: DemoHttpClient,
    state: SharedState,
    account_id: AccountId,
    instrument_id: Option<InstrumentId>,
    client_order_id: Option<ClientOrderId>,
    venue_order_id: Option<VenueOrderId>,
    ts_init: UnixNanos,
    derivative: bool,
) -> Result<Option<OrderStatusReport>> {
    let Some(instrument_id) = instrument_id else {
        return Ok(None);
    };
    let context = client_order_id.and_then(|client_order_id| {
        state
            .lock()
            .expect("execution state poisoned")
            .orders
            .get(&client_order_id)
            .cloned()
    });
    let sequence = venue_order_id
        .map(|id| id.as_str().parse::<u64>())
        .transpose()?
        .or_else(|| {
            context
                .as_ref()
                .and_then(|context| context.venue_order_id)
                .and_then(|venue_order_id| venue_order_id.as_str().parse::<u64>().ok())
        });
    if let Some(sequence) = sequence {
        let now = Instant::now();
        let (cached, backoff_until) = {
            let state = state.lock().expect("execution state poisoned");
            (
                state
                    .open_orders_cache
                    .as_ref()
                    .filter(|(at, _)| now.duration_since(*at) < Duration::from_millis(500))
                    .map(|(_, snapshot)| snapshot.clone()),
                state.query_order_backoff_until,
            )
        };
        let orders_snapshot = if let Some(snapshot) = cached {
            Some(snapshot)
        } else if backoff_until.is_some_and(|until| now < until) {
            None
        } else {
            match http.open_orders().await {
                Ok(snapshot) => {
                    let mut state = state.lock().expect("execution state poisoned");
                    state.open_orders_cache = Some((Instant::now(), snapshot.clone()));
                    state.query_order_failures = 0;
                    state.query_order_backoff_until = None;
                    Some(snapshot)
                }
                Err(error) => {
                    let mut state = state.lock().expect("execution state poisoned");
                    state.query_order_failures = state.query_order_failures.saturating_add(1);
                    let delay = Duration::from_secs(1)
                        .saturating_mul(1u32 << state.query_order_failures.min(5))
                        .min(Duration::from_secs(30));
                    state.query_order_backoff_until = Some(Instant::now() + delay);
                    if state.query_order_failures == 1
                        || state.query_order_failures.is_multiple_of(20)
                    {
                        log::warn!(
                            "query_order open orders unavailable ({} consecutive): {error}",
                            state.query_order_failures
                        );
                    } else {
                        log::debug!("query_order open orders unavailable: {error}");
                    }
                    None
                }
            }
        };
        if let Some(desk_order) = orders_snapshot.as_ref().and_then(|snapshot| {
            snapshot
                .items
                .iter()
                .find(|item| item.order.sequence == sequence)
        }) {
            return Ok(Some(order_report_from_desk(
                account_id,
                instrument_id,
                client_order_id,
                desk_order,
                context.as_ref(),
                ts_init,
            )?));
        }
    }
    // Open-order snapshots sweep out terminal rows, and the order may have
    // closed between queries. The exchange order endpoint still knows the
    // authoritative order by client id (including terminal status).
    if let Some(client_order_id) = client_order_id
        && let Ok(Some(row)) = http
            .order_by_client_id(client_order_id.as_ref(), derivative)
            .await
        && let Some(desk_order) = row.into_desk_order_unfiltered(http.user_id())
    {
        return Ok(Some(order_report_from_desk(
            account_id,
            instrument_id,
            Some(client_order_id),
            &desk_order,
            context.as_ref(),
            ts_init,
        )?));
    }
    Ok(None)
}

fn order_report_from_desk(
    account_id: AccountId,
    instrument_id: InstrumentId,
    client_order_id: Option<ClientOrderId>,
    desk_order: &DeskOrder,
    context: Option<&OrderContext>,
    ts_init: UnixNanos,
) -> Result<OrderStatusReport> {
    let order = &desk_order.order;
    let requested_quantity = context
        .map(|context| context.current_quantity)
        .or_else(|| {
            order
                .requested_volume
                .as_deref()
                .and_then(|volume| volume.parse().ok())
        })
        .unwrap_or_else(|| order.volume.parse().unwrap_or_default());
    let remaining_quantity = order.volume.parse::<Decimal>()?;
    let filled_quantity = context.map_or_else(
        || (requested_quantity - remaining_quantity).max(Decimal::ZERO),
        |context| context.filled_quantity,
    );
    let price = match context {
        Some(context) => context.current_price,
        None => order.price.parse::<Decimal>()?,
    };
    let ts_accepted = order
        .timestamp
        .map_or(ts_init, |millis| UnixNanos::from(millis * 1_000_000));
    let venue_order_id = VenueOrderId::from(order.sequence.to_string());
    let side = match order.side.as_str() {
        "Buy" => OrderSide::Buy,
        "Sell" => OrderSide::Sell,
        other => anyhow::bail!("unsupported order side {other}"),
    };
    let time_in_force = match order.tif.as_deref() {
        Some("GTC") | None => TimeInForce::Gtc,
        Some("IOC") => TimeInForce::Ioc,
        Some("FOK") => TimeInForce::Fok,
        Some("GTD") => TimeInForce::Gtd,
        Some("Day") => TimeInForce::Day,
        Some(other) => anyhow::bail!("unsupported time in force {other}"),
    };
    let status = match desk_order
        .status
        .as_deref()
        .map(str::trim)
        .map(str::to_ascii_uppercase)
        .as_deref()
    {
        Some("FILLED") => OrderStatus::Filled,
        Some("PARTIALLY_FILLED") => OrderStatus::PartiallyFilled,
        Some("CANCELED" | "CANCELLED") => OrderStatus::Canceled,
        Some("EXPIRED") => OrderStatus::Expired,
        Some("REJECTED") => OrderStatus::Rejected,
        Some("PENDING_CANCEL" | "PENDING_CANCELED" | "PENDING_CANCELLED") => {
            OrderStatus::PendingCancel
        }
        _ => OrderStatus::Accepted,
    };
    let mut report = OrderStatusReport::new(
        account_id,
        instrument_id,
        client_order_id,
        venue_order_id,
        Some(side),
        OrderType::Limit,
        time_in_force,
        status,
        Quantity::from_decimal_dp(requested_quantity, 16)?,
        Quantity::from_decimal_dp(filled_quantity, 16)?,
        ts_accepted,
        ts_accepted,
        ts_init,
        None,
    )
    .with_price(Price::from_decimal_dp(price, 16)?);
    report.post_only = order.post_only;
    report.reduce_only = false;
    Ok(report)
}

#[derive(Clone, Copy)]
enum IntentOperation {
    Submit,
    Cancel,
    Amend,
}

fn is_failed_outbox_state(value: Option<&str>) -> bool {
    matches!(
        value,
        Some("rejected" | "failed" | "error" | "dead" | "quarantined")
    )
}

fn is_failed_order_state(state: &str) -> bool {
    matches!(
        state,
        "rejected" | "failed" | "error" | "dead" | "quarantined"
    )
}

fn next_intent_poll_delay_ms(delay_ms: u64) -> u64 {
    delay_ms
        .saturating_mul(2)
        .clamp(INTENT_POLL_INITIAL_MS, INTENT_POLL_MAX_MS)
}

fn intent_complete(
    intent: &OrderIntentResponse,
    operation: IntentOperation,
    previous_sequence: Option<u64>,
) -> bool {
    let operation_error = match operation {
        IntentOperation::Submit => is_failed_outbox_state(intent.submit.as_deref()),
        IntentOperation::Cancel => is_failed_outbox_state(intent.cancel.as_deref()),
        IntentOperation::Amend => is_failed_outbox_state(intent.amend.as_deref()),
    };
    if is_failed_order_state(&intent.state) || operation_error {
        return true;
    }
    match operation {
        IntentOperation::Submit => {
            intent.engine_sequence.is_some() && intent.submit.as_deref() == Some("done")
        }
        IntentOperation::Cancel => {
            matches!(intent.state.as_str(), "cancelled" | "canceled")
                || intent.cancel.as_deref() == Some("done")
        }
        IntentOperation::Amend => {
            // The spot dispatcher marks the amend outbox `done` as soon as it
            // has written the engine request, before the ingestor confirms the
            // `Amended` event and binds the new sequence. Waiting on `amend`
            // alone can therefore return the old sequence while
            // `amend_pending` is still true, causing the next amend to target a
            // sequence the ledger no longer knows. Require the pending terms to
            // be settled before completing either variant.
            intent.amend_pending != Some(true)
                && (intent.amend.as_deref() == Some("done")
                    || (intent.amend.is_none()
                        && intent.amend_pending == Some(false)
                        && intent
                            .engine_sequence
                            .is_some_and(|sequence| Some(sequence) != previous_sequence)))
        }
    }
}

/// A write that already carries the engine sequence and is not pending can be
/// applied directly. The BFF's bounded `wait_ms` long-poll returns this shape
/// for ledger intents, avoiding client-side `/orders/{id}` polling.
fn settled_response_sequence(response: &WriteResponse) -> Option<u64> {
    if response.is_pending() || response.rejection_reason().is_some() {
        return None;
    }
    if matches!(
        response.state.as_deref(),
        Some("pending_submit" | "pending_amend" | "pending_cancel" | "pending_new" | "unknown")
    ) {
        return None;
    }
    response.sequence
}

fn missing_ledger_intent(reason: &str) -> bool {
    let reason = reason.to_ascii_lowercase();
    reason.contains("no ledger intent")
        || reason.contains("no perp order")
        || reason.contains("no spot order")
        || reason.contains("no options order")
}

fn is_amend_rejection_reason(reason: &str) -> bool {
    let reason = reason.to_ascii_lowercase();
    reason.contains("amend") || reason.contains("would_cross")
}

/// A deterministic venue-side risk halt means the submit did not create an
/// order. Treat it as a rejection so the strategy can retry instead of
/// leaving the slot stuck in an ambiguous pending submit.
fn is_risk_halt(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    message.contains("new risk is halted")
        || message.contains("mark is older than")
        || message.contains("mark is unhealthy")
        || message.contains("no fresh index sources")
}

/// Best-effort cleanup for a side/price level where the venue forgot an
/// order: if the replacement has not landed yet, a leftover order may still
/// rest there under a sequence we no longer track. Only untracked sequences
/// are cancelled, so a freshly resubmitted order is never touched.
fn schedule_orphan_cleanup(
    http: DemoHttpClient,
    state: SharedState,
    side: &str,
    price: &str,
    maker_order_tag: Option<String>,
) {
    let side = side.to_string();
    let Ok(price_value) = price.parse::<Decimal>() else {
        return;
    };
    tokio::spawn(async move {
        // Wait for the replacement to become tracked at this level before
        // removing anything, so the fresh order can never be cancelled.
        for _ in 0..12 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let Ok(open_orders) = http.open_orders().await else {
                continue;
            };
            let tracked: HashSet<String> = {
                let state = state.lock().expect("execution state poisoned");
                state
                    .orders
                    .values()
                    .filter_map(|context| context.venue_order_id)
                    .map(|venue_order_id| venue_order_id.to_string())
                    .collect()
            };
            let at_level: Vec<_> = open_orders
                .items
                .iter()
                .filter(|desk_order| {
                    is_live_maker_desk_order(desk_order, maker_order_tag.as_deref())
                })
                .map(|desk_order| &desk_order.order)
                .filter(|order| {
                    order.side == side
                        && order
                            .price
                            .parse::<Decimal>()
                            .is_ok_and(|candidate| candidate == price_value)
                })
                .collect();
            if at_level.is_empty() {
                return;
            }
            let tracked_present = at_level
                .iter()
                .any(|order| tracked.contains(&order.sequence.to_string()));
            if !tracked_present {
                // Replacement has not landed yet; retry.
                continue;
            }
            // The venue may have applied an amend at a neighbouring price.
            // Restrict cleanup to this strategy's own client-order tag so a
            // second strategy sharing the account (maker/scalper) is untouched.
            let tolerance = price_value * Decimal::new(5, 3);
            let orphans: Vec<_> = open_orders
                .items
                .iter()
                .filter(|desk_order| {
                    is_live_maker_desk_order(desk_order, maker_order_tag.as_deref())
                })
                .map(|desk_order| &desk_order.order)
                .filter(|order| order.side == side)
                .filter(|order| !tracked.contains(&order.sequence.to_string()))
                .filter(|order| {
                    order
                        .price
                        .parse::<Decimal>()
                        .is_ok_and(|candidate| (candidate - price_value).abs() <= tolerance)
                })
                .collect();
            if orphans.is_empty() {
                return;
            }
            for order in orphans {
                log::warn!(
                    "cancelling orphaned venue order {} {} {}",
                    order.sequence,
                    order.side,
                    order.price
                );
                let _ = http
                    .cancel(
                        &order.side,
                        &order.price,
                        order.sequence,
                        format!("mm-orphan-{}", order.sequence),
                    )
                    .await;
            }
            return;
        }
    });
}

/// The venue no longer knows this order (typically after a ledger reset).
/// Close it locally so the strategy replaces it instead of retrying forever.
fn forget_vanished_order(
    state: &SharedState,
    emitter: &ExecutionEventEmitter,
    order: &OrderAny,
    venue_order_id: VenueOrderId,
    reason: &str,
) {
    let client_order_id = order.client_order_id();
    log::warn!("venue forgot order {client_order_id} ({reason}); closing it locally");
    let removed = {
        let mut state = state.lock().expect("execution state poisoned");
        state
            .sequences
            .retain(|_, mapped| *mapped != client_order_id);
        state.orders.remove(&client_order_id)
    };
    let order = removed.map_or_else(|| order.clone(), |context| context.order);
    emitter.emit_order_canceled(
        &order,
        Some(venue_order_id),
        get_atomic_clock_realtime().get_time_ns(),
    );
}

enum SubmitOutcome {
    Response(WriteResponse),
    Order(Box<OpenOrderRow>),
    Rejected(String),
    Unresolved(String),
}

fn explicit_submit_rejection(error: &VenueError) -> Option<String> {
    match error {
        VenueError::Api {
            status, message, ..
        } if status.is_client_error() || is_risk_halt(message) => Some(message.clone()),
        _ => None,
    }
}

fn is_duplicate_client_key(error: &VenueError) -> bool {
    match error {
        VenueError::Api { kind, message, .. } => {
            kind.as_deref()
                .is_some_and(|kind| kind.to_ascii_lowercase().contains("duplicate"))
                || message.to_ascii_lowercase().contains("duplicate client")
        }
        _ => false,
    }
}

fn submit_outcome_from_row(row: OpenOrderRow) -> SubmitOutcome {
    let status = row
        .status
        .as_deref()
        .map(str::trim)
        .filter(|status| !status.is_empty())
        .map(|status| status.to_ascii_uppercase());
    if status.as_deref() == Some("REJECTED") {
        return SubmitOutcome::Rejected("venue rejected order".to_string());
    }
    let sequence = row
        .desk
        .as_ref()
        .and_then(|desk| desk.order.as_ref())
        .map(|order| order.sequence)
        .filter(|sequence| *sequence > 0)
        .or_else(|| row.order_id.filter(|sequence| *sequence > 0));
    match sequence {
        Some(_) => SubmitOutcome::Order(Box::new(row)),
        None if status.as_deref().is_some_and(is_terminal_order_status) => {
            SubmitOutcome::Rejected(format!(
                "venue order ended in terminal status {}",
                status.unwrap_or_default()
            ))
        }
        None => SubmitOutcome::Unresolved(format!(
            "venue order lookup returned no engine sequence (status {})",
            status.as_deref().unwrap_or("unknown")
        )),
    }
}

async fn lookup_order_outcome(
    http: &DemoHttpClient,
    client_order_id: ClientOrderId,
    derivative: bool,
) -> Option<SubmitOutcome> {
    let client_order_id = client_order_id.to_string();
    match http.order_by_client_id(&client_order_id, derivative).await {
        Ok(Some(row)) => Some(submit_outcome_from_row(row)),
        Ok(None) => None,
        Err(error) => {
            log::debug!("order lookup for {client_order_id} failed: {error}");
            None
        }
    }
}

async fn place_limit_with_reconcile_serialized(
    http: &DemoHttpClient,
    request: NewLimitOrder,
    derivative: bool,
    write_queue: &Arc<AsyncMutex<()>>,
    write_lock: &Option<PathBuf>,
) -> SubmitOutcome {
    let client_order_id = request.client_order_id.clone();
    let write_result = {
        let (queue_guard, write_guard) =
            match DemoExecutionClient::acquire_write_access(write_queue, write_lock).await {
                Ok(access) => access,
                Err(error) => {
                    return SubmitOutcome::Rejected(format!(
                        "venue write lock unavailable: {error}"
                    ));
                }
            };
        let result = http.place_limit(request.clone()).await;
        drop(write_guard);
        drop(queue_guard);
        result
    };
    match write_result {
        Ok(response) => return SubmitOutcome::Response(response),
        Err(error) => {
            if let Some(reason) = explicit_submit_rejection(&error) {
                return SubmitOutcome::Rejected(reason);
            }
            log::warn!(
                "ambiguous submit outcome for {client_order_id}: {error}; reconciling by client id"
            );
        }
    }
    reconcile_order_or_resubmit_serialized(
        http,
        &request,
        ClientOrderId::from(client_order_id.as_str()),
        derivative,
        write_queue,
        write_lock,
    )
    .await
}

async fn reconcile_order_or_resubmit_serialized(
    http: &DemoHttpClient,
    request: &NewLimitOrder,
    client_order_id: ClientOrderId,
    derivative: bool,
    write_queue: &Arc<AsyncMutex<()>>,
    write_lock: &Option<PathBuf>,
) -> SubmitOutcome {
    let client_id = client_order_id.to_string();
    let deadline = Instant::now() + AMBIGUOUS_SUBMIT_RECONCILE_TIMEOUT;
    let mut last_error = String::new();
    loop {
        if let Some(outcome) = lookup_order_outcome(http, client_order_id, derivative).await {
            return outcome;
        }
        if Instant::now() >= deadline {
            let reason = if last_error.is_empty() {
                "order not found by client id".to_string()
            } else {
                last_error
            };
            return SubmitOutcome::Unresolved(reason);
        }
        tokio::time::sleep(AMBIGUOUS_SUBMIT_POLL_INTERVAL).await;
        let write_result =
            match DemoExecutionClient::acquire_write_access(write_queue, write_lock).await {
                Ok((queue_guard, write_guard)) => {
                    let result = http.place_limit(request.clone()).await;
                    drop(write_guard);
                    drop(queue_guard);
                    result
                }
                Err(error) => {
                    last_error = format!("venue write lock unavailable: {error}");
                    continue;
                }
            };
        match write_result {
            Ok(response) => return SubmitOutcome::Response(response),
            Err(error) => {
                if let Some(reason) = explicit_submit_rejection(&error) {
                    if is_duplicate_client_key(&error) {
                        last_error = error.to_string();
                        continue;
                    }
                    return SubmitOutcome::Rejected(reason);
                }
                last_error = error.to_string();
                log::debug!("retry of submit {client_id} still ambiguous: {error}");
            }
        }
    }
}

#[cfg(test)]
async fn place_limit_with_reconcile(
    http: &DemoHttpClient,
    request: NewLimitOrder,
    derivative: bool,
) -> SubmitOutcome {
    let queue = Arc::new(AsyncMutex::new(()));
    place_limit_with_reconcile_serialized(http, request, derivative, &queue, &None).await
}

async fn finish_pending_intent(
    http: &DemoHttpClient,
    emitter: &ExecutionEventEmitter,
    state: &SharedState,
    client_order_id: ClientOrderId,
    intent_id: &str,
    derivative: bool,
) {
    match wait_for_intent(http, intent_id, IntentOperation::Submit, None).await {
        Ok(intent) => {
            apply_intent_outcome(http, emitter, state, client_order_id, intent, derivative).await
        }
        Err(error) => {
            log::warn!(
                "unable to poll submit intent {intent_id} for {client_order_id}: {error}; reconciling by client id"
            );
            if let Some(outcome) = lookup_order_outcome(http, client_order_id, derivative).await {
                apply_submit_outcome(http, emitter, state, client_order_id, outcome, derivative)
                    .await;
            } else {
                log::error!(
                    "submit intent {intent_id} for {client_order_id} remained unresolved; leaving order pending instead of rejecting"
                );
            }
        }
    }
}

fn apply_lookup_outcome(
    emitter: &ExecutionEventEmitter,
    state: &SharedState,
    client_order_id: ClientOrderId,
    outcome: SubmitOutcome,
) {
    match outcome {
        SubmitOutcome::Order(row) => {
            let status_rejected = row
                .status
                .as_deref()
                .is_some_and(|status| status.eq_ignore_ascii_case("REJECTED"));
            let sequence = row
                .desk
                .as_ref()
                .and_then(|desk| desk.order.as_ref())
                .map(|order| order.sequence)
                .filter(|sequence| *sequence > 0)
                .or_else(|| row.order_id.filter(|sequence| *sequence > 0));
            if status_rejected {
                DemoExecutionClient::reject_submit(
                    state,
                    emitter,
                    client_order_id,
                    "venue rejected order",
                );
            } else if let Some(sequence) = sequence {
                DemoExecutionClient::accept_order(state, emitter, client_order_id, sequence);
            } else {
                log::error!(
                    "venue order lookup for {client_order_id} had no engine sequence; leaving order pending"
                );
            }
        }
        SubmitOutcome::Rejected(reason) => {
            DemoExecutionClient::reject_submit(state, emitter, client_order_id, &reason);
        }
        SubmitOutcome::Unresolved(reason) => {
            log::error!(
                "submit outcome for {client_order_id} remained unresolved ({reason}); leaving order pending instead of rejecting"
            );
        }
        SubmitOutcome::Response(_) => {
            log::error!(
                "internal error: lookup outcome for {client_order_id} resolved to a write response"
            );
        }
    }
}

async fn apply_intent_outcome(
    http: &DemoHttpClient,
    emitter: &ExecutionEventEmitter,
    state: &SharedState,
    client_order_id: ClientOrderId,
    intent: OrderIntentResponse,
    derivative: bool,
) {
    if is_failed_order_state(&intent.state) || is_failed_outbox_state(intent.submit.as_deref()) {
        let reason = match intent.submit.as_deref() {
            Some(value) if is_failed_outbox_state(Some(value)) => value.to_string(),
            _ => intent.state,
        };
        DemoExecutionClient::reject_submit(state, emitter, client_order_id, &reason);
        return;
    }
    if let Some(sequence) = intent.engine_sequence {
        DemoExecutionClient::accept_order(state, emitter, client_order_id, sequence);
        return;
    }
    if let Some(outcome) = lookup_order_outcome(http, client_order_id, derivative).await {
        apply_lookup_outcome(emitter, state, client_order_id, outcome);
    } else {
        log::error!(
            "submit intent for {client_order_id} completed without an engine sequence and no venue order was found; leaving order pending"
        );
    }
}

async fn apply_submit_outcome(
    http: &DemoHttpClient,
    emitter: &ExecutionEventEmitter,
    state: &SharedState,
    client_order_id: ClientOrderId,
    outcome: SubmitOutcome,
    derivative: bool,
) {
    let response = match outcome {
        SubmitOutcome::Response(response) => response,
        other => {
            apply_lookup_outcome(emitter, state, client_order_id, other);
            return;
        }
    };

    if let Some(reason) = response.rejection_reason()
        && !response.is_pending()
    {
        DemoExecutionClient::reject_submit(state, emitter, client_order_id, &reason);
        return;
    }
    if let Some(sequence) = settled_response_sequence(&response) {
        DemoExecutionClient::accept_order(state, emitter, client_order_id, sequence);
        return;
    }

    let intent = match response.intent_id.as_deref() {
        Some(intent_id) => {
            if let Some(context) = state
                .lock()
                .expect("execution state poisoned")
                .orders
                .get_mut(&client_order_id)
            {
                context.intent_id = Some(intent_id.to_string());
            }
            match wait_for_intent(http, intent_id, IntentOperation::Submit, None).await {
                Ok(intent) => Some(intent),
                Err(error) => {
                    log::warn!(
                        "unable to poll submit intent {intent_id} for {client_order_id}: {error}; reconciling by client id"
                    );
                    if let Some(outcome) =
                        lookup_order_outcome(http, client_order_id, derivative).await
                    {
                        apply_lookup_outcome(emitter, state, client_order_id, outcome);
                    } else {
                        log::error!(
                            "submit intent {intent_id} for {client_order_id} remained unresolved; leaving order pending instead of rejecting"
                        );
                    }
                    return;
                }
            }
        }
        None => None,
    };

    if let Some(intent) = intent {
        apply_intent_outcome(http, emitter, state, client_order_id, intent, derivative).await;
        return;
    }

    if let Some(sequence) = response.sequence {
        DemoExecutionClient::accept_order(state, emitter, client_order_id, sequence);
    } else if let Some(outcome) = lookup_order_outcome(http, client_order_id, derivative).await {
        apply_lookup_outcome(emitter, state, client_order_id, outcome);
    } else {
        log::error!(
            "submit response for {client_order_id} had neither an intent nor an engine sequence; leaving order pending"
        );
    }
}

fn is_live_maker_desk_order(desk_order: &DeskOrder, maker_order_tag: Option<&str>) -> bool {
    let owned = match maker_order_tag {
        Some(tag) => is_maker_owned_client_id_for_tag(desk_order.client_order_id.as_deref(), tag),
        None => is_maker_owned_client_id(desk_order.client_order_id.as_deref()),
    };
    owned
        && !desk_order
            .status
            .as_deref()
            .is_some_and(is_pending_cancel_order_status)
        && !desk_order
            .status
            .as_deref()
            .is_some_and(crate::venue::model::is_terminal_order_status)
}

fn is_transient_intent_not_found(error: &VenueError) -> bool {
    matches!(
        error,
        VenueError::Api {
            status,
            kind: Some(kind),
            ..
        } if status.as_u16() == 404 && kind == "order_not_found"
    )
}

async fn wait_for_intent(
    http: &DemoHttpClient,
    intent_id: &str,
    operation: IntentOperation,
    previous_sequence: Option<u64>,
) -> Result<OrderIntentResponse> {
    // Keep the venue-write lock holder bounded to a real 5 second deadline.
    // A genuinely unresolved intent is retried by the strategy instead of
    // monopolizing the venue lock.
    let started = Instant::now();
    let deadline = started + Duration::from_secs(5);
    // The perp ledger's read-after-write guard can serve one status read from
    // a follower that is one command behind, returning order_not_found right
    // after a successful submit. Allow a short grace window for a retry
    // instead of rejecting a healthy order.
    let not_found_grace = started + Duration::from_millis(500);
    let mut poll_delay_ms = INTENT_POLL_INITIAL_MS;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            bail!("intent {intent_id} did not complete within 5 seconds");
        }
        let intent = match tokio::time::timeout(remaining, http.order_intent(intent_id)).await {
            Ok(Ok(intent)) => intent,
            Ok(Err(error))
                if is_transient_intent_not_found(&error) && Instant::now() < not_found_grace =>
            {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    bail!("intent {intent_id} did not complete within 5 seconds");
                }
                tokio::time::sleep(Duration::from_millis(20).min(remaining)).await;
                continue;
            }
            Ok(Err(error)) => return Err(error.into()),
            Err(_) => bail!("intent {intent_id} did not complete within 5 seconds"),
        };
        if intent_complete(&intent, operation, previous_sequence) {
            return Ok(intent);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            bail!("intent {intent_id} did not complete within 5 seconds");
        }
        tokio::time::sleep(Duration::from_millis(poll_delay_ms).min(remaining)).await;
        poll_delay_ms = next_intent_poll_delay_ms(poll_delay_ms);
    }
}

async fn wait_for_amend_event(state: &SharedState, sequence: u64, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if state
            .lock()
            .expect("execution state poisoned")
            .applied_amends
            .contains(&sequence)
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    false
}

/// Finds the live engine sequence for an order at `side`/`price` when the
/// amend event has not arrived. Prefers the expected sequence, otherwise the
/// newest order resting at that price.
async fn resolve_venue_sequence(
    http: &DemoHttpClient,
    side: &str,
    price: Price,
    expected: u64,
) -> Option<u64> {
    let target = price.as_decimal();
    for _ in 0..10 {
        if let Ok(open_orders) = http.open_orders().await {
            let sequences: Vec<u64> = open_orders
                .items
                .iter()
                .filter(|desk_order| desk_order.order.side == side)
                .filter(|desk_order| {
                    desk_order
                        .order
                        .price
                        .parse::<Decimal>()
                        .is_ok_and(|candidate| candidate == target)
                })
                .map(|desk_order| desk_order.order.sequence)
                .collect();
            if sequences.contains(&expected) {
                return Some(expected);
            }
            if let Some(newest) = sequences.into_iter().max() {
                return Some(newest);
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn poll_execution_state(
    http: DemoHttpClient,
    emitter: ExecutionEventEmitter,
    state: SharedState,
    sweep_orphans: bool,
    derivative: bool,
    maker_order_tag: Option<String>,
    mut private_events: mpsc::Receiver<DeskPrivateEvent>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut event_deadline = tokio::time::Instant::now();
    let mut account_deadline =
        tokio::time::Instant::now() + Duration::from_millis(DISCONNECTED_ACCOUNT_RECONCILE_MS);
    let mut orphan_deadline = tokio::time::Instant::now() + Duration::from_millis(ORPHAN_SWEEP_MS);
    let mut unresolved_deadline =
        tokio::time::Instant::now() + Duration::from_millis(UNRESOLVED_SUBMIT_SWEEP_MS);
    let mut ws_connected = false;
    let mut event_failures = 0u64;
    let mut account_failures = 0u64;

    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    return;
                }
            }
            event = private_events.recv() => {
                match event {
                    Some(DeskPrivateEvent::Connected) => {
                        ws_connected = true;
                        event_deadline = tokio::time::Instant::now() + Duration::from_millis(EVENT_RECONCILE_MS);
                        account_deadline = tokio::time::Instant::now() + Duration::from_millis(ACCOUNT_RECONCILE_MS);
                    }
                    Some(DeskPrivateEvent::Disconnected(reason)) => {
                        if ws_connected {
                            log::warn!("private updates degraded; falling back to REST polling: {reason}");
                        }
                        ws_connected = false;
                        event_deadline = tokio::time::Instant::now();
                        account_deadline = tokio::time::Instant::now();
                    }
                    Some(DeskPrivateEvent::Assets(assets)) => {
                        if let Err(error) = DemoExecutionClient::apply_assets(&emitter, &state, &assets) {
                            log::warn!("failed to apply private account update: {error:#}");
                        }
                    }
                    Some(DeskPrivateEvent::Events(page)) => {
                        process_event_page(&emitter, &state, &page);
                    }
                    Some(DeskPrivateEvent::Resync { reason }) => {
                        log::warn!("private stream requested resync ({reason}); reconciling over REST");
                        if reason == "trimmed" {
                            event_deadline = tokio::time::Instant::now();
                            orphan_deadline = tokio::time::Instant::now();
                        }
                    }
                    Some(DeskPrivateEvent::AccountUpdate(_)) | Some(DeskPrivateEvent::OrderUpdate(_)) => {
                        // The user-scoped events page carries the complete
                        // event fields and arrives in the same batch; keep the
                        // normalized frames for engines that need them (delivery).
                    }
                    None => {
                        log::warn!("private event stream ended; continuing with REST fallback");
                        ws_connected = false;
                        event_deadline = tokio::time::Instant::now();
                        account_deadline = tokio::time::Instant::now();
                    }
                }
            }
            _ = tokio::time::sleep_until(event_deadline) => {
                match catch_up_events(&http, &emitter, &state).await {
                    Ok(has_more) => {
                        if event_failures > 0 {
                            log::info!("event sync recovered after {event_failures} failures");
                            event_failures = 0;
                        }
                        let delay = if has_more {
                            Duration::from_millis(20)
                        } else if ws_connected {
                            Duration::from_millis(EVENT_RECONCILE_MS)
                        } else {
                            Duration::from_millis(EVENT_POLL_FALLBACK_MS)
                        };
                        event_deadline = tokio::time::Instant::now() + delay;
                    }
                    Err(error) => {
                        event_failures += 1;
                        if event_failures == 1 || event_failures.is_multiple_of(40) {
                            log::warn!(
                                "event sync failed ({event_failures} consecutive): {error}"
                            );
                        } else {
                            log::debug!("event sync failed: {error}");
                        }
                        let delay = if ws_connected {
                            Duration::from_millis(EVENT_RECONCILE_MS)
                        } else {
                            Duration::from_millis(EVENT_POLL_FALLBACK_MS)
                        };
                        event_deadline = tokio::time::Instant::now() + delay;
                    }
                }
            }
            _ = tokio::time::sleep_until(account_deadline) => {
                if let Err(error) = DemoExecutionClient::refresh_account(
                    http.clone(),
                    emitter.clone(),
                    Arc::clone(&state),
                )
                .await
                {
                    account_failures += 1;
                    if account_failures == 1 || account_failures.is_multiple_of(30) {
                        log::warn!(
                            "account sync failed ({account_failures} consecutive): {error}"
                        );
                    } else {
                        log::debug!("account sync failed: {error}");
                    }
                } else if account_failures > 0 {
                    log::info!("account sync recovered after {account_failures} failures");
                    account_failures = 0;
                }
                let delay = if ws_connected {
                    ACCOUNT_RECONCILE_MS
                } else {
                    DISCONNECTED_ACCOUNT_RECONCILE_MS
                };
                account_deadline = tokio::time::Instant::now() + Duration::from_millis(delay);
            }
            _ = tokio::time::sleep_until(orphan_deadline), if sweep_orphans => {
                if let Err(error) = sweep_untracked_orders(
                    http.clone(),
                    &emitter,
                    Arc::clone(&state),
                    maker_order_tag.as_deref(),
                ).await {
                    log::debug!("orphan sweep failed: {error}");
                }
                orphan_deadline = tokio::time::Instant::now() + Duration::from_millis(ORPHAN_SWEEP_MS);
            }
            _ = tokio::time::sleep_until(unresolved_deadline) => {
                reconcile_unresolved_submissions(&http, &emitter, &state, derivative).await;
                unresolved_deadline =
                    tokio::time::Instant::now() + Duration::from_millis(UNRESOLVED_SUBMIT_SWEEP_MS);
            }
        }
    }
}

/// Resolves submissions that got a timeout/5xx and never received a first
/// acknowledgement. If the venue now knows the client id, apply that outcome;
/// if repeated authoritative lookups return not found after the grace period,
/// close the local order so the strategy can free the slot instead of waiting
/// forever on an order that was never created.
async fn reconcile_unresolved_submissions(
    http: &DemoHttpClient,
    emitter: &ExecutionEventEmitter,
    state: &SharedState,
    derivative: bool,
) {
    let now = Instant::now();
    let candidates: Vec<(ClientOrderId, String)> = {
        let state = state.lock().expect("execution state poisoned");
        state
            .orders
            .iter()
            .filter(|(_, context)| {
                !context.accepted
                    && context.venue_order_id.is_none()
                    && now.duration_since(context.updated_at) >= UNRESOLVED_SUBMIT_GRACE
            })
            .map(|(client_order_id, _)| (*client_order_id, client_order_id.to_string()))
            .collect()
    };
    for (client_order_id, client_id) in candidates {
        match http.order_by_client_id(&client_id, derivative).await {
            Ok(Some(row)) => {
                state
                    .lock()
                    .expect("execution state poisoned")
                    .unresolved_submit_misses
                    .remove(&client_order_id);
                apply_lookup_outcome(
                    emitter,
                    state,
                    client_order_id,
                    submit_outcome_from_row(row),
                );
            }
            Ok(None) => {
                let misses = {
                    let mut state = state.lock().expect("execution state poisoned");
                    let misses = state
                        .unresolved_submit_misses
                        .entry(client_order_id)
                        .or_insert(0);
                    *misses = misses.saturating_add(1);
                    *misses
                };
                if misses >= 2 {
                    log::warn!(
                        "closing unresolved local order {client_order_id}: venue has no order for client id after submission grace"
                    );
                    let removed = {
                        let mut state = state.lock().expect("execution state poisoned");
                        state.unresolved_submit_misses.remove(&client_order_id);
                        state.orders.remove(&client_order_id)
                    };
                    if let Some(context) = removed {
                        emitter.emit_order_canceled(
                            &context.order,
                            None,
                            get_atomic_clock_realtime().get_time_ns(),
                        );
                    }
                } else {
                    log::debug!(
                        "unresolved submission {client_order_id} not found by client id yet ({misses}/2)"
                    );
                }
            }
            Err(error) => {
                log::debug!("unresolved submission lookup for {client_order_id} failed: {error}");
            }
        }
    }
}

fn process_event_page(
    emitter: &ExecutionEventEmitter,
    state: &SharedState,
    page: &EventsResponse,
) -> usize {
    let current = state.lock().expect("execution state poisoned").cursor.get();
    let mut processed = 0usize;
    for event in &page.events {
        if let (Some(event_id), Some(cursor)) = (event.event_id, current)
            && event_id <= cursor
        {
            continue;
        }
        process_match_event(emitter, state, event.clone());
        processed += 1;
    }
    let next = page
        .next_after
        .or_else(|| page.events.last().and_then(|event| event.event_id))
        .or(page.last_event_id);
    if let Some(next) = next {
        let state = state.lock().expect("execution state poisoned");
        let should_advance = state.cursor.get().is_none_or(|current| next > current);
        if should_advance {
            state.cursor.set(Some(next));
        }
    }
    if let Some(oldest) = page.oldest_event_id
        && current.is_some_and(|cursor| oldest > cursor)
    {
        log::warn!("event retention advanced past cursor; replaying retained events");
    }
    processed
}

async fn catch_up_events(
    http: &DemoHttpClient,
    emitter: &ExecutionEventEmitter,
    state: &SharedState,
) -> Result<bool, VenueError> {
    let cursor = state.lock().expect("execution state poisoned").cursor.get();
    let response = http.events(cursor, 500).await?;
    let has_more = response.has_more;
    process_event_page(emitter, state, &response);
    Ok(has_more)
}

async fn sweep_untracked_orders(
    http: DemoHttpClient,
    emitter: &ExecutionEventEmitter,
    state: SharedState,
    maker_order_tag: Option<&str>,
) -> Result<()> {
    let open_orders = http.open_orders().await?;
    let venue_sequences: HashSet<u64> = open_orders
        .items
        .iter()
        .map(|desk_order| desk_order.order.sequence)
        .collect();
    let now = Instant::now();
    let stale_local: Vec<(ClientOrderId, OrderAny, VenueOrderId)> = {
        let state = state.lock().expect("execution state poisoned");
        state
            .orders
            .iter()
            .filter_map(|(client_order_id, context)| {
                if !context.accepted || context.pending_amend {
                    return None;
                }
                let venue_order_id = context.venue_order_id?;
                let sequence = venue_order_id.as_str().parse::<u64>().ok()?;
                if venue_sequences.contains(&sequence)
                    || now.duration_since(context.updated_at) < Duration::from_secs(10)
                {
                    return None;
                }
                Some((*client_order_id, context.order.clone(), venue_order_id))
            })
            .collect()
    };
    let mut local_closed = 0usize;
    for (client_order_id, order, venue_order_id) in stale_local {
        let removed = {
            let mut state = state.lock().expect("execution state poisoned");
            state
                .sequences
                .retain(|_, mapped| *mapped != client_order_id);
            state.orders.remove(&client_order_id)
        };
        if removed.is_some() {
            emitter.emit_order_canceled(
                &order,
                Some(venue_order_id),
                get_atomic_clock_realtime().get_time_ns(),
            );
            local_closed += 1;
        }
    }
    if local_closed > 0 {
        log::warn!("orphan sweep closed {local_closed} local orders missing from venue");
    }
    let tracked: HashSet<u64> = {
        let state = state.lock().expect("execution state poisoned");
        state.sequences.keys().copied().collect()
    };
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64);
    let mut cancelled = 0;
    for desk_order in open_orders.items {
        let order = &desk_order.order;
        if tracked.contains(&order.sequence)
            || !is_live_maker_desk_order(&desk_order, maker_order_tag)
        {
            continue;
        }
        let Some(timestamp) = order.timestamp else {
            continue;
        };
        if now_ms.saturating_sub(timestamp) < 10_000 {
            continue;
        }
        log::warn!(
            "cancelling untracked venue order {} {} {}",
            order.sequence,
            order.side,
            order.price
        );
        if http
            .cancel(
                &order.side,
                &order.price,
                order.sequence,
                format!("mm-orphan-{}", order.sequence),
            )
            .await
            .is_ok()
        {
            cancelled += 1;
        }
    }
    if cancelled > 0 {
        log::warn!("orphan sweep cancelled {cancelled} untracked venue orders");
    }
    Ok(())
}

enum ExecutionAction {
    Accepted(OrderAny, VenueOrderId),
    Updated(OrderAny, VenueOrderId, Quantity, Option<Price>),
    Canceled(OrderAny, Option<VenueOrderId>),
    Expired(OrderAny, Option<VenueOrderId>),
    Rejected(OrderAny, String),
    ModifyRejected(OrderAny, Option<VenueOrderId>, String),
    CancelRejected(OrderAny, Option<VenueOrderId>, String),
    Filled {
        order: OrderAny,
        venue_order_id: VenueOrderId,
        trade_id: TradeId,
        quantity: Quantity,
        price: Price,
        quote_currency: Currency,
        commission: Option<Money>,
        liquidity_side: LiquiditySide,
    },
}

fn quantity_from_decimal(value: Decimal) -> Quantity {
    Quantity::from_decimal(value)
        .unwrap_or_else(|_| Quantity::from(value.normalize().to_string().as_str()))
}

/// The venue's terminal cancel/expire event carries the unexecuted remainder.
/// If our tracked filled quantity is below `quantity - remaining`, the private
/// stream omitted a fill (for example when the user-scoped event normalizer
/// resolved the cancel but not the fill during the bind race). Infer the
/// missing quantity so the local order and position can settle.
fn missing_fill_quantity(quantity: Decimal, filled: Decimal, remaining: Decimal) -> Decimal {
    if quantity <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let remaining = remaining.clamp(Decimal::ZERO, quantity);
    let expected_filled = (quantity - remaining).max(Decimal::ZERO);
    (expected_filled - filled).max(Decimal::ZERO)
}

const PENDING_EVENT_TTL: Duration = Duration::from_secs(10);
const MAX_PENDING_EVENTS: usize = 512;

fn buffer_if_sequence_unknown(state: &SharedState, event_id: EventId, event: &MatchEvent) {
    let mut state = state.lock().expect("execution state poisoned");
    let now = Instant::now();
    while state
        .pending_events
        .front()
        .is_some_and(|(_, at, _, _)| now.duration_since(*at) > PENDING_EVENT_TTL)
    {
        state.pending_events.pop_front();
    }
    let mut unknown = Vec::new();
    if event.kind == "fill" {
        for sequence in [event.order_sequence, event.counterparty_sequence]
            .into_iter()
            .flatten()
        {
            if !state.sequences.contains_key(&sequence) && !unknown.contains(&sequence) {
                unknown.push(sequence);
            }
        }
    } else if let Some(sequence) = event.order_sequence {
        let handled_by_previous = event.kind == "amended"
            && !state.sequences.contains_key(&sequence)
            && event
                .previous_sequence
                .is_some_and(|previous| state.sequences.contains_key(&previous));
        if !state.sequences.contains_key(&sequence) && !handled_by_previous {
            unknown.push(sequence);
        }
    }
    for sequence in unknown {
        state
            .pending_events
            .push_back((sequence, now, event_id, event.clone()));
    }
    while state.pending_events.len() > MAX_PENDING_EVENTS {
        state.pending_events.pop_front();
    }
}

fn flush_pending_events(emitter: &ExecutionEventEmitter, state: &SharedState, sequence: u64) {
    let pending = {
        let mut guard = state.lock().expect("execution state poisoned");
        let now = Instant::now();
        let mut keep = VecDeque::new();
        let mut matched = Vec::new();
        while let Some((mapped_sequence, at, event_id, event)) = guard.pending_events.pop_front() {
            if now.duration_since(at) > PENDING_EVENT_TTL {
                continue;
            }
            if mapped_sequence == sequence {
                matched.push(event);
            } else {
                keep.push_back((mapped_sequence, at, event_id, event));
            }
        }
        guard.pending_events = keep;
        matched
    };
    for event in pending {
        process_match_event(emitter, state, event);
    }
}

fn process_match_event(emitter: &ExecutionEventEmitter, state: &SharedState, event: MatchEvent) {
    let Some(event_id) = event.event_id else {
        return;
    };
    buffer_if_sequence_unknown(state, event_id, &event);
    log::debug!(
        "match event {}: kind={} order={:?} counterparty={:?}",
        event_id.log_index,
        event.kind,
        event.order_sequence,
        event.counterparty_sequence
    );
    let actions = {
        let mut state = state.lock().expect("execution state poisoned");
        let mut actions = Vec::new();
        if event.kind == "fill" {
            for (sequence, liquidity_side) in [
                (event.order_sequence, LiquiditySide::Taker),
                (event.counterparty_sequence, LiquiditySide::Maker),
            ] {
                if let Some(sequence) = sequence {
                    actions.extend(fill_action(
                        &mut state,
                        &event,
                        event_id,
                        sequence,
                        liquidity_side,
                    ));
                }
            }
            return_actions(actions)
        } else {
            let Some(sequence) = event.order_sequence else {
                return;
            };
            if event.kind == "amended" {
                state.applied_amends.insert(sequence);
            }
            let lookup_sequence =
                if event.kind == "amended" && !state.sequences.contains_key(&sequence) {
                    event.previous_sequence
                } else {
                    Some(sequence)
                };
            let Some(lookup_sequence) = lookup_sequence else {
                return;
            };
            let Some(client_order_id) = state.sequences.get(&lookup_sequence).copied() else {
                return;
            };
            let mut terminal = matches!(event.kind.as_str(), "cancelled" | "expired");
            let quote_currency = state.quote_currency.unwrap_or(Currency::USD());
            let mut synthetic_fills = Vec::new();
            let action = {
                let Some(context) = state.orders.get_mut(&client_order_id) else {
                    return;
                };
                if context.last_event_id == Some(event_id) {
                    return;
                }
                context.last_event_id = Some(event_id);
                context.updated_at = Instant::now();
                let order = context.order.clone();
                let venue_order_id = context.venue_order_id;
                match event.kind.as_str() {
                    "rested" if !context.accepted => {
                        context.accepted = true;
                        venue_order_id.map(|id| ExecutionAction::Accepted(order, id))
                    }
                    "rested" => None,
                    "amended" => {
                        // The event poller can deliver the `amended` event of
                        // a previous amend after a newer ModifyOrder has
                        // already been dispatched. Do not let that stale echo
                        // clear the newer command's pending token, or the newer
                        // adapter task will see `pending_amend == false`, exit
                        // silently, and leave Nautilus to time it out.
                        let matches_pending = !context.pending_amend
                            || context.amend_base_sequence.is_some_and(|base| {
                                event.previous_sequence == Some(base)
                                    || (event.previous_sequence.is_none() && sequence == base)
                            });
                        if !matches_pending {
                            return;
                        }
                        let new_venue_id = VenueOrderId::from(sequence.to_string());
                        let remaining = event
                            .volume
                            .as_deref()
                            .and_then(|volume| volume.parse::<Decimal>().ok())
                            .unwrap_or_else(|| {
                                (context.current_quantity - context.filled_quantity)
                                    .max(Decimal::ZERO)
                            });
                        let total_quantity = context.filled_quantity + remaining;
                        let new_price = event.price.as_deref().map(Price::from);
                        let price_decimal = new_price.map(|price| price.as_decimal());
                        let changed = context.venue_order_id != Some(new_venue_id)
                            || price_decimal.is_some_and(|price| context.current_price != price)
                            || context.current_quantity != total_quantity;
                        context.venue_order_id = Some(new_venue_id);
                        context.accepted = true;
                        context.current_quantity = total_quantity;
                        if let Some(price) = price_decimal {
                            context.current_price = price;
                        }
                        context.pending_amend = false;
                        context.amend_intent_id = None;
                        context.amend_base_sequence = None;
                        if changed {
                            Some(ExecutionAction::Updated(
                                order,
                                new_venue_id,
                                quantity_from_decimal(total_quantity),
                                new_price,
                            ))
                        } else {
                            None
                        }
                    }
                    "cancelled" | "expired" => {
                        if let Some(remaining) = event
                            .volume
                            .as_deref()
                            .and_then(|volume| volume.parse::<Decimal>().ok())
                        {
                            let missing = missing_fill_quantity(
                                context.current_quantity,
                                context.filled_quantity,
                                remaining,
                            );
                            if missing > Decimal::ZERO {
                                let venue_id = venue_order_id
                                    .unwrap_or_else(|| VenueOrderId::from(sequence.to_string()));
                                let fill_price = context.order.price().unwrap_or_else(|| {
                                    Price::from(context.current_price.to_string().as_str())
                                });
                                context.filled_quantity += missing;
                                log::warn!(
                                    "synthesizing missing fill for {client_order_id}: {missing} @ {fill_price} before {} (tracked filled {})",
                                    event.kind,
                                    context.filled_quantity - missing
                                );
                                synthetic_fills.push(ExecutionAction::Filled {
                                    order: order.clone(),
                                    venue_order_id: venue_id,
                                    trade_id: TradeId::from(format!(
                                        "{}-{}-reconciled",
                                        event_id.log_index, event_id.ordinal
                                    )),
                                    quantity: quantity_from_decimal(missing),
                                    price: fill_price,
                                    quote_currency,
                                    commission: None,
                                    liquidity_side: LiquiditySide::Taker,
                                });
                            }
                        }
                        if event.kind == "cancelled" {
                            Some(ExecutionAction::Canceled(order, venue_order_id))
                        } else {
                            Some(ExecutionAction::Expired(order, venue_order_id))
                        }
                    }
                    "rejected" => {
                        let reason = event
                            .reason
                            .clone()
                            .unwrap_or_else(|| "venue rejected order".to_string());
                        let live = context.accepted
                            || context.filled_quantity > Decimal::ZERO
                            || context.venue_order_id.is_some();
                        if live {
                            // Match-engine rejection events can also describe a
                            // refused amend on an already-live order. Removing
                            // the order context here leaves Nautilus holding a
                            // PendingUpdate ghost that times out forever.
                            if context.pending_amend || is_amend_rejection_reason(&reason) {
                                context.pending_amend = false;
                                context.amend_intent_id = None;
                                context.amend_base_sequence = None;
                                Some(ExecutionAction::ModifyRejected(
                                    order,
                                    venue_order_id,
                                    reason,
                                ))
                            } else {
                                Some(ExecutionAction::CancelRejected(
                                    order,
                                    venue_order_id,
                                    reason,
                                ))
                            }
                        } else {
                            terminal = true;
                            Some(ExecutionAction::Rejected(order, reason))
                        }
                    }
                    _ => None,
                }
            };
            if event.kind == "amended" && !terminal {
                state
                    .sequences
                    .retain(|_, mapped| *mapped != client_order_id);
                state.sequences.insert(sequence, client_order_id);
            }
            if terminal {
                state.orders.remove(&client_order_id);
                state
                    .sequences
                    .retain(|_, mapped| *mapped != client_order_id);
            }
            synthetic_fills.extend(action);
            synthetic_fills
        }
    };

    for action in actions {
        let ts_event = get_atomic_clock_realtime().get_time_ns();
        match action {
            ExecutionAction::Accepted(order, venue_order_id) => {
                emitter.emit_order_accepted(&order, venue_order_id, ts_event)
            }
            ExecutionAction::Updated(order, venue_order_id, quantity, price) => emitter
                .emit_order_updated(
                    &order,
                    venue_order_id,
                    quantity,
                    price,
                    None,
                    None,
                    ts_event,
                ),
            ExecutionAction::Canceled(order, venue_order_id) => {
                emitter.emit_order_canceled(&order, venue_order_id, ts_event)
            }
            ExecutionAction::Expired(order, venue_order_id) => {
                emitter.emit_order_expired(&order, venue_order_id, ts_event)
            }
            ExecutionAction::Rejected(order, reason) => {
                emitter.emit_order_rejected(&order, &reason, ts_event, false)
            }
            ExecutionAction::ModifyRejected(order, venue_order_id, reason) => {
                emitter.emit_order_modify_rejected(&order, venue_order_id, &reason, ts_event, None)
            }
            ExecutionAction::CancelRejected(order, venue_order_id, reason) => {
                emitter.emit_order_cancel_rejected(&order, venue_order_id, &reason, ts_event, None)
            }
            ExecutionAction::Filled {
                order,
                venue_order_id,
                trade_id,
                quantity,
                price,
                quote_currency,
                commission,
                liquidity_side,
            } => emitter.emit_order_filled(
                &order,
                venue_order_id,
                None,
                trade_id,
                quantity,
                price,
                quote_currency,
                commission,
                liquidity_side,
                ts_event,
            ),
        }
    }
}

fn return_actions(actions: Vec<ExecutionAction>) -> Vec<ExecutionAction> {
    actions
}

fn fill_action(
    state: &mut ExecutionState,
    event: &MatchEvent,
    event_id: EventId,
    sequence: u64,
    liquidity_side: LiquiditySide,
) -> Vec<ExecutionAction> {
    let Some(client_order_id) = state.sequences.get(&sequence).copied() else {
        log::debug!("fill ignored: no client mapping for sequence {sequence}");
        return Vec::new();
    };
    let base_currency = state.base_currency.unwrap_or(Currency::GBP());
    let quote_currency = state.quote_currency.unwrap_or(Currency::USD());
    let Some(context) = state.orders.get_mut(&client_order_id) else {
        log::debug!("fill ignored: no order context for {client_order_id}");
        return Vec::new();
    };
    if context.last_event_id == Some(event_id) {
        log::debug!("fill ignored: duplicate event {event_id:?} for {client_order_id}");
        return Vec::new();
    }
    context.last_event_id = Some(event_id);
    context.updated_at = Instant::now();
    let Some(venue_order_id) = context.venue_order_id else {
        log::debug!("fill ignored: no venue order ID for {client_order_id}");
        return Vec::new();
    };
    let Some(volume) = event.volume.clone() else {
        log::debug!("fill ignored: no volume for {client_order_id}");
        return Vec::new();
    };
    let Some(raw_price) = event.price.clone() else {
        log::debug!("fill ignored: no price for {client_order_id}");
        return Vec::new();
    };
    let quantity = Quantity::from(volume.as_str());
    let price = Price::from(raw_price.as_str());
    let mut actions = Vec::with_capacity(2);
    let remaining = context.current_quantity - context.filled_quantity;
    if quantity.as_decimal() > remaining {
        // Recover from a missed amend/resize by widening the tracked total
        // before applying the venue's fill instead of letting the execution
        // engine reject the fill and leave the order diverged.
        let widened = context.filled_quantity + quantity.as_decimal();
        log::warn!(
            "fill for {client_order_id} exceeds tracked remaining ({remaining}); widening order quantity to {widened}"
        );
        context.current_quantity = widened;
        actions.push(ExecutionAction::Updated(
            context.order.clone(),
            venue_order_id,
            quantity_from_decimal(widened),
            None,
        ));
    }
    context.filled_quantity += quantity.as_decimal();
    let terminal = context.filled_quantity >= context.current_quantity;
    let commission =
        commission_for_event(event, liquidity_side, base_currency, quote_currency).ok();
    let action = ExecutionAction::Filled {
        order: context.order.clone(),
        venue_order_id,
        trade_id: TradeId::from(format!("{}-{}", event_id.log_index, event_id.ordinal)),
        quantity,
        price,
        quote_currency,
        commission,
        liquidity_side,
    };
    log::debug!(
        "mapped fill: sequence={} client_order_id={} liquidity={liquidity_side:?} terminal={terminal}",
        sequence,
        client_order_id
    );
    actions.push(action);
    if terminal {
        state.orders.remove(&client_order_id);
        state
            .sequences
            .retain(|_, mapped| *mapped != client_order_id);
    }
    actions
}

fn commission_for_event(
    event: &MatchEvent,
    liquidity_side: LiquiditySide,
    base_currency: Currency,
    quote_currency: Currency,
) -> Result<Money> {
    let (amount, asset) = match liquidity_side {
        LiquiditySide::Maker => (
            event.maker_fee.as_deref().unwrap_or("0"),
            event.maker_fee_asset.as_deref().unwrap_or("quote"),
        ),
        LiquiditySide::Taker => (
            event.taker_fee.as_deref().unwrap_or("0"),
            event.taker_fee_asset.as_deref().unwrap_or("quote"),
        ),
        _ => bail!("unknown liquidity side"),
    };
    let currency = match asset {
        "base" => base_currency,
        _ => quote_currency,
    };
    Ok(Money::from_decimal(amount.parse()?, currency)?)
}

fn account_balances(assets: &AssetsResponse) -> Result<Vec<AccountBalance>> {
    assets
        .balances
        .iter()
        .map(|balance| {
            let currency = Currency::try_from_str(balance.asset.as_str())
                .unwrap_or_else(|| Currency::get_or_create_crypto(balance.asset.as_str()));
            let free: Decimal = balance.free.parse()?;
            let locked: Decimal = balance.locked.parse()?;
            Ok(AccountBalance::from_total_and_free(
                free + locked,
                free,
                currency,
            )?)
        })
        .collect()
}

fn order_side_name(side: OrderSide) -> Result<&'static str> {
    match side {
        OrderSide::Buy => Ok("Buy"),
        OrderSide::Sell => Ok("Sell"),
    }
}

fn time_in_force_name(tif: TimeInForce) -> Result<&'static str> {
    match tif {
        TimeInForce::Gtc => Ok("GTC"),
        TimeInForce::Ioc => Ok("IOC"),
        TimeInForce::Fok => Ok("FOK"),
        _ => bail!("unsupported time in force {tif:?}; use GTC, IOC, or FOK"),
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc};

    use pretty_assertions::assert_eq;
    use rust_decimal_macros::dec;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use nautilus_common::cache::Cache;
    use nautilus_model::{
        events::{OrderAccepted, OrderEventAny},
        identifiers::{StrategyId, TraderId},
        orders::OrderTestBuilder,
    };

    use super::*;
    use crate::{
        config::VenueConfig,
        venue::model::{Balance, WriteResponse},
    };

    #[tokio::test]
    async fn pending_amend_intent_timeout_rejects_visibly_instead_of_emitting_updated() {
        // Mirrors the stuck PendingUpdate case: a 202 pending_amend response
        // whose intent status cannot be read must clear local pending state
        // and emit OrderModifyRejected for the command, never OrderUpdated.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = vec![0u8; 16_384];
                let read = stream.read(&mut buffer).await.unwrap();
                let request = String::from_utf8_lossy(&buffer[..read]).to_string();
                let (status, body) = if request.starts_with("POST /api/v1/orders/amend") {
                    (
                        "202 Accepted",
                        r#"{"intent_id":"intent-stuck","state":"pending_amend"}"#,
                    )
                } else {
                    ("500 Internal Server Error", "intent status unavailable")
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });

        let trader_id = TraderId::from("TESTER-001");
        let strategy_id = StrategyId::from("PERP_MM-001");
        let instrument_id = InstrumentId::from("BTCUSDT-PERP.MATCHENGINE");
        let account_id = AccountId::from("MATCHENGINE-001");
        let client_order_id = ClientOrderId::from("O-TEST-MODIFY-STUCK");
        let venue_order_id = VenueOrderId::from("42");
        let now = get_atomic_clock_realtime().get_time_ns();
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(trader_id)
            .strategy_id(strategy_id)
            .instrument_id(instrument_id)
            .client_order_id(client_order_id)
            .side(OrderSide::Buy)
            .price(Price::from("100.00"))
            .quantity(Quantity::from("0.0100"))
            .submit(true)
            .build();
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                trader_id,
                strategy_id,
                instrument_id,
                client_order_id,
                venue_order_id,
                account_id,
                UUID4::new(),
                now,
                now,
                false,
            )))
            .unwrap();
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_order(order.clone(), None, None, false)
            .unwrap();
        let core = ExecutionClientCore::new(
            trader_id,
            ClientId::from("TESTER-001"),
            *MATCHENGINE_VENUE,
            OmsType::Netting,
            account_id,
            AccountType::Margin,
            None,
            cache,
        );
        let config = DemoClientConfig::new(
            VenueConfig {
                rest_url: format!("http://{addr}"),
                ws_url: "ws://127.0.0.1:1".into(),
                target: "btcusdt-perp".into(),
                user_id: 6,
            },
            true,
            true,
        );
        let http = DemoHttpClient::new(&format!("http://{addr}"), "btcusdt-perp", 6).unwrap();
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            trader_id,
            account_id,
            AccountType::Margin,
            None,
        );
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        emitter.set_sender(sender);
        let state = Arc::new(Mutex::new(ExecutionState {
            base_currency: Some(Currency::from("BTC")),
            quote_currency: Some(Currency::from("USDT")),
            ..Default::default()
        }));
        state.lock().unwrap().orders.insert(
            client_order_id,
            OrderContext {
                order,
                client_order_id,
                venue_order_id: Some(venue_order_id),
                intent_id: None,
                amend_intent_id: None,
                current_price: dec!(100),
                current_quantity: dec!(0.0100),
                filled_quantity: dec!(0.0006),
                accepted: true,
                pending_amend: false,
                amend_token: 0,
                amend_base_sequence: None,
                last_event_id: None,
                updated_at: Instant::now(),
            },
        );
        let client = DemoExecutionClient {
            core,
            config,
            http,
            emitter,
            state: Arc::clone(&state),
            write_lock: None,
            write_queue: Arc::new(AsyncMutex::new(())),
            shutdown: None,
            poll_task: None,
            stream_task: None,
        };
        let command_id = UUID4::new();
        client
            .modify_order(ModifyOrder::new(
                trader_id,
                Some(ClientId::from("TESTER-001")),
                strategy_id,
                instrument_id,
                client_order_id,
                Some(venue_order_id),
                None,
                Some(Price::from("101.00")),
                None,
                command_id,
                get_atomic_clock_realtime().get_time_ns(),
                None,
                None,
            ))
            .unwrap();
        let event = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .expect("modify task should settle promptly")
            .expect("event channel closed");
        match event {
            ExecutionEvent::Order(OrderEventAny::ModifyRejected(event)) => {
                assert_eq!(event.client_order_id, client_order_id);
                assert_eq!(event.causation_id, Some(command_id));
                assert!(event.reason.contains("unresolved"), "{}", event.reason);
            }
            other => panic!("expected ModifyRejected, got {other:?}"),
        }
        assert!(
            !state
                .lock()
                .unwrap()
                .orders
                .get(&client_order_id)
                .unwrap()
                .pending_amend
        );
        server.await.unwrap();
    }

    #[test]
    fn pending_write_response_is_not_a_rejection() {
        let response: WriteResponse = serde_json::from_value(serde_json::json!({
            "schema_version": 3,
            "target": "gbpusd",
            "product": "spot",
            "intent_id": "intent-1",
            "state": "pending_submit",
            "engine_sequence": null,
            "status_url": "/demo/api/orders/intent-1?target=gbpusd",
            "message": "durable"
        }))
        .unwrap();
        assert!(response.is_pending());
        assert_eq!(response.rejection_reason(), None);
        assert_eq!(response.intent_id.as_deref(), Some("intent-1"));
    }

    #[test]
    fn missing_ledger_intent_is_detected_case_insensitively() {
        assert!(missing_ledger_intent(
            "no ledger intent for engine sequence 22137"
        ));
        assert!(missing_ledger_intent(
            "No Ledger Intent for engine sequence 1"
        ));
        assert!(!missing_ledger_intent("target_closed"));
        assert!(!missing_ledger_intent("insufficient balance"));
    }

    #[test]
    fn account_balances_preserve_free_and_locked_values() {
        let balances = account_balances(&AssetsResponse {
            enforced: true,
            ledger: true,
            balances: vec![Balance {
                asset: "USD".into(),
                free: "90.25".into(),
                locked: "9.75".into(),
            }],
        })
        .unwrap();
        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].total.as_decimal(), dec!(100));
        assert_eq!(balances[0].locked.as_decimal(), dec!(9.75));
        assert_eq!(balances[0].free.as_decimal(), dec!(90.25));
    }

    #[test]
    fn account_balances_accept_venue_specific_assets() {
        let balances = account_balances(&AssetsResponse {
            enforced: true,
            ledger: true,
            balances: vec![Balance {
                asset: "SPYI".into(),
                free: "100".into(),
                locked: "0".into(),
            }],
        })
        .unwrap();
        assert_eq!(balances.len(), 1);
        assert_eq!(balances[0].total.as_decimal(), dec!(100));
        assert_eq!(balances[0].currency.code.to_string(), "SPYI");
    }

    #[test]
    fn account_balances_round_without_breaking_the_invariant() {
        let balances = account_balances(&AssetsResponse {
            enforced: true,
            ledger: true,
            balances: vec![Balance {
                asset: "USD".into(),
                free: "999002.605".into(),
                locked: "2.615".into(),
            }],
        })
        .unwrap();
        let balance = &balances[0];
        assert_eq!(balance.total, balance.locked + balance.free);
    }

    #[test]
    fn maker_and_taker_fees_use_the_correct_currency() {
        let event = MatchEvent {
            event_id: Some(EventId {
                log_index: 7,
                ordinal: 0,
            }),
            kind: "fill".into(),
            order_sequence: Some(2),
            counterparty_sequence: Some(1),
            previous_sequence: None,
            side: Some("Buy".into()),
            price: Some("1.3".into()),
            volume: Some("1".into()),
            quote_volume: Some("1.3".into()),
            taker_fee: Some("0.02".into()),
            taker_fee_asset: Some("quote".into()),
            maker_fee: Some("0.01".into()),
            maker_fee_asset: Some("base".into()),
            reason: None,
        };
        let base = Currency::GBP();
        let quote = Currency::USD();
        assert_eq!(
            commission_for_event(&event, LiquiditySide::Maker, base, quote)
                .unwrap()
                .as_decimal(),
            dec!(0.01)
        );
        assert_eq!(
            commission_for_event(&event, LiquiditySide::Taker, base, quote)
                .unwrap()
                .as_decimal(),
            dec!(0.02)
        );
    }

    #[test]
    fn gtd_is_rejected_until_expiry_is_mapped() {
        assert!(time_in_force_name(TimeInForce::Gtd).is_err());
        assert_eq!(time_in_force_name(TimeInForce::Gtc).unwrap(), "GTC");
    }

    #[test]
    fn submit_completion_requires_ledger_binding_done() {
        let intent = |state: &str, submit: &str| OrderIntentResponse {
            intent_id: "intent-1".into(),
            state: state.into(),
            engine_sequence: Some(42),
            cancel_pending: Some(false),
            amend_pending: Some(false),
            submit: Some(submit.into()),
            cancel: None,
            amend: None,
        };
        assert!(!intent_complete(
            &intent("open", "pending"),
            IntentOperation::Submit,
            None
        ));
        assert!(intent_complete(
            &intent("open", "done"),
            IntentOperation::Submit,
            None
        ));
    }

    #[test]
    fn perp_amend_completes_when_the_engine_sequence_changes() {
        let intent = |sequence: u64, amend_pending: bool| OrderIntentResponse {
            intent_id: "intent-1".into(),
            state: "open".into(),
            engine_sequence: Some(sequence),
            cancel_pending: Some(false),
            amend_pending: Some(amend_pending),
            submit: Some("done".into()),
            cancel: None,
            amend: None,
        };
        assert!(!intent_complete(
            &intent(211, false),
            IntentOperation::Amend,
            Some(211)
        ));
        assert!(!intent_complete(
            &intent(212, true),
            IntentOperation::Amend,
            Some(211)
        ));
        assert!(intent_complete(
            &intent(212, false),
            IntentOperation::Amend,
            Some(211)
        ));
    }

    #[test]
    fn spot_amend_waits_for_the_ingestor_to_confirm_and_bind() {
        let intent = |sequence: u64, amend_pending: bool| OrderIntentResponse {
            intent_id: "intent-1".into(),
            state: "open".into(),
            engine_sequence: Some(sequence),
            cancel_pending: Some(false),
            amend_pending: Some(amend_pending),
            submit: Some("done".into()),
            cancel: None,
            amend: Some("done".into()),
        };
        // The dispatcher can mark the outbox done before the ingestor binds the
        // replacement sequence. The still-pending old sequence must not be
        // accepted as a completed amend.
        assert!(!intent_complete(
            &intent(211, true),
            IntentOperation::Amend,
            Some(211)
        ));
        assert!(!intent_complete(
            &intent(212, true),
            IntentOperation::Amend,
            Some(211)
        ));
        assert!(intent_complete(
            &intent(212, false),
            IntentOperation::Amend,
            Some(211)
        ));
        // A same-price volume reduction keeps its sequence.
        assert!(intent_complete(
            &intent(211, false),
            IntentOperation::Amend,
            Some(211)
        ));
    }

    #[test]
    fn settled_write_response_with_sequence_skips_intent_polling() {
        let settled: WriteResponse = serde_json::from_value(serde_json::json!({
            "sequence": 42,
            "events": [],
            "error": null,
            "intent_id": "intent-1",
            "state": "open",
            "status": "NEW"
        }))
        .unwrap();
        assert_eq!(settled_response_sequence(&settled), Some(42));
        let pending: WriteResponse = serde_json::from_value(serde_json::json!({
            "sequence": 42,
            "events": [],
            "error": null,
            "intent_id": "intent-1",
            "state": "pending_amend"
        }))
        .unwrap();
        assert_eq!(settled_response_sequence(&pending), None);
        let rejected: WriteResponse = serde_json::from_value(serde_json::json!({
            "sequence": 42,
            "events": [],
            "error": "amend_rejected",
            "intent_id": "intent-1",
            "state": "open"
        }))
        .unwrap();
        assert_eq!(settled_response_sequence(&rejected), None);
    }

    #[test]
    fn dead_and_quarantined_outbox_states_complete_immediately() {
        let intent =
            |state: &str, submit: Option<&str>, cancel: Option<&str>, amend: Option<&str>| {
                OrderIntentResponse {
                    intent_id: "intent-1".into(),
                    state: state.into(),
                    engine_sequence: None,
                    cancel_pending: Some(false),
                    amend_pending: Some(false),
                    submit: submit.map(str::to_string),
                    cancel: cancel.map(str::to_string),
                    amend: amend.map(str::to_string),
                }
            };
        for (intent, operation) in [
            (
                intent("unknown", Some("dead"), None, None),
                IntentOperation::Submit,
            ),
            (
                intent("unknown", Some("quarantined"), None, None),
                IntentOperation::Submit,
            ),
            (
                intent("open", Some("done"), Some("dead"), None),
                IntentOperation::Cancel,
            ),
            (
                intent("open", Some("done"), Some("quarantined"), None),
                IntentOperation::Cancel,
            ),
            (
                intent("open", Some("done"), None, Some("dead")),
                IntentOperation::Amend,
            ),
            (
                intent("open", Some("done"), None, Some("quarantined")),
                IntentOperation::Amend,
            ),
        ] {
            assert!(intent_complete(&intent, operation, None));
        }
        assert!(!is_failed_order_state("unknown"));
        assert!(is_failed_order_state("rejected"));
        assert!(!is_failed_outbox_state(Some("pending")));
        assert!(!is_failed_outbox_state(Some("done")));
    }

    #[test]
    fn intent_poll_backoff_doubles_to_cap() {
        assert_eq!(next_intent_poll_delay_ms(INTENT_POLL_INITIAL_MS), 100);
        assert_eq!(next_intent_poll_delay_ms(100), 200);
        assert_eq!(next_intent_poll_delay_ms(200), INTENT_POLL_MAX_MS);
        assert_eq!(
            next_intent_poll_delay_ms(INTENT_POLL_MAX_MS),
            INTENT_POLL_MAX_MS
        );
        assert_eq!(next_intent_poll_delay_ms(u64::MAX), INTENT_POLL_MAX_MS);
    }

    #[test]
    fn missing_ledger_intent_covers_perp_orders() {
        assert!(missing_ledger_intent("no perp order for sequence 200"));
        assert!(missing_ledger_intent("no spot order for sequence 7"));
    }

    #[test]
    fn only_not_found_order_status_errors_are_retried() {
        let api = |status: u16, kind: Option<&str>| VenueError::Api {
            status: reqwest::StatusCode::from_u16(status).unwrap(),
            kind: kind.map(ToOwned::to_owned),
            message: "no perp intent".into(),
        };
        assert!(is_transient_intent_not_found(&api(
            404,
            Some("order_not_found")
        )));
        assert!(!is_transient_intent_not_found(&api(
            404,
            Some("perp_instrument_missing")
        )));
        assert!(!is_transient_intent_not_found(&api(
            400,
            Some("order_not_found")
        )));
        assert!(!is_transient_intent_not_found(&api(
            503,
            Some("order_not_found")
        )));
    }

    #[test]
    fn risk_halt_messages_are_retryable_rejections() {
        assert!(is_risk_halt(
            "perp mark is older than 5000 ms, new risk is halted"
        ));
        assert!(is_risk_halt(
            "perp mark is unhealthy, new risk is halted: no fresh index sources"
        ));
        assert!(!is_risk_halt("insufficient balance"));
    }

    #[test]
    fn accept_order_updates_the_stored_context() {
        let client_order_id = ClientOrderId::from("O-TEST-ACCEPT");
        let order = nautilus_model::orders::OrderTestBuilder::new(OrderType::Limit)
            .client_order_id(client_order_id)
            .instrument_id(InstrumentId::from("GBPUSD.MATCHENGINE"))
            .side(OrderSide::Buy)
            .price(Price::from("1.30000"))
            .quantity(Quantity::from("1.00"))
            .build();
        let state = Arc::new(Mutex::new(ExecutionState::default()));
        state.lock().unwrap().orders.insert(
            client_order_id,
            OrderContext {
                order,
                client_order_id,
                venue_order_id: None,
                intent_id: None,
                amend_intent_id: None,
                current_price: dec!(1.3),
                current_quantity: dec!(1),
                filled_quantity: Decimal::ZERO,
                accepted: false,
                pending_amend: false,
                amend_token: 0,
                amend_base_sequence: None,
                last_event_id: None,
                updated_at: Instant::now(),
            },
        );
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            nautilus_model::identifiers::TraderId::from("TESTER-001"),
            AccountId::from("MATCHENGINE-001"),
            AccountType::Cash,
            None,
        );
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        emitter.set_sender(sender);

        DemoExecutionClient::accept_order(&state, &emitter, client_order_id, 42);

        let state = state.lock().unwrap();
        let context = state.orders.get(&client_order_id).unwrap();
        assert!(context.accepted);
        assert_eq!(context.venue_order_id.unwrap().as_str(), "42");
        assert_eq!(state.sequences.get(&42), Some(&client_order_id));
    }

    #[test]
    fn fill_arriving_before_accept_is_replayed_and_closes_the_order() {
        let client_order_id = ClientOrderId::from("O-TEST-IOC-RACE");
        let order = test_order(client_order_id);
        let state = Arc::new(Mutex::new(ExecutionState {
            base_currency: Some(Currency::from("BTC")),
            quote_currency: Some(Currency::from("USDT")),
            ..Default::default()
        }));
        state.lock().unwrap().orders.insert(
            client_order_id,
            OrderContext {
                order,
                client_order_id,
                venue_order_id: None,
                intent_id: None,
                amend_intent_id: None,
                current_price: dec!(100),
                current_quantity: dec!(0.0100),
                filled_quantity: Decimal::ZERO,
                accepted: false,
                pending_amend: false,
                amend_token: 0,
                amend_base_sequence: None,
                last_event_id: None,
                updated_at: Instant::now(),
            },
        );
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            nautilus_model::identifiers::TraderId::from("TESTER-001"),
            AccountId::from("MATCHENGINE-001"),
            AccountType::Margin,
            None,
        );
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        emitter.set_sender(sender);
        let fill: MatchEvent = serde_json::from_value(serde_json::json!({
            "event_id": {"log_index": 50, "ordinal": 0},
            "kind": "fill",
            "order_sequence": 42,
            "side": "Buy",
            "price": "100.00",
            "volume": "0.0100",
            "taker_fee": "0",
            "maker_fee": "0",
            "taker_fee_asset": "quote",
            "maker_fee_asset": "quote"
        }))
        .unwrap();
        process_match_event(&emitter, &state, fill);
        assert!(state.lock().unwrap().orders.contains_key(&client_order_id));
        assert!(!state.lock().unwrap().sequences.contains_key(&42));

        DemoExecutionClient::accept_order(&state, &emitter, client_order_id, 42);

        let state = state.lock().unwrap();
        assert!(!state.orders.contains_key(&client_order_id));
        assert!(!state.sequences.contains_key(&42));
        assert!(state.pending_events.is_empty());
    }

    fn test_order(client_order_id: ClientOrderId) -> OrderAny {
        nautilus_model::orders::OrderTestBuilder::new(OrderType::Limit)
            .client_order_id(client_order_id)
            .instrument_id(InstrumentId::from("BTCUSDT-PERP.MATCHENGINE"))
            .side(OrderSide::Buy)
            .price(Price::from("100.00"))
            .quantity(Quantity::from("0.0100"))
            .build()
    }

    #[test]
    fn live_rejected_amend_keeps_order_context_and_clears_pending_amend() {
        let client_order_id = ClientOrderId::from("O-TEST-REJECT-AMEND");
        let order = test_order(client_order_id);
        let state = Arc::new(Mutex::new(ExecutionState {
            base_currency: Some(Currency::from("BTC")),
            quote_currency: Some(Currency::from("USDT")),
            ..Default::default()
        }));
        state.lock().unwrap().sequences.insert(5, client_order_id);
        state.lock().unwrap().orders.insert(
            client_order_id,
            OrderContext {
                order,
                client_order_id,
                venue_order_id: Some(VenueOrderId::from("5")),
                intent_id: None,
                amend_intent_id: Some("amend-1".into()),
                current_price: dec!(100),
                current_quantity: dec!(0.0100),
                filled_quantity: dec!(0.0001),
                accepted: true,
                pending_amend: true,
                amend_token: 1,
                amend_base_sequence: Some(5),
                last_event_id: None,
                updated_at: Instant::now(),
            },
        );
        let event: MatchEvent = serde_json::from_value(serde_json::json!({
            "event_id": {"log_index": 30, "ordinal": 0},
            "kind": "rejected",
            "order_sequence": 5,
            "reason": "amend_would_cross"
        }))
        .unwrap();
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            nautilus_model::identifiers::TraderId::from("TESTER-001"),
            AccountId::from("MATCHENGINE-001"),
            AccountType::Margin,
            None,
        );
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        emitter.set_sender(sender);

        process_match_event(&emitter, &state, event);

        let state = state.lock().unwrap();
        let context = state
            .orders
            .get(&client_order_id)
            .expect("live order context must be retained");
        assert!(context.accepted);
        assert!(!context.pending_amend);
        assert!(context.amend_intent_id.is_none());
        assert_eq!(state.sequences.get(&5), Some(&client_order_id));
        assert!(is_amend_rejection_reason("amend_would_cross"));
        assert!(is_amend_rejection_reason("AmendWouldCross"));
        assert!(!is_amend_rejection_reason("post_only"));
    }

    #[test]
    fn amended_event_uses_filled_plus_remaining_total_quantity() {
        let client_order_id = ClientOrderId::from("O-TEST-AMEND");
        let order = test_order(client_order_id);
        let state = Arc::new(Mutex::new(ExecutionState {
            base_currency: Some(Currency::from("BTC")),
            quote_currency: Some(Currency::from("USDT")),
            ..Default::default()
        }));
        state.lock().unwrap().sequences.insert(11, client_order_id);
        state.lock().unwrap().orders.insert(
            client_order_id,
            OrderContext {
                order,
                client_order_id,
                venue_order_id: Some(VenueOrderId::from("11")),
                intent_id: None,
                amend_intent_id: Some("intent-1".into()),
                current_price: dec!(100),
                current_quantity: dec!(0.0011),
                filled_quantity: dec!(0.0010),
                accepted: true,
                pending_amend: true,
                amend_token: 1,
                amend_base_sequence: Some(11),
                last_event_id: None,
                updated_at: Instant::now(),
            },
        );
        let event: MatchEvent = serde_json::from_value(serde_json::json!({
            "event_id": {"log_index": 10, "ordinal": 1},
            "kind": "amended",
            "order_sequence": 12,
            "previous_sequence": 11,
            "side": "Buy",
            "price": "101.50",
            "volume": "0.0001"
        }))
        .unwrap();
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            nautilus_model::identifiers::TraderId::from("TESTER-001"),
            AccountId::from("MATCHENGINE-001"),
            AccountType::Margin,
            None,
        );
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        emitter.set_sender(sender);

        process_match_event(&emitter, &state, event);

        let state = state.lock().unwrap();
        let context = state.orders.get(&client_order_id).unwrap();
        assert_eq!(context.current_quantity, dec!(0.0011));
        assert_eq!(context.current_price, dec!(101.5));
        assert_eq!(context.venue_order_id.unwrap().as_str(), "12");
        assert!(!context.pending_amend);
        assert_eq!(state.sequences.get(&12), Some(&client_order_id));
        assert_eq!(state.sequences.get(&11), None);
    }

    #[test]
    fn stale_amended_echo_does_not_clear_newer_pending_amend() {
        let client_order_id = ClientOrderId::from("O-TEST-AMEND-ECHO");
        let order = test_order(client_order_id);
        let state = Arc::new(Mutex::new(ExecutionState {
            base_currency: Some(Currency::from("BTC")),
            quote_currency: Some(Currency::from("USDT")),
            ..Default::default()
        }));
        state.lock().unwrap().sequences.insert(12, client_order_id);
        state.lock().unwrap().orders.insert(
            client_order_id,
            OrderContext {
                order,
                client_order_id,
                venue_order_id: Some(VenueOrderId::from("12")),
                intent_id: None,
                amend_intent_id: Some("intent-2".into()),
                current_price: dec!(101),
                current_quantity: dec!(0.0100),
                filled_quantity: Decimal::ZERO,
                accepted: true,
                pending_amend: true,
                amend_token: 2,
                amend_base_sequence: Some(12),
                last_event_id: None,
                updated_at: Instant::now(),
            },
        );
        let stale_event: MatchEvent = serde_json::from_value(serde_json::json!({
            "event_id": {"log_index": 11, "ordinal": 0},
            "kind": "amended",
            "order_sequence": 12,
            "previous_sequence": 11,
            "side": "Buy",
            "price": "100.50",
            "volume": "0.0100"
        }))
        .unwrap();
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            nautilus_model::identifiers::TraderId::from("TESTER-001"),
            AccountId::from("MATCHENGINE-001"),
            AccountType::Margin,
            None,
        );
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        emitter.set_sender(sender);

        process_match_event(&emitter, &state, stale_event);

        {
            let state = state.lock().unwrap();
            let context = state.orders.get(&client_order_id).unwrap();
            assert!(context.pending_amend);
            assert_eq!(context.amend_token, 2);
            assert_eq!(context.amend_intent_id.as_deref(), Some("intent-2"));
            assert_eq!(context.amend_base_sequence, Some(12));
            assert_eq!(context.current_price, dec!(101));
        }

        let current_event: MatchEvent = serde_json::from_value(serde_json::json!({
            "event_id": {"log_index": 12, "ordinal": 0},
            "kind": "amended",
            "order_sequence": 13,
            "previous_sequence": 12,
            "side": "Buy",
            "price": "101.50",
            "volume": "0.0090"
        }))
        .unwrap();
        process_match_event(&emitter, &state, current_event);
        let state = state.lock().unwrap();
        let context = state.orders.get(&client_order_id).unwrap();
        assert!(!context.pending_amend);
        assert_eq!(context.current_price, dec!(101.5));
        assert_eq!(state.sequences.get(&13), Some(&client_order_id));
    }

    #[test]
    fn fill_widens_tracked_quantity_before_an_unexpected_overfill() {
        let client_order_id = ClientOrderId::from("O-TEST-OVERFILL");
        let order = test_order(client_order_id);
        let mut state = ExecutionState {
            base_currency: Some(Currency::from("BTC")),
            quote_currency: Some(Currency::from("USDT")),
            ..Default::default()
        };
        state.sequences.insert(5, client_order_id);
        state.orders.insert(
            client_order_id,
            OrderContext {
                order,
                client_order_id,
                venue_order_id: Some(VenueOrderId::from("5")),
                intent_id: None,
                amend_intent_id: None,
                current_price: dec!(100),
                current_quantity: dec!(0.0100),
                filled_quantity: dec!(0.0080),
                accepted: true,
                pending_amend: false,
                amend_token: 0,
                amend_base_sequence: None,
                last_event_id: None,
                updated_at: Instant::now(),
            },
        );
        let event: MatchEvent = serde_json::from_value(serde_json::json!({
            "event_id": {"log_index": 20, "ordinal": 0},
            "kind": "fill",
            "order_sequence": 5,
            "counterparty_sequence": 6,
            "side": "Buy",
            "price": "100.00",
            "volume": "0.0050",
            "taker_fee": "0",
            "maker_fee": "0",
            "taker_fee_asset": "quote",
            "maker_fee_asset": "quote"
        }))
        .unwrap();
        let actions = fill_action(
            &mut state,
            &event,
            EventId {
                log_index: 20,
                ordinal: 0,
            },
            5,
            LiquiditySide::Maker,
        );
        assert_eq!(actions.len(), 2);
        match &actions[0] {
            ExecutionAction::Updated(_, _, quantity, _) => {
                assert_eq!(quantity.as_decimal(), dec!(0.0130));
            }
            _ => panic!("expected updated action first"),
        }
        match &actions[1] {
            ExecutionAction::Filled { quantity, .. } => {
                assert_eq!(quantity.as_decimal(), dec!(0.0050));
            }
            _ => panic!("expected filled action second"),
        }
        assert!(!state.orders.contains_key(&client_order_id));
        assert!(!state.sequences.contains_key(&5));
    }

    #[test]
    fn event_page_advances_cursor_monotonically_and_skips_replays() {
        let state = Arc::new(Mutex::new(ExecutionState::default()));
        state.lock().unwrap().cursor = SharedEventCursor::new(Some(EventId {
            log_index: 10,
            ordinal: 1,
        }));
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            nautilus_model::identifiers::TraderId::from("TESTER-001"),
            AccountId::from("MATCHENGINE-001"),
            AccountType::Cash,
            None,
        );
        let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
        emitter.set_sender(sender);
        let page: EventsResponse = serde_json::from_value(serde_json::json!({
            "events": [
                {"event_id": {"log_index": 10, "ordinal": 1}, "kind": "rested", "order_sequence": 1},
                {"event_id": {"log_index": 11, "ordinal": 0}, "kind": "rested", "order_sequence": 2}
            ],
            "next_after": {"log_index": 11, "ordinal": 0},
            "oldest_event_id": {"log_index": 1, "ordinal": 0},
            "last_event_id": {"log_index": 11, "ordinal": 0},
            "has_more": false
        }))
        .unwrap();
        assert_eq!(process_event_page(&emitter, &state, &page), 1);
        assert_eq!(
            state.lock().unwrap().cursor.get(),
            Some(EventId {
                log_index: 11,
                ordinal: 0
            })
        );
        assert_eq!(process_event_page(&emitter, &state, &page), 0);
        let older: EventsResponse = serde_json::from_value(serde_json::json!({
            "events": [],
            "next_after": {"log_index": 9, "ordinal": 0},
            "oldest_event_id": {"log_index": 1, "ordinal": 0},
            "last_event_id": {"log_index": 9, "ordinal": 0},
            "has_more": false
        }))
        .unwrap();
        process_event_page(&emitter, &state, &older);
        assert_eq!(
            state.lock().unwrap().cursor.get(),
            Some(EventId {
                log_index: 11,
                ordinal: 0
            })
        );
    }
    #[test]
    fn cancelled_event_with_missing_fill_emits_fill_before_cancel() {
        let client_order_id = ClientOrderId::from("O-TEST-CANCEL-FILL");
        let order = test_order(client_order_id);
        let state = Arc::new(Mutex::new(ExecutionState {
            base_currency: Some(Currency::from("BTC")),
            quote_currency: Some(Currency::from("USDT")),
            ..Default::default()
        }));
        state.lock().unwrap().sequences.insert(42, client_order_id);
        state.lock().unwrap().orders.insert(
            client_order_id,
            OrderContext {
                order,
                client_order_id,
                venue_order_id: Some(VenueOrderId::from("42")),
                intent_id: None,
                amend_intent_id: None,
                current_price: dec!(100),
                current_quantity: dec!(0.0100),
                filled_quantity: dec!(0),
                accepted: true,
                pending_amend: false,
                amend_token: 0,
                amend_base_sequence: None,
                last_event_id: None,
                updated_at: Instant::now(),
            },
        );
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            nautilus_model::identifiers::TraderId::from("TESTER-001"),
            AccountId::from("MATCHENGINE-001"),
            AccountType::Margin,
            None,
        );
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        emitter.set_sender(sender);
        let cancelled: MatchEvent = serde_json::from_value(serde_json::json!({
            "event_id": {"log_index": 60, "ordinal": 1},
            "kind": "cancelled",
            "order_sequence": 42,
            "side": "Sell",
            "price": "100.00",
            "volume": "0.0050"
        }))
        .unwrap();
        process_match_event(&emitter, &state, cancelled);
        assert!(!state.lock().unwrap().orders.contains_key(&client_order_id));
        assert!(!state.lock().unwrap().sequences.contains_key(&42));

        let first = receiver.try_recv().unwrap();
        match first {
            ExecutionEvent::Order(OrderEventAny::Filled(fill)) => {
                assert_eq!(fill.last_qty.as_decimal(), dec!(0.0050));
                assert_eq!(fill.last_px.as_decimal(), dec!(100));
            }
            other => panic!("expected synthetic fill first, got {other:?}"),
        }
        let second = receiver.try_recv().unwrap();
        assert!(matches!(
            second,
            ExecutionEvent::Order(OrderEventAny::Canceled(_))
        ));
    }

    #[test]
    fn terminal_remainder_infers_missing_ioc_fills() {
        // Sell 0.001 with 0.0005 unexecuted remainder and no tracked fill yet.
        assert_eq!(
            missing_fill_quantity(dec!(0.001), dec!(0), dec!(0.0005)),
            dec!(0.0005)
        );
        // Already accounted fill is not duplicated.
        assert_eq!(
            missing_fill_quantity(dec!(0.001), dec!(0.0005), dec!(0.0005)),
            dec!(0)
        );
        // Full cancel with no fills has nothing to synthesize.
        assert_eq!(
            missing_fill_quantity(dec!(0.001), dec!(0), dec!(0.001)),
            dec!(0)
        );
    }

    #[test]
    fn explicit_submit_rejections_are_only_4xx_or_risk_halts() {
        let api = |status: u16, message: &str| VenueError::Api {
            status: reqwest::StatusCode::from_u16(status).unwrap(),
            kind: None,
            message: message.into(),
        };
        assert!(explicit_submit_rejection(&api(400, "insufficient balance")).is_some());
        assert!(
            explicit_submit_rejection(&api(400, "perp mark is unhealthy, new risk is halted"))
                .is_some()
        );
        assert!(explicit_submit_rejection(&api(500, "internal error")).is_none());
        assert!(explicit_submit_rejection(&api(504, "gateway timeout")).is_none());
        let api_400 = api(400, "duplicate client key");
        assert!(is_duplicate_client_key(&api_400));
        assert!(!is_duplicate_client_key(&api(500, "duplicate")));
    }

    #[test]
    fn submit_lookup_outcomes_distinguish_rejection_acceptance_and_ambiguity() {
        let row =
            |value: serde_json::Value| -> OpenOrderRow { serde_json::from_value(value).unwrap() };
        let rejected = submit_outcome_from_row(row(serde_json::json!({
            "orderId": 0,
            "status": "REJECTED",
            "side": "SELL",
            "price": "51.10",
            "origQty": "10"
        })));
        assert!(matches!(rejected, SubmitOutcome::Rejected(_)));

        let accepted = submit_outcome_from_row(row(serde_json::json!({
            "orderId": 42,
            "clientOrderId": "O-TEST-1",
            "status": "NEW",
            "side": "SELL",
            "price": "51.10",
            "origQty": "10"
        })));
        assert!(matches!(accepted, SubmitOutcome::Order(_)));

        let ambiguous = submit_outcome_from_row(row(serde_json::json!({
            "orderId": 0,
            "status": "PENDING_NEW",
            "side": "BUY",
            "price": "51.00",
            "origQty": "10"
        })));
        assert!(matches!(ambiguous, SubmitOutcome::Unresolved(_)));
    }

    #[tokio::test]
    async fn ambiguous_submit_reconciles_by_client_id_instead_of_rejecting() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for index in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = vec![0u8; 16_384];
                let _ = stream.read(&mut buffer).await.unwrap();
                let response = if index == 0 {
                    let body = r#"{"code":-1,"kind":"internal_error","msg":"temporary failure"}"#;
                    format!(
                        "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else {
                    let body = r#"{
                        "symbol":"SPYIUSD",
                        "orderId":77,
                        "clientOrderId":"O-TEST-RECONCILE",
                        "origClientOrderId":"O-TEST-RECONCILE",
                        "price":"51.06",
                        "origQty":"10",
                        "executedQty":"0",
                        "status":"NEW",
                        "side":"BUY",
                        "time":1,
                        "updateTime":1,
                        "type":"LIMIT_MAKER"
                    }"#;
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                };
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let client = DemoHttpClient::new(&format!("http://{addr}"), "spyiusd", 1000).unwrap();
        let request = NewLimitOrder {
            side: "Buy".into(),
            price: "51.06".into(),
            volume: "10".into(),
            client_order_id: "O-TEST-RECONCILE".into(),
            tif: "GTC".into(),
            post_only: true,
            reduce_only: false,
            leverage: None,
            maker_fee_rate: "0".into(),
            taker_fee_rate: "0".into(),
            wait_ms: None,
        };
        let outcome = place_limit_with_reconcile(&client, request, false).await;
        match outcome {
            SubmitOutcome::Order(row) => {
                assert_eq!(row.order_id, Some(77));
                assert_eq!(row.status.as_deref(), Some("NEW"));
            }
            _ => panic!("ambiguous submit should reconcile to the venue order"),
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn unresolved_submission_closes_after_two_venue_not_found_lookups() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = vec![0u8; 16_384];
                let _ = stream.read(&mut buffer).await.unwrap();
                let body = r#"{"error":{"code":-2011,"kind":"order_not_found","message":"Unknown order sent."}}"#;
                let response = format!(
                    "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let client = DemoHttpClient::new(&format!("http://{addr}"), "btcusdt-perp", 6).unwrap();
        let client_order_id = ClientOrderId::from("O-TEST-UNRESOLVED");
        let order = test_order(client_order_id);
        let state = Arc::new(Mutex::new(ExecutionState {
            base_currency: Some(Currency::from("BTC")),
            quote_currency: Some(Currency::from("USDT")),
            ..Default::default()
        }));
        state.lock().unwrap().orders.insert(
            client_order_id,
            OrderContext {
                order,
                client_order_id,
                venue_order_id: None,
                intent_id: None,
                amend_intent_id: None,
                current_price: dec!(100),
                current_quantity: dec!(0.0100),
                filled_quantity: Decimal::ZERO,
                accepted: false,
                pending_amend: false,
                amend_token: 0,
                amend_base_sequence: None,
                last_event_id: None,
                updated_at: Instant::now() - Duration::from_secs(40),
            },
        );
        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            nautilus_model::identifiers::TraderId::from("TESTER-001"),
            AccountId::from("MATCHENGINE-001"),
            AccountType::Margin,
            None,
        );
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        emitter.set_sender(sender);

        reconcile_unresolved_submissions(&client, &emitter, &state, true).await;
        assert!(state.lock().unwrap().orders.contains_key(&client_order_id));
        assert!(receiver.try_recv().is_err());

        reconcile_unresolved_submissions(&client, &emitter, &state, true).await;
        assert!(!state.lock().unwrap().orders.contains_key(&client_order_id));
        match receiver.try_recv().unwrap() {
            ExecutionEvent::Order(OrderEventAny::Canceled(event)) => {
                assert_eq!(event.client_order_id, client_order_id);
            }
            other => panic!("expected canceled event, got {other:?}"),
        }
        server.await.unwrap();
    }

    #[test]
    fn maker_cleanup_scoping_ignores_simulator_legacy_terminal_and_pending_cancel_orders() {
        let desk = |client_id: Option<&str>, status: Option<&str>| DeskOrder {
            order: crate::venue::model::EngineOrder {
                live: "Limit".into(),
                side: "Buy".into(),
                price: "1.25".into(),
                volume: "1".into(),
                sequence: 1,
                tif: None,
                volume_unit: String::new(),
                post_only: true,
                owner_id: Some(1000),
                requested_volume: None,
                requested_volume_unit: None,
                timestamp: None,
            },
            status: status.map(ToOwned::to_owned),
            client_order_id: client_id.map(ToOwned::to_owned),
        };
        assert!(is_live_maker_desk_order(
            &desk(Some("O-20261229-005631-001-001-1"), Some("NEW")),
            Some("001")
        ));
        assert!(!is_live_maker_desk_order(
            &desk(Some("O-20261229-005631-001-002-1"), Some("NEW")),
            Some("001")
        ));
        assert!(is_live_maker_desk_order(
            &desk(Some("O-20261229-005631-001-002-1"), Some("NEW")),
            Some("002")
        ));
        assert!(!is_live_maker_desk_order(
            &desk(Some("trade-sim-spot-1-1"), Some("NEW")),
            Some("001")
        ));
        assert!(!is_live_maker_desk_order(
            &desk(Some("seq-19"), Some("NEW")),
            Some("001")
        ));
        assert!(!is_live_maker_desk_order(
            &desk(Some("O-20261229-005631-001-001-1"), Some("FILLED")),
            Some("001")
        ));
        assert!(!is_live_maker_desk_order(
            &desk(Some("O-20261229-005631-001-001-1"), Some("PENDING_CANCEL")),
            Some("001")
        ));
    }
}
