use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Result, bail};
use async_trait::async_trait;
use nautilus_common::{
    clients::ExecutionClient,
    live::{runner::get_exec_event_sender, sender::EventSender},
    messages::{
        ExecutionEvent,
        execution::{
            CancelAllOrders, CancelOrder, GenerateFillReports, GenerateOrderStatusReport,
            GenerateOrderStatusReports, GeneratePositionStatusReports, ModifyOrder, QueryAccount,
            QueryOrder, SubmitOrder,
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
use tokio::{sync::watch, task::JoinHandle};

use super::{MATCHENGINE_VENUE, config::DemoClientConfig};
use crate::venue::{
    http::{DemoHttpClient, VenueError},
    model::{AssetsResponse, DeskOrder, EventId, MatchEvent, NewLimitOrder, OrderIntentResponse},
};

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
    last_event_id: Option<EventId>,
}

#[derive(Default)]
struct ExecutionState {
    orders: HashMap<ClientOrderId, OrderContext>,
    sequences: HashMap<u64, ClientOrderId>,
    /// Engine sequences confirmed by an `amended` venue event.
    applied_amends: HashSet<u64>,
    cursor: Option<EventId>,
    last_account_json: Option<String>,
    base_currency: Option<Currency>,
    quote_currency: Option<Currency>,
}

pub struct DemoExecutionClient {
    core: ExecutionClientCore,
    config: DemoClientConfig,
    http: DemoHttpClient,
    emitter: ExecutionEventEmitter,
    state: SharedState,
    shutdown: Option<watch::Sender<bool>>,
    poll_task: Option<JoinHandle<()>>,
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
        Ok(Self {
            core,
            config,
            http,
            emitter,
            state: Arc::new(Mutex::new(ExecutionState::default())),
            shutdown: None,
            poll_task: None,
        })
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
        self.core.set_disconnected();
    }

    async fn refresh_account(
        http: DemoHttpClient,
        emitter: ExecutionEventEmitter,
        state: SharedState,
    ) -> Result<()> {
        let assets = http.assets().await?;
        let fingerprint = serde_json::to_string(&assets)?;
        {
            let state = state.lock().expect("execution state poisoned");
            if state.last_account_json.as_deref() == Some(fingerprint.as_str()) {
                return Ok(());
            }
        }
        let balances = account_balances(&assets)?;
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
            let context = context.clone();
            state.sequences.insert(sequence, client_order_id);
            context
        };
        emitter.emit_order_accepted(
            &context.order,
            VenueOrderId::from(sequence.to_string()),
            get_atomic_clock_realtime().get_time_ns(),
        );
    }

    async fn submit_order_task(
        http: DemoHttpClient,
        emitter: ExecutionEventEmitter,
        state: SharedState,
        context: OrderContext,
    ) -> Result<()> {
        let client_order_id = context.client_order_id;
        let request = NewLimitOrder {
            side: order_side_name(context.order.order_side())?.to_string(),
            price: context.current_price.to_string(),
            volume: context.current_quantity.to_string(),
            client_order_id: client_order_id.to_string(),
            tif: time_in_force_name(context.order.time_in_force())?.to_string(),
            post_only: context.order.is_post_only(),
            maker_fee_rate: "0".to_string(),
            taker_fee_rate: "0".to_string(),
        };

        let response = match http.place_limit(request).await {
            Ok(response) => response,
            Err(VenueError::Api {
                status, message, ..
            }) if status.is_client_error() || is_risk_halt(&message) => {
                Self::reject_submit(&state, &emitter, client_order_id, &message);
                return Ok(());
            }
            Err(error) => {
                log::warn!(
                    "ambiguous submit outcome for {client_order_id}: {error}; awaiting intent/event recovery"
                );
                return Ok(());
            }
        };

        if let Some(reason) = response.rejection_reason()
            && !response.is_pending()
        {
            Self::reject_submit(&state, &emitter, client_order_id, &reason);
            return Ok(());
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
                match wait_for_intent(&http, intent_id, IntentOperation::Submit, None).await {
                    Ok(intent) => Some(intent),
                    Err(error) => {
                        log::warn!("unable to poll submit intent {intent_id}: {error}");
                        None
                    }
                }
            }
            None => None,
        };

        if let Some(intent) = &intent
            && (matches!(intent.state.as_str(), "rejected" | "failed" | "error")
                || matches!(
                    intent.submit.as_deref(),
                    Some("rejected" | "failed" | "error")
                ))
        {
            Self::reject_submit(&state, &emitter, client_order_id, &intent.state);
            return Ok(());
        }

        let sequence = intent
            .and_then(|intent| intent.engine_sequence)
            .or(response.sequence);
        if let Some(sequence) = sequence {
            Self::accept_order(&state, &emitter, client_order_id, sequence);
        } else {
            log::warn!("submit for {client_order_id} has no engine sequence yet: {response:?}");
        }
        Ok(())
    }

    async fn cancel_order_task(
        http: DemoHttpClient,
        emitter: ExecutionEventEmitter,
        state: SharedState,
        order: OrderAny,
        venue_order_id: VenueOrderId,
        causation_id: UUID4,
    ) -> Result<()> {
        let client_order_id = order.client_order_id();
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
            let context = state.orders.get(&client_order_id);
            (
                order_side_name(
                    context.map_or(order.order_side(), |context| context.order.order_side()),
                )?
                .to_string(),
                context
                    .map(|context| context.current_price)
                    .or_else(|| order.price().map(|price| price.as_decimal()))
                    .unwrap_or_default()
                    .to_string(),
                context.and_then(|context| context.venue_order_id),
            )
        };
        let venue_order_id = latest_venue_order_id.unwrap_or(venue_order_id);
        let response = match http
            .cancel(
                &side,
                &price,
                venue_order_id.as_str().parse()?,
                format!("mm-cancel-{}", UUID4::new()),
            )
            .await
        {
            Ok(response) => response,
            Err(VenueError::Api { message, .. }) if missing_ledger_intent(&message) => {
                forget_vanished_order(&state, &emitter, &order, venue_order_id, &message);
                schedule_orphan_cleanup(http.clone(), Arc::clone(&state), &side, &price);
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
                log::warn!("ambiguous cancel outcome for {client_order_id}: {error}");
                return Ok(());
            }
        };

        if let Some(reason) = response.rejection_reason()
            && !response.is_pending()
        {
            if missing_ledger_intent(&reason) {
                forget_vanished_order(&state, &emitter, &order, venue_order_id, &reason);
                schedule_orphan_cleanup(http.clone(), Arc::clone(&state), &side, &price);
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
                Err(error) => log::warn!("unable to poll cancel intent {intent_id}: {error}"),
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
        self.state.lock().expect("execution state poisoned").cursor = None;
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
            let mut state = self.state.lock().expect("execution state poisoned");
            state.base_currency = Some(Currency::from(
                venue_state.symbol.config.base_asset.code.as_str(),
            ));
            state.quote_currency = Some(Currency::from(
                venue_state.symbol.config.quote_asset.code.as_str(),
            ));
        }

        let events = self.http.events(None, 1).await?;
        self.state.lock().expect("execution state poisoned").cursor = events.last_event_id;

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        self.poll_task = Some(tokio::spawn(poll_execution_state(
            self.http.clone(),
            self.emitter.clone(),
            Arc::clone(&self.state),
            self.config.trading_enabled,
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
            last_event_id: None,
        };
        self.state
            .lock()
            .expect("execution state poisoned")
            .orders
            .insert(cmd.client_order_id, context.clone());
        self.emitter.emit_order_submitted(&order);
        self.spawn_task(
            "submit_order",
            Self::submit_order_task(
                self.http.clone(),
                self.emitter.clone(),
                Arc::clone(&self.state),
                context,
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
        self.spawn_task(
            "cancel_order",
            Self::cancel_order_task(
                self.http.clone(),
                self.emitter.clone(),
                Arc::clone(&self.state),
                order,
                venue_order_id,
                cmd.command_id,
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
        self.spawn_task("cancel_all_orders", async move {
            for context in orders {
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
                let (price, latest_venue_order_id) = {
                    let state = state.lock().expect("execution state poisoned");
                    state
                        .orders
                        .get(&context.client_order_id)
                        .map_or((context.current_price, context.venue_order_id), |context| {
                            (context.current_price, context.venue_order_id)
                        })
                };
                let venue_order_id = latest_venue_order_id.unwrap_or(venue_order_id);
                let response = http
                    .cancel(
                        order_side_name(context.order.order_side())?,
                        &price.to_string(),
                        venue_order_id.as_str().parse()?,
                        format!("mm-cancel-all-{}", UUID4::new()),
                    )
                    .await;
                match response {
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

        let http = self.http.clone();
        let emitter = self.emitter.clone();
        let state = Arc::clone(&self.state);
        self.spawn_task("modify_order", async move {
            let current_price = state
                .lock()
                .expect("execution state poisoned")
                .orders
                .get(&cmd.client_order_id)
                .map(|context| context.current_price)
                .or_else(|| order.price().map(|price| price.as_decimal()))
                .unwrap_or_default();
            // The venue assigns a fresh engine sequence on every accepted
            // amend; always target the latest one rather than the sequence
            // captured in the original command.
            let latest_venue_order_id = {
                let state = state.lock().expect("execution state poisoned");
                state
                    .orders
                    .get(&cmd.client_order_id)
                    .and_then(|context| context.venue_order_id)
                    .unwrap_or(venue_order_id)
            };
            if let Some(context) = state
                .lock()
                .expect("execution state poisoned")
                .orders
                .get_mut(&cmd.client_order_id)
            {
                context.pending_amend = true;
                context.amend_intent_id = None;
            }
            let response = http
                .amend(
                    order_side_name(order.order_side())?,
                    &current_price.to_string(),
                    latest_venue_order_id.as_str().parse()?,
                    cmd.price.map(|price| price.as_decimal().to_string()),
                    cmd.quantity
                        .map(|quantity| quantity.as_decimal().to_string()),
                    format!("mm-amend-{}", UUID4::new()),
                )
                .await;
            let pending_intent_id = match &response {
                // The venue may answer `202 pending_amend`; the intent ID is
                // still valid and must be polled until the amend completes,
                // because the resting order only gets its new engine
                // sequence at that point.
                Ok(response) if response.rejection_reason().is_none() => response.intent_id.clone(),
                _ => None,
            };
            if let Some(intent_id) = pending_intent_id.as_deref() {
                let mut state = state.lock().expect("execution state poisoned");
                if let Some(context) = state.orders.get_mut(&cmd.client_order_id) {
                    context.amend_intent_id = Some(intent_id.to_string());
                }
            }
            let intent = match pending_intent_id.as_deref() {
                Some(intent_id) => {
                    let previous_sequence = latest_venue_order_id.as_str().parse().ok();
                    wait_for_intent(&http, intent_id, IntentOperation::Amend, previous_sequence)
                        .await
                        .ok()
                }
                None => None,
            };
            let requested_price = cmd
                .price
                .unwrap_or_else(|| Price::from(current_price.to_string().as_str()));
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
            if let Some(context) = state
                .lock()
                .expect("execution state poisoned")
                .orders
                .get_mut(&cmd.client_order_id)
            {
                context.pending_amend = false;
                context.amend_intent_id = None;
            }
            match response {
                Ok(response) => {
                    if let Some(reason) = response.rejection_reason()
                        && !response.is_pending()
                    {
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
                            );
                        } else {
                            emitter.emit_order_modify_rejected(
                                &order,
                                Some(venue_order_id),
                                &reason,
                                get_atomic_clock_realtime().get_time_ns(),
                                Some(cmd.command_id),
                            );
                        }
                        return Ok(());
                    }
                    if let Some(intent) = &intent
                        && (matches!(intent.state.as_str(), "rejected" | "failed" | "error")
                            || matches!(
                                intent.amend.as_deref(),
                                Some("rejected" | "failed" | "error")
                            ))
                    {
                        emitter.emit_order_modify_rejected(
                            &order,
                            Some(venue_order_id),
                            "amend was rejected by the venue",
                            get_atomic_clock_realtime().get_time_ns(),
                            Some(cmd.command_id),
                        );
                        return Ok(());
                    }
                    let new_sequence = resolved_sequence
                        .or_else(|| intent.as_ref().and_then(|intent| intent.engine_sequence))
                        .or(response.sequence)
                        .unwrap_or(venue_order_id.as_str().parse()?);
                    let new_price = requested_price;
                    let new_quantity = cmd.quantity.unwrap_or_else(|| order.quantity());
                    let new_venue_id = VenueOrderId::from(new_sequence.to_string());
                    {
                        let mut state = state.lock().expect("execution state poisoned");
                        if let Some(context) = state.orders.get_mut(&cmd.client_order_id) {
                            context.current_price = new_price.as_decimal();
                            context.current_quantity = new_quantity.as_decimal();
                            context.venue_order_id = Some(new_venue_id);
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
                        Some(new_price),
                        None,
                        None,
                        get_atomic_clock_realtime().get_time_ns(),
                    );
                }
                Err(VenueError::Api { message, .. }) if missing_ledger_intent(&message) => {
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
                    );
                }
                Err(VenueError::Api { message, .. }) => emitter.emit_order_modify_rejected(
                    &order,
                    Some(venue_order_id),
                    &message,
                    get_atomic_clock_realtime().get_time_ns(),
                    Some(cmd.command_id),
                ),
                Err(error) => log::warn!("ambiguous modify outcome: {error}"),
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
) -> Result<()> {
    if let Some(report) = build_order_status_report(
        http,
        state,
        emitter.account_id(),
        Some(cmd.instrument_id),
        Some(cmd.client_order_id),
        cmd.venue_order_id,
        cmd.ts_init,
    )
    .await?
    {
        emitter.send_order_status_report(report);
    }
    Ok(())
}

async fn build_order_status_report(
    http: DemoHttpClient,
    state: SharedState,
    account_id: AccountId,
    instrument_id: Option<InstrumentId>,
    client_order_id: Option<ClientOrderId>,
    venue_order_id: Option<VenueOrderId>,
    ts_init: UnixNanos,
) -> Result<Option<OrderStatusReport>> {
    let Some(instrument_id) = instrument_id else {
        return Ok(None);
    };
    let sequence = venue_order_id
        .map(|id| id.as_str().parse::<u64>())
        .transpose()?
        .or_else(|| {
            client_order_id.and_then(|client_order_id| {
                state
                    .lock()
                    .expect("execution state poisoned")
                    .orders
                    .get(&client_order_id)
                    .and_then(|context| context.venue_order_id)
                    .and_then(|venue_order_id| venue_order_id.as_str().parse::<u64>().ok())
            })
        });
    let Some(sequence) = sequence else {
        return Ok(None);
    };
    let state_snapshot = http.state(200).await?;
    let Some(desk_order) = state_snapshot
        .orders
        .items
        .iter()
        .find(|item| item.order.sequence == sequence)
    else {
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
    Ok(Some(order_report_from_desk(
        account_id,
        instrument_id,
        client_order_id,
        desk_order,
        context.as_ref(),
        ts_init,
    )?))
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
    let mut report = OrderStatusReport::new(
        account_id,
        instrument_id,
        client_order_id,
        venue_order_id,
        Some(side),
        OrderType::Limit,
        time_in_force,
        OrderStatus::Accepted,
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

fn intent_complete(
    intent: &OrderIntentResponse,
    operation: IntentOperation,
    previous_sequence: Option<u64>,
) -> bool {
    let operation_error = match operation {
        IntentOperation::Submit => matches!(
            intent.submit.as_deref(),
            Some("rejected" | "failed" | "error")
        ),
        IntentOperation::Cancel => matches!(
            intent.cancel.as_deref(),
            Some("rejected" | "failed" | "error")
        ),
        IntentOperation::Amend => matches!(
            intent.amend.as_deref(),
            Some("rejected" | "failed" | "error")
        ),
    };
    if matches!(intent.state.as_str(), "rejected" | "failed" | "error") || operation_error {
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
            // Spot reports `amend: done`; the perpetual ledger leaves `amend`
            // null and instead assigns a fresh engine sequence once the
            // replacement order is bound.
            intent.amend.as_deref() == Some("done")
                || (intent.amend.is_none()
                    && intent.amend_pending == Some(false)
                    && intent
                        .engine_sequence
                        .is_some_and(|sequence| Some(sequence) != previous_sequence))
        }
    }
}

fn missing_ledger_intent(reason: &str) -> bool {
    let reason = reason.to_ascii_lowercase();
    reason.contains("no ledger intent")
        || reason.contains("no perp order")
        || reason.contains("no spot order")
        || reason.contains("no options order")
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
fn schedule_orphan_cleanup(http: DemoHttpClient, state: SharedState, side: &str, price: &str) {
    let side = side.to_string();
    let Ok(price_value) = price.parse::<Decimal>() else {
        return;
    };
    tokio::spawn(async move {
        // Wait for the replacement to become tracked at this level before
        // removing anything, so the fresh order can never be cancelled.
        for _ in 0..12 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let Ok(venue_state) = http.state(10).await else {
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
            let at_level: Vec<_> = venue_state
                .orders
                .items
                .iter()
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
            // User 1 is dedicated to this bot, so remove untracked orders on
            // the same side within 0.5% of the affected level.
            let tolerance = price_value * Decimal::new(5, 3);
            let orphans: Vec<_> = venue_state
                .orders
                .items
                .iter()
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

async fn wait_for_intent(
    http: &DemoHttpClient,
    intent_id: &str,
    operation: IntentOperation,
    previous_sequence: Option<u64>,
) -> Result<OrderIntentResponse> {
    for _ in 0..300 {
        let intent = http.order_intent(intent_id).await?;
        if intent_complete(&intent, operation, previous_sequence) {
            return Ok(intent);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("intent {intent_id} did not complete within 30 seconds")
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
        tokio::time::sleep(Duration::from_millis(50)).await;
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
        if let Ok(state) = http.state(20).await {
            let sequences: Vec<u64> = state
                .orders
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
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    None
}

async fn poll_execution_state(
    http: DemoHttpClient,
    emitter: ExecutionEventEmitter,
    state: SharedState,
    sweep_orphans: bool,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut event_interval = tokio::time::interval(Duration::from_millis(250));
    let mut account_interval = tokio::time::interval(Duration::from_secs(1));
    let mut orphan_interval = tokio::time::interval(Duration::from_secs(30));
    event_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    account_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    orphan_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow() {
                    return;
                }
            }
            _ = orphan_interval.tick(), if sweep_orphans => {
                if let Err(error) = sweep_untracked_orders(http.clone(), Arc::clone(&state)).await {
                    log::debug!("orphan sweep failed: {error}");
                }
            }
            _ = account_interval.tick() => {
                if let Err(error) = DemoExecutionClient::refresh_account(
                    http.clone(),
                    emitter.clone(),
                    Arc::clone(&state),
                )
                .await
                {
                    log::warn!("account refresh failed: {error}");
                }
            }
            _ = event_interval.tick() => {
                let cursor = state.lock().expect("execution state poisoned").cursor;
                match http.events(cursor, 500).await {
                    Ok(response) => {
                        if let Some(oldest) = response.oldest_event_id
                            && cursor.is_some_and(|cursor| oldest > cursor)
                        {
                            log::warn!("event retention advanced past cursor; replaying retained events");
                        }
                        for event in response.events {
                            process_match_event(&emitter, &state, event);
                        }
                        if let Some(next) = response.next_after {
                            state.lock().expect("execution state poisoned").cursor = Some(next);
                        }
                    }
                    Err(error) => log::warn!("event polling failed: {error}"),
                }
            }
        }
    }
}

async fn sweep_untracked_orders(http: DemoHttpClient, state: SharedState) -> Result<()> {
    let venue_state = http.state(50).await?;
    let tracked: HashSet<u64> = {
        let state = state.lock().expect("execution state poisoned");
        state.sequences.keys().copied().collect()
    };
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64);
    let mut cancelled = 0;
    for desk_order in venue_state.orders.items {
        let order = &desk_order.order;
        if tracked.contains(&order.sequence) {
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

fn process_match_event(emitter: &ExecutionEventEmitter, state: &SharedState, event: MatchEvent) {
    let Some(event_id) = event.event_id else {
        return;
    };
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
                if let Some(sequence) = sequence
                    && let Some(action) =
                        fill_action(&mut state, &event, event_id, sequence, liquidity_side)
                {
                    actions.push(action);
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
            let Some(client_order_id) = state.sequences.get(&sequence).copied() else {
                return;
            };
            let Some(context) = state.orders.get_mut(&client_order_id) else {
                return;
            };
            if context.last_event_id == Some(event_id) {
                return;
            }
            context.last_event_id = Some(event_id);
            let order = context.order.clone();
            let venue_order_id = context.venue_order_id;
            let terminal = matches!(event.kind.as_str(), "cancelled" | "expired" | "rejected");
            let action = match event.kind.as_str() {
                "rested" if !context.accepted => {
                    context.accepted = true;
                    venue_order_id.map(|id| ExecutionAction::Accepted(order, id))
                }
                "rested" => None,
                "amended" => venue_order_id.map(|id| {
                    ExecutionAction::Updated(
                        order,
                        id,
                        Quantity::from(event.volume.clone().unwrap_or_default().as_str()),
                        event.price.map(|price| Price::from(price.as_str())),
                    )
                }),
                "cancelled" => Some(ExecutionAction::Canceled(order, venue_order_id)),
                "expired" => Some(ExecutionAction::Expired(order, venue_order_id)),
                "rejected" => Some(ExecutionAction::Rejected(
                    order,
                    event
                        .reason
                        .unwrap_or_else(|| "venue rejected order".to_string()),
                )),
                _ => None,
            };
            if terminal {
                state.orders.remove(&client_order_id);
                state.sequences.remove(&sequence);
            }
            action.into_iter().collect()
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
) -> Option<ExecutionAction> {
    let Some(client_order_id) = state.sequences.get(&sequence).copied() else {
        log::debug!("fill ignored: no client mapping for sequence {sequence}");
        return None;
    };
    let base_currency = state.base_currency.unwrap_or(Currency::GBP());
    let quote_currency = state.quote_currency.unwrap_or(Currency::USD());
    let Some(context) = state.orders.get_mut(&client_order_id) else {
        log::debug!("fill ignored: no order context for {client_order_id}");
        return None;
    };
    if context.last_event_id == Some(event_id) {
        log::debug!("fill ignored: duplicate event {event_id:?} for {client_order_id}");
        return None;
    }
    context.last_event_id = Some(event_id);
    let Some(venue_order_id) = context.venue_order_id else {
        log::debug!("fill ignored: no venue order ID for {client_order_id}");
        return None;
    };
    let Some(volume) = event.volume.clone() else {
        log::debug!("fill ignored: no volume for {client_order_id}");
        return None;
    };
    let Some(raw_price) = event.price.clone() else {
        log::debug!("fill ignored: no price for {client_order_id}");
        return None;
    };
    let quantity = Quantity::from(volume.as_str());
    let price = Price::from(raw_price.as_str());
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
    if terminal {
        state.orders.remove(&client_order_id);
        state.sequences.remove(&sequence);
    }
    Some(action)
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
            let currency = Currency::from(balance.asset.as_str());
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
    use pretty_assertions::assert_eq;
    use rust_decimal_macros::dec;

    use super::*;
    use crate::venue::model::{Balance, WriteResponse};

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
    fn missing_ledger_intent_covers_perp_orders() {
        assert!(missing_ledger_intent("no perp order for sequence 200"));
        assert!(missing_ledger_intent("no spot order for sequence 7"));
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
                last_event_id: None,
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
}
