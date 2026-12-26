//! Resilient private WebSocket streams for order, fill and account updates.
//!
//! Two protocols are supported:
//! * the desk stream (`/api/v1/private/stream?target=...&user_id=...`) used by
//!   spot, perpetual and delivery targets; it carries assets, user-scoped match
//!   event pages, normalized order updates and perp/delivery `ACCOUNT_UPDATE`
//!   frames;
//! * the options stream (`/private/stream?target=options&listenKey=...`) which
//!   carries a bounded `SNAPSHOT` and incremental `OVERVIEW_PATCH` frames.
//!
//! Both workers own their reconnect loop: cursor/sequence resume, listen-key
//! creation/keepalive for options, Ping/Pong liveness detection, bounded
//! exponential backoff and graceful shutdown. Consumers remain responsible for
//! processing events in order and for REST reconciliation/fallback when the
//! stream is disconnected or resynced.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client as HttpClient;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::tungstenite::Message;
use url::Url;

use crate::options::model::{AccountView, OrderEntry, PositionEntry};
use crate::venue::model::{AssetsResponse, EventId, EventsResponse};

const PING_INTERVAL: Duration = Duration::from_secs(15);
const LIVENESS_TIMEOUT: Duration = Duration::from_secs(45);
const LISTEN_KEY_KEEPALIVE: Duration = Duration::from_secs(20 * 60);
const INITIAL_BACKOFF_MS: u64 = 250;
const MAX_BACKOFF_MS: u64 = 30_000;

/// Cursor shared between the private-stream worker and the execution/state
/// consumer. The consumer advances it only after processing a page.
#[derive(Clone, Debug, Default)]
pub struct SharedEventCursor(Arc<Mutex<Option<EventId>>>);

impl SharedEventCursor {
    pub fn new(cursor: Option<EventId>) -> Self {
        Self(Arc::new(Mutex::new(cursor)))
    }

    pub fn get(&self) -> Option<EventId> {
        *self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn set(&self, cursor: Option<EventId>) {
        *self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = cursor;
    }
}

/// Options ledger sequence cursor shared between stream worker and consumer.
#[derive(Clone, Debug, Default)]
pub struct SharedSeqCursor(Arc<AtomicU64>);

impl SharedSeqCursor {
    pub fn new(seq: u64) -> Self {
        Self(Arc::new(AtomicU64::new(seq)))
    }

    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    pub fn set(&self, seq: u64) {
        self.0.fetch_max(seq, Ordering::AcqRel);
    }
}

/// Connection state flag kept by the worker for the consumer/fallback logic.
#[derive(Clone, Debug, Default)]
pub struct StreamHealth(Arc<AtomicBool>);

impl StreamHealth {
    pub fn is_connected(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    fn set(&self, connected: bool) {
        self.0.store(connected, Ordering::Release);
    }
}

#[derive(Clone, Debug)]
pub struct OrderUpdate {
    pub sequence: Option<u64>,
    pub previous_sequence: Option<u64>,
    pub remaining: Option<Decimal>,
    pub status: Option<String>,
    pub kind: Option<String>,
    pub exchange_event: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct AccountPosition {
    #[serde(default, rename = "s")]
    pub symbol: Option<String>,
    #[serde(default, rename = "i")]
    pub instrument: Option<u32>,
    #[serde(default, rename = "pa")]
    pub size: Option<Value>,
}

impl AccountPosition {
    pub fn size_decimal(&self) -> Option<Decimal> {
        self.size.as_ref().and_then(value_decimal)
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct AccountUpdate {
    #[serde(default)]
    pub acct: Option<AccountTotals>,
    #[serde(default, rename = "a")]
    pub body: Option<AccountBody>,
    #[serde(default)]
    pub mark: Option<Value>,
    #[serde(default)]
    pub u: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct AccountTotals {
    #[serde(default)]
    pub available: Option<Value>,
    #[serde(default)]
    pub held: Option<Value>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct AccountBody {
    #[serde(default, rename = "P")]
    pub positions: Vec<AccountPosition>,
    #[serde(default, rename = "B")]
    pub balances: Vec<Value>,
}

impl AccountUpdate {
    pub fn available(&self) -> Option<Decimal> {
        if let Some(acct) = &self.acct
            && let Some(value) = acct.available.as_ref().and_then(value_decimal)
        {
            return Some(value);
        }
        self.body
            .as_ref()
            .and_then(|body| body.balances.first())
            .and_then(|balance| balance.get("cw"))
            .and_then(value_decimal)
    }

    pub fn held(&self) -> Option<Decimal> {
        if let Some(acct) = &self.acct
            && let Some(value) = acct.held.as_ref().and_then(value_decimal)
        {
            return Some(value);
        }
        let balance = self.body.as_ref()?.balances.first()?;
        let total = balance.get("wb").and_then(value_decimal)?;
        let available = balance.get("cw").and_then(value_decimal)?;
        Some((total - available).max(Decimal::ZERO))
    }

    pub fn positions(&self) -> &[AccountPosition] {
        self.body
            .as_ref()
            .map_or(&[], |body| body.positions.as_slice())
    }
}

fn value_decimal(value: &Value) -> Option<Decimal> {
    value
        .as_str()
        .map(str::to_string)
        .or_else(|| value.as_i64().map(|value| value.to_string()))
        .and_then(|text| text.trim().parse::<Decimal>().ok())
}

#[derive(Clone, Debug)]
pub enum DeskPrivateEvent {
    Connected,
    Assets(AssetsResponse),
    Events(EventsResponse),
    OrderUpdate(OrderUpdate),
    AccountUpdate(AccountUpdate),
    Resync { reason: String },
    Disconnected(String),
}

#[derive(Clone, Debug, Deserialize)]
pub struct OptionsOverviewFields {
    #[serde(default)]
    pub account: Option<AccountView>,
    #[serde(default)]
    pub orders: Vec<OrderEntry>,
    #[serde(default)]
    pub positions: Vec<PositionEntry>,
    #[serde(default)]
    pub seq: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct OptionsSnapshotFrame {
    #[serde(rename = "e")]
    pub event: String,
    #[serde(flatten)]
    pub overview: OptionsOverviewFields,
}

#[derive(Clone, Debug, Deserialize)]
pub struct OptionsPatchFrame {
    #[serde(rename = "e")]
    pub event: String,
    #[serde(default)]
    pub seq: u64,
    #[serde(default)]
    pub account: Option<AccountView>,
    #[serde(default)]
    pub orders: Option<Vec<OrderEntry>>,
    #[serde(default, rename = "removedOrders")]
    pub removed_orders: Vec<String>,
    #[serde(default)]
    pub positions: Option<Vec<PositionEntry>>,
    #[serde(default, rename = "removedPositions")]
    pub removed_positions: Vec<u64>,
}

#[derive(Clone, Debug)]
pub enum OptionsPrivateEvent {
    Connected,
    Snapshot(OptionsOverviewFields),
    Patch(OptionsPatchFrame),
    Resync { seq: u64 },
    ListenKeyExpired,
    Disconnected(String),
}

#[derive(Default, Deserialize)]
struct DeskEnvelope {
    #[serde(rename = "e")]
    event: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    data: Option<Value>,
    #[serde(default)]
    assets: Option<Value>,
    #[serde(default, rename = "o")]
    order: Option<Value>,
    #[serde(default)]
    i: Option<u64>,
    #[serde(default)]
    remaining: Option<Value>,
    #[serde(default, rename = "X")]
    status: Option<String>,
    #[serde(default)]
    k: Option<String>,
    #[serde(default)]
    prev: Option<u64>,
}

fn parse_desk_frame(text: &str) -> Result<Option<DeskPrivateEvent>> {
    let value: Value = serde_json::from_str(text).context("invalid desk WS JSON")?;
    let envelope: DeskEnvelope =
        serde_json::from_value(value.clone()).context("invalid desk WS envelope")?;
    if let Some(event) = envelope.event.as_deref() {
        return match event {
            "SNAPSHOT" => {
                let assets = envelope
                    .assets
                    .filter(|value| !value.is_null())
                    .and_then(|value| serde_json::from_value::<AssetsResponse>(value).ok());
                Ok(assets.map(DeskPrivateEvent::Assets))
            }
            "ACCOUNT_UPDATE" => {
                let update = serde_json::from_value::<AccountUpdate>(value)
                    .context("invalid ACCOUNT_UPDATE frame")?;
                Ok(Some(DeskPrivateEvent::AccountUpdate(update)))
            }
            "executionReport" => Ok(Some(DeskPrivateEvent::OrderUpdate(OrderUpdate {
                sequence: envelope.i,
                previous_sequence: envelope.prev,
                remaining: envelope.remaining.as_ref().and_then(value_decimal),
                status: envelope.status,
                kind: envelope.k,
                exchange_event: "executionReport".to_string(),
            }))),
            "ORDER_TRADE_UPDATE" => {
                let nested = envelope.order.unwrap_or(Value::Null);
                Ok(Some(DeskPrivateEvent::OrderUpdate(OrderUpdate {
                    sequence: nested.get("i").and_then(Value::as_u64).or(envelope.i),
                    previous_sequence: nested.get("prev").and_then(Value::as_u64).or(envelope.prev),
                    remaining: nested.get("remaining").and_then(value_decimal),
                    status: nested
                        .get("X")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                        .or(envelope.status),
                    kind: nested
                        .get("k")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                        .or(envelope.k),
                    exchange_event: "ORDER_TRADE_UPDATE".to_string(),
                })))
            }
            "listenKeyExpired" => Ok(Some(DeskPrivateEvent::Disconnected(
                "listenKeyExpired".to_string(),
            ))),
            _ => Ok(None),
        };
    }
    match (envelope.kind.as_deref(), envelope.data) {
        (Some("assets"), Some(data)) => {
            let assets: AssetsResponse =
                serde_json::from_value(data).context("invalid assets frame")?;
            Ok(Some(DeskPrivateEvent::Assets(assets)))
        }
        (Some("events"), Some(data)) => {
            let events: EventsResponse =
                serde_json::from_value(data).context("invalid events frame")?;
            Ok(Some(DeskPrivateEvent::Events(events)))
        }
        (Some("resync"), data) => {
            let reason = data
                .as_ref()
                .and_then(|data| data.get("reason"))
                .and_then(Value::as_str)
                .unwrap_or("venue resync")
                .to_string();
            Ok(Some(DeskPrivateEvent::Resync { reason }))
        }
        (Some("error"), data) => {
            let message = data
                .and_then(|data| {
                    data.get("error")
                        .and_then(|error| error.get("message"))
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                })
                .unwrap_or_else(|| "private stream error".to_string());
            Ok(Some(DeskPrivateEvent::Disconnected(message)))
        }
        _ => Ok(None),
    }
}

fn parse_options_frame(text: &str) -> Result<Option<OptionsPrivateEvent>> {
    let value: Value = serde_json::from_str(text).context("invalid options WS JSON")?;
    let event = value.get("e").and_then(Value::as_str);
    match event {
        Some("SNAPSHOT") => {
            let frame: OptionsSnapshotFrame =
                serde_json::from_value(value).context("invalid options SNAPSHOT")?;
            Ok(Some(OptionsPrivateEvent::Snapshot(frame.overview)))
        }
        Some("OVERVIEW_PATCH") => {
            let frame: OptionsPatchFrame =
                serde_json::from_value(value).context("invalid OVERVIEW_PATCH")?;
            Ok(Some(OptionsPrivateEvent::Patch(frame)))
        }
        Some("RESYNC") => {
            let seq = value.get("seq").and_then(Value::as_u64).unwrap_or(0);
            Ok(Some(OptionsPrivateEvent::Resync { seq }))
        }
        Some("listenKeyExpired") => Ok(Some(OptionsPrivateEvent::ListenKeyExpired)),
        Some(_) => Ok(None),
        None => Ok(None),
    }
}

/// Converts an HTTP(S) REST URL into the matching WS(S) origin, or normalizes
/// an existing WS(S) URL to its origin.
pub fn ws_root_from_url(raw: &str) -> Result<String> {
    let mut url = Url::parse(raw).with_context(|| format!("invalid venue URL {raw:?}"))?;
    let scheme = match url.scheme() {
        "http" | "ws" => "ws",
        "https" | "wss" => "wss",
        other => bail!("unsupported venue URL scheme {other:?}"),
    };
    url.set_scheme(scheme)
        .map_err(|_| anyhow::anyhow!("unable to switch venue URL scheme"))?;
    url.set_path("");
    url.set_query(None);
    url.set_fragment(None);
    Ok(url.as_str().trim_end_matches('/').to_string())
}

pub fn desk_stream_url(
    ws_root: &str,
    target: &str,
    user_id: u64,
    cursor: Option<EventId>,
) -> String {
    let mut url = format!(
        "{}/api/v1/private/stream?target={}&user_id={}",
        ws_root.trim_end_matches('/'),
        target,
        user_id
    );
    if let Some(cursor) = cursor {
        url.push_str(&format!(
            "&after_log_index={}&after_ordinal={}",
            cursor.log_index, cursor.ordinal
        ));
    }
    url
}

pub fn options_stream_url(
    ws_root: &str,
    target: &str,
    listen_key: &str,
    after_seq: Option<u64>,
) -> String {
    let mut url = format!(
        "{}/private/stream?target={}&listenKey={}",
        ws_root.trim_end_matches('/'),
        target,
        listen_key
    );
    if let Some(seq) = after_seq
        && seq > 0
    {
        url.push_str(&format!("&afterSeq={seq}"));
    }
    url
}

struct ReconnectBackoff {
    delay: Duration,
    max: Duration,
}

impl ReconnectBackoff {
    fn new() -> Self {
        Self {
            delay: Duration::from_millis(INITIAL_BACKOFF_MS),
            max: Duration::from_millis(MAX_BACKOFF_MS),
        }
    }

    fn reset(&mut self) {
        self.delay = Duration::from_millis(INITIAL_BACKOFF_MS);
    }

    fn next(&mut self) -> Duration {
        let current = self.delay;
        let next = current.saturating_mul(2).min(self.max);
        self.delay = next;
        current
    }
}

async fn sleep_or_shutdown(delay: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        changed = shutdown.changed() => changed.is_ok() && *shutdown.borrow(),
        _ = tokio::time::sleep(delay) => false,
    }
}

/// Runs the desk private stream until shutdown, forwarding parsed events.
///
/// The worker reconnects automatically with the shared cursor for replay.
/// When the server reports a trimmed/unavailable replay window the consumer
/// receives [`DeskPrivateEvent::Resync`] and should perform REST catch-up.
pub async fn run_desk_private_stream(
    ws_root: String,
    target: String,
    user_id: u64,
    cursor: SharedEventCursor,
    health: StreamHealth,
    sender: mpsc::Sender<DeskPrivateEvent>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut backoff = ReconnectBackoff::new();
    loop {
        if *shutdown.borrow() {
            return;
        }
        let url = desk_stream_url(&ws_root, &target, user_id, cursor.get());
        match tokio_tungstenite::connect_async(&url).await {
            Ok((mut socket, _)) => {
                log::info!("private desk WebSocket connected target={target} user_id={user_id}");
                health.set(true);
                if sender.send(DeskPrivateEvent::Connected).await.is_err() {
                    health.set(false);
                    return;
                }
                let mut ping = tokio::time::interval(PING_INTERVAL);
                ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
                ping.tick().await;
                let mut last_rx = Instant::now();
                let mut saw_frame = false;
                let connected_at = Instant::now();
                let reason = loop {
                    tokio::select! {
                        changed = shutdown.changed() => {
                            if changed.is_ok() && *shutdown.borrow() {
                                let _ = socket.close(None).await;
                                health.set(false);
                                return;
                            }
                        }
                        _ = ping.tick() => {
                            if last_rx.elapsed() > LIVENESS_TIMEOUT {
                                break "heartbeat timeout".to_string();
                            }
                            if let Err(error) = socket.send(Message::Ping(Vec::new().into())).await {
                                break format!("ping failed: {error}");
                            }
                        }
                        frame = socket.next() => match frame {
                            Some(Ok(Message::Text(text))) => {
                                last_rx = Instant::now();
                                saw_frame = true;
                                match parse_desk_frame(text.as_str()) {
                                    Ok(Some(event)) => {
                                        if sender.send(event).await.is_err() {
                                            health.set(false);
                                            return;
                                        }
                                    }
                                    Ok(None) => {}
                                    Err(error) => log::warn!("invalid private desk frame: {error}"),
                                }
                            }
                            Some(Ok(Message::Ping(payload))) => {
                                last_rx = Instant::now();
                                if let Err(error) = socket.send(Message::Pong(payload)).await {
                                    break format!("pong failed: {error}");
                                }
                            }
                            Some(Ok(Message::Pong(_))) => {
                                last_rx = Instant::now();
                            }
                            Some(Ok(Message::Binary(_))) => {
                                last_rx = Instant::now();
                            }
                            Some(Ok(Message::Close(reason))) => {
                                break format!("server closed: {reason:?}");
                            }
                            Some(Ok(_)) => {}
                            Some(Err(error)) => break format!("socket error: {error}"),
                            None => break "stream ended".to_string(),
                        }
                    }
                };
                health.set(false);
                log::warn!("private desk WebSocket disconnected target={target} reason={reason}");
                if sender
                    .send(DeskPrivateEvent::Disconnected(reason))
                    .await
                    .is_err()
                {
                    return;
                }
                if saw_frame && connected_at.elapsed() >= Duration::from_secs(5) {
                    backoff.reset();
                }
            }
            Err(error) => {
                health.set(false);
                let reason = format!("connect failed: {error}");
                log::warn!("private desk WebSocket unavailable target={target} reason={reason}");
                if sender
                    .send(DeskPrivateEvent::Disconnected(reason))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
        let delay = backoff.next();
        if sleep_or_shutdown(delay, &mut shutdown).await {
            return;
        }
    }
}

async fn create_options_listen_key(
    http: &HttpClient,
    rest_url: &str,
    user_id: u64,
) -> Result<String> {
    let url = format!(
        "{}/options/v1/private/listen-key",
        rest_url.trim_end_matches('/')
    );
    let response = http
        .post(url)
        .json(&serde_json::json!({"userId": user_id}))
        .send()
        .await
        .context("create options listen key")?;
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    if !status.is_success() {
        bail!("create options listen key failed HTTP {status}: {text}");
    }
    let value: Value = serde_json::from_str(&text).context("decode options listen key")?;
    value
        .get("listenKey")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .context("options listen key response missing listenKey")
}

async fn keepalive_options_listen_key(
    http: &HttpClient,
    rest_url: &str,
    user_id: u64,
) -> Result<()> {
    let url = format!(
        "{}/options/v1/private/listen-key?userId={}",
        rest_url.trim_end_matches('/'),
        user_id
    );
    let response = http.put(url).send().await.context("keepalive listen key")?;
    if !response.status().is_success() {
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        bail!("keepalive options listen key HTTP {status}: {text}");
    }
    Ok(())
}

/// Runs the options private stream for one user (the ledger-wide overview,
/// independent of the selected contract), managing listen-key creation,
/// keepalive, cursor replay and reconnect.
pub async fn run_options_private_stream(
    rest_url: String,
    ws_root: String,
    user_id: u64,
    cursor: SharedSeqCursor,
    health: StreamHealth,
    sender: mpsc::Sender<OptionsPrivateEvent>,
    mut shutdown: watch::Receiver<bool>,
) {
    let http = HttpClient::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap_or_else(|_| HttpClient::new());
    let mut backoff = ReconnectBackoff::new();
    let target = "options";

    loop {
        if *shutdown.borrow() {
            return;
        }
        let listen_key = match create_options_listen_key(&http, &rest_url, user_id).await {
            Ok(key) => key,
            Err(error) => {
                health.set(false);
                log::warn!(
                    "options private WebSocket listen key unavailable user_id={user_id}: {error}"
                );
                if sender
                    .send(OptionsPrivateEvent::Disconnected(error.to_string()))
                    .await
                    .is_err()
                {
                    return;
                }
                let delay = backoff.next();
                if sleep_or_shutdown(delay, &mut shutdown).await {
                    return;
                }
                continue;
            }
        };
        let after_seq = Some(cursor.get()).filter(|seq| *seq > 0);
        let url = options_stream_url(&ws_root, target, &listen_key, after_seq);
        match tokio_tungstenite::connect_async(&url).await {
            Ok((mut socket, _)) => {
                log::info!("options private WebSocket connected user_id={user_id}");
                health.set(true);
                if sender.send(OptionsPrivateEvent::Connected).await.is_err() {
                    health.set(false);
                    return;
                }
                let mut ping = tokio::time::interval(PING_INTERVAL);
                ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
                ping.tick().await;
                let mut keepalive = tokio::time::interval(LISTEN_KEY_KEEPALIVE);
                keepalive.set_missed_tick_behavior(MissedTickBehavior::Delay);
                keepalive.tick().await;
                let mut last_rx = Instant::now();
                let mut saw_frame = false;
                let connected_at = Instant::now();
                let reason = loop {
                    tokio::select! {
                        changed = shutdown.changed() => {
                            if changed.is_ok() && *shutdown.borrow() {
                                let _ = socket.close(None).await;
                                health.set(false);
                                return;
                            }
                        }
                        _ = keepalive.tick() => {
                            if let Err(error) = keepalive_options_listen_key(&http, &rest_url, user_id).await {
                                log::debug!(
                                    "options listen-key keepalive failed user_id={user_id}: {error}"
                                );
                            }
                        }
                        _ = ping.tick() => {
                            if last_rx.elapsed() > LIVENESS_TIMEOUT {
                                break "heartbeat timeout".to_string();
                            }
                            if let Err(error) = socket.send(Message::Ping(Vec::new().into())).await {
                                break format!("ping failed: {error}");
                            }
                        }
                        frame = socket.next() => match frame {
                            Some(Ok(Message::Text(text))) => {
                                last_rx = Instant::now();
                                saw_frame = true;
                                match parse_options_frame(text.as_str()) {
                                    Ok(Some(event)) => {
                                        let expired = matches!(event, OptionsPrivateEvent::ListenKeyExpired);
                                        if sender.send(event).await.is_err() {
                                            health.set(false);
                                            return;
                                        }
                                        if expired {
                                            break "listen key expired".to_string();
                                        }
                                    }
                                    Ok(None) => {}
                                    Err(error) => {
                                        log::warn!("invalid options private frame: {error}")
                                    }
                                }
                            }
                            Some(Ok(Message::Ping(payload))) => {
                                last_rx = Instant::now();
                                if let Err(error) = socket.send(Message::Pong(payload)).await {
                                    break format!("pong failed: {error}");
                                }
                            }
                            Some(Ok(Message::Pong(_))) => {
                                last_rx = Instant::now();
                            }
                            Some(Ok(Message::Binary(_))) => {
                                last_rx = Instant::now();
                            }
                            Some(Ok(Message::Close(reason))) => {
                                break format!("server closed: {reason:?}");
                            }
                            Some(Ok(_)) => {}
                            Some(Err(error)) => break format!("socket error: {error}"),
                            None => break "stream ended".to_string(),
                        }
                    }
                };
                health.set(false);
                log::warn!(
                    "options private WebSocket disconnected user_id={user_id} reason={reason}"
                );
                if sender
                    .send(OptionsPrivateEvent::Disconnected(reason))
                    .await
                    .is_err()
                {
                    return;
                }
                if saw_frame && connected_at.elapsed() >= Duration::from_secs(5) {
                    backoff.reset();
                }
            }
            Err(error) => {
                health.set(false);
                let reason = format!("connect failed: {error}");
                log::warn!(
                    "options private WebSocket unavailable user_id={user_id} reason={reason}"
                );
                if sender
                    .send(OptionsPrivateEvent::Disconnected(reason))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
        let delay = backoff.next();
        if sleep_or_shutdown(delay, &mut shutdown).await {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_ws_root_from_http_and_market_data_urls() {
        assert_eq!(
            ws_root_from_url("http://127.0.0.1:8080").unwrap(),
            "ws://127.0.0.1:8080"
        );
        assert_eq!(
            ws_root_from_url("https://venue.example/prefix").unwrap(),
            "wss://venue.example"
        );
        assert_eq!(
            ws_root_from_url("ws://127.0.0.1:8080/md/ws").unwrap(),
            "ws://127.0.0.1:8080"
        );
    }

    #[test]
    fn builds_desk_and_options_urls() {
        assert_eq!(
            desk_stream_url(
                "ws://127.0.0.1:8080",
                "gbpusd",
                1,
                Some(EventId {
                    log_index: 10,
                    ordinal: 2
                })
            ),
            "ws://127.0.0.1:8080/api/v1/private/stream?target=gbpusd&user_id=1&after_log_index=10&after_ordinal=2"
        );
        assert_eq!(
            options_stream_url("ws://127.0.0.1:8080", "options", "key", Some(42)),
            "ws://127.0.0.1:8080/private/stream?target=options&listenKey=key&afterSeq=42"
        );
        assert_eq!(
            options_stream_url("ws://127.0.0.1:8080", "options", "key", Some(0)),
            "ws://127.0.0.1:8080/private/stream?target=options&listenKey=key"
        );
    }

    #[test]
    fn parses_desk_snapshot_assets_events_and_resync() {
        let snapshot = r#"{"e":"SNAPSHOT","target":"gbpusd","user_id":2,"E":1,"assets":{"enforced":true,"ledger":true,"balances":[{"asset":"USD","free":"10","locked":"2"}]}}"#;
        match parse_desk_frame(snapshot).unwrap() {
            Some(DeskPrivateEvent::Assets(assets)) => {
                assert_eq!(assets.balances.len(), 1);
                assert_eq!(assets.balances[0].asset, "USD");
            }
            other => panic!("expected assets, got {other:?}"),
        }
        let assets = r#"{"type":"assets","data":{"enforced":true,"ledger":true,"balances":[]}}"#;
        assert!(matches!(
            parse_desk_frame(assets).unwrap(),
            Some(DeskPrivateEvent::Assets(_))
        ));
        let events = r#"{"type":"events","data":{"events":[{"event_id":{"log_index":10,"ordinal":1},"kind":"rested","order_sequence":7}],"next_after":{"log_index":10,"ordinal":1},"oldest_event_id":{"log_index":1,"ordinal":0},"last_event_id":{"log_index":10,"ordinal":1},"has_more":false}}"#;
        match parse_desk_frame(events).unwrap() {
            Some(DeskPrivateEvent::Events(page)) => {
                assert_eq!(page.events.len(), 1);
                assert_eq!(page.events[0].kind, "rested");
                assert_eq!(page.next_after.unwrap().log_index, 10);
            }
            other => panic!("expected events, got {other:?}"),
        }
        let resync = r#"{"type":"resync","data":{"reason":"trimmed"}}"#;
        match parse_desk_frame(resync).unwrap() {
            Some(DeskPrivateEvent::Resync { reason }) => assert_eq!(reason, "trimmed"),
            other => panic!("expected resync, got {other:?}"),
        }
    }

    #[test]
    fn parses_desk_order_updates_and_account_update() {
        let spot = r#"{"e":"executionReport","S":"BUY","c":"0","clientOrderId":"0","x":"NEW","X":"NEW","k":"rested","i":2271542,"p":"1.285","remaining":"1"}"#;
        match parse_desk_frame(spot).unwrap() {
            Some(DeskPrivateEvent::OrderUpdate(update)) => {
                assert_eq!(update.sequence, Some(2271542));
                assert_eq!(update.remaining, Some(Decimal::ONE));
                assert_eq!(update.kind.as_deref(), Some("rested"));
                assert_eq!(update.exchange_event, "executionReport");
            }
            other => panic!("expected order update, got {other:?}"),
        }
        let perp = r#"{"e":"ORDER_TRADE_UPDATE","o":{"s":"btcusdt-perp","c":"cid","x":"TRADE","X":"FILLED","k":"fill","i":42,"remaining":"0","prev":41}}"#;
        match parse_desk_frame(perp).unwrap() {
            Some(DeskPrivateEvent::OrderUpdate(update)) => {
                assert_eq!(update.sequence, Some(42));
                assert_eq!(update.remaining, Some(Decimal::ZERO));
                assert_eq!(update.status.as_deref(), Some("FILLED"));
                assert_eq!(update.kind.as_deref(), Some("fill"));
                assert_eq!(update.previous_sequence, Some(41));
            }
            other => panic!("expected order update, got {other:?}"),
        }
        let account = r#"{"e":"ACCOUNT_UPDATE","T":1,"u":1,"a":{"m":"ORDER","B":[{"a":"USDT","wb":"100.5","cw":"90.5","bc":0}],"P":[{"s":"btcusdt-perp","pa":"-0.001","ep":"100","i":1}]},"acct":{"available":"90.5","held":"10"}}"#;
        match parse_desk_frame(account).unwrap() {
            Some(DeskPrivateEvent::AccountUpdate(update)) => {
                assert_eq!(update.available(), Some(Decimal::new(905, 1)));
                assert_eq!(update.held(), Some(Decimal::new(10, 0)));
                assert_eq!(update.positions().len(), 1);
                assert_eq!(
                    update.positions()[0].size_decimal(),
                    Some(Decimal::new(-1, 3))
                );
                assert_eq!(update.positions()[0].instrument, Some(1));
            }
            other => panic!("expected account update, got {other:?}"),
        }
    }

    #[test]
    fn parses_options_snapshot_and_patch() {
        let snapshot = r#"{"e":"SNAPSHOT","E":1,"user":2,"asset":7,"account":{"available":"100","held":"10","seq":5},"orders":[],"positions":[],"seq":5}"#;
        match parse_options_frame(snapshot).unwrap() {
            Some(OptionsPrivateEvent::Snapshot(state)) => {
                assert_eq!(state.seq, 5);
                assert_eq!(state.account.unwrap().available, "100");
            }
            other => panic!("expected snapshot, got {other:?}"),
        }
        let patch = r#"{"e":"OVERVIEW_PATCH","E":1,"u":2,"seq":9,"account":{"available":"90","held":"20","seq":9},"orders":[{"order":{"id":"11","contract":5,"state":"Open","side":"Buy","price":"1","volume":"1"}}],"removedOrders":["10"],"positions":[{"position":{"contract":5,"size":"1","entry_price":"1"}}],"removedPositions":[7]}"#;
        match parse_options_frame(patch).unwrap() {
            Some(OptionsPrivateEvent::Patch(patch)) => {
                assert_eq!(patch.seq, 9);
                assert_eq!(patch.orders.unwrap().len(), 1);
                assert_eq!(patch.removed_orders, vec!["10".to_string()]);
                assert_eq!(patch.positions.unwrap().len(), 1);
                assert_eq!(patch.removed_positions, vec![7]);
            }
            other => panic!("expected patch, got {other:?}"),
        }
        assert!(matches!(
            parse_options_frame(r#"{"e":"RESYNC","seq":12}"#).unwrap(),
            Some(OptionsPrivateEvent::Resync { seq: 12 })
        ));
        assert!(matches!(
            parse_options_frame(r#"{"e":"listenKeyExpired"}"#).unwrap(),
            Some(OptionsPrivateEvent::ListenKeyExpired)
        ));
    }

    #[test]
    fn reconnect_backoff_is_bounded() {
        let mut backoff = ReconnectBackoff::new();
        assert_eq!(backoff.next(), Duration::from_millis(250));
        assert_eq!(backoff.next(), Duration::from_millis(500));
        for _ in 0..20 {
            let _ = backoff.next();
        }
        assert_eq!(backoff.next(), Duration::from_millis(30_000));
        backoff.reset();
        assert_eq!(backoff.next(), Duration::from_millis(250));
    }

    #[test]
    fn shared_cursors_advance_monotonically() {
        let event_cursor = SharedEventCursor::default();
        assert_eq!(event_cursor.get(), None);
        let id = EventId {
            log_index: 4,
            ordinal: 0,
        };
        event_cursor.set(Some(id));
        assert_eq!(event_cursor.get(), Some(id));

        let seq_cursor = SharedSeqCursor::default();
        seq_cursor.set(10);
        seq_cursor.set(7);
        assert_eq!(seq_cursor.get(), 10);
        let health = StreamHealth::default();
        assert!(!health.is_connected());
        health.set(true);
        assert!(health.is_connected());
    }
}
