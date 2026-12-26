# 2026-12-26 private WebSocket adaptation and HA verification

Adapts the liquidity-rs market makers to consume private WebSocket updates as
their primary account/order/fill source while retaining REST fallback and
reconciliation for high availability.

## What changed

### Shared private stream module

New `src/venue/private_ws.rs`:

- Desk stream worker `/api/v1/private/stream?target=…&user_id=…[&after_log_index=…&after_ordinal=…]`
  for spot, perpetual and delivery.
- Options stream worker `/private/stream?target=options&listenKey=…[&afterSeq=…]`
  with listen-key create/keepalive/rotation through
  `/options/v1/private/listen-key`.
- Parses `SNAPSHOT`, `assets`, user-scoped `events`, normalized order updates,
  `ACCOUNT_UPDATE`, `OVERVIEW_PATCH`, `RESYNC`, errors and `listenKeyExpired`.
- Reconnect loop with bounded exponential backoff (250 ms → 30 s), cursor /
  sequence resume, Ping/Pong liveness (15 s ping, 45 s timeout), clean shutdown,
  and no log/secret leakage of listen keys.
- Shared event/sequence cursors and `StreamHealth` flags for consumers.

### Spot/perpetual execution adapter (`src/adapter/execution.rs`)

- Replaced the 250 ms REST `/demo/api/events` poll and 1 s `/demo/api/assets`
  poll with the private desk stream.
- Events pages feed the existing `process_match_event` path; cursor advances
  monotonically and duplicate/replayed event ids are skipped before application.
- `assets`/`SNAPSHOT` frames update Nautilus account state; account REST
  reconciliation runs every 10 s while connected and every 1 s while degraded.
- REST event reconciliation runs every 1 s while connected (bounded fallback
  for the known spot private-event loss bug) and every 250 ms while degraded.
- `RESYNC trimmed` immediately forces REST catch-up and an orphan sweep; the
  periodic 30 s orphan sweep and intent polling remain.
- `wait_for_intent`/amend event waits reduced from 50 ms to 2 ms polling so
  write-path bind confirmation no longer adds tens of milliseconds of sleep.
- The periodic 2 s perp venue-position REST sync remains as a safety
  reconciliation.

### Options engine (`src/options/engine.rs`)

- Options private stream is started before startup and keeps an in-memory
  `OptionsLiveCache` of account collateral, positions and open orders from
  `SNAPSHOT` + `OVERVIEW_PATCH`.
- `sync_overview` uses the private cache while the stream is healthy and
  falls back to REST `/options/v1/overview` when degraded; periodic REST
  reconciliation still runs every `OPTIONS_RECONCILE_EVERY` cycles.
- `reconcile_all` and expiring-order checks use private open orders when
  available, with REST `/options/v1/orders` fallback.
- Stale/replayed patches (`seq <= current`) are ignored; `RESYNC`, transport
  loss, task failure or listen-key expiry marks the cache unhealthy so REST
  fallback engages until a fresh `SNAPSHOT`.
- Private worker/consumer tasks are supervised: if either exits unexpectedly,
  the next cycle restarts both.
- Added SIGTERM handling in addition to Ctrl-C so graceful shutdown cancels
  strategy quotes under the supervisor.

### Delivery futures engine (`src/delivery/engine.rs`)

- Per-target private desk stream now supplies `ACCOUNT_UPDATE` (positions,
  available/held, mark) and normalized order updates (terminal/fill cleanup).
- Per-target public `/md/ws` stream now supplies `bookTicker`, `trade` and
  `markPrice@1s` updates; `DELIVERY_WS_URL` can override the derived public URL.
- A shared `DeliveryTargetLive` cache holds the latest state; normal cycles use
  the WS cache, while periodic REST `/api/v1/state` reconciliation runs every
  `DELIVERY_RECONCILE_EVERY` cycles.
- Order cache is updated locally on place/amend/cancel and by private
  normalised updates so reconciliation does not re-place or orphan tracked
  orders between REST snapshots.
- Stream loss, `RESYNC`, task exit or `force_reconcile` switches the target back
  to per-cycle REST state polling; reconnect triggers a REST refresh before
  returning to the WS cache.
- Dead stream tasks are reaped/restarted by `sync_target_streams`; shutdown
  stops streams before the final venue sweep.

### Unchanged intentionally

`trade_sim` remains a BFF-only REST volume simulator by design; it was not
changed to avoid altering simulator behavior during this adaptation.

## Failure and recovery behavior

| Failure | Behavior |
|---|---|
| Private/public WS unavailable at startup | Exponential reconnect backoff; engine runs from REST polling immediately (spot/perp event poll 250 ms, account poll 1 s, delivery full state each cycle, options REST overview/open-orders). |
| Mid-stream disconnect | Worker emits `Disconnected`, engine marks WS degraded and enables REST fallback; reconnect resumes from shared event cursor / options `seq`. |
| Reconnect after gap / trimmed retention | Desk `resync trimmed` resets cursor, triggers immediate REST event catch-up and orphan sweep; delivery forces REST state reconcile. Options `RESYNC` waits for a fresh `SNAPSHOT` while using REST fallback. |
| Options listen-key expiry | Server `listenKeyExpired` frame marks cache unhealthy; worker creates a fresh key on reconnect after backoff; keepalive `PUT` refreshes the key every 20 min on long sessions. |
| BFF failover / restart | Disconnect is detected; REST fallback keeps quoting/reconciliation alive; reconnection starts from cursor/seq and snapshot. |
| Splits/duplicate events | Execution cursor filters events `<=` cursor and per-order event ids dedupe; options stale `seq <= cache.seq` patches ignored; delivery applies normalized order updates and periodically reconciles from REST. |
| Worker task panic/exit | Options and delivery detect finished tasks and restart them; execution keeps operating through its REST fallback and surfaces the degraded state in logs. |
| Graceful stop | Spot/perp and delivery cancel strategy orders; options now handles SIGTERM and cancels quotes before exit; private tasks are shut down. |

## Verification performed

- `cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test`:
  **110 tests passed** (including new parsers, cursor monotonicity/dedupe,
  options cache snapshot/patch regression, delivery private+market state
  updates, reconnect backoff/URL tests).
- Live smoke (trading disabled): spot, options and delivery connected their
  private streams and processed snapshots/updates; spot with an unreachable
  `DEMO_WS_URL=ws://127.0.0.1:9/md/ws` stayed operational with exponential
  reconnect and REST fallback.
- Live options trading smoke on user 4: placed 4 quotes, private
  `OVERVIEW_PATCH` updates showed collateral/held changing
  (`49,989.75/0` → `17,847.77/32,141.97`), SIGINT shutdown cancelled all 4
  quotes, user 4 open orders returned to 0.
- Live perp trading smoke on user 2 / `ethusdt-perp` (trade_sim paused):
  private desk connected, batch placed 4 orders, private events drove
  OrderAccepted/OrderUpdated within ~10 ms, SIGTERM shutdown cancelled all
  orders, user 2 open orders returned to 0.
- Full live bots restarted under `scripts/supervise-bots.sh` with new
  binaries:
  - spot/perp: private desk WS connected for `gbpusd` / `btcusdt-perp`,
  - delivery: private desk + public market data WS connected for each
    BTC/ETH quarterly target (including `btcusd-270326`, `ethusd-270326`),
  - options: private WS connected and `options private state synced` logs,
  - active ladders remained populated (spot 10, perp 10, delivery 8–9 per
    target, options 28–34) with no warnings/errors after restart,
  - `trade_sim` restarted/resumed; user-2 stale order sweeps returned 0 open
    orders across all products.
- No exchange source code was modified. Exchange API bugs/enhancements are
  reported in:
  - `/Users/raymond/src/matchengine-raft/reports/2026-12-26-private-ws-spot-order-event-race.md`
  - `/Users/raymond/src/matchengine-raft/reports/2026-12-26-private-ws-api-enhancements.md`
