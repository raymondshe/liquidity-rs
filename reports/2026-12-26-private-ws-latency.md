# 2026-12-26 private WebSocket update latency check

Follow-up to `2026-12-26-mm-api-latency.md`: does consuming private WebSocket
updates make client-observed latency better than REST polling?

Raw data: `reports/2026-12-26-private-ws-latency-raw.json`
Script: `scripts/bench_private_ws_latency.py`

Run timestamp: **2026-12-26T02:45:42Z**. Exchange-side spot WS bug found during
this run: `/Users/raymond/src/matchengine-raft/reports/2026-12-26-private-ws-spot-order-event-race.md`.

## Environment caveat

The venue was updated between the earlier HTTP benchmark (`0.0.41-batch1`) and
this check:

- `quick-orders` image: `matchengine-order-system:0.0.41-latency2`
  (two replicas during the run; HPA scaled 1 → 2 at 02:44:59Z).
- Ledgers: `0.0.41-fast1` (spot/perp/delivery/options).
- Probe user: `user_id=2`, with `trade_sim` paused via `SIGSTOP` for the whole
  run and resumed afterwards. Active makers stayed running.
- `quick-orders` REST state/book reads now measured ~1–3 ms in spot checks, so
  REST write baselines here are far faster than the earlier report. Do not mix
  the old `0.0.41-batch1` numbers with this table.

## Method

- One private WebSocket per product for probe user 2:
  - spot: `/api/v1/private/stream?target=gbpusd&listenKey=…`
  - perp: `/api/v1/private/stream?target=btcusdt-perp&listenKey=…`
  - delivery: `/api/v1/private/stream?target=btcusd-270326&listenKey=…`
  - options: `/private/stream?target=QQQ-270212-670-C&listenKey=…`
- 30 place→amend→cancel cycles per product with far-from-market post-only
  orders, unique prices and client order ids.
- Each action measured on the same order from the same start timestamp:
  - HTTP: REST response time; for async spot/perp place, also effective bind by
    polling `/api/v1/orders/{intent_id}` every **1 ms** on a separate keep-alive
    connection (best-case REST polling, no backoff).
  - WS: arrival time of the normalized order event / options patch (spot
    `executionReport`, perp/delivery `ORDER_TRADE_UPDATE`, options
    `OVERVIEW_PATCH`/`ORDER_TRADE_UPDATE`).
  - Options also recorded first pending patch and terminal completion
    (`amend="Done"` patch; `CANCELED` order update) because REST amend/cancel
    returns `202 Pending` immediately.
- Account/asset updates were sampled separately (5 cycles spot/perp/delivery;
  all 30 options cycles include `ACCOUNT_UPDATE` in the private stream).
- Percentiles are nearest-rank on recorded samples; missing WS events are
  excluded from latency percentiles and counted separately.

## Order-event latency (ms, n=30)

`WS−HTTP` is the paired difference on the same cycle (negative = WS arrives
before the REST completion).

### Spot (`gbpusd`)

| Operation | HTTP p50 / p95 | Effective HTTP p50 / p95 | WS p50 / p95 | WS−HTTP p50 / p95 | WS missing |
|---|---:|---:|---:|---:|---:|
| place | 2.62 / 7.83 | 10.82 / 17.68 (1 ms poll) | 9.65 / 14.19 | -1.57 / +0.03 | **3 / 30** |
| amend | 11.18 / 17.93 | same | 8.12 / 13.29 | -3.19 / -0.21 | **1 / 30** |
| cancel | 11.43 / 16.22 | same | 7.31 / 11.30 | -3.89 / -1.41 | 0 / 30 |

Spot caveats: of the 27 delivered resting frames, only **5 had the submitted
`clientOrderId`**; **22 carried `"0"`** because the private normalizer fell back
to a cached full-book lookup that lacks the ledger client id. Missing resting
events mean the normalized order update and the user-scoped raw `events` frame
were both absent. This is tracked in the exchange bug report linked above.

### Perpetual (`btcusdt-perp`)

| Operation | HTTP p50 / p95 | Effective HTTP p50 / p95 | WS p50 / p95 | WS−HTTP p50 / p95 | WS missing |
|---|---:|---:|---:|---:|---:|
| place | 1.83 / 8.93 | 8.17 / 25.74 (1 ms poll) | 8.12 / 23.56 | -0.61 / +2.96 | 0 / 30 |
| amend | 9.71 / 18.66 | same | 9.36 / 16.44 | -0.69 / +2.91 | 0 / 30 |
| cancel | 10.69 / 21.11 | same | 6.45 / 18.52 | -3.04 / -0.82 | 0 / 30 |

All 30 per-order events preserved the submitted client order id. Cancel has a
clear WS median win (~4 ms); place/amend are near parity and WS can be a few
ms slower in the tail.

### Delivery (`btcusd-270326`, HTTP includes `wait_ms=1000`)

| Operation | HTTP p50 / p95 | WS p50 / p95 | WS−HTTP p50 / p95 | WS missing |
|---|---:|---:|---:|---:|
| place | 10.43 / 16.86 | 10.28 / 15.01 | -0.65 / +2.80 | 0 / 30 |
| amend | 11.58 / 17.50 | 10.65 / 14.97 | -0.90 / +0.55 | 0 / 30 |
| cancel | 10.71 / 16.81 | 7.01 / 10.40 | -3.76 / -0.95 | 0 / 30 |

Reliable, client ids preserved, modest median gain on cancel; not a large
change on place/amend.

### Options (`QQQ-270212-670-C`)

REST place uses the production `wait_ms=500` and returns the bound order;
REST amend/cancel return `202 Pending`; WS emits an `OVERVIEW_PATCH` with the
changed order/account, followed by `ORDER_TRADE_UPDATE`/`ACCOUNT_UPDATE`/
`GREEK_UPDATE`.

| Operation | HTTP p50 / p95 | WS first update p50 / p95 | WS terminal/complete p50 / p95 | WS−HTTP (first) p50 / p95 | WS missing |
|---|---:|---:|---:|---:|---:|
| place | 14.26 / 39.13 (bound) | **4.75 / 12.25** | **4.75 / 12.25** | **-9.42 / -5.75** | 0 / 30 |
| amend | 4.39 / 49.09 (`202 Pending`) | 3.70 / 27.13 | 11.80 / 76.03 (`amend=Done`) | -0.18 / +1.10 | 0 / 30 |
| cancel | 4.85 / 9.62 (`202 Pending`) | 5.08 / 10.37 | 12.05 / 28.32 (`CANCELED`) | +0.09 / +1.63 | 0 / 30 |

Options is where private push materially helps: the first WS patch reports the
new order **~9.4 ms earlier at p50 (~5.8 ms at p95) than the HTTP bound place
wait**. For amend/cancel the HTTP response is only a pending acknowledgement,
while the WS stream delivers the terminal `amend=Done` / `CANCELED` state at
p50 ~12 ms (old REST poll-based settle was measured at 135 ms p50 on the
earlier deployment). However options amend completion still has a heavy tail
(p95 **76 ms**, max **115 ms**), so it is not an HFT-smooth guarantee.

## Account / asset updates

These are the same private socket but separate state frames:

| Product | Update | n | p50 | p95 | max |
|---|---|---:|---:|---:|---:|
| spot | `assets` after place | 5 | 11.0 | 15.5 | 15.5 |
| spot | `assets` after cancel | 5 | 286.1 | 2010.3 | 2010.3 |
| perp | `ACCOUNT_UPDATE` after place | 5 | 161.4 | 163.2 | 163.2 |
| perp | `ACCOUNT_UPDATE` after cancel | 5 | 158.7 | 160.4 | 160.4 |
| delivery | `ACCOUNT_UPDATE` after place | 5 | 178.4 | 247.5 | 247.5 |
| delivery | `ACCOUNT_UPDATE` after cancel | 5 | 159.9 | 308.7 | 308.7 |
| options | `ACCOUNT_UPDATE` after place | 30 | 4.76 | 12.34 | 18.58 |
| options | `ACCOUNT_UPDATE` after amend | 30 | 3.75 | 28.03 | 54.64 |
| options | `ACCOUNT_UPDATE` after cancel | 30 | 5.21 | 10.49 | 24.03 |

Interpretation:

- **Perp/delivery `ACCOUNT_UPDATE` is deliberately delayed ~160 ms**: the BFF
  watcher spawns the account refresh after a 150 ms sleep so the ledger
  ingestor can catch up (`order_system/src/event_hub.rs`). With current REST
  state reads at ~1–3 ms, this WS account frame is ~50–100× slower than
  polling REST. It is unsuitable for tight inventory/margin reactions.
- **Spot `assets`** is a coalesced, level-triggered push backed by an adaptive
  poll (1 s minimum interval; up to 5 s idle). A fast place→cancel can collapse
  into one unchanged snapshot or arrive near the 2 s test timeout. It is not a
  per-event balance stream.
- **Options `ACCOUNT_UPDATE`** is carried with the patch and is fast/consistent
  (p50 ~4–5 ms), matching the order patch.

## Initial subscription / reconnect behavior

Fresh connections can carry a snapshot and/or historical tail before live
updates:

| Product | Frames at connect | Bytes | Notes |
|---|---:|---:|---|
| spot | 23 | 163,492 | snapshot + assets + resync + historical events |
| perp | 4 | 7,055 | snapshot + assets + resync + events (no recent user tail in this run) |
| delivery | 5 | 4,543 | snapshot + assets + resync + events |
| options | 1 | 64,813 | `SNAPSHOT` (bounded recent orders/account) |

With recent user activity (for example right after `trade_sim` pause), fresh
subscription delivered up to ~300–500 replay frames / ~0.2–0.5 MB before live frames.
Clients should hydrate from a snapshot/cursor and ignore/dedupe historical
frames rather than treating reconnect bursts as live updates.

## HFT / maker implications

1. **Private WebSocket is read-only push.** It cannot reduce the server-side
   cost of placing/amending/cancelling orders; those remain HTTP requests.
   On the current `latency2`/`fast1` deployment the REST write path is already
   ~2–14 ms p50, and WS order push only shaves roughly **0.4–3.9 ms p50** for
   spot/perp/delivery order updates (with occasional WS tails a few ms slower
   than HTTP).
2. **Best fit: options and fill/notification consumption.** Options WS gives a
   genuine ~9 ms p50 improvement in seeing a new resting order and gives
   terminal amend/cancel state without REST polling. Perp/delivery/options
   order events are reliable and preserve client order IDs.
3. **Spot WS cannot be trusted as-is for order-entry correlation.** Resting
   updates are lost intermittently (3/30 here; 5/10 in an earlier short run)
   and delivered resting frames usually have `clientOrderId="0"`. Until the
   exchange fixes the ledger-bind/full-book race, spot clients must treat REST
   status/state as authoritative and may need to correlate by engine sequence.
4. **Do not use perp/delivery `ACCOUNT_UPDATE` or spot `assets` for tight
   risk/inventory loops.** Use order events to update local fills/inventory,
   reconcile with REST state/assets on a slower cadence, and keep perp/delivery
   account snapshots on REST when low latency is needed (currently ~1–3 ms).
5. **Still not HFT-grade overall.** Even with WS push, order events are
   ~5–14 ms p50 and tens of ms in the tail (options amend-done p95 76 ms,
   perp/delivery place/amend p95 ~14–25 ms). WS improves polling efficiency and
   notification latency, but the venue is not a sub-millisecond trading path.

## Cleanup / live state

- All user-2 probe orders were cancelled and confirmed gone after the run:
  spot `0`, perp `0`, delivery `0`, options `0` open.
- `trade_sim` was resumed; all makers remained active.
- No Rust source was changed for this check; only the benchmark script and
  reports were added.

## Reproduce

```sh
python3 -m py_compile scripts/bench_private_ws_latency.py

PID=$(pgrep -f 'target/debug/trade_sim')
kill -STOP "$PID"
trap 'kill -CONT "$PID" 2>/dev/null || true' EXIT

python3 scripts/bench_private_ws_latency.py \
  --products spot,perp,delivery,options \
  --iterations 30 --account-samples 5 \
  --out reports/2026-12-26-private-ws-latency-raw.json

kill -CONT "$PID"
trap - EXIT
```
