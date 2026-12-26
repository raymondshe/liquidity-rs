# 2026-12-26 local exchange API latency benchmark

Benchmark of the live local venue at `http://127.0.0.1:8080` (OrbStack
`match-quickstart`) for market-making API paths: reads, single-order
place/amend/cancel, and 10-order batch placement for spot, perpetual,
delivery futures and options.

Raw measurements: `reports/2026-12-26-mm-api-latency-raw.json`
Reproduction script: `scripts/bench_mm_latency.py`

Run timestamp: **2026-12-26T00:19:10Z** (JSON mtime ~`00:21:24Z`).

## Executive summary

**Verdict: not HFT-ready on the current HTTP/BFF path.**

- Best-case cached/local reads are sub-2 ms (p50 **0.62–2.08 ms**), but reads
  that reach the engine/ledger or bypass the 1 s cache sit at **~43 ms per
  round trip** and stack: `/api/v1/book` p50 **43.9 ms**,
  `/api/v1/state?fresh=1` (spot) p50 **87.9 ms**,
  `/api/v1/state` (perp) p50 **135.9 ms**, p99 **290.6 ms**.
- Writes return `202 pending_submit` quickly (spot/perp place HTTP p50
  **1.4 ms**), which hides real completion latency. Effective bound placement
  is p50 **10.4 ms** spot and **124.2 ms** perp; amend is p50 **127.5 ms**
  spot, **189.4 ms** perp, **112.8 ms** delivery, **44.3 ms** options.
- Batch placement cuts request count but is not a latency win at the order
  level: all-bound p50 is **142.3 ms** (spot), **517.1 ms** (perp),
  **510.0 ms** (delivery with `wait_ms=1000`), and **130.4 ms** (options,
  including `wait_ms=500`). Perp batch all-bound p95 is **2,223.8 ms**.
- BFF server-side hops show the split: `bff_ledger` median **0.39 ms** (p99
  **5.24 ms**) while `bff_outbox_wait` median **41.9 ms** (p90 **46.1 ms**,
  p99 **100.7 ms**). For spot/perp writes, the outbox wait dominates, not the
  ledger RPC itself.
- Concurrent polling collapses on perp state: 16 workers achieved only
  **48.5 rps** with p50 **325.1 ms** and p99 **580.8 ms**. Spot cached state
  and events tolerated 16 workers much better (**2,445 rps** and **458 rps**).

These numbers are usable for the current slow-tick market makers (which rely
on WebSocket market data and refresh quotes on a much slower cadence), but
they are one to three orders of magnitude short of HFT expectations. A tight
quoting loop must not poll `/api/v1/state` or `/api/v1/book`; it needs push
market data plus local state.

## Environment and method

- Venue: local OrbStack Kubernetes lab, ingress `http://127.0.0.1:8080`;
  `quick-orders` image `matchengine-order-system:0.0.41-batch1`, limit
  `500m` CPU / `256Mi` memory, HPA 1–3 replicas.
- Background load: all makers left running as realistic baseline:
  spot/perp/delivery user 1 with 10 resting orders each, options user 3 with
  27–28 resting orders across 14 contracts.
- Probe identity: dedicated `user_id=2`, with `trade_sim` paused (`SIGSTOP`)
  for the duration of the benchmark and resumed (`SIGCONT`) afterwards.
- Client: Python 3 `httpx`, HTTP/1.1 keep-alive, `perf_counter_ns` around each
  request, plus polling loops for asynchronous settlement.
- Read suite: 5 warm-up requests then **80 samples** per endpoint, sequential.
- Concurrency suite: 16 worker threads, per-thread keep-alive clients:
  - spot/perp state: 256 requests each
  - spot events: 128 requests
- Single write suite: **20 iterations** per product; each iteration places a
  far-from-market post-only probe, amends it, cancels it, and polls for
  terminal state. Delivery and options probes include the production client
  `wait_ms` values (`1000` and `500`).
- Batch write suite: **10 iterations** of **10-order batches** per product
  (5 levels per side for spot/perp/delivery; 10 orders across 5 option
  contracts for options), with batch cancel and terminal polling cleanup.
- Percentiles are nearest-rank: index `ceil(p/100 * n) - 1` on sorted samples.
  Server-side hops are decoded from `/latency/status` fixed buckets; bucket
  quantiles are upper bounds (see `shared/service/src/latency.rs`).
- Probes used far post-only prices inside venue price limits; every probe order
  was cancelled and confirmed gone. Final leftover open orders for user 2:
  spot `0`, perp `0`, delivery `0`, options `0`.

### HPA note

`quick-orders` HPA scaled from 1 to 2 replicas at **00:20:57Z**, during the
write phase of this run (CPU around 24% of request, scale-up triggered by the
benchmark's request burst). Direct per-pod checks a few minutes later showed
both pods had the same profile (e.g. `/api/v1/book` ~43 ms on both; cached
state ~0.3–0.6 ms). No scale event happened during the read suite.

## Read latency (80 samples, sequential)

All times in milliseconds.

| Endpoint | p50 | p90 | p95 | p99 | max | Mean bytes |
|---|---:|---:|---:|---:|---:|---:|
| `/api/v1/state` spot (cached, depth 20) | 0.986 | 1.186 | 1.288 | 1.666 | 1.666 | 13,756 |
| `/api/v1/state` spot `fresh=1` | 87.919 | 116.272 | 129.183 | 161.658 | 161.658 | 13,756 |
| `/api/v1/state` perp (depth 20) | 135.937 | 192.897 | 225.792 | 290.563 | 290.563 | 13,804 |
| `/api/v1/state` perp `fresh=1` | 145.741 | 190.220 | 198.832 | 309.510 | 309.510 | 13,760 |
| `/api/v1/state` delivery (depth 20) | 0.992 | 1.205 | 1.369 | 6.457 | 6.457 | 13,776 |
| `/api/v1/state` option (depth 10) | 0.799 | 0.919 | 1.019 | 9.310 | 9.310 | 4,129 |
| `/api/v1/assets` spot | 0.916 | 1.166 | 1.239 | 1.755 | 1.755 | 455 |
| `/api/v1/assets` perp | 0.882 | 1.042 | 1.101 | 3.962 | 3.962 | 571 |
| `/api/v1/assets` delivery | 1.099 | 1.282 | 1.368 | 3.962 | 3.962 | 555 |
| `/api/v1/assets` option | 42.912 | 45.367 | 45.869 | 47.575 | 47.575 | 199 |
| `/api/v1/book` spot (limit 50) | 43.858 | 46.148 | 46.908 | 86.824 | 86.824 | 12,285 |
| `/api/v1/events` spot (limit 500) | 2.076 | 3.146 | 3.701 | 43.418 | 43.418 | 158,794 |
| `/api/v1/events` perp (limit 500) | 2.054 | 2.801 | 3.392 | 8.219 | 8.219 | 162,442 |
| `/api/v1/backends` | 46.046 | 85.456 | 86.960 | 91.322 | 91.322 | 63,852 |
| `/demo/api/perp/positions` | 0.620 | 0.754 | 0.831 | 0.989 | 0.989 | 377 |
| `/demo/api/state` option (depth 5) | 46.162 | 85.769 | 86.821 | 88.939 | 88.939 | 67,012 |
| `/options/v1/chain` | 1.584 | 2.072 | 3.367 | 45.328 | 45.328 | 13,877 |
| `/options/v1/orders` (open) | 2.698 | 4.066 | 7.506 | 46.995 | 46.995 | 47,339 |
| `/options/v1/overview` | 4.518 | 5.963 | 6.304 | 8.616 | 8.616 | 232,649 |
| `/options/v1/mark` | 0.768 | 0.878 | 0.949 | 1.252 | 1.252 | 1,123 |

Observations:

- The ~42–46 ms floor appears on endpoints that perform an engine/ledger read
  or a cold-state refresh: `book`, `backends`, option assets/state, and some
  option-chain/order tails. Spot state is served from a 1 s cache and is
  sub-ms only while the cache is valid; `fresh=1` pays ~2 x 43 ms.
- Perp state is ~136 ms even without `fresh=1`, while cached spot state is
  sub-ms. Its handler pays additional engine-side work on each call and does
  not get the same cheap cache path. This is the dominant day-to-day read
  cost for perp tooling.
- Option chain/order/overview endpoints are mostly 1.6–4.5 ms locally, with
  occasional 45 ms tails on their internal round trips.

## Concurrent reads (16 workers, per-thread keep-alive)

| Workload | Requests | Throughput | p50 | p90 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|---:|---:|
| spot state, 16 workers | 256 | 2,445.3 rps | 5.893 | 9.511 | 10.596 | 15.637 | 15.801 |
| spot events, 16 workers | 128 | 458.3 rps | 10.441 | 80.712 | 87.052 | 91.314 | 94.122 |
| perp state, 16 workers | 256 | 48.5 rps | 325.134 | 506.517 | 549.165 | 580.830 | 581.885 |

Spot cached state scales well because it usually serves memory; events
saturate around 458 rps with a long ~80–90 ms tail. Perp state serializes or
fans out into enough slow engine/perp reads that 16 pollers degrade to
~49 rps and ~325 ms median. Any strategy or risk process polling perp state
concurrently will create its own latency queue.

## Single-order write cycles (20 iterations each)

Times in milliseconds. `place_http` is the immediate HTTP response;
`place_bound` is the time until the intent has an engine sequence and
`submit=done` where the API is asynchronous. Delivery/options placement
includes a per-request `wait_ms` wait.

| Product | Operation | p50 | p95 | p99 | max |
|---|---|---:|---:|---:|---:|
| spot | place HTTP (`202 pending_submit`) | 1.431 | 3.553 | 7.170 | 7.170 |
| spot | place effective bind (HTTP + poll) | 10.448 | 17.143 | 53.058 | 53.058 |
| spot | amend | 127.445 | 160.452 | 165.521 | 165.521 |
| spot | cancel | 15.446 | 34.363 | 100.861 | 100.861 |
| perp | place HTTP (`202 pending_submit`) | 1.369 | 5.841 | 56.892 | 56.892 |
| perp | place effective bind (HTTP + poll) | 124.213 | 136.701 | 141.345 | 141.345 |
| perp | amend | 189.424 | 227.425 | 232.671 | 232.671 |
| perp | cancel | 112.174 | 139.273 | 139.305 | 139.305 |
| delivery | place (`wait_ms=1000`) | 61.954 | 149.198 | 222.593 | 222.593 |
| delivery | amend | 112.818 | 186.802 | 192.694 | 192.694 |
| delivery | cancel | 52.409 | 119.063 | 130.854 | 130.854 |
| options | place HTTP (`wait_ms=500`) | 24.748 | 26.147 | 517.296 | 517.296 |
| options | place effective bound (HTTP + poll) | 24.767 | 26.187 | 986.182 | 986.182 |
| options | amend | 44.281 | 45.881 | 46.138 | 46.138 |
| options | cancel HTTP | 86.292 | 115.098 | 129.014 | 129.014 |
| options | cancel settle (HTTP + terminal poll) | 135.030 | 143.652 | 179.978 | 179.978 |

Notes:

- Spot cancel is relatively cheap (p50 15.4 ms), but spot amend and cancel
  have outliers up to 166 ms / 101 ms.
- Perp placement and every perp mutation are ~100–230 ms; the HTTP 202 hides
  this from a client that only measures the POST.
- One of 20 options place probes returned near the 500 ms wait boundary
  (517 ms HTTP) and needed an extra poll, producing the 986 ms bound max; the
  p50 path is ~25 ms.
- Delivery/options include their production `wait_ms`, so their HTTP numbers
  are not directly comparable to spot/perp's immediate 202.

## Batch placement (10 orders per batch, 10 iterations)

| Product | Metric | p50 | p95 | p99 | max |
|---|---|---:|---:|---:|---:|
| spot | batch place HTTP | 42.772 | 47.314 | 47.314 | 47.314 |
| spot | all 10 bound (HTTP + polls) | 142.326 | 217.705 | 217.705 | 217.705 |
| spot | batch cancel + terminal poll | 385.576 | 436.576 | 436.576 | 436.576 |
| perp | batch place HTTP | 53.310 | 214.438 | 214.438 | 214.438 |
| perp | all 10 bound (HTTP + polls) | 517.116 | 2,223.810 | 2,223.810 | 2,223.810 |
| perp | batch cancel + terminal poll | 43.239 | 47.753 | 47.753 | 47.753 |
| delivery | batch place (`wait_ms=1000`) | 510.026 | 651.287 | 651.287 | 651.287 |
| delivery | batch cancel + terminal poll | 43.757 | 166.568 | 166.568 | 166.568 |
| options | batch place (`wait_ms=500`, 5 contracts) | 130.367 | 542.536 | 542.536 | 542.536 |

(Script revision used for this run did not report the options batch-cancel
duration; the later script edit adds it as `cancel_all` for future runs.)

Observations:

- Spot batch bound all 10 in ~142 ms p50 (~14 ms/order effective) — good for
  level refreshes compared with 10 sequential placements, though one request
  can still take 218 ms.
- Perp batch is bimodal: p50 517 ms but p95 2.2 s. The p90 is 1,405 ms. This
  is the single worst latency result in the run and matches the perp state
  read pressure.
- Delivery batch with `wait_ms=1000` returns around 510 ms even for 10 orders,
  likely waiting on engine/bind completion; still better than ten sequential
  ~62 ms places only in request count, not p99.
- Options batch across 5 contracts is p50 130 ms with p90/p95 ~509–543 ms —
  dominated by waiting for the slowest contract/venue.

## Server-side BFF hops during the run

Interval diff from `/latency/status` on pod `quick-orders-5dffc64788-64xsm`
(same pod before and after: counts increased monotonically). Times in ms;
quantiles are fixed-bucket inclusive upper bounds.

| Hop | Interval count | mean | p50 | p90 | p99 | p99.9 |
|---|---:|---:|---:|---:|---:|---:|
| `bff_ledger` | 320 | 0.852 | 0.393 | 0.852 | 5.243 | 46.137 |
| `bff_outbox_wait` | 300 | 36.694 | 41.943 | 46.137 | 100.663 | 134.218 |
| `bff_total` | 88 | 76.789 | 37.749 | 234.881 | 603.980 | 603.980 |

- `bff_ledger` is fast in the median (0.39 ms). The long write/amend/cancel
  latency is mostly `bff_outbox_wait` (~42 ms median, ~46 ms p90, ~101 ms p99),
  which is the BFF's ledger-only wait for the outbox dispatcher/engine to
  settle the mutation. The 10 ms outbox poll loop plus dispatcher handoff /
  engine write path is the primary target.
- `bff_total` is the full placement handler only for the subset of writes
  that wait inline (batch or inline dispatch); its p90/p99 show large tails
  consistent with the perp batch measurements.
- The snapshot's stored `max_ns` is process-lifetime, not interval-only:
  `bff_ledger` max 44.314 ms (already present before the run),
  `bff_outbox_wait` max 143.587 ms (already present before),
  `bff_total` max 575.861 ms after vs 563.844 ms before.
- Delivery and options flows do not appear in these BFF hops (their clients
  use separate `/api/v1/orders` delivery/options paths), so their latency is
  only represented in the client-side tables.

## HFT-readiness assessment

| Requirement for HFT-style quoting | Observed on this venue | Verdict |
|---|---|---|
| Sub-ms to low-single-digit-ms order placement ack | HTTP 202 p50 ~1.4 ms, but delivery of intent to engine p50 10 ms spot / 124 ms perp | Fail for perp; borderline-only as a queue submit for spot |
| Sub-10-ms cancel/amend | Amend p50 44–189 ms; cancel p50 15–112 ms; p99 up to 233 ms single | Fail |
| Low jitter / bounded p99 | Single p95 17–227 ms; perp batch all-bound p95 2.22 s; options/perp state tails hundreds of ms | Fail |
| Fresh read of book/state within <5 ms | Cached endpoints ~0.6–1 ms; book ~44 ms; fresh spot state ~88 ms; perp state ~136 ms (p50) | Fail unless fully pushed/cached |
| High-concurrency state polling | Perp state 16 workers: 48.5 rps, p50 325 ms, p99 581 ms | Fail |
| Batch refresh capacity | 10-order spot p50 142 ms, perp p50 517 ms / p95 2.22 s | Inadequate for tight quoting; okay for coarse level refresh |

Practical implications:

1. **Do not use `/api/v1/state` or `/api/v1/book` in a hot quoting loop.** They
   are diagnostic/control-plane reads. The makers should stay on WebSocket
   market data plus local state, with slow periodic reconciliation.
2. **Perp is the weakest product path.** Its bound placement, cancel/amend,
   state read, and batch tail are all ~3–10x worse than spot. Perp quoting
   should be considered high-latency unless the exchange fixes the perp read
   fan-out and batch bind path.
3. **Measure effective bind, not just HTTP 202.** Any client latency SLO or
   monitoring based on POST time will understate perp/delivery/options by
   tens to hundreds of milliseconds.
4. **Exchange follow-ups (highest value first):**
   - Remove/reduce the ~42 ms `bff_outbox_wait` (wake on outbox completion or
     dispatch inline instead of 10 ms polling/handoff); this affects every
     spot/perp amend/cancel.
   - Eliminate the repeated ~43 ms engine/ledger read round trip in read
     endpoints and the multi-hop perp state view; push state/book snapshots or
     cache per target.
   - Investigate perp batch all-bound tail (p95 2.2 s) and perp state
     contention under 16 concurrent readers.
   - Options batch and delivery `wait_ms=1000` paths should report/return a
     single completion signal rather than waiting on serialized per-order
     settlement.
5. Current slow-cadence bots are not blocked: all probes succeeded, cleanup
   left zero user-2 open orders, and the live makers remained at 10/10/10
   spot/perp/delivery orders plus 27 options orders after `trade_sim` was
   resumed.

## Reproduce

```sh
python3 -m py_compile scripts/bench_mm_latency.py

# Pause trade_sim only; always resume even on failure.
PID=$(pgrep -f 'target/debug/trade_sim')
kill -STOP "$PID"
trap 'kill -CONT "$PID" 2>/dev/null || true' EXIT

python3 scripts/bench_mm_latency.py \
  --read-samples 80 --write-samples 20 \
  --batch-samples 10 --batch-size 10 \
  --out reports/2026-12-26-mm-api-latency-raw.json

kill -CONT "$PID"
trap - EXIT
```

The script snapshots `quick-orders` `/latency/status` via
`kubectl -n match-quickstart exec deploy/quick-orders -- curl -s
http://127.0.0.1:24300/latency/status` before and after the run and writes the
decoded hop deltas into the raw JSON. It cleans up all user-2 probe orders on
start and exit and reports `leftover_open_orders`.
