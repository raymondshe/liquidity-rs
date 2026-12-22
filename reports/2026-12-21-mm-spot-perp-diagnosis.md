# 2026-12-21 local log review: spot/perp maker and trade-sim symptoms

Investigated 2026-12-21 07:40–08:05 UTC. Exchange-side root causes are documented
in `/Users/raymond/src/matchengine-raft/reports/2026-12-21-spot-close-only-perp-skipped-fill.md`.
This file records the local side and confirms no liquidity-rs change is required
to unblock the two failing venues; no local source/live process was changed.

## Findings

### Spot maker (`liquidity-rs.log`) — blocked by venue target gate

- BFF/ledger reports `gbpusd` target 1 `close_only=true` since `02:09:32Z`:
  `reason="router could not resolve engine sequence 1174650 within the grace window"`.
- Maker logs continuous `OrderModifyRejected`/`OrderRejected ... reason='target_closed'`
  and `venue halted (target_closed); cancelling resting orders and pausing quoting
  for 30000ms` through `08:04Z`.
- This is the exchange spot-router/ledger close-only latch (see exchange report),
  not a local quote/tick bug. Once the ledger target is reopened, the maker's
  retry loop can resume without a restart.
- Local note: `src/strategy.rs::is_retryable_venue_halt_reason` currently treats
  `target_closed` as retryable with exponential backoff capped at 30s. This keeps
  auto-resuming after an operator reopens the target, but it also produces the
  repeated `target_closed` rejection logs/warning volume while the gate is
  latched. `AGENTS.md` describes `target_closed` as a terminal venue halt; if the
  desired production behavior is silence until restart, that classification can
  be tightened separately, but it is not the cause of the outage.

### Perp trade simulator (`trade-sim.log`) — blocked by stale perp-ledger reduce-only reservation

- At `03:56:51Z` the simulator placed user 2 `btcusdt-perp Sell 0.001 @ 45526.97
  reduce_only=true` and received `pending_submit`.
- From `03:57:49Z` onward every normal reduce-only sell retry failed with
  `BFF error (400 Bad Request): invalid_order` (385 recovery attempts by
  `07:58Z`; 3,449 `invalid_order` log lines total).
- Exchange report root cause: the engine filled sequence `1081497` at
  `log_index=1081102, ordinal=1`, but the perp router's `ApplyPerpPostings`
  cursor advanced past the following same-page fill, so the perp ledger kept the
  order `Open/filled_volume=0`. Its `0.001` reservation still counts in
  `reduce_reserved`; user 2's ledger position is `0.0013`, so any new sell
  `>0.0003` fails the `volume + reserved > position.abs()` guard in
  `perp_ledger::state::place_intent`.
- Local trade-sim behavior is expected recovery/backoff; it does not double
  submit or mis-size the order. It cannot recover until the exchange ledger
  order is settled/released (see operator cancel in the exchange report).

### Perp maker (`liquidity-rs-perp.log`) — intermittent mark-staleness pauses

- Perp maker is quoting/quotes exist, but repeatedly logs
  `OrderModifyRejected ... reason='perp mark is older than 5000 ms, new risk is halted'`
  and `venue temporarily unavailable (...); retrying in 30000ms`.
- Perp-mark pod logs show external mark venues unreachable
  (`mark source unreachable venue="gate"/"binance" ...`) and
  `mark unhealthy instrument=1 ... source quorum 1 < 2 after outlier filter`;
  checkpoints occasionally reach ~4s age against the 5s limit. This is the
  environment/mark-service availability issue described as secondary in the
  exchange report, not a local maker calculator bug.

### Options (unchanged/healthy)

- Options trade-sim continued filling (~197k option fill log lines) with 20
  active contracts and no target close-only issue observed; not part of the
  Dec 21 spot/perp failures.

## Live recovery performed (2026-12-21 08:46–08:49 UTC)

- Opened spot target 1 on both spot ledger shards (`quick-spot-ledger-0` API
  7100 and `quick-spot-ledger-1-0` API 7110). Both `targets` maps are now empty;
  BFF spot state shows `phase:"trading"`, `tradingStatus:"TRADING"`, 10 maker
  orders; spot maker and trade-sim spot fills resumed.
- Cancelled stuck perp order `7721601332192684802058` (`perp-cli cancel`); it is
  now `Cancelled`, perp outbox is empty, and trade-sim perp fills resumed (user 2
  position returned flat through normal fills).
- Perp maker mark pauses were fixed by routing external mark data through the
  host relay/proxy: `python3 scripts/quickq-relay.py 12500 127.0.0.1 10910` and
  `perp-mark --proxy http://host.docker.internal:12500` on all four mark
  deployments/CR markets. Mark reports `healthy:true`, sources
  `["binance","bybit","gate"]`, fresh timestamps, and perp maker/sim show no
  mark-stale pauses or errors since.
- Spot and perp BFF phases remain `trading` / `TRADING`; trade-sim continues
  filling both spot `gbpusd` and perp `btcusdt-perp` continuously.

## Local verification status

- Workspace `git status` shows only the new diagnostic report; no local source
  was modified.
- Live supervisor processes were left untouched to avoid quote churn; they
  recovered automatically once the exchange ledger gates/order were repaired.
