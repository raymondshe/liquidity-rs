# Liquidity-rs market-maker and trade-simulator log review (local findings)

Date: 2026-12-17 (UTC)
Scope: `liquidity-rs` live spot/perp/options makers and `trade_sim` logs.

Exchange/venue-side findings from the same investigation are tracked separately in
`/Users/raymond/src/matchengine-raft/reports/2026-12-17-exchange-mm-ledger-pricer-findings.md`.

## Local liquidity-rs bugs fixed (uncommitted)

### Options market maker

- **False contract retirement on transient chain omissions.**
  `retire_rotated_contracts` treated a single chain-response omission as a
  delisting. The pricer chain intermittently omits rows while stale, which
  retired active contracts repeatedly (e.g. 08:43:42 retired 14 contracts;
  10:10 retired 8; 11:09 retired 2) and cancelled their quotes.
  Fixed: retire only when the expiry leaves the active set, or exchangeInfo no
  longer lists the contract for a successfully fetched expiry.

- **Stuck closing entry used the wrong symbol/expiry.**
  At 09:28:28 an open order on inactive contract `685209127` was adopted with
  the current overview symbol `QQQ-261217-635-P` and `expiry=0`, leaving
  `closing=1` for hours. The retained catalog resolves `685209127` to
  `QQQ-261216-680-P` with expiry `1797454800000`.
  Fixed: resolve unknown contract IDs via `/options/v1/contracts`, clear
  tracking for reactivated trading contracts, and never cancel using an
  arbitrary active-symbol fallback. Closing warnings are now throttled (10s
  near expiry, 5min after expiry) instead of spamming every second, and a
  periodic scan adopts newly observed inactive-contract orders even when no
  closing entry exists. `exchangeInfo` trading status updates are applied even
  when the pricer chain temporarily omits a row.

- **Penny-option bids were disabled.**
  `cross_buffer_ticks=3` is an absolute 3-cent buffer. For cheap options with
  best ask `0.02`, `best_ask - 0.03 < tick` disabled the bid side completely.
  That left 13 contracts without bids, exactly matching user-3 short positions
  `-1` and user-2 long positions in `trade_sim`.
  Fixed: clamp the bid ceiling to one tick when `best_ask > tick` in both
  `desired_quotes` and `safe_price`.

- **`stale_risk` retry and warning storm.**
  Missing quotes were retried every cycle at `WARN` (thousands per 5 minutes
  during pricer degradation). Fixed: exponential per-symbol/side placement
  backoff (2s→30s) and 60s log throttling.

### Strategy / spot & perp makers

- **Amend-pending retry storm.**
  Strategy retried the same amend every requote while the venue still reported
  `pending cancel or amend` (29,978 rejects on the perp maker). Added a
  per-order exponential cooldown for `pending cancel or amend` /
  `amend_pending` rejections, cleared on `OrderUpdated`/terminal events.

### Trade simulator

- **Option longs accumulated because no exit bid existed.**
  Trade-sim bought options at the maker's ask even when `best_bid == 0`; since
  the maker disabled bids on penny contracts, user 2 accumulated 14 long
  positions. Fixed: skip opening a new option long when `best_bid <= 0`.

## Non-bug / expected local findings

- **Spot `Saturating Quantity subtraction` (13,755 warnings).**
  Benign Nautilus 0.69.0 warning: `nautilus-risk-0.69.0/src/engine/mod.rs:3295`
  computes `new_quantity.saturating_sub(previous_quantity)` for quantity
  decreases. Not a liquidity-rs order-handling bug. Now suppressed by default
  in `src/main.rs` via the Nautilus logger module filter
  (`nautilus_model::types::quantity=Off`); `NAUTILUS_LOG` can override the full
  logger spec when needed.
- **`panic: unwind` lines in spot log.** These are Nautilus startup version
  banner text, not crash events.
- **Trade-sim perp `not filled: cancelled` (8,320 since Dec 15; 802 on Dec 17).**
  IOC limit at the snapshot BBO racing with moving maker quotes/BFF latency;
  fills succeed for the rest (23k+). Not a double-submit or order-tracking bug.
- **Trade-sim options cancelled IOCs (198 Dec 16; 29 Dec 17) and collateral
  `Connection refused` (413).** Illiquid IOC sells and BFF/pod restart
  transport noise; recovered automatically.

## Exchange-related symptoms observed from liquidity-rs logs

Detailed in the exchange report:
- Perp maker locked collateral grew from ~870 to ~100,091 USDT with net
  position under 0.05 BTC (BFF `amended_hold` reserve scaling after partial
  fills); freed by venue restart/cleanup.
- Options ledger order `717000085205675537` on `685209127` remains Open with
  `cancel_pending=true` / `cancel=Pending` indefinitely (stuck cancel outbox).
- Options `stale_risk` rejections are driven by `quick-options-pricer`
  `stale_underlying` snapshots.
- `target_closed` / 502 / mark-halt bursts around the 07–11 UTC cluster
  rollouts; `invalid_order` mostly Dec 15 legacy noise.

## Verification

`cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test`
passed **81 tests** on Rust 1.100.0. Added regression tests for contract
retirement vs transient omissions, penny-option bids, placement backoff,
catalog metadata repair, closing-warning throttling, option exit-bid gating,
and amend cooldown growth. Binaries rebuilt at
`/Users/raymond/src/liquidity-rs/target/debug/`; live supervisor children were
left running to avoid quote churn and will pick up fixes on next restart.

## Dec 18 log-audit follow-up

The Dec 18 log check found an ongoing `INFLIGHT_TIMEOUT` ghost-order loop
(~1.1k perp / ~200 spot modify rejections; one perp order repeated Modify/Query
289/1,149 times over 2.5h):

- Root cause: a match-engine `rejected` event for a refused amend
  (`amend_would_cross`) on an already-live/partially-filled order was treated as
  a terminal order rejection. Nautilus could not apply `OrderRejected` over the
  pending/partial state (`InvalidStateTrigger`), while the adapter still removed
  the order context. Later `ModifyOrder` commands returned silently without an
  event, so Nautilus re-sent them after every inflight timeout.
- Fixed in `src/adapter/execution.rs`: live `rejected` events now map to
  `OrderModifyRejected` (clearing pending amend) or `OrderCancelRejected` while
  retaining the live order context and sequence mapping; `ModifyOrder` for an
  untracked/stale order emits modify-rejected + local cancel instead of
  returning silently.
- Fixed in `src/strategy.rs`: `INFLIGHT_TIMEOUT` modify rejections participate
  in the per-order exponential amend cooldown.
- Enhanced `src/trade_sim.rs`: unfilled IOC cancellations (`cancelled`/
  `canceled`/`expired`) count as skipped and log at debug instead of incrementing
  errors / triggering asset recovery backoff; options `contract_not_trading`
  failures apply a 30s per-contract cooldown with debug logging.
- Enhanced `src/adapter/data.rs`: routine depth-stream `reset` resyncs log at
  debug and no longer clear the separate mark-price reference (which still
  expires normally).

Verification after follow-up: **83 tests** passed with the same fmt/clippy/test
gate.
