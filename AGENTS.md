# AGENTS.md

## Restriction
Only change the code of this project. If other project got problem, just write a bug report with root cause for them. 

## Domain
- Rust-native liquidity provider for `matchengine-raft`: local GBP/USD spot, BTC/USDT perpetual, QQQ options and BTC/ETH delivery futures; external hedging is not implemented.
- Uses NautilusTrader **0.69.0** with out-of-tree Rust factories. Pin every Nautilus crate identically; `develop` is newer and incompatible.

## Toolchain and verification
- Required Rust is **1.100.0**. On this host: `export PATH="$HOME/.rustup/toolchains/1.100.0-aarch64-apple-darwin/bin:$PATH"`.
- Run the gate in this order: `cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test`.
- `.env` is ignored and not auto-loaded. Use `set -a; source .env; set +a` or export variables directly.

## Local venue
- REST: `http://127.0.0.1:8080/demo/api/`; WebSocket: `ws://127.0.0.1:8080/md/ws`; terminal: `http://127.0.0.1:8080/?view=spot`.
- Use `DEMO_TARGET=gbpusd` and `DEMO_USER_ID=1`; dummy credentials are accepted. Do not add real secrets.
- GBP/USD has tick `0.00001` and lot `0.01`. Empty-book fair value falls back to the last trade (`1.3` in the current lab) or `MM_FALLBACK_FAIR_PRICE`.
- POSTs need `X-Demo-Action: submit`. Browser-originated writes were rejected, while header-identical non-browser `reqwest`/curl writes succeeded; do not debug this as a missing-header issue.
- Placement is asynchronous: `202 pending_submit` then poll `/demo/api/orders/{intent_id}` until the engine sequence exists **and** `submit=done`. Resting orders expose `owner_id` and engine sequence, **not** the original client order ID. Preserve the adapter's client-order/intent/sequence mapping.
- Normalize every price/quantity to instrument precision before constructing Nautilus ticks; raw venue strings such as `1.3` and `1.302` otherwise panic quote construction.
- `accept_order` must mutate the stored context, not only the clone used for event emission, or fills will be discarded.
- Build balances with `AccountBalance::from_total_and_free` to preserve the total/locked/free invariant across currency-precision rounding.

## Runtime safety
- `MM_TRADING_ENABLED=false` is the safe default and only logs quote decisions. Set it to `true` only for the local dummy account.
- Startup reconciliation is intentionally **disabled**. Single-order query reports work; bulk order/fill reports are still unimplemented, so do not call `.with_reconciliation(true)`.
- `target_closed` is a terminal venue condition: the strategy cancels outstanding orders and halts instead of repeatedly resubmitting.
- Stop cancels strategy orders but never flattens inventory automatically.
- HTTP 4xx is an explicit rejection; timeout/5xx is unresolved. Never convert an ambiguous outcome into a rejected order.
- `no ledger intent for engine sequence N` means the venue ledger was reset and the order is gone. The adapter closes it locally, the strategy resubmits, and a leftover venue order at the same side/price is cancelled once its replacement is tracked.
- `symbol.locked` in the demo state is not an order gate; orders still rest while it reports `true`.
- The BTC/USDT perpetual is target `btcusdt-perp` (tick `0.01`, lot `0.0001`). Fair value comes from the `@markPrice@1s` stream; the venue rejects limits outside ±500 bps of mark.
- Perp amends report an intermediate ledger sequence; the adapter waits for the `amended` event (or resolves the sequence from venue state) before the next amend.
- The repo's `perp-sim.py` also trades user 1 on `btcusdt-perp`; stop it before running this bot.
- Order-book delta/depth subscriptions and perpetual/options adapters are future work. The current strategy uses quote ticks derived from validated depth and `bookTicker`.

## Structure
- `src/adapter/`: Nautilus factories, instrument mapping, live data/execution clients.
- `src/venue/`: exact-decimal DTOs, REST/WS protocols, local depth synchronization.
- `src/quoting.rs`: pure ladder construction, position/balance caps, and unit tests.
- `src/strategy.rs`: multi-level post-only depth ladder, amend-in-place, inventory skew, bounded random walk over depth sizes/gaps, cancel-on-stop.
- `src/scalper.rs`: perpetual scalping mode (`MM_STRATEGY=scalp`) with tight mark-anchored post-only entries and reduce-only take-profit/stop-loss/timeout exits.
- `src/reference.rs`: shared mark price for perpetual fair value, with a 15s staleness bound.
- `src/options/`: standalone QQQ options market maker (automatic expiry discovery and rotation, mark-driven quoting, margin budget, native options order API).
- `src/bin/options_mm.rs`: options engine entry point.
- `src/delivery/`: standalone inverse coin-margined delivery futures market maker (target discovery, mark-driven quotes, inventory skew, shared `/api/v1` order/cancel/amend APIs).
- `src/bin/delivery_mm.rs`: delivery engine entry point.
- `src/trade_sim.rs`: BFF-only volume simulator for spot, perpetual, options and delivery, taking at the live best bid/ask.
- `src/bin/trade_sim.rs`: trade simulator entry point.
- `src/main.rs`: environment bootstrap and `LiveNode` wiring.
