# liquidity-rs

Rust-native liquidity provider for the local `matchengine-raft` exchange, built on **NautilusTrader 0.69.0**. The first implementation targets the OrbStack **GBP/USD spot** market. Perpetuals, options, and external hedging are later stages.

## Current scope

- Custom out-of-tree Nautilus data and execution factories; no Python or PyO3.
- Instrument bootstrap from `/demo/api/state` and ledger-backed account balances.
- Reconnecting Binance-style `/md/ws` market data with depth-sequence validation, quote ticks, and trade ticks.
- One post-only bid and ask per side with inventory skew, balance/position caps, and empty-book fallback to the last trade.
- Multi-level depth ladder (5 levels per side by default), with geometric price spacing, size growth with depth, and periodic size variation so the book keeps changing.
- Amend-in-place requoting, cancel-on-stop, and no automatic inventory flattening.
- Durable intent polling with `submit=done`, plus event-driven accepted/amended/canceled/filled handling with event-ID deduplication.
- Single-order `OrderStatusReport` queries from open-order state; bulk order/fill reconciliation remains unimplemented.
- `MM_TRADING_ENABLED=false` by default, so the first run only logs quote decisions.

## Prerequisites

- Rust **1.100.0**; Nautilus crates are pinned to **0.69.0**. Do not mix Nautilus versions.
- The local terminal at <http://127.0.0.1:8080/?view=spot>.
- Local trading user **1**. The demo accepts dummy credentials; no secret is required or stored.

The provided host toolchain is available at:

```shell
export PATH="$HOME/.rustup/toolchains/1.100.0-aarch64-apple-darwin/bin:$PATH"
```

## Verify

```shell
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## Run with order submission disabled

```shell
MM_TRADING_ENABLED=false LIQUIDITY_LOG_LEVEL=info cargo run
```

Expected initial quote around the lab's `1.3` last trade:

```text
bid = 1.29900
ask = 1.30100
```

Stop with `Ctrl-C`; the node cancels strategy orders but does not close the position.

## Enable local order submission

**Only do this against the local dummy account.**

```shell
MM_TRADING_ENABLED=true LIQUIDITY_LOG_LEVEL=info cargo run
```

Defaults are deliberately small: `1 GBP` per order and `100 GBP` maximum net position. Tune through environment variables, not source edits.

## Configuration

`.env` is ignored by Git and is **not loaded automatically**. Export variables in the shell, or use:

```shell
set -a
source .env
set +a
```

`.env.example` lists all settings.

| Variable | Default | Purpose |
|---|---|---|
| `DEMO_REST_URL` | `http://127.0.0.1:8080` | Demo REST root |
| `DEMO_WS_URL` | `ws://127.0.0.1:8080/md/ws` | Binance-style market-data WebSocket |
| `DEMO_TARGET` | `gbpusd` | Venue target/instrument |
| `DEMO_USER_ID` | `1` | Local ledger user |
| `MM_TRADING_ENABLED` | `false` | Submit orders only when `true` |
| `MM_ORDER_SIZE` | `1` | Base quantity per side |
| `MM_MAX_POSITION` | `100` | Maximum net base position |
| `MM_HALF_SPREAD` | `0.001` | Distance from reservation price to each side |
| `MM_INVENTORY_SKEW` | `0.00001` | Reservation-price adjustment per base unit held |
| `MM_DEPTH_LEVELS` | `5` | Price levels per side, including the best quote |
| `MM_DEPTH_STEP_BPS` | `4` | Extra spacing between depth levels, in basis points |
| `MM_DEPTH_SIZE_GROWTH` | `1.35` | Size multiplier for each deeper level |
| `MM_DEPTH_SIZE_JITTER` | `0.15` | Fractional size variation per depth refresh |
| `MM_DEPTH_REFRESH_MS` | `4000` | How often depth sizes are regenerated |
| `MM_FALLBACK_FAIR_PRICE` | last trade | Empty-book fair value override |
| `MM_REQUOTE_INTERVAL_MS` | `500` | Periodic order review cadence |
| `LIQUIDITY_LOG_LEVEL` | `info` | Nautilus logger level (`debug` for adapter diagnostics) |

## Layout

- `src/adapter/` — Nautilus factories, instrument mapping, and live data/execution clients.
- `src/venue/` — exact-decimal demo DTOs, REST client, WebSocket client, and local book synchronization.
- `src/quoting.rs` — deterministic, unit-tested quote and size calculation.
- `src/strategy.rs` — Nautilus strategy and order-lifecycle handling.
- `src/main.rs` — environment bootstrap and `LiveNode` assembly.

## Current safety limits

- Startup reconciliation is **disabled**. Single-order queries are implemented, but bulk open-order/fill reports are not; do not enable `.with_reconciliation(true)` until those are implemented.
- Public Nautilus order-book delta/depth subscriptions are not implemented yet. The strategy consumes quote ticks derived from validated depth and `bookTicker` updates.
- Only limit orders with GTC, IOC, or FOK are accepted by the execution adapter. The strategy uses GTC post-only orders.
- Venue order history does not include the original client order ID. The adapter maintains a client-order/intent/engine-sequence map only for orders submitted in the current process.
- HTTP 4xx responses are explicit rejections. Timeouts and 5xx responses remain unresolved for recovery instead of being reported as rejected.
- This is an initial local integration, not a production-certified low-latency deployment. Measure wire-to-quote and fill-to-hedge latency before making performance claims.
