# liquidity-rs

Rust-native liquidity provider for the local `matchengine-raft` exchange. It runs four market-making products:

- **GBP/USD, SPYI/USD and XAU/USD spot** — NautilusTrader 0.69.0 `LiveNode`
- **BTC/USDT perpetual** — NautilusTrader 0.69.0 `LiveNode`, mark-price driven maker or permanent scalper (`MM_STRATEGY=scalp`)
- **QQQ options** — standalone Tokio engine over the native options API
- **BTC/ETH delivery futures** — standalone Tokio engine quoting inverse coin-margined quarterly contracts

The spot and perpetual bots use a custom out-of-tree Nautilus data/execution adapter. The options and delivery engines are separate because their ledgers expose their own chain/contract, mark and order APIs.

## Architecture

![liquidity-rs system architecture](docs/architecture.svg)

Spot and perpetual market makers share the NautilusTrader LiveNode runtime, while the options engine, delivery engine and trade simulator run in separate processes. All order traffic uses the venue BFF HTTP API; spot/perpetual and delivery market data arrives over the public `/md/ws` WebSocket; account, order and fill updates arrive over the private user WebSocket (`/api/v1/private/stream` for desk products, `/private/stream?target=options&listenKey=…` for options); and local venue writes are serialized per target by a file lease. Private streams reconnect with cursor/sequence replay and exponential backoff; if a stream is unavailable or degraded, engines fall back to REST reconciliation (event polling, state/assets reads, and options overview/open-orders) and resynchronise from a snapshot when the stream recovers.

## Components

| Binary | Product | Execution |
|---|---|---|
| `liquidity-rs` | GBP/USD spot | Nautilus adapter, ledger intent polling, event feed; maker user `1` |
| `liquidity-rs` | SPYI/USD spot | Same spot stack on target `spyiusd`, maker user `1` |
| `liquidity-rs` | XAU/USD spot | Same spot stack on target `xauusd`, maker user `1`; follows `quick-xau-index` venue mark |
| `liquidity-rs` | BTC/USDT perpetual | Nautilus adapter, mark-price reference, margin account; maker user `2` |
| `liquidity-rs` | BTC/USDT perpetual scalper | Same perp adapter with `MM_STRATEGY=scalp`; user `6`; tight passive entries and reduce-only exits |
| `options_mm` | QQQ options | Native `/options/v1` chain and order APIs; maker user `4` |
| `delivery_mm` | BTC/ETH delivery futures | Shared `/api/v1` order APIs over the delivery ledger; maker user `3` |

All four can run at the same time; they use separate logs and processes.

## Current scope

- Custom out-of-tree Nautilus data and execution factories; no Python or PyO3.
- Instrument bootstrap: spot/perpetual compose `/api/v1/backends`, `/api/v3/exchangeInfo` or `/fapi/v1/exchangeInfo`, `/api/v1/book`, owner-scoped open orders and `/api/v1/perp/account`; options discover contracts through `/eapi/v1/exchangeInfo` and `/options/v1/chain`.
- Spot builds a `CurrencyPair`, perpetual builds a `CryptoPerpetual`; options are discovered per contract.
- Spot/perpetual reconnecting Binance-style `/md/ws` market data with depth-sequence validation, quote ticks, trade ticks, and `@markPrice@1s` (perpetuals plus mark-enabled spot symbols such as SPYI/USD).
- Private WebSocket order/fill/asset updates for spot/perp and delivery, options `SNAPSHOT`/`OVERVIEW_PATCH` account+position+order updates, delivery public mark/book streams, automatic reconnect with cursor/sequence replay and exponential backoff, and REST fallback/reconciliation whenever a stream degrades.
- Perpetual fair value follows the venue mark (15-second staleness bound); both sides are margined from quote collateral, so asks do not require base inventory.
- Spot and perpetual multi-level post-only ladder (5 levels per side by default), with size growth, uneven level spacing, and a bounded random walk over sizes and gaps.
- Perpetual scalping mode (`MM_STRATEGY=scalp`): post one tight post-only bid/ask around the venue mark, then manage the filled position with a reduce-only take-profit quote, reduce-only IOC stop-loss, or IOC timeout close. Only one position cycle runs at a time, with a cooldown between round trips.
- Options engine discovers every active QQQ chain from `/eapi/v1/exchangeInfo`, rotates automatically when an expiry settles, quotes one post-only bid/ask per trading contract while the global stress-margin/premium budget allows, and prioritises near-the-money strikes.
- Delivery engine discovers inverse BTC/ETH quarterly contracts from `/api/v1/backends`, quotes one post-only bid/ask per target around the venue mark with inventory skew, and retires targets inside the pre-expiry cutoff.
- Amend-in-place requoting, cancel-on-stop, and no automatic inventory flattening.
- Durable intent polling with `submit=done`, plus event-driven accepted/amended/canceled/filled handling with event-ID deduplication. Place/amend requests use the BFF's bounded `wait_ms` long-poll and treat settled responses with an engine sequence directly; the fallback intent poll backs off and completes immediately on `dead`/`quarantined` outbox states.
- Status reconciliation reads only the owner-scoped `openOrders` snapshot with a short shared cache instead of fetching the full product state, perp position sync uses the account endpoint directly, and the options engine drops quotes as soon as the private stream reports the order terminal (avoiding `options_unknown_order` amend loops). Trade-simulator status polls also back off.
- Order/target metadata is cached and public catalogs refresh on an interval so status and account polling do not multiply auxiliary requests.
- Startup sweeps cancel stale orders for the configured target; a recurring orphan sweep removes untracked venue orders after transport outages. A `target_closed`/close-only rejection is terminal: the maker and scalper cancel resting orders and halt quoting until restarted after an operator reopens the venue target. Transient venue outages back off exponentially and resume automatically; terminal/vanished-order amend rejections drop the stale slot and resubmit.
- Options crossing protection: live-book BBO buffer plus cancel/replace on `amend_would_cross`.
- Options chains are discovered from the venue on every cycle and rotate automatically as expiries settle; the engine follows contract status without a restart.
- `MM_TRADING_ENABLED` / `OPTIONS_TRADING_ENABLED` / `DELIVERY_TRADING_ENABLED` default to `false`, so a first run only logs quote decisions.

## Prerequisites

- Rust **1.100.0**; Nautilus crates are pinned to **0.69.0**. Do not mix Nautilus versions.
- The local terminal:
  - spot: <http://127.0.0.1:8080/?view=spot>
  - perpetual: <http://127.0.0.1:8080/?view=perp>
  - options: <http://127.0.0.1:8080/?view=options&underlying=QQQ>
  - delivery: <http://127.0.0.1:8080/?view=delivery>
- Local trading user **1**. The demo accepts dummy credentials; no secret is required or stored.

The host toolchain is available at:

```shell
export PATH="$HOME/.rustup/toolchains/1.100.0-aarch64-apple-darwin/bin:$PATH"
```

The terminal/BFF on `127.0.0.1:8080` is a Kubernetes port-forward in the OrbStack `match-quickstart` namespace:

```shell
kubectl -n match-quickstart port-forward svc/quick-terminal 8080:80
```

If `kubectl` is not on `PATH`, use the OrbStack binary:

```shell
/Applications/OrbStack.app/Contents/MacOS/xbin/kubectl \
  -n match-quickstart port-forward svc/quick-terminal 8080:80
```

Keep the forward supervised (restart on exit); all four market makers depend on it.

## Verify

```shell
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## Spot market maker

Observe only:

```shell
MM_TRADING_ENABLED=false \
LIQUIDITY_LOG_LEVEL=info \
cargo run --bin liquidity-rs
```

Submit orders on the local dummy account:

```shell
MM_TRADING_ENABLED=true \
LIQUIDITY_LOG_LEVEL=info \
cargo run --bin liquidity-rs
```

Defaults are deliberately small: `1 GBP` per order and `100 GBP` maximum net position. The bot quotes a multi-level post-only ladder around the last trade or the current book mid; `scripts/supervise-bots.sh` sets `MM_FALLBACK_FAIR_PRICE=1.3` for the empty-book quickstart GBP/USD target.

Stop with `Ctrl-C`; the node cancels strategy orders but does not flatten inventory.

### XAU/USD spot

XAU/USD (`DEMO_TARGET=xauusd`, maker account `1`) uses the same spot maker stack on the venue's
`xauusd@markPrice@1s` stream. The mark is published by the `quick-xau-index` service
(`scripts/xau-index-feed.py`), which polls public spot-gold quotes (api.gold-api.com primary,
CNBC `XAU=` fallback) and serves the market-data mark-source contract at `/v1/mark/26`.
`scripts/deploy-xau-index.sh` deploys the feed into `match-quickstart`, wires it into both
`MarketDataService` CRs, and adds the market-data egress policy. The maker subscribes to the
venue mark in `src/venue/ws.rs`; `src/adapter/data.rs` validates `markPriceUpdate` and stores it
in `ReferencePrice`, and `src/strategy.rs` uses that fresh value as fair value (falling back to
`MM_FALLBACK_FAIR_PRICE` and the local book at startup or after the 15-second reference TTL
expires). A transient `healthy=false` frame no longer clears a fresh positive reference; only a
sustained outage past the TTL or a market-data disconnect does. The feed itself tolerates short
upstream poll hiccups (three consecutive failures or five seconds before reporting unhealthy) and
suppresses disconnected-client tracebacks. Depth jitter is disabled and `MM_INVENTORY_SKEW=0`
keeps the ladder from feeding back on itself.
A dedicated `trade_sim` process on simulator account `5` sends marketable IOC flow at the live
best bid/ask on the same target, taking from resting orders including the spot maker's quotes.

```shell
./scripts/deploy-xau-index.sh
```

```shell
DEMO_TARGET=xauusd DEMO_USER_ID=1 MM_TRADING_ENABLED=true \
MM_FALLBACK_FAIR_PRICE=3565 \
MM_ORDER_SIZE=1 MM_MAX_POSITION=100 \
MM_HALF_SPREAD=0.5 MM_INVENTORY_SKEW=0 MM_DEPTH_LEVELS=5 \
MM_DEPTH_STEP_BPS=4 LIQUIDITY_LOG_LEVEL=info \
./target/debug/liquidity-rs
```

> Venue caveat (2026-12-31): the quickstart spot ledger can wedge target `6` ingestion when
> engine fill keys collide across targets sharing `engineId 0` (`duplicate_event` in
> `quick-spot-router-6`). Engine fills and quotes continue, but ledger order status/holds can
> stay pending until the venue fix in
> `matchengine-raft/reports/spot-ledger-fillkey-cross-target-collision.md` lands.

### SPYI/USD spot

SPYI/USD (`DEMO_TARGET=spyiusd`, maker account `1`) runs the same spot stack on the quickstart's
`quick-spyi-index` mark source. When the venue advertises `spyiusd@markPrice@1s`, the maker
follows that live mark as fair value; `MM_FALLBACK_FAIR_PRICE` (`MM_SPYI_FAIR_PRICE`, 51.06 in
the supervisor) only covers startup and periods when the mark is absent or stale past its
15-second TTL (brief unhealthy frames retain the last positive reference). GBP/USD
has no mark source, so its existing last-trade/book-mid fallback is unchanged. When the venue
publishes `marketHours` on the target, the maker polls `/api/v1/backends` every second, cancels its
resting quotes at the close, pauses quoting while closed, and resumes on the next open; any race
with a `target_closed` rejection halts the maker until restart (matching the venue's terminal close-only gate).

## BTC/USDT perpetual

The venue target is `btcusdt-perp` (tick `0.01`, lot `0.0001`, ±500 bps price band around the mark).

```shell
DEMO_TARGET=btcusdt-perp \
MM_TRADING_ENABLED=true \
MM_ORDER_SIZE=0.001 \
MM_MAX_POSITION=0.05 \
MM_HALF_SPREAD=10 \
MM_INVENTORY_SKEW=200 \
MM_DEPTH_LEVELS=5 \
MM_DEPTH_STEP_BPS=2 \
LIQUIDITY_LOG_LEVEL=info \
cargo run --bin liquidity-rs
```

- Fair value comes from `btcusdt-perp@markPrice@1s`; the local book is not used as the perpetual reference.
- Both sides are sized from USDT buying power at a local 10x margin assumption; the venue enforces its own leverage and price band.
- Keep `MM_ORDER_SIZE` and `MM_MAX_POSITION` in BTC. The example ladder totals roughly `0.005 BTC` per side.
- This bot uses perpetual maker account `2`; the venue's `perp-sim.py` bare-metal demo defaults to users 1/2, so do not run it against the same account/target.
- Funding is charged by the venue but is not modelled in local PnL.

### Perpetual scalping mode

Set `MM_STRATEGY=scalp` on a perpetual target to replace the multi-level maker with the scalper. The strategy starts by adopting any existing venue position, then alternates:
- flat: one post-only bid and ask `SCALP_HALF_SPREAD_BPS` around the mark;
- filled: cancel the remaining entry, place a reduce-only post-only take-profit at `SCALP_TAKE_PROFIT_BPS` from the fill price, and close with a reduce-only IOC if the adverse move reaches `SCALP_STOP_LOSS_BPS` or the position exceeds `SCALP_MAX_HOLD_MS`.
- After a round trip it waits `SCALP_COOLDOWN_MS` before quoting entries again. `MM_TRADING_ENABLED=false` dry-runs the entry decision without submitting orders; stop cancels orders and never flattens automatically.

```shell
DEMO_TARGET=btcusdt-perp DEMO_USER_ID=6 MM_STRATEGY=scalp MM_TRADING_ENABLED=true SCALP_ORDER_SIZE=0.001 SCALP_MAX_POSITION=0.02 SCALP_HALF_SPREAD_BPS=0.5 SCALP_TAKE_PROFIT_BPS=1.5 SCALP_STOP_LOSS_BPS=3.0 SCALP_MAX_HOLD_MS=5000 SCALP_REFRESH_MS=200 SCALP_COOLDOWN_MS=500 SCALP_LEVERAGE=5 LIQUIDITY_LOG_LEVEL=info ./target/debug/liquidity-rs
```

## QQQ options market maker

The options engine discovers every QQQ chain from `/eapi/v1/exchangeInfo` on each cycle, uses the venue chain marks as fair value, and quotes one post-only bid and ask per `TRADING` contract. Nothing about the expiry set is static: the engine follows the venue's rolling chain list.

```shell
OPTIONS_TRADING_ENABLED=true \
OPTIONS_ORDER_SIZE=1 \
OPTIONS_MAX_POSITION=2 \
OPTIONS_EDGE_BPS=30 \
OPTIONS_LEVERAGE=5 \
RUST_LOG=info \
cargo run --bin options_mm
```

Observe only with `OPTIONS_TRADING_ENABLED=false`. The engine uses `RUST_LOG`, not `LIQUIDITY_LOG_LEVEL`.

### Expiry rotation

Every cycle the engine reads `/eapi/v1/exchangeInfo` and:

- Tracks every chain that expires after the cutoff (`OPTIONS_EXPIRY_CUTOFF_SECS`, 5 minutes by default) and inside the horizon (`OPTIONS_EXPIRY_HORIZON_DAYS`, 120 by default).
- When a chain enters the cutoff window (checked against the local clock even if `exchangeInfo` is unavailable), stops quoting it immediately, sweeps every open options order for that contract, and retries until the ledger confirms no open orders remain before expiry.
- Drops the closed chain from the active set and adds newly listed chains automatically; `Listed`/`PENDING` contracts are tracked but not quoted until the venue flips them to `TRADING`.
- Keeps the previous ladder for one cycle if a chain read fails, so a transient pricer error cannot wipe the book, and closes all current quotes if exchange info returns no contracts while waiting for the next listing.
- Rotates its overview symbol when the front contract settles, so collateral and position reads keep working across the roll.

`OPTIONS_EXPIRIES` is an optional list of pinned rolling slots (for example, keeping the monthly chain plus the front chain). Each slot stays pinned while its expiry is eligible; when a pinned expiry enters the cutoff or disappears, its slot is backfilled with the nearest eligible chain so the engine rolls to the new settlement date instead of going idle. Leave it unset to rotate automatically, and use `OPTIONS_MAX_EXPIRIES` to cap discovery to the nearest N chains. Startup reconciles and cancels every open options order for the user for a clean book.

### Collateral and coverage

Options collateral is USD and lives in the options margin account. Deposit from spot with:

```shell
curl -sS -X POST http://127.0.0.1:8080/api/v1/wallet/transfer \
  -H 'Content-Type: application/json' \
  -H 'X-Demo-Action: submit' \
  -d '{"user_id":4,"target":"QQQ-261225-640-C","from":"spot","to":"options","amount":"900000","client_transfer_id":"options-fund-1"}'
```

Short options use stress initial margin, roughly `$7k–$13k` per contract depending on strike/expiry. Two-sided one-contract coverage of every active contract needs roughly `$1.8–$1.9M`; the engine quotes as many contracts as the budget allows, prioritising near-the-money strikes, and expands automatically when more collateral is deposited. It never exceeds the configured buffer.

Coverage is budget-limited: the engine keeps a broad ATM-weighted subset rather than forcing every contract when collateral is short, and the set expands as the account grows.

### Quoting and recovery

- Fair value is the chain mark, refreshed every second; the underlying price comes from `/options/v1/mark`.
- A configurable **crossing buffer** (3 ticks by default) keeps a bid below the live best ask and an ask above the live best bid. It reads the contract's live book immediately before each place/amend; the chain `bid`/`ask` are theoretical, not the matching-engine book.
- If an amend still returns `amend_would_cross`, the engine cancels the old order and re-places at the buffered price on the next cycle instead of retrying the same crossing amend.
- Transient amend failures back off exponentially per order with throttled warnings; a terminal/vanished-order race (`options_unknown_order`) clears the stale quote immediately for replacement on the next cycle.
- Rejected orders already in the ledger are immutable history. The buffer stops new `amend_would_cross` rows; it cannot delete old ones.
- Open orders, account collateral and positions come from the private options `SNAPSHOT`/`OVERVIEW_PATCH` stream; REST overview and open-order reconciliation remain the fallback when the stream is unavailable or during periodic reconciliation (every `OPTIONS_RECONCILE_EVERY` cycles). Startup cancels all user options orders for a clean book.
- Delta hedging, portfolio/SPAN margin, and funding/PnL attribution are not implemented; the venue handles premium, settlement and margin.

## Delivery futures market maker

The delivery engine discovers inverse coin-margined BTC/ETH quarterly targets from `/api/v1/backends`, reads marks/books from the public `/md/ws` stream and account positions/order/fill updates from the private desk WebSocket (with periodic `/api/v1/backends` + `/api/v1/book` + `/api/v1/perp/account` reconciliation and immediate REST fallback if either stream degrades), and quotes post-only orders through the shared `/api/v1/orders` API with `volume_unit:"base"` (integer contracts). Collateral and contract margin are denominated in the base coin.

```shell
DELIVERY_TRADING_ENABLED=true \
DELIVERY_USER_ID=3 \
DELIVERY_ORDER_SIZE=1 \
DELIVERY_MAX_POSITION=10 \
DELIVERY_HALF_SPREAD_BPS=2 \
DELIVERY_INVENTORY_SKEW_BPS=5 \
DELIVERY_DEPTH_LEVELS=5 \
DELIVERY_DEPTH_STEP_BPS=2 \
DELIVERY_DEPTH_SIZE_GROWTH=1.35 \
RUST_LOG=info \
cargo run --bin delivery_mm
```

Observe only with `DELIVERY_TRADING_ENABLED=false`; the engine still logs the fair value, reservation price and intended bid/ask ladder according to `RUST_LOG`. Use `DELIVERY_TARGETS=btcusd-261225,ethusd-261225` to pin a subset; otherwise all delivery targets are quoted.

- Fair value is the delivery mark from `.perp.mark`; quotes are skipped and existing orders are cancelled when the mark is missing or older than `DELIVERY_MARK_MAX_AGE_MS`, or when it jumps by more than `DELIVERY_MAX_MARK_JUMP_BPS` against the last accepted mark.
- Each side builds a multi-level ladder like the perpetual market maker: `DELIVERY_DEPTH_LEVELS` levels, spacing starting from `DELIVERY_HALF_SPREAD_BPS` and widening by `DELIVERY_DEPTH_STEP_BPS` per level, and sizes growing by `DELIVERY_DEPTH_SIZE_GROWTH`. Per-level size and gap multipliers drift within `DELIVERY_DEPTH_SIZE_JITTER` every `DELIVERY_DEPTH_REFRESH_MS`.
- Quote prices are rounded to the venue tick and orders to the contract step, kept inside the live opposite best quote, skewed by signed position (`DELIVERY_INVENTORY_SKEW_BPS`), and the whole side ladder is capped by remaining `DELIVERY_MAX_POSITION` capacity from the best level outward.
- Quotes stop and are cancelled inside `DELIVERY_CUTOFF_SECS` before the target's cutoff/expiry or when the venue returns a non-`TRADING` phase/status.
- Startup and shutdown sweep the delivery maker account (`3`) orders on each delivery target; amends run in place, and a periodic reconcile adopts or cancels untracked orders. Writes share the per-target venue lease with the simulator.
- On HTTP 4xx the target backs off exponentially (up to `DELIVERY_RECOVERY_MAX_MS`); mark/price-band/contract-not-trading errors are retried when the venue is healthy again.
- Stop cancels strategy orders but never flattens delivery inventory; expiry settlement is handled by the venue.

## Trade simulator

`src/bin/trade_sim.rs` is a BFF-only volume simulator for every asset type. Each cycle it composes the live book and target metadata from `/api/v1/backends`, `/api/v1/book`, the product exchange-info/contracts endpoints and `/api/v1/perp/account` (perp/delivery), then generates a round-trip print using simulator account `5` for all asset types (per-asset env overrides remain available). For **spot** it alternates buys and sells and sends a marketable IOC limit order at the live best quote — buy at the best ask, sell at the best bid — capped to the lesser of its configured size and the best-level volume, so resting spot makers (account `1`) receive real fills and maker history. **Perpetual**, **options** and **delivery** likewise send marketable IOC limit orders at the opposite best quote, sized to the lesser of the configured size and the best-level volume (or the whole best level with `SIM_TAKE_FULL_LEVEL`), closing with `reduce_only` when a position is open. Options rotate round-robin across every `TRADING` QQQ contract discovered from `/eapi/v1/exchangeInfo`, dropping contracts inside the pre-expiry cutoff (`SIM_OPTIONS_EXPIRY_CUTOFF_SECS`, 300s default) and rolling to the newly listed settlement-date chain automatically; a pinned `SIM_OPTIONS_CONTRACTS` list falls back to the active trading set once all pins expire. Delivery targets are discovered from `/api/v1/backends`, deduplicated, rotated round-robin and dropped inside `SIM_DELIVERY_CUTOFF_SECS`; account `5` is funded in base coin (BTC/ETH) from its spot balance through `/api/v1/wallet/transfer` when delivery collateral is low.

```shell
SIM_TRADING_ENABLED=true \
SIM_INTERVAL_MS=1000 \
SIM_OPTIONS_FUND_USD=100000 \
SIM_DELIVERY_FUND_AMOUNT=0.1 \
RUST_LOG=info \
cargo run --bin trade_sim
```

It uses public/BFF HTTP endpoints only: `/api/v1/backends`, `/api/v1/book`, `/api/v3/exchangeInfo`, `/fapi/v1/exchangeInfo`, `/delivery/v1/contracts`, `/options/v1/contract` and `/api/v1/perp/account` for metadata/books, `/api/v3/openOrders` and `/fapi/v1/openOrders` for open orders, `/api/v1/orders`, `/api/v1/orders/{intent_id}`, `/api/v1/orders/cancel` and `/api/v1/orders/amend` for spot/perp/delivery, `/options/v1/orders` for options, and `/api/v1/wallet/transfer` for optional options/delivery collateral top-up. The taker uses account `5` throughout; when options collateral is low it deposits from the same account's spot quote balance, and when delivery collateral is low it deposits the base coin from spot. Empty books and spot targets outside their exchange regular session (`phase=closed` /
`marketHours.status=closed`, for example SPYI/USD outside NYSE hours) are reported as skipped cycles
and retried on the next tick without triggering venue error backoff. Close-only targets are skipped from backend status; other failed venue requests use bounded per-asset backoff and resume automatically without a restart, and venue `503` mark-unhealthy risk halts are treated as skipped cycles rather than simulator failures. Startup and a periodic sweep cancel only stale resting orders whose `clientOrderId` starts with `trade-sim-` on that account, so manual orders sharing the account can never be cancelled. Stale-order cleanup already terminal (`order_terminal`) is treated as benign, and the startup log includes the simulator PID and account mapping so duplicate processes on a shared account/target are visible; run only one simulator per account and target because two processes would cancel each other's leftover quotes. Empty/unrecognized client ids are left untouched. On a shared host the maker and simulator serialize venue writes per target through a lock file (`liquidity-rs-<target>.venue.lock` in the system temp directory), which prevents a fill from racing an in-flight amend in the local ledger for spot, perp and delivery. Consecutive maker writes leave a short handoff gap on the lease so the simulator is not starved behind a burst of queued amends. Run all three spot makers (GBP/USD, SPYI/USD, XAU/USD on account `1`), the perp maker (account `2`), perp scalper (account `6`), delivery maker (account `3`), options maker (account `4`) and all trade simulators (account `5`) under `scripts/supervise-bots.sh` to restart crashed children automatically and rotate oversized logs on restart and periodically while running. Use `SIM_TRADING_ENABLED=false` for a dry run, `SIM_OPTIONS_CONTRACTS=QQQ-…,…` to pin option contracts, and `SIM_MAX_CYCLES=N` for a bounded run.

## Configuration

`.env` is ignored by Git and is **not loaded automatically**. Export variables in the shell, or use:

```shell
set -a
source .env
set +a
```

`.env.example` lists all settings.

### Common

| Variable | Default | Purpose |
|---|---|---|
| `DEMO_REST_URL` | `http://127.0.0.1:8080` | Demo REST root |
| `DEMO_WS_URL` | `ws://127.0.0.1:8080/md/ws` | Binance-style market-data WebSocket (the private stream root is derived from this URL and `DEMO_REST_URL`) |
| `DELIVERY_WS_URL` | derived from `DELIVERY_REST_URL` + `/md/ws` | Optional public market-data WebSocket URL for delivery futures |
| `DEMO_TARGET` | `gbpusd` | Spot/perp venue target |
| `DEMO_USER_ID` | `1` spot / `2` perp / `6` scalp | Market-maker ledger user (default selected from `DEMO_TARGET` and `MM_STRATEGY`) |
| `MM_TRADING_ENABLED` | `false` | Spot/perp order submission |
| `MM_STRATEGY` | `maker` | `maker` (spot/perp ladder) or `scalp` (perpetual scalper) |
| `LIQUIDITY_LOG_LEVEL` | `info` | Nautilus logger level (`NAUTILUS_LOG` overrides the full logger spec; by default the benign `nautilus_model::types::quantity` warnings and per-event INFO logs from `nautilus_common::cache`, `nautilus_trading::strategy`, `nautilus_execution::engine` and `nautilus_portfolio::portfolio` are suppressed) |

### Spot and perpetual

| Variable | Default | Purpose |
|---|---|---|
| `MM_ORDER_SIZE` | `1` | Base quantity per level |
| `MM_MAX_POSITION` | `100` | Maximum net base position |
| `MM_HALF_SPREAD` | `0.001` | Best-quote distance from reservation price |
| `MM_INVENTORY_SKEW` | `0.00001` | Reservation-price adjustment per base unit held |
| `MM_DEPTH_LEVELS` | `5` | Price levels per side |
| `MM_DEPTH_STEP_BPS` | `4` | Base spacing between levels |
| `MM_DEPTH_SIZE_GROWTH` | `1.35` | Size multiplier per deeper level |
| `MM_DEPTH_SIZE_JITTER` | `0.15` | Band for size/gap random walk |
| `MM_DEPTH_REFRESH_MS` | `4000` | Size/gap refresh cadence |
| `MM_FALLBACK_FAIR_PRICE` | last trade | Empty-book fair value override |
| `MM_STATIC_FAIR_PRICE` | unset | Fixed fair value override for targets with no external mark feed |
| `MM_REQUOTE_INTERVAL_MS` | `500` | Periodic review cadence |
| `MM_CANCEL_STALE_ON_START` | `true` | Cancel the target's stale orders before quoting |
| `MM_RECOVERY_INITIAL_MS` | `1000` | Initial venue recovery backoff |
| `MM_RECOVERY_MAX_MS` | `30000` | Maximum venue recovery backoff |
| `MM_ORDER_ROTATE_EVENTS` | `4096` | Cancel and replace a resting order once its cached Nautilus event history reaches this size (`0` disables) |
| `SCALP_ORDER_SIZE` | `0.001` | Base quantity per scalper entry order |
| `SCALP_MAX_POSITION` | `0.01` | Maximum absolute base position for the scalper |
| `SCALP_HALF_SPREAD_BPS` | `0.5` | Half-spread from mark for passive entry quotes |
| `SCALP_TAKE_PROFIT_BPS` | `1.5` | Take-profit distance from fill price |
| `SCALP_STOP_LOSS_BPS` | `3.0` | Stop-loss distance from fill price; triggers reduce-only IOC close |
| `SCALP_MAX_HOLD_MS` | `5000` | Maximum hold time before reduce-only IOC timeout close |
| `SCALP_REFRESH_MS` | `200` | Scalper review/requote cadence |
| `SCALP_COOLDOWN_MS` | `500` | Pause between completed round trips |
| `SCALP_LEVERAGE` | `5` | Leverage sent with scalper perpetual orders |

### Options

| Variable | Default | Purpose |
|---|---|---|
| `OPTIONS_REST_URL` | `http://127.0.0.1:8080` | Options/BFF REST root |
| `OPTIONS_UNDERLYING` | `QQQ` | Option underlying |
| `OPTIONS_EXPIRIES` | unset (auto) | Optional comma-separated pinned rolling slots; expired/missing slots backfill with nearest eligible chains |
| `OPTIONS_MAX_EXPIRIES` | `0` | Nearest-N cap for automatic discovery (`0` = all) |
| `OPTIONS_EXPIRY_HORIZON_DAYS` | `120` | Ignore chains expiring beyond this horizon |
| `OPTIONS_EXPIRY_CUTOFF_SECS` | `300` | Stop quoting this long before expiry |
| `OPTIONS_USER_ID` | `4` | Options market-maker ledger user |
| `OPTIONS_TRADING_ENABLED` | `false` | Submit options orders |
| `OPTIONS_ORDER_SIZE` | `1` | Contracts per side |
| `OPTIONS_MAX_POSITION` | `2` | Max signed contracts per contract |
| `OPTIONS_EDGE_BPS` | `30` | Half-spread from mark, in bps |
| `OPTIONS_INVENTORY_SKEW_BPS` | `20` | Reservation shift per held contract |
| `OPTIONS_TICK` | `0.01` | Price tick |
| `OPTIONS_CROSS_BUFFER_TICKS` | `3` | Ticks kept away from the live opposite best quote |
| `OPTIONS_MULTIPLIER` | `100` | Contract multiplier for premium checks |
| `OPTIONS_REFRESH_MS` | `1000` | Chain/quote cycle |
| `OPTIONS_LEVERAGE` | `5` | Requested leverage for short options |
| `OPTIONS_MARGIN_BUFFER_BPS` | `500` | Fraction of free collateral reserved |
| `OPTIONS_MIN_BUFFER` | `5000` | Absolute free-collateral reserve |
| `OPTIONS_MAX_ACTIONS_PER_CYCLE` | `60` | Place/amend/cancel cap per cycle |
| `OPTIONS_MAX_OPEN_ORDERS` | `400` | Local open-order cap |
| `OPTIONS_RECONCILE_EVERY` | `5` | Cycles between open-order reconciliations |
| `OPTIONS_DEPOSIT_USD` | unset | Optional spot→options deposit at startup |
| `RUST_LOG` | `info` | Options engine log level |

### Delivery

| Variable | Default | Purpose |
|---|---|---|
| `DELIVERY_REST_URL` | `http://127.0.0.1:8080` | BFF REST root |
| `DELIVERY_USER_ID` | `3` | Delivery market-maker ledger user |
| `DELIVERY_TARGETS` | unset (all) | Optional comma-separated delivery target allowlist |
| `DELIVERY_TRADING_ENABLED` | `false` | Submit delivery orders |
| `DELIVERY_LEVERAGE` | `5` | Requested leverage for delivery orders |
| `DELIVERY_ORDER_SIZE` | `1` | Best-level contracts per side; deeper levels grow from this |
| `DELIVERY_MAX_POSITION` | `10` | Maximum absolute signed contracts per target; caps the whole ladder |
| `DELIVERY_HALF_SPREAD_BPS` | `2` | Half-spread from reservation price, in bps |
| `DELIVERY_INVENTORY_SKEW_BPS` | `5` | Reservation shift at full position, in bps |
| `DELIVERY_DEPTH_LEVELS` | `5` | Price levels per side, including the best quote |
| `DELIVERY_DEPTH_STEP_BPS` | `2` | Base spacing between consecutive depth levels |
| `DELIVERY_DEPTH_SIZE_GROWTH` | `1.35` | Size multiplier per deeper level |
| `DELIVERY_DEPTH_SIZE_JITTER` | `0.15` | Band for per-level size/gap random walk |
| `DELIVERY_DEPTH_REFRESH_MS` | `4000` | Size/gap refresh cadence |
| `DELIVERY_REFRESH_MS` | `1000` | Quote cycle |
| `DELIVERY_WAIT_MS` | `1000` | Per-request ledger wait (`<= 2000`) |
| `DELIVERY_MARK_MAX_AGE_MS` | `15000` | Cancel quotes when the venue mark is older than this |
| `DELIVERY_MAX_MARK_JUMP_BPS` | `1000` | Pause quotes when the mark jumps more than this against the last accepted mark |
| `DELIVERY_CUTOFF_SECS` | `300` | Stop quoting this long before target cutoff/expiry |
| `DELIVERY_RECOVERY_INITIAL_MS` | `1000` | Initial per-target failure backoff |
| `DELIVERY_RECOVERY_MAX_MS` | `30000` | Maximum per-target failure backoff |
| `DELIVERY_RECONCILE_EVERY` | `5` | Cycles between target discovery and orphan reconciliation |
| `RUST_LOG` | `info` | Delivery engine log level |

### Trade simulator

| Variable | Default | Purpose |
|---|---|---|
| `SIM_REST_URL` | `http://127.0.0.1:8080` | BFF REST root |
| `SIM_USER_ID` | `5` | Trade-simulator account for all assets (`trade-sim-` client ids only) |
| `SIM_SPOT_USER_ID` | `5` | Optional per-asset spot override |
| `SIM_PERP_USER_ID` | `5` | Optional per-asset perpetual override |
| `SIM_DELIVERY_USER_ID` | `5` | Optional per-asset delivery override |
| `SIM_OPTIONS_USER_ID` | `5` | Optional per-asset options override |
| `SIM_ASSETS` | `spot,perp,options,delivery` | Enabled asset types |
| `SIM_INTERVAL_MS` | `1000` | Cycle interval |
| `SIM_TRADING_ENABLED` | `true` | Submit orders (`false` = dry run) |
| `SIM_ORDER_WAIT_MS` | `2000` | Order-status poll timeout |
| `SIM_BOOK_DEPTH` | `5` | Depth used to read the live BBO |
| `SIM_SPOT_TARGET` | `gbpusd` | Spot target |
| `SIM_SPOT_SIZE` | `1` | Spot base size per trade |
| `SIM_TAKE_FULL_LEVEL` | `true` | Consume the full best-level volume for perp/options so the maker order closes instead of partial-filling |
| `SIM_PERP_TARGET` | `btcusdt-perp` | Perpetual target |
| `SIM_PERP_SIZE` | `0.001` | Perpetual base size per trade |
| `SIM_PERP_LEVERAGE` | `5` | Perpetual leverage |
| `SIM_OPTIONS_UNDERLYING` | `QQQ` | Options underlying |
| `SIM_OPTIONS_CONTRACTS` | unset (all trading) | Optional comma-separated option contract list |
| `SIM_OPTIONS_SIZE` | `1` | Option contracts per trade |
| `SIM_OPTIONS_LEVERAGE` | `5` | Options leverage |
| `SIM_OPTIONS_FUND_USD` | `100000` | Max spot→options top-up per funding check from the taker's spot quote balance (`0` disables) |
| `SIM_OPTIONS_MIN_COLLATERAL` | `10000` | Top up when options available collateral is below this |
| `SIM_OPTIONS_EXPIRY_CUTOFF_SECS` | `300` | Stop selecting option contracts this long before expiry |
| `SIM_DELIVERY_TARGETS` | unset (all) | Optional comma-separated delivery target allowlist |
| `SIM_DELIVERY_SIZE` | `1` | Delivery contracts per trade |
| `SIM_DELIVERY_LEVERAGE` | `5` | Delivery leverage |
| `SIM_DELIVERY_FUND_AMOUNT` | `0.1` | Max base-coin spot→delivery top-up per funding check (`0` disables) |
| `SIM_DELIVERY_MIN_COLLATERAL` | `0.05` | Top up when delivery available base collateral is below this |
| `SIM_DELIVERY_CUTOFF_SECS` | `300` | Stop selecting delivery targets this long before cutoff/expiry |
| `SIM_FUND_WAIT_MS` | `15000` | Funding settlement wait |
| `SIM_MAX_OPTION_ATTEMPTS` | `16` | Contracts checked per cycle for a tradable BBO |
| `SIM_MAX_CYCLES` | `0` | Stop after N cycles (`0` = continuous) |
| `SIM_RECOVERY_INITIAL_MS` | `1000` | Initial per-asset recovery backoff |
| `SIM_RECOVERY_MAX_MS` | `30000` | Maximum per-asset recovery backoff |
| `SIM_ORDER_SWEEP_MS` | `30000` | Periodic stale-own-order cleanup interval |
| `RUST_LOG` | `info` | Simulator log level |

## Order lifecycle and recovery

- **Startup sweep** — with trading enabled, the market-maker bots use accounts `1` (spot), `2` (perpetual maker), `3` (delivery), `4` (options) and `6` (perpetual scalper) and cancel their own resting orders on that account/target before quoting. The trade simulator uses account `5` for all asset types and only cancels stale `trade-sim-` client ids.
- **Live-order rotation and history purge** — Nautilus keeps an unbounded event list on each live `OrderAny`, so a continuously amended order grows without bound. Once a resting spot/perp order reaches `MM_ORDER_ROTATE_EVENTS` cached events (4096 default, `0` disables), the strategy cancels it, keeps the ladder slot until the cancel event frees it, and lets the next requote place a fresh order. Terminal orders and account events are purged on a 5-minute cadence (closed orders after a 1-minute buffer, account events older than 60 minutes).
- **Perpetual orphan sweep** — every 30 seconds the Nautilus execution adapter cancels venue orders older than 10 seconds that are not in its current sequence map. This cleans up after BFF port-forward outages or interrupted amends.
- **Perpetual amend sequences** — the venue reports an intermediate ledger sequence before the engine binds the replacement. The adapter waits for the `amended` event (or resolves the live sequence from venue state) before the next amend.
- **Options reconciliation** — open orders are read from the global options order feed every five cycles; quotes missing from the feed are dropped.
- **Options crossing protection** — live-book crossing buffer (3 ticks default) plus cancel/replace on `amend_would_cross`; place prices are clamped with the same live book.
- **Venue ledger resets** — `no ledger intent for engine sequence …` and `no perp order for sequence …` mean the venue forgot the order. The adapter closes it locally and the strategy re-submits; a stale venue order is cleaned by the orphan sweep.
- **Unresolved submissions** — a timeout or 5xx submit leaves the order pending instead of being converted into a rejection. The adapter keeps reconciling pending submissions by client order id after a 35-second grace window: if the venue knows the order it binds/accepts or rejects it; if two authoritative lookups still report not found, it closes the local order as canceled so the strategy frees the slot instead of wedging forever after an outage.
- **Rejected amends** — if a maker amend is rejected for a non-pending reason (for example `amend_would_cross` after a fast mark move), the strategy cancels that quote and lets the next requote replace it instead of repeatedly retrying the rejected amend.
- **Mark-risk halts** — a 503 such as `perp mark is older than 5000 ms` or `no fresh index sources` means the venue did not create the order. The adapter treats it as a retryable rejection, clears the slot, and re-submits when the mark is healthy instead of leaving the strategy stuck.
- **Terminal close-only** — `target_closed` / `close-only` means the venue's replicated target gate is closed. The spot/perp maker and perpetual scalper cancel their resting orders and halt without resubmitting; restart them after the operator reopens the target. The trade simulator skips close-only targets from `/api/v1/backends`.
- **Immediate IOC fills** — the private event stream can publish a fill before the submit intent response maps the engine sequence to a client order id. Unknown-sequence events are buffered briefly and replayed when `accept_order` binds the sequence. A terminal cancel/expire event also carries the unexecuted remainder; if the tracked fill is short of `quantity - remainder`, the adapter synthesizes the missing fill before emitting the cancel. The scalper additionally reconciles its position from the 2s venue account snapshot after a rejected reduce-only exit or stale IOC, so a private-stream gap can never trap it in an `invalid_order` retry loop.

## Operations

Logs default to suppressing the high-volume per-event INFO streams from Nautilus (`nautilus_common::cache` order/account purge messages, `nautilus_trading::strategy`, `nautilus_execution::engine`, `nautilus_portfolio::portfolio`) plus the benign `nautilus_model::types::quantity` warning; set `NAUTILUS_LOG` to a full logger spec to inspect them. Application (`liquidity_rs`) logs remain at `LIQUIDITY_LOG_LEVEL`/`RUST_LOG`.

| Process | Log |
|---|---|
| Spot | `liquidity-rs.log` |
| SPYI/USD spot | `liquidity-rs-spyi.log` |
| XAU/USD spot | `liquidity-rs-xau.log` |
| Perpetual maker | `liquidity-rs-perp.log` |
| Perpetual scalper | `liquidity-rs-perp-scalp.log` |
| Options | `options-mm.log` |
| Delivery | `delivery-mm.log` |
| Trade simulator | `trade-sim.log` |
| SPYI trade simulator | `trade-sim-spyi.log` |
| XAU trade simulator | `trade-sim-xau.log` |

Check running processes:

```shell
pgrep -fl 'target/debug/liquidity-rs|target/debug/options_mm|target/debug/delivery_mm|target/debug/trade_sim'
```

Stop a bot:

```shell
kill -INT <pid>
```

Restart examples:

```shell
# spot
nohup env MM_TRADING_ENABLED=true LIQUIDITY_LOG_LEVEL=info \
  ./target/debug/liquidity-rs > liquidity-rs.log 2>&1 &

# perpetual maker
nohup env DEMO_TARGET=btcusdt-perp MM_TRADING_ENABLED=true \
  MM_ORDER_SIZE=0.001 MM_MAX_POSITION=0.05 \
  MM_HALF_SPREAD=10 MM_INVENTORY_SKEW=200 \
  MM_DEPTH_LEVELS=5 MM_DEPTH_STEP_BPS=2 \
  LIQUIDITY_LOG_LEVEL=info \
  ./target/debug/liquidity-rs > liquidity-rs-perp.log 2>&1 &

# perpetual scalper
nohup env DEMO_TARGET=btcusdt-perp DEMO_USER_ID=6 MM_STRATEGY=scalp \
  MM_TRADING_ENABLED=true SCALP_ORDER_SIZE=0.001 SCALP_MAX_POSITION=0.02 \
  SCALP_HALF_SPREAD_BPS=0.5 SCALP_TAKE_PROFIT_BPS=1.5 SCALP_STOP_LOSS_BPS=3.0 \
  LIQUIDITY_LOG_LEVEL=info \
  ./target/debug/liquidity-rs > liquidity-rs-perp-scalp.log 2>&1 &

# options
nohup env OPTIONS_TRADING_ENABLED=true OPTIONS_EDGE_BPS=30 \
  OPTIONS_LEVERAGE=5 RUST_LOG=info \
  ./target/debug/options_mm > options-mm.log 2>&1 &

# delivery
nohup env DELIVERY_TRADING_ENABLED=true DELIVERY_HALF_SPREAD_BPS=2 \
  DELIVERY_LEVERAGE=5 RUST_LOG=info \
  ./target/debug/delivery_mm > delivery-mm.log 2>&1 &
```

Keep the terminal port-forward alive with a restart loop:

```shell
while true; do
  kubectl -n match-quickstart port-forward svc/quick-terminal 8080:80
  sleep 2
done
```

If the forward drops, venue requests fail, the spot/perp bots log transport errors, and their orphan sweep cleans any resulting duplicates after recovery.

## Layout

- `src/adapter/` — Nautilus factories, instrument mapping, live data/execution clients, startup/orphan sweeps.
- `src/venue/` — exact-decimal demo DTOs, REST client, public/private WebSocket clients, local book synchronization.
- `src/quoting.rs` — deterministic spot/perp ladder construction, caps, and unit tests.
- `src/reference.rs` — shared mark price for mark-enabled markets (perpetuals and SPYI/USD, XAU/USD spot), with a 15s staleness bound.
- `scripts/xau-index-feed.py` / `scripts/deploy-xau-index.sh` — external XAU/USD spot mark source and deployment helper.
- `src/strategy.rs` — Nautilus spot/perp market-maker strategy and order-lifecycle handling.
- `src/scalper.rs` — Nautilus perpetual scalping strategy and reduce-only position exits.
- `src/options/` — QQQ options chain discovery, mark-driven quoting, margin budget, native options order API.
- `src/bin/options_mm.rs` — options engine entry point.
- `src/delivery/` — delivery BFF client, state/order models and mark-driven inverse-futures quoting engine.
- `src/bin/delivery_mm.rs` — delivery engine entry point.
- `src/trade_sim.rs` — BFF-only spot/perpetual/options/delivery volume simulator.
- `src/main.rs` — spot/perp environment bootstrap and `LiveNode` assembly.

## Current safety limits

- Nautilus startup reconciliation is **disabled**. Single-order queries are implemented, but bulk open-order/fill reports are not; do not enable `.with_reconciliation(true)` until those are implemented.
- Public Nautilus order-book delta/depth subscriptions are not implemented. Spot/perp consume quote ticks derived from validated depth and `bookTicker`; options use the chain mark REST feed.
- Only limit orders with GTC, IOC, or FOK are accepted by the Nautilus adapter. Spot/perp use GTC post-only; options use GTC post-only through the native API.
- Venue order history does not include the original client order ID. The Nautilus adapter keeps a client-order/intent/engine-sequence map only for orders submitted in the current process.
- `symbol.locked` in the demo state is not an order gate: the venue still accepts and rests orders while it reports `true`.
- The perpetual ledger rejects prices outside ±500 bps of the mark (`perp_price_band`); delivery contracts likewise reject limits outside their price band relative to the delivered mark.
- Delivery margin and PnL are base-coin denominated and use the venue contract multiplier; the maker quotes integer contracts and does not model settlement/PnL locally.
- Options `Listed`/`PENDING` contracts cannot be quoted until the venue status is `TRADING`.
- Options stress margin is conservative and does not net positions; full two-sided coverage of every active contract needs ~`$1.8–1.9M`.
- Rejected options orders are immutable ledger history. The live-book crossing buffer prevents new `amend_would_cross`/`post_only_would_cross` rows but cannot delete old ones.
- Options delta hedging, portfolio/SPAN margin and funding/PnL attribution are not implemented.
- HTTP 4xx responses are explicit rejections. Timeouts and 5xx remain unresolved for recovery instead of being reported as rejected; gateway/HTML 502–504 transport failures and connection resets are classified as retryable venue outages that arm shared recovery backoff instead of looping per-order cancel/requote storms. A 404 `order_not_found` from an intent status poll is retried for up to 500 ms before failing because the perp ledger's read-after-write guard can briefly return a stale follower read after submit.
- The cross-process venue write lease covers only the venue write request, not intent polling or amend-event waits. A pending `202 pending_amend` intent that cannot be resolved emits `OrderModifyRejected` for its command and clears local amend state instead of falling through to `OrderUpdated`; matcher-event rejections clear local pending amend state without emitting a conflicting duplicate rejection.
- Periodic INFO summaries (`ladder`, `delivery ladder`, `options: expiries=`, `trade sim summary`) are rate-limited to roughly once per minute (per-placement/cancel, per-fill simulator outcomes and scalper quote decisions are DEBUG), while fills, warnings and actionable state changes remain visible.
- This is an initial local integration, not a production-certified low-latency deployment. Measure wire-to-quote and fill-to-hedge latency before making performance claims.

## Troubleshooting

| Symptom | Check |
|---|---|
| Terminal shows no orders | `pgrep` bots; curl `/api/v1/backends` and `/api/v1/book?target=gbpusd`; check the 8080 port-forward |
| Perp book has stale bids/no asks | Restart the perp bot; startup sweep clears the target, orphan sweep cleans runtime leftovers |
| Perp book empty / not quoting | Check `perp.mark.timestamp_ms` age and `/md/ready`; mark-risk 503s are retried, restore the mark source if stale |
| Spot/perp duplicate orders after an outage | Restart the bot; `MM_CANCEL_STALE_ON_START=true` cancels the stale ladder |
| Options order shows `Rejected` | Inspect `/api/v1/events?target=<symbol>`; `amend_would_cross`/`post_only_would_cross` rows are historical, new ones are clamped to the live book |
| Options place fails `insufficient_collateral` | The margin budget is exhausted; deposit more USD or reduce open orders |
| Options chain missing | Check the venue status; the engine adds the chain automatically once its contracts are `TRADING` and inside the horizon |
| Delivery target idle | Check `perp.mark.timestamp_ms` age/health and target `phase`/`tradingStatus`; stale marks or non-trading phases cancel quotes |
| Delivery funding `insufficient` | Fund the account's delivery base-coin balance from spot (the simulator does this automatically for account 5) |
| `no ledger intent` / `no perp order` | Venue ledger reset/sequence drift; the adapter self-heals, verify the orphan sweep log |
| `perp_price_band` rejection | Quote is outside ±500 bps of mark; widen/adjust `MM_HALF_SPREAD`/depth |
| Port-forward keeps dropping | Run the restart loop above; all bots recover automatically |
