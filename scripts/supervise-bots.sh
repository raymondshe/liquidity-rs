#!/usr/bin/env bash
# Supervise the spot maker, perp maker, delivery maker, options maker and trade simulator.
# Account mapping: makers use 1 spot, 2 perpetual (maker/scalper), 3 delivery,
# 4 options; simulators use 1001 spot, 1002 perpetual, 1003 delivery, 4 options.
# Restarts any exited child and rotates oversized logs on restart.
set -u

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT" || exit 1

PIDFILE="${TMPDIR:-/tmp}/liquidity-rs-bots-supervisor.pid"
if [ -f "$PIDFILE" ]; then
  old_pid="$(cat "$PIDFILE" 2>/dev/null || true)"
  if [ -n "$old_pid" ] && kill -0 "$old_pid" 2>/dev/null; then
    echo "supervisor already running pid=$old_pid"
    exit 0
  fi
fi
echo $$ > "$PIDFILE"

PIDS=()
cleanup() {
  trap - TERM INT EXIT
  # Capture grandchildren before terminating the supervising subshells; the
  # subshells would otherwise exit immediately and reparent long-running
  # binaries that take longer than a second to shut down.
  local children=()
  local pid child
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    while IFS= read -r child; do
      [ -n "$child" ] && children+=("$child")
    done < <(pgrep -P "$pid" 2>/dev/null || true)
  done
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill -TERM "$pid" 2>/dev/null || true
  done
  for child in "${children[@]:-}"; do
    [ -n "$child" ] || continue
    kill -TERM "$child" 2>/dev/null || true
  done
  sleep 2
  for child in "${children[@]:-}"; do
    [ -n "$child" ] || continue
    kill -KILL "$child" 2>/dev/null || true
  done
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill -KILL "$pid" 2>/dev/null || true
  done
  rm -f "$PIDFILE"
  exit 0
}
trap cleanup TERM INT EXIT

rotate_if_large() {
  local log="$1"
  local size
  size="$(stat -f%z "$log" 2>/dev/null || stat -c%s "$log" 2>/dev/null || echo 0)"
  if [ "$size" -gt 52428800 ]; then
    mv -f "$log" "$log.1"
  fi
}

rotate_running_if_large() {
  local log="$1"
  local size
  size="$(stat -f%z "$log" 2>/dev/null || stat -c%s "$log" 2>/dev/null || echo 0)"
  if [ "$size" -gt 52428800 ]; then
    # A supervised child appends to this log via an inherited fd. Truncate in
    # place instead of renaming so the running writer keeps appending to the
    # active path; keep one rotated snapshot for post-mortems.
    cp -f "$log" "$log.1" 2>/dev/null || true
    : > "$log"
  fi
}

supervise() {
  local name="$1"
  local log="$2"
  shift 2
  while true; do
    rotate_if_large "$log"
    printf '[%s] supervisor starting %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$name" >> "$log"
    "$@" >> "$log" 2>&1 &
    local child=$!
    local last_stop_notice=0
    local last_rotate_check=0
    while true; do
      local state
      state="$(ps -o stat= -p "$child" 2>/dev/null | tr -d '[:space:]')"
      if [ -z "$state" ] || [[ "$state" == Z* ]]; then
        break
      fi
      local now
      now="$(date +%s)"
      if [ $((now - last_rotate_check)) -ge 30 ]; then
        last_rotate_check=$now
        rotate_running_if_large "$log"
      fi
      if [[ "$state" == *T* ]]; then
        if [ $((now - last_stop_notice)) -ge 10 ]; then
          printf '[%s] supervisor: %s pid=%s is stopped (state=%s); sending SIGCONT\n' \
            "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$name" "$child" "$state" >> "$log"
          last_stop_notice=$now
        fi
        kill -CONT "$child" 2>/dev/null || true
      fi
      sleep 1
    done
    wait "$child"
    code=$?
    printf '[%s] supervisor: %s exited code=%s; restarting in 2s\n' \
      "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$name" "$code" >> "$log"
    sleep 2
  done
}

supervise spot-mm liquidity-rs.log \
  env MM_FALLBACK_FAIR_PRICE="${MM_FALLBACK_FAIR_PRICE:-1.3}" \
  DEMO_USER_ID=1 MM_TRADING_ENABLED=true LIQUIDITY_LOG_LEVEL=info \
  ./target/debug/liquidity-rs &
PIDS+=("$!")

# SPYI follows the venue `<target>@markPrice@1s` stream (quick-spyi-index);
# MM_SPYI_FAIR_PRICE is only the startup/offline fallback.
supervise spyi-mm liquidity-rs-spyi.log \
  env DEMO_TARGET=spyiusd DEMO_USER_ID=1 MM_TRADING_ENABLED=true \
  MM_FALLBACK_FAIR_PRICE="${MM_SPYI_FAIR_PRICE:-51.06}" \
  MM_ORDER_SIZE=10 MM_MAX_POSITION=1000 MM_HALF_SPREAD=0.01 \
  MM_INVENTORY_SKEW=0.0001 MM_DEPTH_LEVELS=5 MM_DEPTH_STEP_BPS=4 \
  MM_DEPTH_SIZE_GROWTH=1.35 MM_DEPTH_SIZE_JITTER=0.15 \
  MM_DEPTH_REFRESH_MS=4000 MM_REQUOTE_INTERVAL_MS=500 \
  LIQUIDITY_LOG_LEVEL=info \
  ./target/debug/liquidity-rs &
PIDS+=("$!")

supervise perp-mm liquidity-rs-perp.log \
  env DEMO_USER_ID=2 DEMO_TARGET=btcusdt-perp MM_TRADING_ENABLED=true \
  MM_ORDER_SIZE=0.001 MM_MAX_POSITION=0.05 MM_HALF_SPREAD=10 \
  MM_INVENTORY_SKEW=200 MM_DEPTH_LEVELS=5 MM_DEPTH_STEP_BPS=2 \
  MM_DEPTH_SIZE_GROWTH=1.35 MM_DEPTH_SIZE_JITTER=0.15 MM_DEPTH_REFRESH_MS=4000 \
  MM_REQUOTE_INTERVAL_MS=1000 LIQUIDITY_LOG_LEVEL=info \
  ./target/debug/liquidity-rs &
PIDS+=("$!")

# XAU/USD spot maker follows the venue `<target>@markPrice@1s` stream from
# quick-xau-index (deploy with scripts/deploy-xau-index.sh); MM_XAU_FAIR_PRICE
# is only the startup/offline fallback. Inventory skew is zero to keep the
# book mid from feeding back on itself while the mark stream is unavailable.
supervise xau-mm liquidity-rs-xau.log \
  env DEMO_TARGET=xauusd DEMO_USER_ID=1 MM_TRADING_ENABLED=true \
  MM_FALLBACK_FAIR_PRICE="${MM_XAU_FAIR_PRICE:-3565}" \
  MM_ORDER_SIZE=1 MM_MAX_POSITION=100 MM_HALF_SPREAD=0.5 \
  MM_INVENTORY_SKEW=0 MM_DEPTH_LEVELS=5 MM_DEPTH_STEP_BPS=4 \
  MM_DEPTH_SIZE_GROWTH=1.35 MM_DEPTH_SIZE_JITTER=0 \
  MM_DEPTH_REFRESH_MS=4000 MM_REQUOTE_INTERVAL_MS=500 \
  LIQUIDITY_LOG_LEVEL=info \
  ./target/debug/liquidity-rs &
PIDS+=("$!")

# Perpetual scalper shares the perpetual account (user 2), with distinct
# client order tags so maker/scalper orders cannot collide. It keeps tight
# passive entries around the mark and exits with reduce-only take-profit/IOC.
supervise perp-scalp liquidity-rs-perp-scalp.log \
  env DEMO_USER_ID=2 DEMO_TARGET=btcusdt-perp MM_STRATEGY=scalp MM_TRADING_ENABLED=true \
  SCALP_ORDER_SIZE=0.001 SCALP_MAX_POSITION=0.02 SCALP_HALF_SPREAD_BPS=0.5 \
  SCALP_TAKE_PROFIT_BPS=1.5 SCALP_STOP_LOSS_BPS=3.0 SCALP_MAX_HOLD_MS=5000 \
  SCALP_REFRESH_MS=200 SCALP_COOLDOWN_MS=500 SCALP_LEVERAGE=5 \
  LIQUIDITY_LOG_LEVEL=info \
  ./target/debug/liquidity-rs &
PIDS+=("$!")

supervise delivery-mm delivery-mm.log \
  env DELIVERY_REST_URL=http://127.0.0.1:8080 DELIVERY_USER_ID=3 \
  DELIVERY_TRADING_ENABLED=true DELIVERY_ORDER_SIZE=1 DELIVERY_MAX_POSITION=10 \
  DELIVERY_HALF_SPREAD_BPS=2 DELIVERY_INVENTORY_SKEW_BPS=5 \
  DELIVERY_DEPTH_LEVELS=5 DELIVERY_DEPTH_STEP_BPS=2 \
  DELIVERY_DEPTH_SIZE_GROWTH=1.35 DELIVERY_DEPTH_SIZE_JITTER=0.15 \
  DELIVERY_DEPTH_REFRESH_MS=4000 \
  DELIVERY_REFRESH_MS=1000 DELIVERY_RECONCILE_EVERY=5 RUST_LOG=info \
  ./target/debug/delivery_mm &
PIDS+=("$!")

supervise trade-sim trade-sim.log \
  env SIM_ASSETS=spot,perp,options,delivery \
  SIM_SPOT_USER_ID=1001 SIM_PERP_USER_ID=1002 \
  SIM_DELIVERY_USER_ID=1003 SIM_OPTIONS_USER_ID=4 SIM_TRADING_ENABLED=true \
  SIM_SPOT_SIZE=1 SIM_PERP_SIZE=0.001 SIM_PERP_LEVERAGE=5 \
  SIM_OPTIONS_EXPIRY_CUTOFF_SECS=300 \
  SIM_DELIVERY_SIZE=1 SIM_DELIVERY_LEVERAGE=5 \
  SIM_DELIVERY_FUND_AMOUNT=0.1 SIM_DELIVERY_MIN_COLLATERAL=0.05 \
  SIM_INTERVAL_MS=1500 SIM_ORDER_WAIT_MS=2000 RUST_LOG=info \
  ./target/debug/trade_sim &
PIDS+=("$!")

supervise trade-sim-spyi trade-sim-spyi.log \
  env SIM_REST_URL=http://127.0.0.1:8080 SIM_SPOT_USER_ID=1001 SIM_ASSETS=spot \
  SIM_TRADING_ENABLED=true SIM_SPOT_TARGET=spyiusd SIM_SPOT_SIZE=1 \
  SIM_INTERVAL_MS=1500 SIM_ORDER_WAIT_MS=2000 RUST_LOG=info \
  ./target/debug/trade_sim &
PIDS+=("$!")

supervise trade-sim-xau trade-sim-xau.log \
  env SIM_REST_URL=http://127.0.0.1:8080 SIM_SPOT_USER_ID=1001 SIM_ASSETS=spot \
  SIM_TRADING_ENABLED=true SIM_SPOT_TARGET=xauusd SIM_SPOT_SIZE=1 \
  SIM_INTERVAL_MS=1500 SIM_ORDER_WAIT_MS=2000 RUST_LOG=info \
  ./target/debug/trade_sim &
PIDS+=("$!")

supervise options-mm options-mm.log \
  env OPTIONS_REST_URL=http://127.0.0.1:8080 OPTIONS_USER_ID=4 \
  OPTIONS_UNDERLYING=QQQ OPTIONS_EXPIRIES=1798156800000,1797454800000 \
  OPTIONS_EXPIRY_CUTOFF_SECS=300 OPTIONS_TRADING_ENABLED=true OPTIONS_EDGE_BPS=30 \
  OPTIONS_ORDER_SIZE=1 OPTIONS_MAX_POSITION=2 OPTIONS_LEVERAGE=5 \
  OPTIONS_MAX_ACTIONS_PER_CYCLE=60 OPTIONS_REFRESH_MS=1000 \
  OPTIONS_RECONCILE_EVERY=5 OPTIONS_MAX_OPEN_ORDERS=400 \
  RUST_LOG=info \
  ./target/debug/options_mm &
PIDS+=("$!")

wait
