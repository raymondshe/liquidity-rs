#!/usr/bin/env python3
"""Measure market-making related exchange API latency.

Designed to run against the local OrbStack deployment via the same
http://127.0.0.1:8080 endpoint the bots use. It covers read endpoints,
single-order place/amend/cancel across spot/perp/delivery/options, and batch
placement for all four products. Trade-sim should be paused while this runs
if it shares the probe user (the caller handles pause/resume); active makers
can keep running to reflect live background load.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import math
import os
import statistics
import subprocess
import sys
import threading
import time
import uuid
from typing import Any

import httpx

HEADER = {"X-Demo-Action": "submit"}


def now_ms() -> float:
    return time.perf_counter() * 1000.0


def percentile(sorted_values: list[float], p: float) -> float | None:
    if not sorted_values:
        return None
    index = max(0, min(len(sorted_values) - 1, math.ceil(p / 100.0 * len(sorted_values)) - 1))
    return sorted_values[index]


def summarize(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"n": 0}
    values = sorted(values)
    return {
        "n": len(values),
        "min_ms": round(values[0], 3),
        "mean_ms": round(statistics.fmean(values), 3),
        "p50_ms": round(percentile(values, 50), 3),
        "p90_ms": round(percentile(values, 90), 3),
        "p95_ms": round(percentile(values, 95), 3),
        "p99_ms": round(percentile(values, 99), 3),
        "max_ms": round(values[-1], 3),
    }


class Bench:
    def __init__(self, base_url: str, user: int) -> None:
        self.base_url = base_url.rstrip("/")
        self.user = user
        self.run_id = uuid.uuid4().hex[:8]
        self.client = httpx.Client(
            base_url=self.base_url,
            timeout=10.0,
            limits=httpx.Limits(max_connections=64, max_keepalive_connections=64),
        )
        self.counter = 0
        self.errors: list[str] = []

    def cid(self, tag: str) -> str:
        self.counter += 1
        return f"bench-mm-{self.run_id}-{tag}-{self.counter}"

    def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: Any = None,
        action: bool = False,
    ) -> tuple[float, int, bytes, Any]:
        headers = dict(HEADER) if action else None
        start = time.perf_counter_ns()
        response = self.client.request(method, path, params=params, json=body, headers=headers)
        elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
        raw = response.content
        data = None
        if raw:
            try:
                data = json.loads(raw)
            except Exception:
                data = None
        return elapsed_ms, response.status_code, raw, data

    def get(self, path: str, params: dict[str, Any] | None = None) -> tuple[float, int, bytes, Any]:
        return self.request("GET", path, params=params)

    def post(self, path: str, body: Any) -> tuple[float, int, bytes, Any]:
        return self.request("POST", path, body=body, action=True)

    def delete(self, path: str, params: dict[str, Any] | None = None) -> tuple[float, int, bytes, Any]:
        return self.request("DELETE", path, params=params)

    def close(self) -> None:
        self.client.close()


def wait_intent(
    client: httpx.Client,
    base_url: str,
    target: str,
    intent_id: str,
    *,
    until_terminal: bool = False,
    timeout_s: float = 4.0,
    poll_s: float = 0.005,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        response = client.get(
            f"{base_url}/api/v1/orders/{intent_id}",
            params={"target": target},
            timeout=5.0,
        )
        if response.status_code == 200:
            last = response.json()
            state = str(last.get("state", "")).lower()
            submit = str(last.get("submit", "")).lower()
            cancel = str(last.get("cancel", "") or "").lower()
            amend = str(last.get("amend", "") or "").lower()
            if until_terminal:
                if state in {"cancelled", "canceled", "rejected", "expired", "filled"} and cancel in {
                    "done",
                    "rejected",
                    "failed",
                    "",
                }:
                    return last
            else:
                if (
                    last.get("engine_sequence") is not None
                    and submit == "done"
                    and not last.get("amend_pending")
                    and not last.get("cancel_pending")
                ):
                    return last
                if state in {"rejected", "failed", "error", "cancelled", "canceled", "expired", "filled"}:
                    return last
                if submit in {"rejected", "failed", "error"}:
                    return last
                if amend in {"rejected", "failed", "error"} and not last.get("amend_pending"):
                    return last
        time.sleep(poll_s)
    raise RuntimeError(f"intent {intent_id} on {target} not settled: {last}")


def poll_many_intents(
    base_url: str,
    target: str,
    intent_ids: list[str],
    *,
    until_terminal: bool = False,
    timeout_s: float = 4.0,
) -> list[dict[str, Any]]:
    def one(intent_id: str) -> dict[str, Any]:
        with httpx.Client(base_url=base_url, timeout=5.0) as client:
            return wait_intent(
                client,
                base_url,
                target,
                intent_id,
                until_terminal=until_terminal,
                timeout_s=timeout_s,
            )

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(16, max(1, len(intent_ids)))) as pool:
        return list(pool.map(one, intent_ids))


def wait_option_bound(
    client: httpx.Client,
    base_url: str,
    symbol: str,
    order_id: str,
    timeout_s: float = 3.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        response = client.get(
            f"{base_url}/options/v1/orders/{order_id}",
            params={"symbol": symbol},
            timeout=5.0,
        )
        if response.status_code == 200:
            data = response.json()
            last = data
            order = data.get("order", data) if isinstance(data, dict) else {}
            seq = order.get("engine_sequence", data.get("engine_sequence"))
            state = str(order.get("state", data.get("state", ""))).lower()
            if seq is not None or state in {"cancelled", "canceled", "rejected", "expired", "filled"}:
                return data
        time.sleep(0.005)
    raise RuntimeError(f"options order {order_id} not bound: {last}")


def wait_option_terminal(
    client: httpx.Client,
    base_url: str,
    symbol: str,
    order_id: str,
    timeout_s: float = 4.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        response = client.get(
            f"{base_url}/options/v1/orders/{order_id}",
            params={"symbol": symbol},
            timeout=5.0,
        )
        if response.status_code == 200:
            data = response.json()
            last = data
            order = data.get("order", data) if isinstance(data, dict) else {}
            state = str(order.get("state", data.get("state", ""))).lower()
            cancel_pending = bool(order.get("cancel_pending", data.get("cancel_pending", False)))
            if state in {"cancelled", "canceled", "rejected", "expired", "filled"} and not cancel_pending:
                return data
        time.sleep(0.005)
    raise RuntimeError(f"options order {order_id} not terminal: {last}")


def measure_reads(bench: Bench, samples: int) -> dict[str, Any]:
    endpoints = [
        ("state_spot", "/api/v1/state", {"target": "gbpusd", "depth": 20, "user_id": 1, "include_backends": "false"}),
        ("state_spot_fresh", "/api/v1/state", {"target": "gbpusd", "depth": 20, "user_id": 1, "include_backends": "false", "fresh": "1"}),
        ("state_perp", "/api/v1/state", {"target": "btcusdt-perp", "depth": 20, "user_id": 1, "include_backends": "false"}),
        ("state_perp_fresh", "/api/v1/state", {"target": "btcusdt-perp", "depth": 20, "user_id": 1, "include_backends": "false", "fresh": "1"}),
        ("state_delivery", "/api/v1/state", {"target": "btcusd-270326", "depth": 20, "user_id": 1, "include_backends": "false"}),
        ("state_options", "/api/v1/state", {"target": "QQQ-270212-650-C", "depth": 10, "user_id": 3, "include_backends": "false"}),
        ("assets_spot", "/api/v1/assets", {"target": "gbpusd", "user_id": 1}),
        ("assets_perp", "/api/v1/assets", {"target": "btcusdt-perp", "user_id": 1}),
        ("assets_delivery", "/api/v1/assets", {"target": "btcusd-270326", "user_id": 1}),
        ("assets_options", "/api/v1/assets", {"target": "QQQ-270212-650-C", "user_id": 3}),
        ("book_spot", "/api/v1/book", {"target": "gbpusd", "limit": 50}),
        ("events_spot", "/api/v1/events", {"target": "gbpusd", "limit": 100, "wait_ms": 0}),
        ("events_perp", "/api/v1/events", {"target": "btcusdt-perp", "limit": 100, "wait_ms": 0}),
        ("backends", "/api/v1/backends", None),
        ("perp_positions", "/demo/api/perp/positions", {"target": "btcusdt-perp", "user_id": 2}),
        ("demo_state_option", "/demo/api/state", {"target": "QQQ-270212-650-C", "depth": 5, "user_id": 2}),
        ("options_chain", "/options/v1/chain", {"underlying": "QQQ", "expiry_ts": 1802466000000, "limit": 500}),
        ("options_overview", "/options/v1/overview", {"user_id": 3, "symbol": "QQQ-270212-650-C"}),
        ("options_orders", "/options/v1/orders", {"user_id": 3, "open": "true", "underlying": "QQQ", "limit": 512}),
        ("options_mark", "/options/v1/mark", {"symbol": "QQQ-270212-650-C"}),
    ]
    results: dict[str, Any] = {}
    for name, path, params in endpoints:
        for _ in range(5):
            bench.get(path, params)
        latencies: list[float] = []
        sizes: list[int] = []
        for _ in range(samples):
            elapsed, status, raw, _ = bench.get(path, params)
            if status != 200:
                raise RuntimeError(f"read {name} returned HTTP {status}: {raw[:200]!r}")
            latencies.append(elapsed)
            sizes.append(len(raw))
        summary = summarize(latencies)
        summary["mean_bytes"] = round(statistics.fmean(sizes)) if sizes else 0
        results[name] = summary
    return results


def concurrent_state_reads(
    base_url: str, target: str, depth: int, user_id: int, total: int, workers: int
) -> dict[str, Any]:
    local = threading.local()

    def client() -> httpx.Client:
        if not hasattr(local, "client"):
            local.client = httpx.Client(
                base_url=base_url,
                timeout=10.0,
                limits=httpx.Limits(max_connections=4, max_keepalive_connections=4),
            )
        return local.client

    def one(_: int) -> float:
        c = client()
        start = time.perf_counter_ns()
        response = c.get(
            "/api/v1/state",
            params={"target": target, "depth": depth, "user_id": user_id, "include_backends": "false"},
        )
        elapsed = (time.perf_counter_ns() - start) / 1_000_000
        if response.status_code != 200:
            raise RuntimeError(f"concurrent state HTTP {response.status_code}")
        response.content
        return elapsed

    # Warm one connection per worker.
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(one, range(workers)))
        started = time.perf_counter()
        latencies = list(pool.map(one, range(total)))
        wall = time.perf_counter() - started
    summary = summarize(latencies)
    summary["workers"] = workers
    summary["throughput_rps"] = round(total / wall, 1)
    return summary


def bench_spot_single(bench: Bench, iterations: int) -> dict[str, Any]:
    place_http: list[float] = []
    place_bound: list[float] = []
    amend: list[float] = []
    cancel: list[float] = []
    for _ in range(iterations):
        price = "1.28500"
        body = {
            "side": "Buy",
            "user_id": bench.user,
            "target": "gbpusd",
            "type": "Limit",
            "tif": "GTC",
            "price": price,
            "volume": "1",
            "volume_unit": "base",
            "post_only": True,
            "maker_fee_rate": "0",
            "taker_fee_rate": "0",
            "client_order_id": bench.cid("spot-single"),
        }
        start = time.perf_counter_ns()
        elapsed, status, raw, data = bench.post("/api/v1/orders", body)
        if status not in (200, 202) or not isinstance(data, dict) or data.get("error"):
            raise RuntimeError(f"spot place failed HTTP {status}: {raw[:300]!r}")
        intent_id = data.get("intent_id")
        sequence = data.get("sequence")
        place_http.append(elapsed)
        if sequence is None:
            if not intent_id:
                raise RuntimeError(f"spot place missing intent: {data}")
            status_view = wait_intent(bench.client, bench.base_url, "gbpusd", str(intent_id))
            sequence = status_view.get("engine_sequence")
            state = str(status_view.get("state", "")).lower()
            if sequence is None or state in {"rejected", "failed", "error"}:
                raise RuntimeError(f"spot place not bound: {status_view}")
        place_bound.append((time.perf_counter_ns() - start) / 1_000_000)
        new_price = "1.28499"
        amend_body = {
            "target": "gbpusd",
            "user_id": bench.user,
            "side": "Buy",
            "price": price,
            "sequence": sequence,
            "new_price": new_price,
            "new_volume": "1",
            "wait_ms": 1000,
        }
        amend_ms, status, raw, amended = bench.post("/api/v1/orders/amend", amend_body)
        if status != 200 or not isinstance(amended, dict) or amended.get("error"):
            raise RuntimeError(f"spot amend failed HTTP {status}: {raw[:300]!r}")
        amend.append(amend_ms)
        amended_seq = amended.get("sequence") or sequence
        cancel_body = {
            "target": "gbpusd",
            "user_id": bench.user,
            "side": "Buy",
            "price": new_price,
            "sequence": amended_seq,
            "wait_ms": 1000,
        }
        cancel_ms, status, raw, cancelled = bench.post("/api/v1/orders/cancel", cancel_body)
        if status != 200 or not isinstance(cancelled, dict):
            raise RuntimeError(f"spot cancel failed HTTP {status}: {raw[:300]!r}")
        cancel.append(cancel_ms)
        if intent_id:
            wait_intent(
                bench.client, bench.base_url, "gbpusd", str(intent_id), until_terminal=True, timeout_s=3.0
            )
    return {
        "place_http": summarize(place_http),
        "place_bound": summarize(place_bound),
        "amend": summarize(amend),
        "cancel": summarize(cancel),
    }


def bench_perp_single(bench: Bench, iterations: int, mark: float) -> dict[str, Any]:
    place_http: list[float] = []
    place_bound: list[float] = []
    amend: list[float] = []
    cancel: list[float] = []
    price = f"{round(mark * 0.985, 2):.2f}"
    for _ in range(iterations):
        body = {
            "side": "Buy",
            "user_id": bench.user,
            "target": "btcusdt-perp",
            "type": "Limit",
            "tif": "GTC",
            "price": price,
            "volume": "0.001",
            "volume_unit": "base",
            "post_only": True,
            "maker_fee_rate": "0",
            "taker_fee_rate": "0",
            "leverage": 5,
            "reduce_only": False,
            "client_order_id": bench.cid("perp-single"),
        }
        start = time.perf_counter_ns()
        elapsed, status, raw, data = bench.post("/api/v1/orders", body)
        if status not in (200, 202) or not isinstance(data, dict) or data.get("error"):
            raise RuntimeError(f"perp place failed HTTP {status}: {raw[:300]!r}")
        intent_id = data.get("intent_id")
        sequence = data.get("sequence")
        place_http.append(elapsed)
        if sequence is None:
            if not intent_id:
                raise RuntimeError(f"perp place missing intent: {data}")
            status_view = wait_intent(bench.client, bench.base_url, "btcusdt-perp", str(intent_id))
            sequence = status_view.get("engine_sequence")
            state = str(status_view.get("state", "")).lower()
            if sequence is None or state in {"rejected", "failed", "error"}:
                raise RuntimeError(f"perp place not bound: {status_view}")
        place_bound.append((time.perf_counter_ns() - start) / 1_000_000)
        new_price = f"{float(price) - 0.01:.2f}"
        amend_body = {
            "target": "btcusdt-perp",
            "user_id": bench.user,
            "side": "Buy",
            "price": price,
            "sequence": sequence,
            "new_price": new_price,
            "new_volume": "0.001",
            "wait_ms": 1000,
        }
        amend_ms, status, raw, amended = bench.post("/api/v1/orders/amend", amend_body)
        if status != 200 or not isinstance(amended, dict) or amended.get("error"):
            raise RuntimeError(f"perp amend failed HTTP {status}: {raw[:300]!r}")
        amend.append(amend_ms)
        amended_seq = amended.get("sequence") or sequence
        cancel_body = {
            "target": "btcusdt-perp",
            "user_id": bench.user,
            "side": "Buy",
            "price": new_price,
            "sequence": amended_seq,
            "wait_ms": 1000,
        }
        cancel_ms, status, raw, cancelled = bench.post("/api/v1/orders/cancel", cancel_body)
        if status != 200 or not isinstance(cancelled, dict):
            raise RuntimeError(f"perp cancel failed HTTP {status}: {raw[:300]!r}")
        cancel.append(cancel_ms)
        if intent_id:
            wait_intent(
                bench.client,
                bench.base_url,
                "btcusdt-perp",
                str(intent_id),
                until_terminal=True,
                timeout_s=3.0,
            )
    return {
        "place_http": summarize(place_http),
        "place_bound": summarize(place_bound),
        "amend": summarize(amend),
        "cancel": summarize(cancel),
    }


def bench_delivery_single(bench: Bench, iterations: int, mark: float) -> dict[str, Any]:
    place: list[float] = []
    amend: list[float] = []
    cancel: list[float] = []
    price = f"{round(mark * 0.985, 1):.1f}"
    for _ in range(iterations):
        body = {
            "side": "Buy",
            "user_id": bench.user,
            "target": "btcusd-270326",
            "type": "Limit",
            "tif": "GTC",
            "price": price,
            "volume": "1",
            "volume_unit": "base",
            "post_only": True,
            "reduce_only": False,
            "leverage": 5,
            "maker_fee_rate": "0",
            "taker_fee_rate": "0",
            "client_order_id": bench.cid("delivery-single"),
            "wait_ms": 1000,
        }
        elapsed, status, raw, data = bench.post("/api/v1/orders", body)
        if status not in (200, 202) or not isinstance(data, dict) or data.get("error"):
            raise RuntimeError(f"delivery place failed HTTP {status}: {raw[:300]!r}")
        intent_id = data.get("intent_id")
        sequence = data.get("sequence")
        if sequence is None and intent_id:
            status_view = wait_intent(bench.client, bench.base_url, "btcusd-270326", str(intent_id))
            sequence = status_view.get("engine_sequence")
        if sequence is None:
            raise RuntimeError(f"delivery place not bound: {data}")
        place.append(elapsed)
        new_price = f"{float(price) - 0.1:.1f}"
        amend_body = {
            "target": "btcusd-270326",
            "user_id": bench.user,
            "side": "Buy",
            "price": price,
            "sequence": sequence,
            "new_price": new_price,
            "new_volume": "1",
            "wait_ms": 1000,
        }
        amend_ms, status, raw, amended = bench.post("/api/v1/orders/amend", amend_body)
        if status != 200 or not isinstance(amended, dict) or amended.get("error"):
            raise RuntimeError(f"delivery amend failed HTTP {status}: {raw[:300]!r}")
        amend.append(amend_ms)
        amended_seq = amended.get("sequence") or sequence
        cancel_body = {
            "target": "btcusd-270326",
            "user_id": bench.user,
            "side": "Buy",
            "price": new_price,
            "sequence": amended_seq,
            "wait_ms": 1000,
        }
        cancel_ms, status, raw, cancelled = bench.post("/api/v1/orders/cancel", cancel_body)
        if status != 200 or not isinstance(cancelled, dict):
            raise RuntimeError(f"delivery cancel failed HTTP {status}: {raw[:300]!r}")
        cancel.append(cancel_ms)
        if intent_id:
            wait_intent(
                bench.client,
                bench.base_url,
                "btcusd-270326",
                str(intent_id),
                until_terminal=True,
                timeout_s=3.0,
            )
    return {
        "place": summarize(place),
        "amend": summarize(amend),
        "cancel": summarize(cancel),
    }


def option_low_limit(client: httpx.Client, base_url: str, symbol: str) -> float:
    response = client.get(f"{base_url}/options/v1/mark", params={"symbol": symbol}, timeout=5.0)
    response.raise_for_status()
    mark = response.json()
    return float(mark["lowPriceLimit"])


def bench_options_single(bench: Bench, iterations: int) -> dict[str, Any]:
    symbol = "QQQ-270212-650-C"
    low = option_low_limit(bench.client, bench.base_url, symbol)
    price = f"{math.ceil(low * 100 + 1e-9) / 100 + 0.01:.2f}"
    place: list[float] = []
    place_ready: list[float] = []
    amend: list[float] = []
    cancel: list[float] = []
    cancel_settle: list[float] = []
    for _ in range(iterations):
        body = {
            "user_id": bench.user,
            "target": symbol,
            "symbol": symbol,
            "side": "Buy",
            "price": price,
            "volume": "1",
            "margin_mode": "margin",
            "leverage": 5,
            "tif": "GTC",
            "post_only": True,
            "client_order_id": bench.cid("opt-single"),
            "wait_ms": 500,
        }
        start = time.perf_counter_ns()
        elapsed, status, raw, data = bench.post("/options/v1/orders", body)
        if status not in (200, 202) or not isinstance(data, dict):
            raise RuntimeError(f"options place failed HTTP {status}: {raw[:300]!r}")
        order_id = str(data.get("order_id") or data.get("intent_id") or "")
        if not order_id:
            raise RuntimeError(f"options place missing order id: {data}")
        place.append(elapsed)
        if not data.get("bound") and not data.get("engine_sequence"):
            bound_view = wait_option_bound(bench.client, bench.base_url, symbol, order_id)
            bound_order = bound_view.get("order", bound_view)
            if bound_order.get("engine_sequence", bound_view.get("engine_sequence")) is None:
                raise RuntimeError(f"options place not bound: {bound_view}")
        place_ready.append((time.perf_counter_ns() - start) / 1_000_000)
        new_price = f"{float(price) + 0.01:.2f}"
        amend_ms, status, raw, amended = bench.post(
            f"/options/v1/orders/{order_id}/amend",
            {"price": new_price, "volume": "1"},
        )
        if status not in (200, 202):
            raise RuntimeError(f"options amend failed HTTP {status}: {raw[:300]!r}")
        amend.append(amend_ms)
        cancel_start = time.perf_counter_ns()
        cancel_ms, status, raw, _ = bench.delete(
            f"/options/v1/orders/{order_id}", params={"symbol": symbol}
        )
        if status not in (200, 202):
            raise RuntimeError(f"options cancel failed HTTP {status}: {raw[:300]!r}")
        cancel.append(cancel_ms)
        wait_option_terminal(bench.client, bench.base_url, symbol, order_id)
        cancel_settle.append((time.perf_counter_ns() - cancel_start) / 1_000_000)
    return {
        "place": summarize(place),
        "place_bound": summarize(place_ready),
        "amend": summarize(amend),
        "cancel": summarize(cancel),
        "cancel_settle": summarize(cancel_settle),
    }


def cancel_batch_products(
    bench: Bench, target: str, orders: list[tuple[str, str, float, int]], intent_ids: list[str]
) -> float:
    tickets = [
        {
            "target": target,
            "user_id": bench.user,
            "side": side,
            "price": price,
            "sequence": seq,
            "wait_ms": 1000,
        }
        for side, _price_text, price, seq in orders
    ]
    elapsed, status, raw, data = bench.post("/api/v1/orders/cancel/batch", {"orders": tickets})
    if status != 200:
        raise RuntimeError(f"cancel batch failed HTTP {status}: {raw[:300]!r}")
    poll_many_intents(bench.base_url, target, intent_ids, until_terminal=True, timeout_s=4.0)
    return elapsed


def bench_spot_batch(bench: Bench, iterations: int, batch_size: int) -> dict[str, Any]:
    http: list[float] = []
    bound: list[float] = []
    cancel_http: list[float] = []
    for _ in range(iterations):
        half = batch_size // 2
        tickets = []
        meta = []
        for i in range(batch_size):
            if i < half:
                side = "Buy"
                px = 1.28500 + (i + 1) * 0.00010
            else:
                side = "Sell"
                px = 1.31500 + (i - half) * 0.00010
            price = f"{px:.5f}"
            tickets.append(
                {
                    "side": side,
                    "user_id": bench.user,
                    "target": "gbpusd",
                    "type": "Limit",
                    "tif": "GTC",
                    "price": price,
                    "volume": "1",
                    "volume_unit": "base",
                    "post_only": True,
                    "maker_fee_rate": "0",
                    "taker_fee_rate": "0",
                    "client_order_id": bench.cid("spot-batch"),
                }
            )
            meta.append((side, price, px))
        start = time.perf_counter_ns()
        elapsed, status, raw, data = bench.post("/api/v1/orders/batch", {"orders": tickets})
        if status != 200 or not isinstance(data, dict):
            raise RuntimeError(f"spot batch place failed HTTP {status}: {raw[:300]!r}")
        results = data.get("results", [])
        if len(results) != batch_size:
            raise RuntimeError(f"spot batch result mismatch: {data}")
        intents = []
        seqs = []
        for item, (side, price, px) in zip(results, meta):
            if item.get("error"):
                raise RuntimeError(f"spot batch item error: {item}")
            intent = str(item.get("intent_id") or "")
            if not intent:
                raise RuntimeError(f"spot batch missing intent: {item}")
            intents.append(intent)
            seqs.append((side, price, px, item.get("sequence")))
        http.append(elapsed)
        statuses = poll_many_intents(bench.base_url, "gbpusd", intents, until_terminal=False, timeout_s=4.0)
        bound.append((time.perf_counter_ns() - start) / 1_000_000)
        cancels = []
        for (side, price, px, seq0), status_row in zip(seqs, statuses):
            seq = status_row.get("engine_sequence") or seq0
            if seq is None:
                raise RuntimeError(f"spot batch not bound: {status_row}")
            cancels.append((side, price, px, int(seq)))
        cancel_http.append(cancel_batch_products(bench, "gbpusd", cancels, intents))
    return {
        "batch_size": batch_size,
        "place_http": summarize(http),
        "place_bound_all": summarize(bound),
        "cancel_batch": summarize(cancel_http),
    }


def bench_perp_batch(bench: Bench, iterations: int, batch_size: int, mark: float) -> dict[str, Any]:
    http: list[float] = []
    bound: list[float] = []
    cancel_http: list[float] = []
    half = batch_size // 2
    for _ in range(iterations):
        tickets = []
        meta = []
        for i in range(batch_size):
            if i < half:
                side = "Buy"
                px = round(mark * 0.985, 2) - i * 0.01
            else:
                side = "Sell"
                px = round(mark * 1.015, 2) + (i - half) * 0.01
            price = f"{px:.2f}"
            tickets.append(
                {
                    "side": side,
                    "user_id": bench.user,
                    "target": "btcusdt-perp",
                    "type": "Limit",
                    "tif": "GTC",
                    "price": price,
                    "volume": "0.001",
                    "volume_unit": "base",
                    "post_only": True,
                    "maker_fee_rate": "0",
                    "taker_fee_rate": "0",
                    "leverage": 5,
                    "reduce_only": False,
                    "client_order_id": bench.cid("perp-batch"),
                }
            )
            meta.append((side, price, px))
        start = time.perf_counter_ns()
        elapsed, status, raw, data = bench.post("/api/v1/orders/batch", {"orders": tickets})
        if status != 200 or not isinstance(data, dict):
            raise RuntimeError(f"perp batch place failed HTTP {status}: {raw[:300]!r}")
        results = data.get("results", [])
        if len(results) != batch_size:
            raise RuntimeError(f"perp batch result mismatch: {data}")
        intents = []
        seqs = []
        for item, (side, price, px) in zip(results, meta):
            if item.get("error"):
                raise RuntimeError(f"perp batch item error: {item}")
            intent = str(item.get("intent_id") or "")
            if not intent:
                raise RuntimeError(f"perp batch missing intent: {item}")
            intents.append(intent)
            seqs.append((side, price, px, item.get("sequence")))
        http.append(elapsed)
        statuses = poll_many_intents(bench.base_url, "btcusdt-perp", intents, until_terminal=False, timeout_s=4.0)
        bound.append((time.perf_counter_ns() - start) / 1_000_000)
        cancels = []
        for (side, price, px, seq0), status_row in zip(seqs, statuses):
            seq = status_row.get("engine_sequence") or seq0
            if seq is None:
                raise RuntimeError(f"perp batch not bound: {status_row}")
            cancels.append((side, price, px, int(seq)))
        cancel_http.append(cancel_batch_products(bench, "btcusdt-perp", cancels, intents))
    return {
        "batch_size": batch_size,
        "place_http": summarize(http),
        "place_bound_all": summarize(bound),
        "cancel_batch": summarize(cancel_http),
    }


def bench_delivery_batch(bench: Bench, iterations: int, batch_size: int, mark: float) -> dict[str, Any]:
    http: list[float] = []
    cancel_http: list[float] = []
    half = batch_size // 2
    for _ in range(iterations):
        tickets = []
        meta = []
        for i in range(batch_size):
            if i < half:
                side = "Buy"
                px = round(mark * 0.985, 1) - i * 0.1
            else:
                side = "Sell"
                px = round(mark * 1.015, 1) + (i - half) * 0.1
            price = f"{px:.1f}"
            tickets.append(
                {
                    "side": side,
                    "user_id": bench.user,
                    "target": "btcusd-270326",
                    "type": "Limit",
                    "tif": "GTC",
                    "price": price,
                    "volume": "1",
                    "volume_unit": "base",
                    "post_only": True,
                    "reduce_only": False,
                    "leverage": 5,
                    "maker_fee_rate": "0",
                    "taker_fee_rate": "0",
                    "client_order_id": bench.cid("delivery-batch"),
                    "wait_ms": 1000,
                }
            )
            meta.append((side, price, px))
        elapsed, status, raw, data = bench.post("/api/v1/orders/batch", {"orders": tickets})
        if status != 200 or not isinstance(data, dict):
            raise RuntimeError(f"delivery batch place failed HTTP {status}: {raw[:300]!r}")
        results = data.get("results", [])
        if len(results) != batch_size:
            raise RuntimeError(f"delivery batch result mismatch: {data}")
        intents = []
        cancels = []
        for item, (side, price, px) in zip(results, meta):
            if item.get("error"):
                raise RuntimeError(f"delivery batch item error: {item}")
            intent = str(item.get("intent_id") or "")
            seq = item.get("sequence")
            if not intent:
                raise RuntimeError(f"delivery batch missing intent: {item}")
            intents.append(intent)
            if seq is None:
                status_row = wait_intent(
                    bench.client, bench.base_url, "btcusd-270326", intent, until_terminal=False, timeout_s=4.0
                )
                seq = status_row.get("engine_sequence")
            if seq is None:
                raise RuntimeError(f"delivery batch item not bound: {item}")
            cancels.append((side, price, px, int(seq)))
        http.append(elapsed)
        cancel_http.append(cancel_batch_products(bench, "btcusd-270326", cancels, intents))
    return {
        "batch_size": batch_size,
        "place_http_bound": summarize(http),
        "cancel_batch": summarize(cancel_http),
    }


def options_active_symbols(client: httpx.Client, base_url: str) -> list[str]:
    response = client.get(f"{base_url}/api/v1/backends", timeout=10.0)
    response.raise_for_status()
    targets = response.json().get("targets", [])
    symbols = [
        t["id"]
        for t in targets
        if t.get("product") == "options" and str(t.get("tradingStatus", "")).upper() == "TRADING"
    ]
    symbols.sort()
    return symbols[:10]


def bench_options_batch(bench: Bench, iterations: int, batch_size: int) -> dict[str, Any]:
    symbols = options_active_symbols(bench.client, bench.base_url)
    chosen = symbols[: min(5, len(symbols))]
    lows = {s: option_low_limit(bench.client, bench.base_url, s) for s in chosen}
    http: list[float] = []
    cancel_http: list[float] = []
    for _ in range(iterations):
        tickets = []
        meta = []
        for i in range(batch_size):
            symbol = chosen[i % len(chosen)]
            low = lows[symbol]
            base = math.ceil(low * 100 + 1e-9) / 100 + 0.01
            level = i // len(chosen)
            price = f"{base + level * 0.01:.2f}"
            tickets.append(
                {
                    "user_id": bench.user,
                    "target": symbol,
                    "symbol": symbol,
                    "side": "Buy",
                    "price": price,
                    "volume": "1",
                    "margin_mode": "margin",
                    "leverage": 5,
                    "tif": "GTC",
                    "post_only": True,
                    "client_order_id": bench.cid("opt-batch"),
                    "wait_ms": 500,
                }
            )
            meta.append(symbol)
        elapsed, status, raw, data = bench.post("/options/v1/orders/batch", {"orders": tickets})
        if status != 200 or not isinstance(data, dict):
            raise RuntimeError(f"options batch place failed HTTP {status}: {raw[:300]!r}")
        results = data.get("results", [])
        if len(results) != batch_size:
            raise RuntimeError(f"options batch result mismatch: {raw[:300]!r}")
        orders = []
        for item, symbol in zip(results, meta):
            if item.get("error"):
                raise RuntimeError(f"options batch item error: {item}")
            order_id = str(item.get("intent_id") or item.get("order_id") or "")
            if not order_id:
                raise RuntimeError(f"options batch missing order id: {item}")
            orders.append((symbol, order_id))
        http.append(elapsed)
        cancel_started = time.perf_counter_ns()
        cancel_body = {
            "user_id": bench.user,
            "wait_ms": 2000,
            "orders": [
                {"order_id": order_id, "symbol": symbol}
                for symbol, order_id in orders
            ],
        }
        _, cstatus, craw, cdata = bench.post(
            "/options/v1/orders/cancel/batch", cancel_body
        )
        if cstatus != 200 or not isinstance(cdata, dict):
            raise RuntimeError(
                f"options batch cancel failed HTTP {cstatus}: {craw[:300]!r}"
            )
        results = cdata.get("results", [])
        if len(results) != len(orders):
            raise RuntimeError(
                f"options batch cancel result mismatch: {craw[:300]!r}"
            )
        for item in results:
            if item.get("error") or item.get("status") != "CANCELED":
                raise RuntimeError(f"options batch cancel not terminal: {item}")
        cancel_http.append((time.perf_counter_ns() - cancel_started) / 1_000_000)
    return {
        "batch_size": batch_size,
        "contracts": len(chosen),
        "place_http": summarize(http),
        "cancel_all": summarize(cancel_http),
    }


def snapshot_server_latency() -> dict[str, Any] | None:
    try:
        result = subprocess.run(
            [
                "kubectl",
                "-n",
                "match-quickstart",
                "exec",
                "deploy/quick-orders",
                "--",
                "curl",
                "-s",
                "http://127.0.0.1:24300/latency/status",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        return json.loads(result.stdout)
    except Exception as error:
        print(f"warning: unable to snapshot server latency: {error}", file=sys.stderr)
        return None


def bucket_upper_ns(index: int) -> int:
    if index < 8:
        return index
    bucket_count = 496
    raw = min(index - 8, bucket_count - 9)
    bit = 3 + raw // 8
    sub = raw % 8
    if bit >= 63:
        return (1 << 63) - 1
    return (1 << bit) + ((sub + 1) << (bit - 3)) - 1


def hop_delta(before: dict[str, Any] | None, after: dict[str, Any] | None) -> dict[str, Any]:
    if not before or not after:
        return {}
    result = {}
    for hop, after_hop in after.get("hops", {}).items():
        before_hop = before.get("hops", {}).get(hop, {})
        buckets = []
        for i, value in enumerate(after_hop.get("buckets", [])):
            prev = before_hop.get("buckets", [])[i] if i < len(before_hop.get("buckets", [])) else 0
            buckets.append(max(0, value - prev))
        count = sum(buckets)
        if count == 0:
            continue
        sum_ns = max(0, after_hop.get("sum_ns", 0) - before_hop.get("sum_ns", 0))
        max_ns = after_hop.get("max_ns", 0)

        def q(p: float) -> int:
            threshold = max(1, math.ceil(count * p))
            cumulative = 0
            for index, value in enumerate(buckets):
                cumulative += value
                if cumulative >= threshold:
                    return bucket_upper_ns(index)
            return max_ns

        result[hop] = {
            "count": count,
            "mean_ms": round(sum_ns / count / 1e6, 3),
            "p50_ms": round(q(0.5) / 1e6, 3),
            "p90_ms": round(q(0.9) / 1e6, 3),
            "p99_ms": round(q(0.99) / 1e6, 3),
            "p999_ms": round(q(0.999) / 1e6, 3),
            "max_ms": round(max_ns / 1e6, 3),
        }
    return result


def cleanup_user2_orders(bench: Bench) -> None:
    for target in ("gbpusd", "btcusdt-perp", "btcusd-270326"):
        try:
            _, _, _, data = bench.get(
                "/api/v1/state",
                {"target": target, "depth": 50, "user_id": bench.user, "include_backends": False},
            )
            if not isinstance(data, dict):
                continue
            items = data.get("orders", {}).get("items", [])
            if not items:
                continue
            print(f"cleanup: {len(items)} open orders on {target}", file=sys.stderr)
            for item in items:
                order = item.get("order", {})
                seq = order.get("sequence")
                if not seq:
                    continue
                body = {
                    "target": target,
                    "user_id": bench.user,
                    "side": order.get("side"),
                    "price": order.get("price"),
                    "sequence": seq,
                    "wait_ms": 1000,
                }
                bench.post("/api/v1/orders/cancel", body)
        except Exception as error:
            print(f"cleanup {target} failed: {error}", file=sys.stderr)
    try:
        _, _, _, data = bench.get(
            "/options/v1/orders",
            {"user_id": bench.user, "open": "true", "limit": 512},
        )
        for entry in data if isinstance(data, list) else []:
            order = entry.get("order", {})
            oid = order.get("id")
            symbol = order.get("symbol") or entry.get("symbol")
            if oid and symbol:
                bench.delete(f"/options/v1/orders/{oid}", params={"symbol": symbol})
    except Exception as error:
        print(f"cleanup options failed: {error}", file=sys.stderr)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=os.environ.get("BENCH_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--user", type=int, default=2)
    parser.add_argument("--read-samples", type=int, default=80)
    parser.add_argument("--write-samples", type=int, default=20)
    parser.add_argument("--batch-samples", type=int, default=12)
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--out", default="reports/mm-api-latency-raw.json")
    args = parser.parse_args()

    bench = Bench(args.base_url, args.user)
    try:
        cleanup_user2_orders(bench)
        server_before = snapshot_server_latency()
        mark_response = bench.client.get(
            f"{bench.base_url}/api/v1/state",
            params={"target": "btcusdt-perp", "depth": 1, "user_id": 1, "include_backends": "false"},
        )
        mark_response.raise_for_status()
        perp_mark = float(mark_response.json()["perp"]["mark"]["mark"])
        delivery_mark_response = bench.client.get(
            f"{bench.base_url}/api/v1/state",
            params={"target": "btcusd-270326", "depth": 1, "user_id": 2, "include_backends": "false"},
        )
        delivery_mark_response.raise_for_status()
        delivery_mark = float(delivery_mark_response.json()["perp"]["mark"]["mark"])

        print("measuring reads...", file=sys.stderr, flush=True)
        results: dict[str, Any] = {"meta": {
            "base_url": args.base_url,
            "user": args.user,
            "read_samples": args.read_samples,
            "write_samples": args.write_samples,
            "batch_samples": args.batch_samples,
            "batch_size": args.batch_size,
            "perp_mark": perp_mark,
            "delivery_mark": delivery_mark,
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }}
        results["reads"] = measure_reads(bench, args.read_samples)
        print("measuring concurrent reads...", file=sys.stderr, flush=True)
        results["concurrent"] = {
            "state_spot_16": concurrent_state_reads(bench.base_url, "gbpusd", 20, 1, 256, 16),
            "state_perp_16": concurrent_state_reads(bench.base_url, "btcusdt-perp", 20, 1, 256, 16),
            "events_spot_16": {
                # Reuse concurrent helper shape through a tiny wrapper below.
            },
        }
        # Concurrent event polling with per-thread keep-alive clients.
        events_local = threading.local()

        def events_client() -> httpx.Client:
            if not hasattr(events_local, "client"):
                events_local.client = httpx.Client(base_url=bench.base_url, timeout=10.0)
            return events_local.client

        def events_worker(_: int) -> float:
            c = events_client()
            start = time.perf_counter_ns()
            r = c.get("/api/v1/events", params={"target": "gbpusd", "limit": 100, "wait_ms": 0})
            elapsed = (time.perf_counter_ns() - start) / 1_000_000
            if r.status_code != 200:
                raise RuntimeError(f"concurrent events HTTP {r.status_code}")
            r.content
            return elapsed

        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
            list(pool.map(events_worker, range(16)))
            started = time.perf_counter()
            lat = list(pool.map(events_worker, range(128)))
            wall = time.perf_counter() - started
        events_summary = summarize(lat)
        events_summary["workers"] = 16
        events_summary["throughput_rps"] = round(128 / wall, 1)
        results["concurrent"]["events_spot_16"] = events_summary

        print("measuring single-order cycles...", file=sys.stderr, flush=True)
        results["single"] = {
            "spot": bench_spot_single(bench, args.write_samples),
            "perp": bench_perp_single(bench, args.write_samples, perp_mark),
            "delivery": bench_delivery_single(bench, args.write_samples, delivery_mark),
            "options": bench_options_single(bench, args.write_samples),
        }
        print("measuring batch placement...", file=sys.stderr, flush=True)
        results["batch"] = {
            "spot": bench_spot_batch(bench, args.batch_samples, args.batch_size),
            "perp": bench_perp_batch(bench, args.batch_samples, args.batch_size, perp_mark),
            "delivery": bench_delivery_batch(bench, args.batch_samples, args.batch_size, delivery_mark),
            "options": bench_options_batch(bench, args.batch_samples, args.batch_size),
        }
        cleanup_user2_orders(bench)
        # Verify no probe orders remain.
        leftovers = {}
        for target in ("gbpusd", "btcusdt-perp", "btcusd-270326"):
            _, _, _, data = bench.get(
                "/api/v1/state",
                {"target": target, "depth": 50, "user_id": bench.user, "include_backends": False},
            )
            leftovers[target] = len(data.get("orders", {}).get("items", [])) if isinstance(data, dict) else None
        _, _, _, options_orders = bench.get(
            "/options/v1/orders", {"user_id": bench.user, "open": "true", "limit": 512}
        )
        leftovers["options"] = len(options_orders) if isinstance(options_orders, list) else None
        results["leftover_open_orders"] = leftovers
        server_after = snapshot_server_latency()
        results["server_hops"] = hop_delta(server_before, server_after)
        results["server_before"] = server_before
        results["server_after"] = server_after

        out_path = os.path.abspath(args.out)
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        with open(out_path, "w", encoding="utf-8") as handle:
            json.dump(results, handle, indent=2, sort_keys=True)
        print(json.dumps(results, indent=2, sort_keys=True))
        return 0
    finally:
        cleanup_user2_orders(bench)
        bench.close()


if __name__ == "__main__":
    raise SystemExit(main())
