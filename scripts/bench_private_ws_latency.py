#!/usr/bin/env python3
"""Measure private WebSocket push latency against REST confirmation latency.

Runs against the live local venue (http://127.0.0.1:8080). The caller should
pause trade_sim while this runs because trade_sim uses the same probe user
(user 2). Active makers stay running to keep realistic background load.

For each product the script opens the private stream, drains its initial
hydration frames, then repeats a place/amend/cancel cycle with far post-only
prices. It records:
  * POST / amend / cancel HTTP completion latency
  * effective bind latency from 1 ms REST status polling for async place
  * normalized private-WebSocket order-event arrival latency
  * private-WebSocket asset/account update latency (smaller separate sample)
"""

from __future__ import annotations

import argparse
import json
import math
import os
import queue
import statistics
import sys
import threading
import time
import uuid
from decimal import Decimal
from typing import Any, Callable

import httpx
from websockets.sync.client import connect

HEADER = {"X-Demo-Action": "submit"}


def now_ns() -> int:
    return time.perf_counter_ns()


def percentile(sorted_values: list[float], p: float) -> float | None:
    if not sorted_values:
        return None
    index = max(0, min(len(sorted_values) - 1, math.ceil(p / 100.0 * len(sorted_values)) - 1))
    return sorted_values[index]


def summarize(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"n": 0}
    ordered = sorted(values)
    return {
        "n": len(ordered),
        "min_ms": round(ordered[0], 3),
        "mean_ms": round(statistics.fmean(ordered), 3),
        "p50_ms": round(percentile(ordered, 50), 3),
        "p90_ms": round(percentile(ordered, 90), 3),
        "p95_ms": round(percentile(ordered, 95), 3),
        "p99_ms": round(percentile(ordered, 99), 3),
        "max_ms": round(ordered[-1], 3),
    }


def price_eq(left: Any, right: str) -> bool:
    try:
        return Decimal(str(left)) == Decimal(str(right))
    except Exception:
        return False


def price_str(value: float, decimals: int) -> str:
    return f"{value:.{decimals}f}"


class Frame:
    __slots__ = ("ts_ns", "raw", "data")

    def __init__(self, ts_ns: int, raw: str) -> None:
        self.ts_ns = ts_ns
        self.raw = raw
        try:
            data = json.loads(raw)
        except Exception:
            data = None
        self.data = data


class PrivateSocket:
    def __init__(self, url: str) -> None:
        self.url = url
        self.frames: list[Frame] = []
        self.cond = threading.Condition()
        self.stop = False
        self.error: str | None = None
        self.ws = connect(
            url,
            open_timeout=5.0,
            close_timeout=1.0,
            max_size=None,
            ping_interval=None,
        )
        self.thread = threading.Thread(target=self._reader, daemon=True)
        self.thread.start()

    def _reader(self) -> None:
        while not self.stop:
            try:
                raw = self.ws.recv(timeout=0.2)
            except TimeoutError:
                continue
            except Exception as error:  # noqa: BLE001
                if not self.stop:
                    self.error = f"{type(error).__name__}: {error}"
                break
            ts_ns = now_ns()
            text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
            frame = Frame(ts_ns, text)
            with self.cond:
                self.frames.append(frame)
                self.cond.notify_all()

    def mark(self) -> int:
        with self.cond:
            return len(self.frames)

    def stats_since(self, index: int) -> tuple[int, int]:
        with self.cond:
            frames = self.frames[index:]
        return len(frames), sum(len(f.raw.encode("utf-8")) for f in frames)

    def wait_for(
        self,
        start_index: int,
        start_ns: int,
        predicate: Callable[[Any, str], bool],
        timeout_s: float = 3.0,
    ) -> Frame | None:
        deadline = time.monotonic() + timeout_s
        with self.cond:
            while True:
                for i in range(start_index, len(self.frames)):
                    frame = self.frames[i]
                    if frame.ts_ns < start_ns or frame.data is None:
                        continue
                    if predicate(frame.data, frame.raw):
                        return frame
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self.cond.wait(timeout=min(0.05, remaining))

    def wait_quiet(self, quiet_s: float = 1.0, max_s: float = 10.0) -> dict[str, Any]:
        started = time.monotonic()
        deadline = started + max_s
        last_count = -1
        last_change = started
        while time.monotonic() < deadline:
            with self.cond:
                count = len(self.frames)
            if count != last_count:
                last_count = count
                last_change = time.monotonic()
            elif time.monotonic() - last_change >= quiet_s:
                break
            time.sleep(0.05)
        with self.cond:
            frames = list(self.frames)
        return {
            "frames": len(frames),
            "bytes": sum(len(f.raw.encode("utf-8")) for f in frames),
            "drain_s": round(time.monotonic() - started, 3),
        }

    def close(self) -> None:
        self.stop = True
        try:
            self.ws.close()
        except Exception:
            pass


class Poller(threading.Thread):
    """Persistent REST status poller with its own keep-alive connection."""

    def __init__(self, base_url: str) -> None:
        super().__init__(daemon=True)
        self.jobs: queue.Queue[Any] = queue.Queue()
        self.client = httpx.Client(base_url=base_url, timeout=5.0)

    def run(self) -> None:
        while True:
            job = self.jobs.get()
            if job is None:
                break
            intent_id, target, start_ns, timeout_s, out = job
            deadline = time.monotonic() + timeout_s
            result: tuple[int, dict[str, Any]] | None = None
            while time.monotonic() < deadline:
                try:
                    response = self.client.get(
                        f"/api/v1/orders/{intent_id}",
                        params={"target": target},
                    )
                    if response.status_code == 200:
                        data = response.json()
                        submit = str(data.get("submit", "")).lower()
                        state = str(data.get("state", "")).lower()
                        if data.get("engine_sequence") is not None and submit == "done":
                            result = (now_ns(), data)
                            break
                        if state in {"rejected", "failed", "error", "cancelled", "canceled", "expired", "filled"}:
                            result = (now_ns(), data)
                            break
                except Exception:
                    pass
                # 1 ms polling gives REST the best possible confirmation time.
                time.sleep(0.001)
            out.put(result)

    def close(self) -> None:
        self.jobs.put(None)
        self.client.close()


def is_order_event(data: Any, kind: str, side: str, price: str) -> bool:
    if not isinstance(data, dict):
        return False
    if data.get("e") == "executionReport":
        return (
            data.get("k") == kind
            and data.get("S") == side
            and price_eq(data.get("p"), price)
        )
    if data.get("e") == "ORDER_TRADE_UPDATE":
        order = data.get("o")
        return (
            isinstance(order, dict)
            and order.get("k") == kind
            and order.get("S") == side
            and price_eq(order.get("p"), price)
        )
    return False


def is_account_event(data: Any, product: str) -> bool:
    if not isinstance(data, dict):
        return False
    if product == "spot":
        return data.get("type") == "assets"
    return data.get("e") == "ACCOUNT_UPDATE" and data.get("u") == 2


class ProductProbe:
    def __init__(
        self,
        name: str,
        target: str,
        client: httpx.Client,
        stream_url: str,
        price_for: Callable[[int, float], str],
        mark: float,
        poller: Poller,
    ) -> None:
        self.name = name
        self.target = target
        self.client = client
        self.stream_url = stream_url
        self.price_for = price_for
        self.mark = mark
        self.poller = poller
        self.socket = PrivateSocket(stream_url)
        self.initial = self.socket.wait_quiet()

    def build_place(self, client_id: str, price: str) -> dict[str, Any]:
        if self.name == "spot":
            return {
                "side": "Buy",
                "user_id": 2,
                "target": self.target,
                "type": "Limit",
                "tif": "GTC",
                "price": price,
                "volume": "1",
                "volume_unit": "base",
                "post_only": True,
                "maker_fee_rate": "0",
                "taker_fee_rate": "0",
                "client_order_id": client_id,
            }
        if self.name == "perp":
            return {
                "side": "Buy",
                "user_id": 2,
                "target": self.target,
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
                "client_order_id": client_id,
            }
        if self.name == "options":
            return {
                "user_id": 2,
                "target": self.target,
                "symbol": self.target,
                "side": "Buy",
                "price": price,
                "volume": "1",
                "margin_mode": "margin",
                "leverage": 5,
                "tif": "GTC",
                "post_only": True,
                "client_order_id": client_id,
                "wait_ms": 500,
            }
        return {
            "side": "Buy",
            "user_id": 2,
            "target": self.target,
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
            "client_order_id": client_id,
            "wait_ms": 1000,
        }

    def run_cycles(self, iterations: int) -> dict[str, Any]:
        if self.name == "options":
            return self.run_options_cycles(iterations)

        place_http: list[float] = []
        place_bind_http: list[float] = []
        place_ws: list[float] = []
        place_ws_minus_http: list[float] = []
        amend_http: list[float] = []
        amend_ws: list[float] = []
        amend_ws_minus_http: list[float] = []
        cancel_http: list[float] = []
        cancel_ws: list[float] = []
        cancel_ws_minus_http: list[float] = []
        place_client_id_missing = 0
        place_client_id_present = 0
        place_ws_missing = 0
        amend_ws_missing = 0
        cancel_ws_missing = 0
        missing_ids: dict[str, list[int]] = {"place": [], "amend": [], "cancel": []}
        run_id = uuid.uuid4().hex[:8]

        for i in range(iterations):
            price = self.price_for(i, self.mark)
            cid = f"wsbench-{run_id}-{self.name}-{i}"
            body = self.build_place(cid, price)
            index = self.socket.mark()
            t0 = now_ns()
            response = self.client.post("/api/v1/orders", json=body, headers=HEADER)
            t_post = now_ns()
            if response.status_code not in (200, 202):
                raise RuntimeError(f"{self.name} place HTTP {response.status_code}: {response.text[:300]}")
            data = response.json()
            if data.get("error"):
                raise RuntimeError(f"{self.name} place error: {data}")
            intent_id = data.get("intent_id")
            sequence = data.get("sequence")
            place_http.append((t_post - t0) / 1e6)

            out: queue.Queue[Any] = queue.Queue()
            poll_result: tuple[int, dict[str, Any]] | None = None
            if sequence is None:
                if not intent_id:
                    raise RuntimeError(f"{self.name} place missing intent: {data}")
                self.poller.jobs.put((str(intent_id), self.target, t0, 3.0, out))

            ws_place = self.socket.wait_for(
                index,
                t0,
                lambda d, raw: is_order_event(d, "rested", "BUY", price),
                timeout_s=3.0,
            )
            if ws_place is None:
                place_ws_missing += 1
                missing_ids["place"].append(i)
            else:
                place_ws.append((ws_place.ts_ns - t0) / 1e6)
                # The first spot resting frame can carry clientOrderId "0"
                # because the ledger binding may not be visible when the
                # engine event is normalized. Count it so the report can
                # quantify the limitation.
                frame_data = ws_place.data
                if isinstance(frame_data, dict):
                    event_cid = frame_data.get("c") or frame_data.get("clientOrderId")
                    if event_cid == cid:
                        place_client_id_present += 1
                    else:
                        place_client_id_missing += 1

            if sequence is None:
                poll_result = out.get(timeout=5.0)
                if poll_result is None:
                    raise RuntimeError(f"{self.name} place failed to bind (intent {intent_id})")
                bind_ns, status_view = poll_result
                sequence = status_view.get("engine_sequence")
                if sequence is None:
                    raise RuntimeError(f"{self.name} place bound without sequence: {status_view}")
                place_bind_http.append((bind_ns - t0) / 1e6)
            else:
                place_bind_http.append((t_post - t0) / 1e6)
            if ws_place is not None:
                place_ws_minus_http.append(place_ws[-1] - place_bind_http[-1])

            # Amend.
            if self.name == "delivery":
                new_price = price_str(float(price) - 0.1, 1)
            elif self.name == "perp":
                new_price = price_str(float(price) - 0.01, 2)
            else:
                new_price = price_str(float(price) - 0.00001, 5)
            amend_body = {
                "target": self.target,
                "user_id": 2,
                "side": "Buy",
                "price": price,
                "sequence": sequence,
                "new_price": new_price,
                "new_volume": "0.001" if self.name == "perp" else "1",
                "wait_ms": 1000,
            }
            index = self.socket.mark()
            t1 = now_ns()
            amended_response = self.client.post(
                "/api/v1/orders/amend", json=amend_body, headers=HEADER
            )
            t_amend = now_ns()
            if amended_response.status_code != 200:
                raise RuntimeError(
                    f"{self.name} amend HTTP {amended_response.status_code}: {amended_response.text[:300]}"
                )
            amended = amended_response.json()
            if amended.get("error"):
                raise RuntimeError(f"{self.name} amend error: {amended}")
            amend_http.append((t_amend - t1) / 1e6)
            ws_amend = self.socket.wait_for(
                index,
                t1,
                lambda d, raw: is_order_event(d, "amended", "BUY", new_price),
                timeout_s=3.0,
            )
            if ws_amend is None:
                amend_ws_missing += 1
                missing_ids["amend"].append(i)
            else:
                amend_ws.append((ws_amend.ts_ns - t1) / 1e6)
                amend_ws_minus_http.append(amend_ws[-1] - amend_http[-1])
            new_sequence = amended.get("sequence") or sequence

            # Cancel.
            cancel_body = {
                "target": self.target,
                "user_id": 2,
                "side": "Buy",
                "price": new_price,
                "sequence": new_sequence,
                "wait_ms": 1000,
            }
            index = self.socket.mark()
            t2 = now_ns()
            cancel_response = self.client.post(
                "/api/v1/orders/cancel", json=cancel_body, headers=HEADER
            )
            t_cancel = now_ns()
            if cancel_response.status_code != 200:
                raise RuntimeError(
                    f"{self.name} cancel HTTP {cancel_response.status_code}: {cancel_response.text[:300]}"
                )
            cancelled = cancel_response.json()
            if cancelled.get("error"):
                raise RuntimeError(f"{self.name} cancel error: {cancelled}")
            cancel_http.append((t_cancel - t2) / 1e6)
            ws_cancel = self.socket.wait_for(
                index,
                t2,
                lambda d, raw: is_order_event(d, "cancelled", "BUY", new_price),
                timeout_s=3.0,
            )
            if ws_cancel is None:
                cancel_ws_missing += 1
                missing_ids["cancel"].append(i)
            else:
                cancel_ws.append((ws_cancel.ts_ns - t2) / 1e6)
                cancel_ws_minus_http.append(cancel_ws[-1] - cancel_http[-1])

        return {
            "iterations": iterations,
            "initial_stream": self.initial,
            "place_client_id_present": place_client_id_present,
            "place_client_id_not_preserved": place_client_id_missing,
            "missing_ws_events": {
                "place": place_ws_missing,
                "amend": amend_ws_missing,
                "cancel": cancel_ws_missing,
                "iterations": missing_ids,
            },
            "place_http": summarize(place_http),
            "place_bind_http_poll_1ms": summarize(place_bind_http),
            "place_ws": summarize(place_ws),
            "place_ws_minus_http_bind": summarize(place_ws_minus_http),
            "amend_http": summarize(amend_http),
            "amend_ws": summarize(amend_ws),
            "amend_ws_minus_http": summarize(amend_ws_minus_http),
            "cancel_http": summarize(cancel_http),
            "cancel_ws": summarize(cancel_ws),
            "cancel_ws_minus_http": summarize(cancel_ws_minus_http),
        }

    def run_options_cycles(self, iterations: int) -> dict[str, Any]:
        place_http: list[float] = []
        place_ws: list[float] = []
        place_ws_minus_http: list[float] = []
        amend_http: list[float] = []
        amend_ws: list[float] = []
        amend_done_ws: list[float] = []
        amend_ws_minus_http: list[float] = []
        cancel_http: list[float] = []
        cancel_ws: list[float] = []
        cancel_done_ws: list[float] = []
        cancel_ws_minus_http: list[float] = []
        place_account_ws: list[float] = []
        amend_account_ws: list[float] = []
        cancel_account_ws: list[float] = []
        place_ws_missing = 0
        amend_done_missing = 0
        cancel_done_missing = 0
        run_id = uuid.uuid4().hex[:8]
        symbol = self.target

        def has_cid(data: Any, cid: str) -> bool:
            if not isinstance(data, dict):
                return False
            event = data.get("e")
            if event == "OVERVIEW_PATCH":
                orders = data.get("orders")
                if isinstance(orders, list):
                    for entry in orders:
                        if isinstance(entry, dict) and entry.get("client_order_id") == cid:
                            return True
                return False
            if event == "ORDER_TRADE_UPDATE":
                if data.get("clientOrderId") == cid or data.get("intentId") == cid:
                    return True
                order = data.get("o")
                return isinstance(order, dict) and order.get("clientOrderId") == cid
            return False

        def first_option_event(index: int, start: int, cid: str, timeout: float) -> Frame | None:
            return self.socket.wait_for(
                index,
                start,
                lambda d, raw: has_cid(d, cid),
                timeout_s=timeout,
            )

        def is_amend_done(data: Any, cid: str) -> bool:
            if not isinstance(data, dict):
                return False
            if data.get("e") == "OVERVIEW_PATCH":
                orders = data.get("orders")
                if isinstance(orders, list):
                    for entry in orders:
                        if (
                            isinstance(entry, dict)
                            and entry.get("client_order_id") == cid
                            and entry.get("amend") == "Done"
                        ):
                            return True
            return False

        def is_cancel_done(data: Any, cid: str) -> bool:
            if not isinstance(data, dict):
                return False
            if data.get("e") == "ORDER_TRADE_UPDATE" and has_cid(data, cid):
                order = data.get("o")
                if isinstance(order, dict) and (
                    order.get("x") == "CANCELED" or order.get("X") == "CANCELED"
                ):
                    return True
            return False

        def first_account_event(index: int, start: int) -> Frame | None:
            return self.socket.wait_for(
                index,
                start,
                lambda d, raw: isinstance(d, dict)
                and d.get("e") == "ACCOUNT_UPDATE"
                and d.get("u") == 2,
                timeout_s=0.5,
            )

        for i in range(iterations):
            price = self.price_for(i, self.mark)
            cid = f"wsbench-{run_id}-options-{i}"
            body = self.build_place(cid, price)
            index = self.socket.mark()
            t0 = now_ns()
            response = self.client.post("/options/v1/orders", json=body, headers=HEADER)
            t_post = now_ns()
            if response.status_code not in (200, 202):
                raise RuntimeError(f"options place HTTP {response.status_code}: {response.text[:300]}")
            data = response.json()
            order_id = data.get("order_id") or data.get("intent_id")
            if not order_id:
                raise RuntimeError(f"options place missing order id: {data}")
            order_id = str(order_id)
            place_http.append((t_post - t0) / 1e6)
            ws_place = first_option_event(index, t0, cid, 3.0)
            if ws_place is None:
                place_ws_missing += 1
            else:
                place_ws.append((ws_place.ts_ns - t0) / 1e6)
                place_ws_minus_http.append(place_ws[-1] - place_http[-1])
            account = first_account_event(index, t0)
            if account is not None:
                place_account_ws.append((account.ts_ns - t0) / 1e6)

            new_price = price_str(float(price) + 0.01, 2)
            index = self.socket.mark()
            t1 = now_ns()
            amend_response = self.client.post(
                f"/options/v1/orders/{order_id}/amend",
                json={"price": new_price, "volume": "1"},
                headers=HEADER,
            )
            t_amend = now_ns()
            if amend_response.status_code not in (200, 202):
                raise RuntimeError(
                    f"options amend HTTP {amend_response.status_code}: {amend_response.text[:300]}"
                )
            amend_http.append((t_amend - t1) / 1e6)
            ws_amend = first_option_event(index, t1, cid, 3.0)
            if ws_amend is not None:
                amend_ws.append((ws_amend.ts_ns - t1) / 1e6)
                amend_ws_minus_http.append(amend_ws[-1] - amend_http[-1])
            ws_amend_done = self.socket.wait_for(
                index,
                t1,
                lambda d, raw: is_amend_done(d, cid),
                timeout_s=3.0,
            )
            if ws_amend_done is None:
                amend_done_missing += 1
            else:
                amend_done_ws.append((ws_amend_done.ts_ns - t1) / 1e6)
            account = first_account_event(index, t1)
            if account is not None:
                amend_account_ws.append((account.ts_ns - t1) / 1e6)

            index = self.socket.mark()
            t2 = now_ns()
            cancel_response = self.client.delete(
                f"/options/v1/orders/{order_id}",
                params={"symbol": symbol},
                headers=HEADER,
            )
            t_cancel = now_ns()
            if cancel_response.status_code not in (200, 202):
                raise RuntimeError(
                    f"options cancel HTTP {cancel_response.status_code}: {cancel_response.text[:300]}"
                )
            cancel_http.append((t_cancel - t2) / 1e6)
            ws_cancel = first_option_event(index, t2, cid, 3.0)
            if ws_cancel is not None:
                cancel_ws.append((ws_cancel.ts_ns - t2) / 1e6)
                cancel_ws_minus_http.append(cancel_ws[-1] - cancel_http[-1])
            ws_cancel_done = self.socket.wait_for(
                index,
                t2,
                lambda d, raw: is_cancel_done(d, cid),
                timeout_s=3.0,
            )
            if ws_cancel_done is None:
                cancel_done_missing += 1
            else:
                cancel_done_ws.append((ws_cancel_done.ts_ns - t2) / 1e6)
            account = first_account_event(index, t2)
            if account is not None:
                cancel_account_ws.append((account.ts_ns - t2) / 1e6)

        return {
            "iterations": iterations,
            "initial_stream": self.initial,
            "missing_ws_events": {
                "place": place_ws_missing,
                "amend_done": amend_done_missing,
                "cancel_done": cancel_done_missing,
            },
            "place_http": summarize(place_http),
            "place_bind_http_poll_1ms": summarize(place_http),
            "place_ws": summarize(place_ws),
            "place_ws_minus_http_bind": summarize(place_ws_minus_http),
            "amend_http": summarize(amend_http),
            "amend_ws": summarize(amend_ws),
            "amend_done_ws": summarize(amend_done_ws),
            "amend_ws_minus_http": summarize(amend_ws_minus_http),
            "cancel_http": summarize(cancel_http),
            "cancel_ws": summarize(cancel_ws),
            "cancel_done_ws": summarize(cancel_done_ws),
            "cancel_ws_minus_http": summarize(cancel_ws_minus_http),
            "account_updates": {
                "place": summarize(place_account_ws),
                "amend": summarize(amend_account_ws),
                "cancel": summarize(cancel_account_ws),
            },
            "place_client_id_present": len(place_ws),
            "place_client_id_not_preserved": 0,
        }

    def account_update_samples(self, samples: int) -> dict[str, Any]:
        if samples <= 0:
            return {"n": 0}
        # Let delayed account frames from the main cycle drain.
        time.sleep(0.6)
        place_updates: list[float] = []
        cancel_updates: list[float] = []
        run_id = uuid.uuid4().hex[:8]
        for i in range(samples):
            price = self.price_for(i, self.mark)
            cid = f"wsbench-acct-{run_id}-{self.name}-{i}"
            body = self.build_place(cid, price)
            index = self.socket.mark()
            t0 = now_ns()
            response = self.client.post("/api/v1/orders", json=body, headers=HEADER)
            if response.status_code not in (200, 202):
                raise RuntimeError(f"{self.name} account place HTTP {response.status_code}")
            data = response.json()
            seq = data.get("sequence")
            intent = data.get("intent_id")
            if seq is None and intent:
                # Wait bind through the poller so the subsequent cancel has a sequence.
                out: queue.Queue[Any] = queue.Queue()
                self.poller.jobs.put((str(intent), self.target, t0, 3.0, out))
                poll_result = out.get(timeout=5.0)
                if poll_result is None:
                    raise RuntimeError(f"{self.name} account probe not bound")
                seq = poll_result[1].get("engine_sequence")
            ws_rested = self.socket.wait_for(
                index,
                t0,
                lambda d, raw: is_order_event(d, "rested", "BUY", price),
                timeout_s=2.0,
            )
            _ = ws_rested
            ws_account = self.socket.wait_for(
                index,
                t0,
                lambda d, raw: is_account_event(d, self.name),
                timeout_s=2.0,
            )
            if ws_account is not None:
                place_updates.append((ws_account.ts_ns - t0) / 1e6)
            new_price = price
            cancel_index = self.socket.mark()
            t_cancel = now_ns()
            cancel_body = {
                "target": self.target,
                "user_id": 2,
                "side": "Buy",
                "price": new_price,
                "sequence": seq,
                "wait_ms": 1000,
            }
            cancel_response = self.client.post(
                "/api/v1/orders/cancel", json=cancel_body, headers=HEADER
            )
            if cancel_response.status_code != 200:
                raise RuntimeError(f"{self.name} account cancel HTTP {cancel_response.status_code}: {cancel_response.text[:200]}")
            if cancel_response.json().get("error"):
                raise RuntimeError(f"{self.name} account cancel error: {cancel_response.text[:200]}")
            self.socket.wait_for(
                cancel_index,
                t_cancel,
                lambda d, raw: is_order_event(d, "cancelled", "BUY", new_price),
                timeout_s=2.0,
            )
            ws_cancel_account = self.socket.wait_for(
                cancel_index,
                t_cancel,
                lambda d, raw: is_account_event(d, self.name),
                timeout_s=2.0,
            )
            if ws_cancel_account is not None:
                cancel_updates.append((ws_cancel_account.ts_ns - t_cancel) / 1e6)
            # Drain in-flight delayed account tasks before the next probe.
            time.sleep(0.5)
        return {
            "samples": samples,
            "place_account_update": summarize(place_updates),
            "cancel_account_update": summarize(cancel_updates),
        }

    def close(self) -> None:
        self.socket.close()


def cleanup_user2(bench: httpx.Client, option_symbol: str = "QQQ-270212-670-C") -> dict[str, int]:
    leftovers: dict[str, int] = {}
    for target in ("gbpusd", "btcusdt-perp", "btcusd-270326"):
        response = bench.get(
            "/api/v1/state",
            params={"target": target, "depth": 50, "user_id": 2, "include_backends": "false"},
        )
        if response.status_code != 200:
            leftovers[target] = -1
            continue
        data = response.json()
        items = data.get("orders", {}).get("items", [])
        for item in items:
            order = item.get("order", {})
            sequence = order.get("sequence")
            if sequence is None:
                continue
            bench.post(
                "/api/v1/orders/cancel",
                json={
                    "target": target,
                    "user_id": 2,
                    "side": order.get("side"),
                    "price": order.get("price"),
                    "sequence": sequence,
                    "wait_ms": 1000,
                },
                headers=HEADER,
            )
        deadline = time.monotonic() + 3.0
        count = len(items)
        while count and time.monotonic() < deadline:
            time.sleep(0.05)
            check = bench.get(
                "/api/v1/state",
                params={"target": target, "depth": 50, "user_id": 2, "include_backends": "false"},
            ).json()
            count = len(check.get("orders", {}).get("items", []))
        leftovers[target] = count
    try:
        response = bench.get(
            "/options/v1/orders",
            params={"user_id": 2, "open": "true", "limit": 512},
        )
        if response.status_code != 200:
            leftovers["options"] = -1
        else:
            entries = response.json()
            if not isinstance(entries, list):
                leftovers["options"] = -1
            else:
                for entry in entries:
                    order = entry.get("order", {}) if isinstance(entry, dict) else {}
                    order_id = order.get("id")
                    symbol = (
                        order.get("symbol")
                        or entry.get("symbol")
                        or option_symbol
                    )
                    if order_id:
                        bench.delete(
                            f"/options/v1/orders/{order_id}",
                            params={"symbol": symbol},
                            headers=HEADER,
                        )
                deadline = time.monotonic() + 3.0
                count = len(entries)
                while count and time.monotonic() < deadline:
                    time.sleep(0.05)
                    check = bench.get(
                        "/options/v1/orders",
                        params={"user_id": 2, "open": "true", "limit": 512},
                    )
                    count = len(check.json()) if check.status_code == 200 and isinstance(check.json(), list) else count
                leftovers["options"] = count
    except Exception:
        leftovers["options"] = -1
    return leftovers


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=os.environ.get("BENCH_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--ws-url", default=os.environ.get("BENCH_WS_URL", "ws://127.0.0.1:8080"))
    parser.add_argument("--iterations", type=int, default=30)
    parser.add_argument("--account-samples", type=int, default=5)
    parser.add_argument("--products", default="spot,perp,delivery,options")
    parser.add_argument("--out", default="reports/2026-12-26-private-ws-latency-raw.json")
    args = parser.parse_args()

    base_url = args.base_url.rstrip("/")
    ws_base = args.ws_url.rstrip("/")
    client = httpx.Client(
        base_url=base_url,
        timeout=10.0,
        limits=httpx.Limits(max_connections=32, max_keepalive_connections=32),
    )
    poller = Poller(base_url)
    poller.start()
    key_response = client.post("/options/v1/private/listen-key", json={"userId": 2})
    key_response.raise_for_status()
    listen_key = key_response.json()["listenKey"]

    products = [p.strip() for p in args.products.split(",") if p.strip()]
    option_symbol = "QQQ-270212-670-C"
    option_base = 0.0
    if "options" in products:
        mark_response = client.get("/options/v1/mark", params={"symbol": option_symbol})
        mark_response.raise_for_status()
        mark_body = mark_response.json()
        low_limit = float(mark_body.get("lowPriceLimit") or mark_body.get("low_price_limit"))
        option_base = math.ceil(low_limit * 100 + 1e-9) / 100 + 0.01

    before = cleanup_user2(client, option_symbol)
    print(f"cleanup before: {before}", file=sys.stderr, flush=True)

    marks: dict[str, float] = {}
    for target in ("btcusdt-perp", "btcusd-270326"):
        state = client.get(
            "/api/v1/state",
            params={"target": target, "depth": 1, "user_id": 1, "include_backends": "false"},
        )
        state.raise_for_status()
        body = state.json()
        marks[target] = float(body.get("perp", {}).get("mark", {}).get("mark"))

    probes: dict[str, ProductProbe] = {}
    results: dict[str, Any] = {
        "meta": {
            "base_url": base_url,
            "ws_url": ws_base,
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "iterations": args.iterations,
            "account_samples": args.account_samples,
            "products": products,
            "probe_user": 2,
            "poll_interval_ms": 1.0,
        },
        "cleanup_before": before,
    }

    try:
        for name in products:
            if name == "spot":
                probe = ProductProbe(
                    name,
                    "gbpusd",
                    client,
                    f"{ws_base}/api/v1/private/stream?target=gbpusd&listenKey={listen_key}",
                    lambda i, _mark: price_str(1.28500 + i * 0.00001, 5),
                    0.0,
                    poller,
                )
            elif name == "perp":
                probe = ProductProbe(
                    name,
                    "btcusdt-perp",
                    client,
                    f"{ws_base}/api/v1/private/stream?target=btcusdt-perp&listenKey={listen_key}",
                    lambda i, mark: price_str(round(mark * 0.985, 2) - i * 0.01, 2),
                    marks["btcusdt-perp"],
                    poller,
                )
            elif name == "delivery":
                probe = ProductProbe(
                    name,
                    "btcusd-270326",
                    client,
                    f"{ws_base}/api/v1/private/stream?target=btcusd-270326&listenKey={listen_key}",
                    lambda i, mark: price_str(round(mark * 0.985, 1) - i * 0.1, 1),
                    marks["btcusd-270326"],
                    poller,
                )
            elif name == "options":
                probe = ProductProbe(
                    name,
                    option_symbol,
                    client,
                    f"{ws_base}/private/stream?target={option_symbol}&listenKey={listen_key}",
                    lambda i, _mark: price_str(option_base + i * 0.01, 2),
                    0.0,
                    poller,
                )
            else:
                raise SystemExit(f"unknown product {name}")
            probes[name] = probe
            print(f"measuring {name} cycles...", file=sys.stderr, flush=True)
            item = probe.run_cycles(args.iterations)
            if name != "options":
                print(f"measuring {name} account updates...", file=sys.stderr, flush=True)
                item["account_updates"] = probe.account_update_samples(args.account_samples)
            else:
                print("options cycles include account updates", file=sys.stderr, flush=True)
            item["stream_frames_total"] = len(probe.socket.frames)
            item["stream_error"] = probe.socket.error
            results[name] = item
            probe.close()
            del probes[name]
        results["cleanup_after"] = cleanup_user2(client, option_symbol)
    finally:
        for probe in probes.values():
            try:
                probe.close()
            except Exception:
                pass
        try:
            results["cleanup_after"] = cleanup_user2(client, option_symbol)
        except Exception as error:
            results["cleanup_after_error"] = str(error)
        try:
            client.delete(f"/options/v1/private/listen-key?listenKey={listen_key}")
        except Exception:
            pass
        poller.close()
        client.close()

    out_path = os.path.abspath(args.out)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as handle:
        json.dump(results, handle, indent=2, sort_keys=True)
    print(json.dumps(results, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
