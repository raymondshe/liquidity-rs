#!/usr/bin/env python3
"""External XAU/USD spot price source for the quickstart mark feed.

Polls public spot-gold quotes and serves the market-data mark-source contract
at GET /v1/mark/<instrument>. The primary source is api.gold-api.com (spot
XAU/USD); CNBC's XAU= spot quote is the fallback. The service never invents an
intraday move: when every upstream source fails it keeps the last successful
quote (or the configured cold-start fallback) and reports healthy=false with
the source error.

Public delayed data; lab use only.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import queue
import subprocess
import sys
import threading
import time
import urllib.request
from decimal import Decimal
from decimal import InvalidOperation
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer

LOG = logging.getLogger("xau-index")

SYMBOL = "XAUUSD"
FAILURE_GRACE_COUNT = 3
FAILURE_GRACE_SECS = 5.0
GOLD_API_URL = "https://api.gold-api.com/price/XAU"
CNBC_URL = (
    "https://quote.cnbc.com/quote-html-webservice/restQuote/symbolType/"
    "symbol?symbols=XAU=&requestMethod=itv&noform=1&partnerId=2&fund=1"
    "&exthrs=1&output=json&events=1"
)
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126 Safari/537.36"
    ),
    "Accept": "application/json,text/plain,*/*",
}

FETCH_SLOTS = threading.Semaphore(8)


def fetch_json(url: str, timeout: float) -> dict:
    request = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_json_bounded(url: str, timeout: float) -> dict:
    # DNS resolution in urllib is not covered by the socket timeout; run each
    # request on a daemon thread with a wall-clock deadline so a slow resolver
    # or half-open connection can never stall the polling loop.
    if not FETCH_SLOTS.acquire(blocking=False):
        raise TimeoutError("in-flight source fetch limit reached")
    outcome = {}
    done = threading.Event()

    def worker() -> None:
        try:
            outcome["value"] = fetch_json(url, timeout)
        except Exception as error:  # noqa: BLE001 - report to the caller
            outcome["error"] = error
        finally:
            FETCH_SLOTS.release()
            done.set()

    threading.Thread(target=worker, daemon=True).start()
    if not done.wait(timeout + 0.35):
        raise TimeoutError(f"request exceeded {timeout:.1f}s")
    if "error" in outcome:
        raise outcome["error"]
    return outcome["value"]


def decimal_price(value) -> Decimal | None:
    if value is None:
        return None
    text = str(value).strip().replace(",", "").replace("$", "")
    if not text or text in {"--", "-", "N/A", "n/a"}:
        return None
    try:
        price = Decimal(text)
    except InvalidOperation:
        return None
    return price if price > 0 else None


def gold_api_price(payload: dict) -> Decimal | None:
    if not isinstance(payload, dict):
        return None
    symbol = str(payload.get("symbol") or "").strip().upper()
    if symbol and symbol != "XAU":
        return None
    currency = str(payload.get("currency") or "").strip().upper()
    if currency and currency != "USD":
        return None
    return decimal_price(payload.get("price"))


def cnbc_price(payload: dict) -> Decimal | None:
    quotes = (payload.get("FormattedQuoteResult") or {}).get("FormattedQuote") or []
    if not quotes:
        return None
    quote = quotes[0]
    extended = quote.get("ExtendedMktQuote") or {}
    status = str(quote.get("curmktstatus") or "").upper()
    ext_type = str(extended.get("type") or "").upper()
    extended_statuses = {
        "PRE_MKT",
        "POST_MKT",
        "AFTER_HRS",
        "AFTER_HOURS",
    }
    regular_price = decimal_price(quote.get("last"))
    ext_price = decimal_price(extended.get("last"))
    if status in extended_statuses or (not status and ext_type in extended_statuses):
        if ext_price is not None:
            return ext_price
    if regular_price is not None:
        return regular_price
    return ext_price


def fetch_underlying(timeout: float) -> tuple[Decimal, str]:
    # Query both public sources concurrently and pick the first healthy quote in
    # priority order so a blocked or slow source never delays the mark update.
    sources = (
        ("gold-api", GOLD_API_URL, gold_api_price),
        ("cnbc", CNBC_URL, cnbc_price),
    )
    results = {}
    errors = {}
    lock = threading.Lock()
    done = threading.Event()
    remaining = len(sources)

    def run(name: str, url: str, parser) -> None:
        nonlocal remaining
        price = None
        error_text = None
        try:
            price = parser(fetch_json_bounded(url, timeout))
            if price is None or price <= 0:
                raise RuntimeError("no positive price")
        except Exception as error:  # noqa: BLE001 - keep other sources
            error_text = str(error)
        with lock:
            if price is not None:
                results[name] = price
            else:
                errors[name] = error_text
            remaining -= 1
            if remaining == 0:
                done.set()

    for name, url, parser in sources:
        threading.Thread(target=run, args=(name, url, parser), daemon=True).start()
    done.wait(timeout + 0.6)
    with lock:
        for name in ("gold-api", "cnbc"):
            if name in results:
                return results[name], name
        detail = "; ".join(f"{name}: {error}" for name, error in errors.items())
    raise RuntimeError(detail or "all sources timed out")


def serve_fetch_worker() -> None:
    # Persistent fetch child: import once, then answer one request per line on
    # stdin. The parent keeps serving cached quotes and can kill/restart this
    # process if a DNS lookup or TLS handshake stalls.
    for line in sys.stdin:
        text = line.strip()
        if not text:
            continue
        try:
            timeout = float(text)
            price, source = fetch_underlying(timeout)
            print(json.dumps({"ok": str(price), "source": source}), flush=True)
        except Exception as error:  # noqa: BLE001 - report to the parent
            print(json.dumps({"error": str(error)}), flush=True)


class FetchWorker:
    def __init__(self) -> None:
        self.proc = None
        self.responses = queue.Queue()

    def start(self) -> None:
        self.close()
        proc = subprocess.Popen(
            [sys.executable, "-u", os.path.abspath(__file__), "--fetch-worker"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        self.proc = proc
        self.responses = queue.Queue()
        responses = self.responses

        def read_stdout() -> None:
            try:
                if proc.stdout is not None:
                    for line in proc.stdout:
                        responses.put(line)
            finally:
                responses.put(None)

        def drain_stderr() -> None:
            try:
                if proc.stderr is not None:
                    for _ in proc.stderr:
                        pass
            except Exception:
                pass

        threading.Thread(target=read_stdout, daemon=True).start()
        threading.Thread(target=drain_stderr, daemon=True).start()

    def close(self) -> None:
        proc = self.proc
        self.proc = None
        if proc is None:
            return
        try:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=2)
        except Exception:
            pass
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            try:
                if stream is not None:
                    stream.close()
            except Exception:
                pass

    def fetch(self, timeout: float) -> tuple[Decimal, str]:
        if self.proc is None or self.proc.poll() is not None:
            self.start()
        proc = self.proc
        assert proc is not None and proc.stdin is not None
        deadline = timeout + 2.0
        try:
            proc.stdin.write(f"{timeout}\n")
            proc.stdin.flush()
        except Exception as error:  # noqa: BLE001 - restart on next call
            self.close()
            raise RuntimeError(f"fetch worker write failed: {error}") from error
        try:
            line = self.responses.get(timeout=deadline)
        except queue.Empty:
            self.close()
            raise RuntimeError(f"underlying fetch exceeded {deadline:.1f}s")
        if line is None:
            self.close()
            raise RuntimeError("fetch worker exited before replying")
        try:
            payload = json.loads(line)
        except Exception as error:  # noqa: BLE001 - corrupt child output
            self.close()
            raise RuntimeError(f"invalid fetch worker reply: {line.strip()!r}") from error
        if "ok" in payload:
            try:
                price = Decimal(payload["ok"])
            except (InvalidOperation, KeyError) as error:
                raise RuntimeError(f"invalid underlying price {payload!r}") from error
            source = str(payload.get("source") or "external")
            if price <= 0:
                raise RuntimeError(f"non-positive underlying price {price}")
            return price, source
        raise RuntimeError(payload.get("error", "fetch failed"))


class QuoteState:
    def __init__(self, fallback: Decimal) -> None:
        self.lock = threading.Lock()
        self.epoch = 0
        self.price = fallback
        self.source = "fallback"
        self.healthy = False
        self.reason = "waiting for first external quote"
        self.timestamp_ms = int(time.time() * 1000)
        self.consecutive_failures = 0
        self.failure_since: float | None = None

    def record_success(self, price: Decimal, source: str) -> None:
        with self.lock:
            self.epoch += 1
            self.price = price
            self.source = source
            self.healthy = True
            self.reason = ""
            self.timestamp_ms = int(time.time() * 1000)
            self.consecutive_failures = 0
            self.failure_since = None

    def record_failure(self, error: str) -> None:
        with self.lock:
            now = time.monotonic()
            self.consecutive_failures += 1
            if self.failure_since is None:
                self.failure_since = now
            reason = error or "upstream quote unavailable"
            if self.healthy:
                # Tolerate a short upstream hiccup without flapping the
                # public mark unhealthy; keep serving the last positive quote
                # until the failure persists past both grace bounds.
                if (
                    self.consecutive_failures >= FAILURE_GRACE_COUNT
                    or now - self.failure_since >= FAILURE_GRACE_SECS
                ):
                    self.healthy = False
                    self.reason = reason
                else:
                    self.reason = ""
            else:
                self.reason = reason

    def mark_payload(self, instrument: int) -> dict:
        with self.lock:
            price = format(self.price, "f")
            return {
                "instrument": instrument,
                "epoch": self.epoch,
                "mark": price,
                "index": price,
                "fundingRate": "0",
                "nextFundingMs": 0,
                "openInterest": "0",
                "insuranceBalance": "0",
                "fundingEpoch": 0,
                "timestampMs": self.timestamp_ms,
                "healthy": self.healthy,
                "reason": self.reason,
                "sources": [self.source],
            }

    def status(self) -> dict:
        with self.lock:
            return {
                "live": True,
                "symbol": SYMBOL,
                "healthy": self.healthy,
                "ready": self.price > 0,
                "price": format(self.price, "f"),
                "source": self.source,
                "epoch": self.epoch,
                "timestampMs": self.timestamp_ms,
                "reason": self.reason,
            }


def poll_loop(state: QuoteState, worker: FetchWorker, args) -> None:
    last_failure_log = 0.0
    suppressed_failures = 0
    failing = False
    while True:
        try:
            price, source = worker.fetch(args.timeout)
        except Exception as error:
            state.record_failure(str(error))
            now = time.monotonic()
            if not failing or now - last_failure_log >= 30.0:
                print(
                    f"quick-xau-index: price fetch failed: {error} "
                    f"(suppressed {suppressed_failures})",
                    file=sys.stderr,
                    flush=True,
                )
                last_failure_log = now
                suppressed_failures = 0
            else:
                suppressed_failures += 1
            failing = True
        else:
            if failing:
                print(
                    f"quick-xau-index: price feed recovered at {price} from {source} "
                    f"(suppressed {suppressed_failures})",
                    file=sys.stderr,
                    flush=True,
                )
            failing = False
            suppressed_failures = 0
            state.record_success(price, source)
        time.sleep(max(0.25, args.interval))


class MarkHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address) -> None:
        error = sys.exc_info()[1]
        if isinstance(
            error,
            (BrokenPipeError, ConnectionResetError, ConnectionAbortedError),
        ):
            LOG.debug(
                "client %s disconnected during response: %s",
                client_address,
                error,
            )
            return
        super().handle_error(request, client_address)


class Handler(BaseHTTPRequestHandler):
    server_version = "xau-index/1"

    def log_message(self, fmt_str, *args):  # noqa: A003 - stdlib signature
        LOG.debug("%s - %s", self.address_string(), fmt_str % args)

    def send_json(self, status: int, body) -> None:
        data = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802 - stdlib signature
        state: QuoteState = self.server.state  # type: ignore[attr-defined]
        path = self.path.split("?", 1)[0]
        if path.startswith("/v1/mark/"):
            raw = path[len("/v1/mark/") :]
            try:
                instrument = int(raw)
            except ValueError:
                instrument = 0
            self.send_json(200, state.mark_payload(instrument))
            return
        if path == "/healthz":
            self.send_json(200, state.status())
            return
        if path == "/ready":
            status = state.status()
            self.send_json(200 if status["ready"] else 503, status)
            return
        self.send_json(404, {"error": "not found"})


def main() -> None:
    if len(sys.argv) >= 2 and sys.argv[1] == "--fetch-worker":
        serve_fetch_worker()
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=24831)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=3.0)
    parser.add_argument(
        "--fallback-price", default=os.environ.get("XAU_FALLBACK_PRICE", "3565")
    )
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        fallback = Decimal(str(args.fallback_price))
    except InvalidOperation as error:
        raise SystemExit(f"invalid fallback price {args.fallback_price!r}") from error
    if fallback <= 0:
        raise SystemExit("fallback price must be positive")
    state = QuoteState(fallback)
    worker = FetchWorker()
    threading.Thread(target=poll_loop, args=(state, worker, args), daemon=True).start()
    server = MarkHTTPServer(("0.0.0.0", args.port), Handler)
    server.state = state  # type: ignore[attr-defined]
    LOG.info("serving XAU/USD mark source on 0.0.0.0:%s", args.port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        worker.close()


if __name__ == "__main__":
    main()
