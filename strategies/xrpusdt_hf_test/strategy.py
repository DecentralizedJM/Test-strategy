#!/usr/bin/env python3
"""
High-frequency XRPUSDT perpetual test strategy for RexAlgo webhook integration.

Uses Bybit linear perpetual 1m klines + live ticker over WebSocket.
Fires 2-3 varied test signals every 5 minutes (MARKET, LIMIT, close, flip).
"""

from __future__ import annotations

import json
import logging
import os
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import websocket

from webhook import WEBHOOK_URL, post_signal

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("xrpusdt_hf_test")

SYMBOL = "XRPUSDT"
BYBIT_WS_URL = "wss://stream.bybit.com/v5/public/linear"
BYBIT_REST_KLINE = "https://api.bybit.com/v5/market/kline"

# ~2.5 signals / 5 min
SIGNAL_INTERVAL_SEC = 120
WINDOW_SEC = 300
MIN_SIGNALS_PER_WINDOW = 2

WEBHOOK_SECRET = os.environ.get(
    "REXALGO_WEBHOOK_SECRET",
    "your-32-character-secret-here",
)
IS_RAILWAY = bool(os.environ.get("RAILWAY_ENVIRONMENT"))


@dataclass
class MarketState:
    last_price: float = 0.0
    last_kline_close: float = 0.0
    last_kline_ts: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)


@dataclass
class SignalWindow:
    window_start: float = field(default_factory=time.monotonic)
    count: int = 0

    def note_signal(self) -> None:
        now = time.monotonic()
        if now - self.window_start >= WINDOW_SEC:
            self.window_start = now
            self.count = 0
        self.count += 1

    def should_force(self) -> bool:
        elapsed = time.monotonic() - self.window_start
        if elapsed >= WINDOW_SEC:
            return False
        remaining = WINDOW_SEC - elapsed
        return self.count < MIN_SIGNALS_PER_WINDOW and remaining < 60


state = MarketState()
signal_window = SignalWindow()
last_signal_at = 0.0
signal_index = 0
ws_app: websocket.WebSocketApp | None = None
stop_event = threading.Event()


def fmt_price(value: float) -> str:
    return f"{value:.4f}"


def pct_offset(price: float, pct: float) -> float:
    return price * (1 + pct / 100)


def fetch_seed_kline() -> None:
    """Bootstrap latest close from REST so signals work before first WS kline."""
    import urllib.parse
    import urllib.request

    params = urllib.parse.urlencode(
        {"category": "linear", "symbol": SYMBOL, "interval": "1", "limit": 1}
    )
    url = f"{BYBIT_REST_KLINE}?{params}"
    try:
        with urllib.request.urlopen(url, timeout=15) as res:
            payload = json.loads(res.read().decode())
        rows = payload.get("result", {}).get("list", [])
        if rows:
            close = float(rows[0][4])
            with state.lock:
                state.last_price = close
                state.last_kline_close = close
            log.info("Seeded price from REST kline: %s", fmt_price(close))
    except Exception as exc:
        log.warning("REST kline seed failed: %s", exc)


def build_test_signal(idx: int, price: float) -> dict[str, Any]:
    """Rotate through RexAlgo signal shapes for integration testing."""
    templates: list[dict[str, Any]] = [
        {
            "idempotency_key": str(uuid.uuid4()),
            "secret": WEBHOOK_SECRET,
            "action": "open",
            "symbol": SYMBOL,
            "side": "LONG",
            "trigger_type": "MARKET",
        },
        {
            "idempotency_key": str(uuid.uuid4()),
            "secret": WEBHOOK_SECRET,
            "action": "open",
            "symbol": SYMBOL,
            "side": "LONG",
            "trigger_type": "MARKET",
            "sl": fmt_price(pct_offset(price, -1.5)),
            "tp": fmt_price(pct_offset(price, 2.0)),
        },
        {
            "idempotency_key": str(uuid.uuid4()),
            "secret": WEBHOOK_SECRET,
            "action": "open",
            "symbol": SYMBOL,
            "side": "SHORT",
            "trigger_type": "LIMIT",
            "price": fmt_price(pct_offset(price, 0.3)),
        },
        {
            "idempotency_key": str(uuid.uuid4()),
            "secret": WEBHOOK_SECRET,
            "action": "close",
            "symbol": SYMBOL,
            "side": "LONG",
            "trigger_type": "MARKET",
            "entry_price": fmt_price(pct_offset(price, -0.5)),
            "exit_price": fmt_price(price),
            "pnl": "4.2",
            "roi_pct": "0.8",
            "risk_reward": "1.2",
        },
        {
            "idempotency_key": str(uuid.uuid4()),
            "secret": WEBHOOK_SECRET,
            "action": "flip",
            "symbol": SYMBOL,
            "side": "SHORT",
            "trigger_type": "MARKET",
            "entry_price": fmt_price(price),
            "sl": fmt_price(pct_offset(price, 1.0)),
            "tp": fmt_price(pct_offset(price, -1.5)),
        },
    ]
    return templates[idx % len(templates)]


def maybe_fire_signal(reason: str) -> None:
    global last_signal_at, signal_index

    now = time.monotonic()
    force = signal_window.should_force()
    if not force and (now - last_signal_at) < SIGNAL_INTERVAL_SEC:
        return

    with state.lock:
        price = state.last_price or state.last_kline_close
    if price <= 0:
        log.debug("No price yet, skipping signal (%s)", reason)
        return

    body = build_test_signal(signal_index, price)
    signal_index += 1
    last_signal_at = now
    signal_window.note_signal()

    log.info(
        "Firing %s %s @ %s (%s) | window %d/%ds",
        body["action"],
        body.get("side", "-"),
        fmt_price(price),
        reason,
        signal_window.count,
        int(time.monotonic() - signal_window.window_start),
    )

    try:
        status, response = post_signal(WEBHOOK_SECRET, body)
        log.info("Webhook %s -> %s %s", WEBHOOK_URL, status, response[:200])
    except Exception as exc:
        log.error("Webhook failed: %s", exc)


def on_message(_ws: websocket.WebSocketApp, message: str) -> None:
    try:
        data = json.loads(message)
    except json.JSONDecodeError:
        return

    topic = data.get("topic", "")
    payload = data.get("data")

    if topic == f"tickers.{SYMBOL}" and payload:
        last = payload.get("lastPrice")
        if last:
            with state.lock:
                state.last_price = float(last)
        return

    if topic == f"kline.1.{SYMBOL}" and payload:
        for row in payload if isinstance(payload, list) else [payload]:
            close = float(row.get("close", 0))
            confirm = row.get("confirm", False)
            ts = int(row.get("start", 0))
            with state.lock:
                state.last_kline_close = close
                if state.last_price <= 0:
                    state.last_price = close
                state.last_kline_ts = ts
            if confirm:
                log.info(
                    "Kline close %s @ %s",
                    fmt_price(close),
                    datetime.fromtimestamp(ts / 1000, tz=timezone.utc).isoformat(),
                )
                maybe_fire_signal("kline_confirm")
        return

    if data.get("op") == "subscribe" and data.get("success"):
        log.info("Subscribed: %s", data.get("ret_msg", "ok"))


def on_error(_ws: websocket.WebSocketApp, error: Exception) -> None:
    log.error("WebSocket error: %s", error)


def on_close(_ws: websocket.WebSocketApp, status_code: int | None, msg: str | None) -> None:
    log.warning("WebSocket closed (%s): %s", status_code, msg)


def on_open(ws: websocket.WebSocketApp) -> None:
    subs = [
        {"op": "subscribe", "args": [f"kline.1.{SYMBOL}"]},
        {"op": "subscribe", "args": [f"tickers.{SYMBOL}"]},
    ]
    for sub in subs:
        ws.send(json.dumps(sub))
    log.info("Connected to Bybit linear WS for %s", SYMBOL)


def scheduler_loop() -> None:
    """Backup timer so we always hit 2-3 signals per 5 minutes even if klines lag."""
    while not stop_event.is_set():
        maybe_fire_signal("scheduler")
        stop_event.wait(30)


def start_health_server() -> None:
    """Bind Railway PORT so deploy healthchecks pass while the WS worker runs."""
    port = int(os.environ.get("PORT", "8080"))

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            with state.lock:
                price = state.last_price or state.last_kline_close
            body = json.dumps(
                {"status": "ok", "symbol": SYMBOL, "price": price or None}
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args: object) -> None:
            return

    server = HTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True, name="health").start()
    log.info("Health server listening on 0.0.0.0:%s", port)


def validate_config() -> None:
    if WEBHOOK_SECRET != "your-32-character-secret-here":
        return
    msg = "REXALGO_WEBHOOK_SECRET env var is required (32-char strategy secret from RexAlgo)"
    if IS_RAILWAY:
        log.error(msg)
        sys.exit(1)
    log.warning(msg)


def run() -> None:
    global ws_app

    validate_config()
    start_health_server()
    fetch_seed_kline()

    scheduler = threading.Thread(target=scheduler_loop, daemon=True, name="scheduler")
    scheduler.start()

    while not stop_event.is_set():
        ws_app = websocket.WebSocketApp(
            BYBIT_WS_URL,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
        )
        ws_app.run_forever(ping_interval=20, ping_timeout=10)
        if stop_event.is_set():
            break
        log.info("Reconnecting in 5s...")
        time.sleep(5)


def main() -> None:
    try:
        run()
    except KeyboardInterrupt:
        log.info("Shutting down")
        stop_event.set()
        if ws_app:
            ws_app.close()
        sys.exit(0)


if __name__ == "__main__":
    main()
