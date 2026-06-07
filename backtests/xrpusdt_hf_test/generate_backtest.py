#!/usr/bin/env python3
"""Build 30-day XRPUSDT backtest from Bybit linear perpetual 1m klines."""

from __future__ import annotations

import json
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

OUTPUT = Path(__file__).with_name("backtest.json")

SYMBOL = "XRPUSDT"
BYBIT_KLINE_URL = "https://api.bybit.com/v5/market/kline"
RANGE_DAYS = 30
RANGE_END = datetime(2025, 6, 7, tzinfo=timezone.utc)
RANGE_START = RANGE_END - timedelta(days=RANGE_DAYS)
INITIAL_CAPITAL = 10_000.0
SIGNAL_EVERY_BARS = 2  # ~2 min on 1m klines → ~2-3 signals / 5 min
QTY = 150.0


def ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fetch_klines(start: datetime, end: datetime) -> list[dict]:
    """Pull 1m linear klines from Bybit, oldest → newest."""
    candles: list[dict] = []
    cursor_end = ms(end)

    while True:
        params = urllib.parse.urlencode(
            {
                "category": "linear",
                "symbol": SYMBOL,
                "interval": "1",
                "start": ms(start),
                "end": cursor_end,
                "limit": 1000,
            }
        )
        url = f"{BYBIT_KLINE_URL}?{params}"
        with urllib.request.urlopen(url, timeout=30) as res:
            payload = json.loads(res.read().decode())

        rows = payload.get("result", {}).get("list", [])
        if not rows:
            break

        batch = [
            {
                "t": int(r[0]),
                "open": float(r[1]),
                "high": float(r[2]),
                "low": float(r[3]),
                "close": float(r[4]),
                "volume": float(r[5]),
            }
            for r in rows
        ]
        candles.extend(batch)

        oldest_ts = min(c["t"] for c in batch)
        if oldest_ts <= ms(start) or len(rows) < 1000:
            break
        cursor_end = oldest_ts - 1

    candles.sort(key=lambda c: c["t"])
    return [c for c in candles if ms(start) <= c["t"] < ms(end)]


def run_backtest(
    candles: list[dict],
    range_start: datetime,
    range_end: datetime,
) -> tuple[list[dict], list[dict], float]:
    """
    Mirror live HF test logic on historical closes:
    every 2 bars, open in direction of 3-bar momentum; exit next signal bar.
    """
    trades: list[dict] = []
    equity: list[dict] = [{"t": iso_z(range_start), "v": INITIAL_CAPITAL}]
    capital = INITIAL_CAPITAL
    peak = INITIAL_CAPITAL
    max_dd = 0.0

    open_trade: dict | None = None
    last_equity_day: int | None = None

    for i in range(3, len(candles)):
        bar = candles[i]
        ts = datetime.fromtimestamp(bar["t"] / 1000, tz=timezone.utc)

        if i % SIGNAL_EVERY_BARS != 0:
            continue

        momentum = candles[i]["close"] - candles[i - 3]["close"]
        side = "long" if momentum >= 0 else "short"
        entry = bar["close"]

        if open_trade:
            exit_p = entry
            direction = 1 if open_trade["side"] == "long" else -1
            pnl = round((exit_p - open_trade["entry"]) * QTY * direction, 2)
            pnl_pct = round((pnl / (open_trade["entry"] * QTY)) * 100, 2)
            capital = round(capital + pnl, 2)

            trades.append(
                {
                    "entryTime": open_trade["entryTime"],
                    "exitTime": iso_z(ts),
                    "side": open_trade["side"],
                    "entry": open_trade["entry"],
                    "exit": exit_p,
                    "qty": QTY,
                    "pnl": pnl,
                    "pnlPct": pnl_pct,
                }
            )

            peak = max(peak, capital)
            dd = (peak - capital) / peak * 100
            max_dd = max(max_dd, dd)

            day = ts.toordinal()
            if last_equity_day != day:
                equity.append({"t": iso_z(ts), "v": capital})
                last_equity_day = day

        open_trade = {
            "side": side,
            "entry": entry,
            "entryTime": iso_z(ts),
        }

    if open_trade and candles:
        last = candles[-1]
        ts = datetime.fromtimestamp(last["t"] / 1000, tz=timezone.utc)
        exit_p = last["close"]
        direction = 1 if open_trade["side"] == "long" else -1
        pnl = round((exit_p - open_trade["entry"]) * QTY * direction, 2)
        pnl_pct = round((pnl / (open_trade["entry"] * QTY)) * 100, 2)
        capital = round(capital + pnl, 2)
        trades.append(
            {
                "entryTime": open_trade["entryTime"],
                "exitTime": iso_z(ts),
                "side": open_trade["side"],
                "entry": open_trade["entry"],
                "exit": exit_p,
                "qty": QTY,
                "pnl": pnl,
                "pnlPct": pnl_pct,
            }
        )

    equity.append({"t": iso_z(range_end), "v": round(capital, 2)})
    return trades, equity, max_dd


MAX_UPLOAD_BYTES = 1_000_000
MAX_TRADES = 5_000
UPLOAD_MARGIN = 8_000


def dumps_compact(payload: dict) -> bytes:
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def sample_trades(trades: list[dict], max_count: int) -> list[dict]:
    """Evenly sample trades across the full run."""
    if not trades or max_count <= 0:
        return []
    if max_count >= len(trades):
        return trades

    step = len(trades) / max_count
    return [trades[int(i * step)] for i in range(max_count)]


def build_equity_from_trades(
    trades: list[dict],
    range_start: datetime,
    range_end: datetime,
) -> tuple[list[dict], float]:
    equity: list[dict] = [{"t": iso_z(range_start), "v": INITIAL_CAPITAL}]
    capital = INITIAL_CAPITAL
    peak = INITIAL_CAPITAL
    max_dd = 0.0
    last_day: int | None = None

    for trade in trades:
        capital = round(capital + trade["pnl"], 2)
        exit_ts = trade["exitTime"]
        day = datetime.fromisoformat(exit_ts.replace("Z", "+00:00")).toordinal()
        if last_day != day:
            equity.append({"t": exit_ts, "v": capital})
            last_day = day
        peak = max(peak, capital)
        max_dd = max(max_dd, (peak - capital) / peak * 100)

    equity.append({"t": iso_z(range_end), "v": round(capital, 2)})
    return equity, max_dd


def build_summary_from_trades(
    trades: list[dict],
    equity: list[dict],
    max_dd: float,
    range_start: datetime,
    range_end: datetime,
) -> dict:
    wins = sum(1 for t in trades if t["pnl"] > 0)
    gross_profit = sum(t["pnl"] for t in trades if t["pnl"] > 0)
    gross_loss = abs(sum(t["pnl"] for t in trades if t["pnl"] < 0))
    final_capital = equity[-1]["v"]
    return {
        "totalReturnPct": round((final_capital - INITIAL_CAPITAL) / INITIAL_CAPITAL * 100, 1),
        "winRatePct": round(wins / len(trades) * 100, 1) if trades else 0,
        "maxDrawdownPct": round(max_dd, 1),
        "trades": len(trades),
        "rangeStart": iso_z(range_start),
        "rangeEnd": iso_z(range_end),
        "profitFactor": round(gross_profit / gross_loss, 2) if gross_loss else 0,
        "initialCapital": INITIAL_CAPITAL,
    }


def fit_payload(
    all_trades: list[dict],
    range_start: datetime,
    range_end: datetime,
) -> dict:
    """Build upload payload under RexAlgo 1 MB / 5000-trade caps."""
    stub_summary = build_summary_from_trades([], [{"t": iso_z(range_start), "v": INITIAL_CAPITAL}], 0, range_start, range_end)
    base_bytes = len(dumps_compact({"summary": stub_summary, "equity": [{"t": iso_z(range_start), "v": INITIAL_CAPITAL}], "trades": []}))
    trade_budget = MAX_UPLOAD_BYTES - UPLOAD_MARGIN - base_bytes

    probe = dumps_compact(all_trades[: min(20, len(all_trades))])
    per_trade = max(len(probe) // min(20, len(all_trades)), 120)
    target = min(MAX_TRADES, max(1, trade_budget // per_trade))

    sampled = sample_trades(all_trades, target)
    equity, max_dd = build_equity_from_trades(sampled, range_start, range_end)
    summary = build_summary_from_trades(sampled, equity, max_dd, range_start, range_end)
    payload = {"summary": summary, "equity": equity, "trades": sampled}

    while len(sampled) > 1 and len(dumps_compact(payload)) > MAX_UPLOAD_BYTES - UPLOAD_MARGIN:
        target = max(1, int(target * 0.9))
        sampled = sample_trades(all_trades, target)
        equity, max_dd = build_equity_from_trades(sampled, range_start, range_end)
        summary = build_summary_from_trades(sampled, equity, max_dd, range_start, range_end)
        payload = {"summary": summary, "equity": equity, "trades": sampled}

    return payload


def main() -> None:
    print(f"Fetching {SYMBOL} 1m klines {iso_z(RANGE_START)} → {iso_z(RANGE_END)} ({RANGE_DAYS}d) …")
    candles = fetch_klines(RANGE_START, RANGE_END)
    if len(candles) < 100:
        raise SystemExit(f"Too few candles fetched ({len(candles)}); check date range / API.")

    print(f"Got {len(candles)} bars, simulating …")
    all_trades, _, _ = run_backtest(candles, RANGE_START, RANGE_END)

    payload = fit_payload(all_trades, RANGE_START, RANGE_END)
    text = dumps_compact(payload).decode("utf-8") + "\n"
    OUTPUT.write_text(text, encoding="utf-8")

    json.loads(OUTPUT.read_text(encoding="utf-8"))
    size_bytes = OUTPUT.stat().st_size
    summary = payload["summary"]

    print(
        f"Wrote {OUTPUT} ({len(all_trades)} simulated, "
        f"{len(payload['trades'])} uploaded, "
        f"summary.trades={summary['trades']}, "
        f"{summary['totalReturnPct']}% return, {size_bytes} bytes)"
    )


if __name__ == "__main__":
    main()
