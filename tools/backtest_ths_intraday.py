"""Evaluate the THS price/volume/open-interest score on intraday bars."""

from __future__ import annotations
import sys as _sys
from pathlib import Path as _Path
_SCRIPT_DIR = _Path(__file__).resolve().parent
_PROJECT_ROOT = _SCRIPT_DIR.parent
for _p in (str(_PROJECT_ROOT), str(_SCRIPT_DIR)):
    if _p not in _sys.path:
        _sys.path.insert(0, _p)


import json
import math
import sys
import time
from pathlib import Path

import pandas as pd

import backtest_ths_1h as baseline
import main


SYMBOLS = baseline.SYMBOLS
PERIODS = {"15m": 900, "2m": 120}
RESULT_PATH = _PROJECT_ROOT / "ths_intraday_backtest_result.json"
CACHE_DIR = _PROJECT_ROOT / "data/ths_intraday_backtest_cache"
PARAMS = {
    "ema_fast": 8,
    "ema_mid": 21,
    "ema_slow": 55,
    "smooth_fast": 5,
    "smooth_slow": 13,
    "oi_reduce": 0.4,
    "rsi_long": 52,
    "stop_atr": 1.0,
    "target_atr": 1.0,
    "hold": 8,
    "cost_atr": 0.04,
    "enter": 30,
    "confirm": 18,
    "er": 0.22,
    "vol_min": 1.0,
}


def save(payload: dict) -> None:
    RESULT_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def fetch(symbol: str, period: str, seconds: int) -> pd.DataFrame:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache = CACHE_DIR / f"{symbol}_{period}.json"
    if cache.exists():
        raw = json.loads(cache.read_text(encoding="utf-8"))
    else:
        result = main.compute_series(
            main.svc, symbol, seconds, limit=5000, exchange="AUTO", contract_mode="main", include_gex=False
        )
        raw = result["series"]
        cache.write_text(json.dumps(raw, ensure_ascii=False), encoding="utf-8")
    columns = {
        "time": raw.get("t_ms", []),
        "open": raw.get("open", []),
        "high": raw.get("high", []),
        "low": raw.get("low", []),
        "close": raw.get("close", []),
        "volume": raw.get("volume", []),
        "oi": raw.get("open_interest", []),
    }
    n = min(map(len, columns.values()))
    frame = pd.DataFrame({key: value[-n:] for key, value in columns.items()})
    for col in columns:
        frame[col] = pd.to_numeric(frame[col], errors="coerce")
    return frame.replace([float("inf"), float("-inf")], pd.NA).dropna().reset_index(drop=True)


def summarize(values: list[float]) -> dict:
    result = baseline.stats(values)
    result["wins"] = sum(value > 0 for value in values)
    return result


def run() -> int:
    payload = {
        "status": "running",
        "started_at": time.time(),
        "params": PARAMS,
        "method": {
            "evaluation": "last 40% of each symbol only; first 60% reserved as warm-up/train segment",
            "entry": "next bar open",
            "stop_target": "1.0 ATR / 1.0 ATR",
            "max_hold_bars": 8,
            "same_bar_stop_target": "stop first (conservative)",
            "cost_atr": 0.04,
            "overlap": "disabled per symbol",
        },
        "periods": {},
    }
    save(payload)
    for period, seconds in PERIODS.items():
        combined: list[float] = []
        by_symbol = {}
        for symbol in SYMBOLS:
            try:
                frame = fetch(symbol, period, seconds)
                split = max(60, int(len(frame) * 0.60))
                values = baseline.trades(frame, PARAMS, split, len(frame) - 1)
                stats = summarize(values)
                stats.update({"bars": len(frame), "validation_bars": len(frame) - split})
                by_symbol[symbol] = stats
                combined.extend(values)
            except BaseException as exc:
                by_symbol[symbol] = {"error": str(exc)}
            payload["periods"][period] = {"by_symbol": by_symbol, "overall": summarize(combined)}
            save(payload)
        payload["periods"][period] = {"by_symbol": by_symbol, "overall": summarize(combined)}
        save(payload)
    payload["status"] = "complete"
    payload["finished_at"] = time.time()
    save(payload)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(run())
