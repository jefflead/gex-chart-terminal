"""Walk-forward optimizer for the THS 1h price/volume/open-interest signal."""

from __future__ import annotations
import sys as _sys
from pathlib import Path as _Path
_SCRIPT_DIR = _Path(__file__).resolve().parent
_PROJECT_ROOT = _SCRIPT_DIR.parent
for _p in (str(_PROJECT_ROOT), str(_SCRIPT_DIR)):
    if _p not in _sys.path:
        _sys.path.insert(0, _p)


import itertools
import json
import math
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

import main


SYMBOLS = ["rb", "MA", "FG", "SA", "CF", "SR", "l", "pp", "v", "eg", "bu", "ru"]
RESULT_PATH = _PROJECT_ROOT / "ths_1h_backtest_result.json"
CACHE_DIR = _PROJECT_ROOT / "data/ths_1h_backtest_cache"


def save(payload: dict) -> None:
    RESULT_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def fetch(symbol: str) -> pd.DataFrame:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache = CACHE_DIR / f"{symbol}.json"
    if cache.exists():
        raw = json.loads(cache.read_text(encoding="utf-8"))
    else:
        result = main.compute_series(
            main.svc, symbol, 3600, limit=5000, exchange="AUTO", contract_mode="main", include_gex=False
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
    return frame.replace([np.inf, -np.inf], np.nan).dropna().reset_index(drop=True)


def rma(series: pd.Series, length: int) -> pd.Series:
    return series.ewm(alpha=1 / length, adjust=False, min_periods=length).mean()


def features(df: pd.DataFrame, params: dict) -> pd.DataFrame:
    out = df.copy()
    pc = out.close.diff()
    oic = out.oi.diff()
    direction = np.sign(pc)
    prev_close = out.close.shift(1)
    tr = pd.concat(
        [(out.high - out.low), (out.high - prev_close).abs(), (out.low - prev_close).abs()], axis=1
    ).max(axis=1)
    atr = tr.rolling(14).mean()
    e_fast = out.close.ewm(span=params["ema_fast"], adjust=False).mean()
    e_mid = out.close.ewm(span=params["ema_mid"], adjust=False).mean()
    e_slow = out.close.ewm(span=params["ema_slow"], adjust=False).mean()
    prsi = 100 * rma(pc.clip(lower=0), 14) / rma(pc.abs(), 14).clip(lower=1e-9)
    oi_abs = oic.abs().rolling(20).mean().clip(lower=1)
    oiz = oic / oi_abs
    oi_power = direction * (oiz.abs() * 25).clip(upper=35) * np.where(oic >= 0, 1.0, params["oi_reduce"])
    vol_ratio = out.volume / out.volume.rolling(20).mean().clip(lower=1)
    vol_power = direction * ((vol_ratio - 0.8) * 25).clip(lower=0, upper=30)
    trend = (((e_fast - e_mid) / atr.clip(lower=1e-9)) * 25).clip(-50, 50)
    raw = trend * 0.8 + (prsi - 50) * 0.45 + oi_power * 0.75 + vol_power * 0.35
    base = (
        raw.ewm(span=params["smooth_fast"], adjust=False).mean() * 0.6
        + raw.ewm(span=params["smooth_slow"], adjust=False).mean() * 0.4
    ).clip(-100, 100)
    efficiency = (out.close - out.close.shift(10)).abs() / pc.abs().rolling(10).sum().clip(lower=1e-9)
    long_trend = (e_fast > e_mid) & (e_mid > e_slow)
    short_trend = (e_fast < e_mid) & (e_mid < e_slow)
    long_ok = (
        (base > params["enter"])
        & (base.shift(1) > params["confirm"])
        & long_trend
        & (efficiency > params["er"])
        & (prsi > params["rsi_long"])
        & (vol_ratio > params["vol_min"])
        & (out.close > e_fast)
    )
    short_ok = (
        (base < -params["enter"])
        & (base.shift(1) < -params["confirm"])
        & short_trend
        & (efficiency > params["er"])
        & (prsi < 100 - params["rsi_long"])
        & (vol_ratio > params["vol_min"])
        & (out.close < e_fast)
    )
    out["atr"] = atr
    out["signal"] = np.where(long_ok & ~long_ok.shift(1, fill_value=False), 1, 0)
    out.loc[short_ok & ~short_ok.shift(1, fill_value=False), "signal"] = -1
    return out


def trades(df: pd.DataFrame, params: dict, start: int, end: int) -> list[float]:
    data = features(df, params)
    pnl = []
    i = max(start, 60)
    end = min(end, len(data) - 2)
    while i < end:
        side = int(data.signal.iat[i])
        if not side or not math.isfinite(float(data.atr.iat[i])):
            i += 1
            continue
        entry_i = i + 1
        entry = float(data.open.iat[entry_i])
        atr = float(data.atr.iat[i])
        stop = entry - side * atr * params["stop_atr"]
        target = entry + side * atr * params["target_atr"]
        exit_i = min(entry_i + params["hold"], end)
        result = None
        for j in range(entry_i, exit_i + 1):
            hit_stop = float(data.low.iat[j]) <= stop if side > 0 else float(data.high.iat[j]) >= stop
            hit_target = float(data.high.iat[j]) >= target if side > 0 else float(data.low.iat[j]) <= target
            if hit_stop:
                result, exit_i = -params["stop_atr"], j
                break
            if hit_target:
                result, exit_i = params["target_atr"], j
                break
        if result is None:
            result = side * (float(data.close.iat[exit_i]) - entry) / max(atr, 1e-9)
        pnl.append(float(result) - params["cost_atr"])
        i = exit_i + 1
    return pnl


def stats(values: list[float]) -> dict:
    n = len(values)
    wins = sum(x > 0 for x in values)
    gross_win = sum(max(x, 0) for x in values)
    gross_loss = -sum(min(x, 0) for x in values)
    return {
        "trades": n,
        "win_rate": round(wins / n * 100, 2) if n else 0,
        "expectancy_atr": round(sum(values) / n, 4) if n else 0,
        "profit_factor": round(gross_win / gross_loss, 3) if gross_loss else 0,
    }


def candidates():
    common = {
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
    }
    for enter, confirm, er, vol_min in itertools.product(
        [22, 26, 30, 34], [14, 18, 22], [0.22, 0.28, 0.34, 0.40], [0.75, 0.85, 1.0]
    ):
        if confirm >= enter:
            continue
        yield {**common, "enter": enter, "confirm": confirm, "er": er, "vol_min": vol_min}


def main_run() -> int:
    status = {"status": "fetching", "symbols": {}, "started_at": time.time()}
    save(status)
    frames = {}
    for symbol in SYMBOLS:
        try:
            frame = fetch(symbol)
            if len(frame) < 500:
                raise RuntimeError(f"only {len(frame)} complete bars")
            frames[symbol] = frame
            status["symbols"][symbol] = {"bars": len(frame), "ok": True}
        except BaseException as exc:
            status["symbols"][symbol] = {"ok": False, "error": str(exc)}
        save(status)
    if len(frames) < 4:
        status.update({"status": "failed", "error": "fewer than four usable symbols"})
        save(status)
        return 2
    ranked = []
    for params in candidates():
        train, valid = [], []
        valid_by_symbol = {}
        for symbol, frame in frames.items():
            split = int(len(frame) * 0.60)
            train.extend(trades(frame, params, 0, split))
            values = trades(frame, params, split, len(frame))
            valid.extend(values)
            valid_by_symbol[symbol] = stats(values)
        train_stats, valid_stats = stats(train), stats(valid)
        stable_symbols = sum(
            s["trades"] >= 5 and s["expectancy_atr"] > 0 for s in valid_by_symbol.values()
        )
        score = (
            valid_stats["expectancy_atr"] * 100
            + min(valid_stats["trades"], 240) / 40
            + stable_symbols * 1.5
            + min(train_stats["expectancy_atr"], valid_stats["expectancy_atr"]) * 40
        )
        if valid_stats["trades"] >= 60 and train_stats["trades"] >= 90:
            ranked.append((score, params, train_stats, valid_stats, stable_symbols, valid_by_symbol))
    ranked.sort(key=lambda row: row[0], reverse=True)
    top = ranked[:10]
    status.update(
        {
            "status": "complete",
            "method": {
                "split": "first 60% train / last 40% validation per symbol",
                "entry": "next bar open",
                "stop_target": "1.0 ATR / 1.0 ATR",
                "max_hold_bars": 8,
                "same_bar_stop_target": "stop first (conservative)",
                "cost_atr": 0.04,
                "overlap": "disabled per symbol",
            },
            "best": {
                "params": top[0][1],
                "train": top[0][2],
                "validation": top[0][3],
                "stable_symbols": top[0][4],
                "by_symbol": top[0][5],
            }
            if top
            else None,
            "top": [
                {"score": row[0], "params": row[1], "train": row[2], "validation": row[3], "stable_symbols": row[4]}
                for row in top
            ],
            "finished_at": time.time(),
        }
    )
    save(status)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main_run())
    finally:
        try:
            main.svc.close()
        except Exception:
            pass
