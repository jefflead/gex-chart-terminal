"""Three-way parameter search for the THS intraday score."""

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
from pathlib import Path

import numpy as np
import pandas as pd

import backtest_ths_1h as baseline
import backtest_ths_intraday as intraday


RESULT_PATH = _PROJECT_ROOT / "ths_intraday_optimization_result.json"


def prepare(frame: pd.DataFrame) -> pd.DataFrame:
    out = frame.copy()
    pc = out.close.diff()
    oic = out.oi.diff()
    direction = np.sign(pc)
    prev_close = out.close.shift(1)
    tr = pd.concat(
        [(out.high - out.low), (out.high - prev_close).abs(), (out.low - prev_close).abs()], axis=1
    ).max(axis=1)
    out["atr"] = tr.rolling(14).mean()
    fast = out.close.ewm(span=8, adjust=False).mean()
    mid = out.close.ewm(span=21, adjust=False).mean()
    slow = out.close.ewm(span=55, adjust=False).mean()
    out["fast"] = fast
    out["long_trend"] = (fast > mid) & (mid > slow)
    out["short_trend"] = (fast < mid) & (mid < slow)
    out["prsi"] = 100 * baseline.rma(pc.clip(lower=0), 14) / baseline.rma(pc.abs(), 14).clip(lower=1e-9)
    oi_abs = oic.abs().rolling(20).mean().clip(lower=1)
    oi_power = direction * ((oic / oi_abs).abs() * 25).clip(upper=35) * np.where(oic >= 0, 1.0, 0.4)
    out["vol_ratio"] = out.volume / out.volume.rolling(20).mean().clip(lower=1)
    vol_power = direction * ((out.vol_ratio - 0.8) * 25).clip(lower=0, upper=30)
    trend = (((fast - mid) / out.atr.clip(lower=1e-9)) * 25).clip(-50, 50)
    raw = trend * 0.8 + (out.prsi - 50) * 0.45 + oi_power * 0.75 + vol_power * 0.35
    out["score"] = (
        raw.ewm(span=5, adjust=False).mean() * 0.6 + raw.ewm(span=13, adjust=False).mean() * 0.4
    ).clip(-100, 100)
    out["efficiency"] = (out.close - out.close.shift(10)).abs() / pc.abs().rolling(10).sum().clip(lower=1e-9)
    return out


def trade_values(data: pd.DataFrame, params: dict, start: int, end: int) -> list[float]:
    long_ok = (
        (data.score > params["enter"])
        & (data.score.shift(1) > params["confirm"])
        & data.long_trend
        & (data.efficiency > params["er"])
        & (data.prsi > params["rsi_long"])
        & (data.vol_ratio > params["vol_min"])
        & (data.close > data.fast)
    )
    short_ok = (
        (data.score < -params["enter"])
        & (data.score.shift(1) < -params["confirm"])
        & data.short_trend
        & (data.efficiency > params["er"])
        & (data.prsi < 100 - params["rsi_long"])
        & (data.vol_ratio > params["vol_min"])
        & (data.close < data.fast)
    )
    signal = np.where(long_ok & ~long_ok.shift(1, fill_value=False), 1, 0)
    signal = np.where(short_ok & ~short_ok.shift(1, fill_value=False), -1, signal)
    values = []
    i = max(start, 60)
    end = min(end, len(data) - 2)
    while i < end:
        side = int(signal[i])
        risk = float(data.atr.iat[i])
        if not side or not np.isfinite(risk) or risk <= 0:
            i += 1
            continue
        entry_i = i + 1
        entry = float(data.open.iat[entry_i])
        stop, target = entry - side * risk, entry + side * risk
        exit_i, result = min(entry_i + 8, end), None
        for j in range(entry_i, exit_i + 1):
            hit_stop = data.low.iat[j] <= stop if side > 0 else data.high.iat[j] >= stop
            hit_target = data.high.iat[j] >= target if side > 0 else data.low.iat[j] <= target
            if hit_stop:
                result, exit_i = -1.0, j
                break
            if hit_target:
                result, exit_i = 1.0, j
                break
        if result is None:
            result = side * (float(data.close.iat[exit_i]) - entry) / risk
        values.append(float(result) - 0.04)
        i = exit_i + 1
    return values


def candidate_params():
    for enter, confirm, er, volume, rsi in itertools.product(
        (26, 30, 34, 38),
        (14, 18, 22),
        (0.18, 0.22, 0.28, 0.34),
        (0.85, 1.0, 1.15),
        (50, 52, 54),
    ):
        if confirm >= enter:
            continue
        yield {"enter": enter, "confirm": confirm, "er": er, "vol_min": volume, "rsi_long": rsi}


def score_candidate(train: dict, selection: dict, stable: int) -> float:
    return (
        selection["win_rate"] * 0.55
        + train["win_rate"] * 0.20
        + min(selection["profit_factor"], 2.0) * 7
        + stable * 0.8
        + min(selection["trades"], 200) * 0.015
    )


def run() -> None:
    prepared = {
        period: {
            symbol: prepare(intraday.fetch(symbol, period, seconds))
            for symbol in baseline.SYMBOLS
        }
        for period, seconds in intraday.PERIODS.items()
    }
    result = {
        "status": "running",
        "method": "50% search / 25% selection / 25% untouched holdout; 1 ATR stop/target; hold 8; cost 0.04 ATR",
        "periods": {},
    }
    RESULT_PATH.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    for period, frames in prepared.items():
        ranked = []
        minimum_selection = 70 if period == "15m" else 30
        for params in candidate_params():
            train_values, selection_values, by_symbol = [], [], {}
            for symbol, frame in frames.items():
                p50, p75 = int(len(frame) * 0.50), int(len(frame) * 0.75)
                train_values.extend(trade_values(frame, params, 0, p50))
                values = trade_values(frame, params, p50, p75)
                selection_values.extend(values)
                by_symbol[symbol] = baseline.stats(values)
            train_stats, selection_stats = baseline.stats(train_values), baseline.stats(selection_values)
            stable = sum(v["trades"] >= 4 and v["expectancy_atr"] > 0 for v in by_symbol.values())
            if (
                selection_stats["trades"] >= minimum_selection
                and train_stats["expectancy_atr"] > 0
                and selection_stats["expectancy_atr"] > 0
                and train_stats["profit_factor"] > 1
                and selection_stats["profit_factor"] > 1
            ):
                ranked.append({
                    "params": params,
                    "train": train_stats,
                    "selection": selection_stats,
                    "stable_symbols": stable,
                    "rank_score": score_candidate(train_stats, selection_stats, stable),
                })
        ranked.sort(key=lambda row: row["rank_score"], reverse=True)
        finalists = []
        for row in ranked[:20]:
            holdout_values, by_symbol = [], {}
            for symbol, frame in frames.items():
                p75 = int(len(frame) * 0.75)
                values = trade_values(frame, row["params"], p75, len(frame) - 1)
                holdout_values.extend(values)
                by_symbol[symbol] = baseline.stats(values)
            finalists.append({**row, "holdout": baseline.stats(holdout_values), "holdout_by_symbol": by_symbol})
        result["periods"][period] = {
            "tested": sum(1 for _ in candidate_params()),
            "eligible": len(ranked),
            "best": finalists[0] if finalists else None,
            "top": finalists,
        }
        RESULT_PATH.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    result["status"] = "complete"
    RESULT_PATH.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    run()

