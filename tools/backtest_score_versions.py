"""Walk-forward comparison for three bull/bear score models."""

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
from pathlib import Path

import numpy as np
import pandas as pd


SYMBOLS = ["rb", "MA", "FG", "SA", "CF", "SR", "l", "pp", "v", "eg", "bu", "ru"]
CACHE_DIR = _PROJECT_ROOT / "data/ths_1h_backtest_cache"
RESULT_PATH = _PROJECT_ROOT / "score_versions_backtest_result.json"


def load_frame(symbol: str) -> pd.DataFrame:
    raw = json.loads((CACHE_DIR / f"{symbol}.json").read_text(encoding="utf-8"))
    columns = {
        "open": raw["open"], "high": raw["high"], "low": raw["low"],
        "close": raw["close"], "volume": raw["volume"], "oi": raw["open_interest"],
    }
    n = min(map(len, columns.values()))
    return pd.DataFrame({key: value[-n:] for key, value in columns.items()}).apply(
        pd.to_numeric, errors="coerce"
    ).dropna().reset_index(drop=True)


def rsi(series: pd.Series, period: int = 14) -> pd.Series:
    change = series.diff()
    alpha = 1 / period
    gains = change.clip(lower=0).ewm(alpha=alpha, adjust=False, min_periods=period).mean()
    moves = change.abs().ewm(alpha=alpha, adjust=False, min_periods=period).mean()
    return 100 * gains / moves.clip(lower=1e-9)


def rolling_profile(frame: pd.DataFrame, lookback: int = 40, bins: int = 24) -> tuple[pd.Series, pd.Series, pd.Series]:
    poc = np.full(len(frame), np.nan)
    vah = np.full(len(frame), np.nan)
    val = np.full(len(frame), np.nan)
    for i in range(lookback - 1, len(frame)):
        window = frame.iloc[i - lookback + 1:i + 1]
        low, high = float(window.low.min()), float(window.high.max())
        if not math.isfinite(low + high) or high <= low:
            continue
        edges = np.linspace(low, high, bins + 1)
        volume = np.zeros(bins)
        for row in window.itertuples():
            left = max(0, min(bins - 1, int(np.searchsorted(edges, row.low, side="right") - 1)))
            right = max(left, min(bins - 1, int(np.searchsorted(edges, row.high, side="left"))))
            volume[left:right + 1] += max(float(row.volume), 0) / (right - left + 1)
        centers = (edges[:-1] + edges[1:]) / 2
        poc[i] = centers[int(np.argmax(volume))]
        picked, accumulated = [], 0.0
        for index in np.argsort(-volume):
            picked.append(int(index)); accumulated += volume[index]
            if accumulated >= volume.sum() * 0.68:
                break
        val[i], vah[i] = edges[min(picked)], edges[max(picked) + 1]
    return pd.Series(poc), pd.Series(vah), pd.Series(val)


def feature_set(frame: pd.DataFrame) -> tuple[pd.Series, dict[str, pd.Series]]:
    change = frame.close.diff()
    oi_change = frame.oi.diff()
    true_range = pd.concat([
        frame.high - frame.low,
        (frame.high - frame.close.shift()).abs(),
        (frame.low - frame.close.shift()).abs(),
    ], axis=1).max(axis=1)
    atr = true_range.rolling(14).mean()
    price_rsi = rsi(frame.close)
    oi_impulse = oi_change / oi_change.abs().rolling(20).mean().clip(lower=1)
    oi_rsi = rsi(oi_impulse.fillna(0))
    direction = np.sign(change)
    oi_structure = direction * oi_impulse.abs().clip(upper=2) * np.where(oi_change >= 0, 25, 10)
    volume_ratio = frame.volume / frame.volume.rolling(20).mean().clip(lower=1)
    volume_score = direction * ((volume_ratio - 0.8) * 25).clip(lower=0, upper=30)
    current = ((price_rsi - 50) * 0.45 + oi_structure * 0.75 + volume_score * 0.35).ewm(
        span=6, adjust=False
    ).mean()
    oi_rsi_score = (current * 0.65 + (oi_rsi - 50) * 0.35).ewm(span=6, adjust=False).mean()
    poc, vah, val = rolling_profile(frame)
    profile_score = pd.Series(np.where(frame.close > vah, 35, np.where(frame.close < val, -35, 0)))
    profile_score += ((frame.close - poc) / atr.clip(lower=1e-9) * 14).clip(-25, 25).fillna(0)
    body = (frame.close - frame.open) / atr.clip(lower=1e-9)
    breakout = np.where(frame.close > frame.high.shift(10).rolling(10).max(), 1,
                        np.where(frame.close < frame.low.shift(10).rolling(10).min(), -1, 0))
    price_action = (body * 18).clip(-25, 25) + pd.Series(breakout, index=frame.index) * 25
    complete = (current * 0.30 + (oi_rsi - 50) * 0.25 + profile_score * 0.25 + price_action * 0.20).ewm(
        span=6, adjust=False
    ).mean()
    return atr, {"v1_current": current, "v2_oi_rsi": oi_rsi_score, "v3_complete": complete}


def trades(frame: pd.DataFrame, atr: pd.Series, score: pd.Series, enter: int, confirm: int) -> list[float]:
    long_ok = (score > enter) & (score.shift(1) > confirm)
    short_ok = (score < -enter) & (score.shift(1) < -confirm)
    signal = np.where(long_ok & ~long_ok.shift(1, fill_value=False), 1, 0)
    signal = np.where(short_ok & ~short_ok.shift(1, fill_value=False), -1, signal)
    values, i = [], 60
    while i < len(frame) - 2:
        side, risk = int(signal[i]), float(atr.iat[i])
        if not side or not math.isfinite(risk):
            i += 1; continue
        entry_i, entry = i + 1, float(frame.open.iat[i + 1])
        stop, target = entry - side * risk, entry + side * risk
        exit_i, result = min(entry_i + 8, len(frame) - 1), None
        for j in range(entry_i, exit_i + 1):
            hit_stop = frame.low.iat[j] <= stop if side > 0 else frame.high.iat[j] >= stop
            hit_target = frame.high.iat[j] >= target if side > 0 else frame.low.iat[j] <= target
            if hit_stop: result, exit_i = -1.0, j; break
            if hit_target: result, exit_i = 1.0, j; break
        if result is None:
            result = side * (float(frame.close.iat[exit_i]) - entry) / max(risk, 1e-9)
        values.append(float(result) - 0.04)
        i = exit_i + 1
    return values


def stats(values: list[float]) -> dict:
    n = len(values); wins = sum(value > 0 for value in values)
    gross_win = sum(max(value, 0) for value in values)
    gross_loss = -sum(min(value, 0) for value in values)
    equity = np.cumsum(values)
    drawdown = float(np.max(np.maximum.accumulate(equity) - equity)) if n else 0.0
    return {"trades": n, "win_rate": round(100 * wins / n, 2) if n else 0,
            "expectancy_atr": round(sum(values) / n, 4) if n else 0,
            "profit_factor": round(gross_win / gross_loss, 3) if gross_loss else 0,
            "max_drawdown_atr": round(drawdown, 3)}


def main() -> None:
    prepared = {}
    for symbol in SYMBOLS:
        frame = load_frame(symbol); prepared[symbol] = (frame, *feature_set(frame))
    result = {"method": "60% train / 40% validation; next-open; 1 ATR stop/target; hold 8; cost .04 ATR", "versions": {}}
    for name in ("v1_current", "v2_oi_rsi", "v3_complete"):
        ranked = []
        for enter in (12, 16, 20, 24, 28, 32):
            for confirm in (6, 10, 14, 18):
                if confirm >= enter: continue
                train = []
                for frame, atr, scores in prepared.values():
                    split = int(len(frame) * 0.6)
                    train += trades(frame.iloc[:split].reset_index(drop=True), atr.iloc[:split].reset_index(drop=True), scores[name].iloc[:split].reset_index(drop=True), enter, confirm)
                ranked.append((stats(train)["expectancy_atr"], enter, confirm, stats(train)))
        _, enter, confirm, train_stats = max(ranked)
        validation, by_symbol = [], {}
        for symbol, (frame, atr, scores) in prepared.items():
            split = int(len(frame) * 0.6)
            values = trades(frame.iloc[split:].reset_index(drop=True), atr.iloc[split:].reset_index(drop=True), scores[name].iloc[split:].reset_index(drop=True), enter, confirm)
            validation += values; by_symbol[symbol] = stats(values)
        result["versions"][name] = {"params": {"enter": enter, "confirm": confirm}, "train": train_stats,
                                     "validation": stats(validation), "by_symbol": by_symbol}
    RESULT_PATH.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
