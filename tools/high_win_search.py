import sys as _sys
from pathlib import Path as _Path
_SCRIPT_DIR = _Path(__file__).resolve().parent
_PROJECT_ROOT = _SCRIPT_DIR.parent
for _p in (str(_PROJECT_ROOT), str(_SCRIPT_DIR)):
    if _p not in _sys.path:
        _sys.path.insert(0, _p)

import itertools
import json

import backtest_ths_1h as b


frames = {symbol: b.fetch(symbol) for symbol in b.SYMBOLS}
base = next(b.candidates())
rows = []
tested = 0
for enter, confirm, er, volume, rsi in itertools.product(
    [30, 34, 38, 42, 46],
    [14, 18, 22],
    [0.18, 0.22, 0.28, 0.34],
    [1.0, 1.15, 1.3],
    [52, 54, 56],
):
    tested += 1
    params = {
        **base,
        "enter": enter,
        "confirm": confirm,
        "er": er,
        "vol_min": volume,
        "rsi_long": rsi,
    }
    train, validation, by_symbol = [], [], {}
    for symbol, frame in frames.items():
        split = int(len(frame) * 0.60)
        train.extend(b.trades(frame, params, 0, split))
        values = b.trades(frame, params, split, len(frame))
        validation.extend(values)
        by_symbol[symbol] = b.stats(values)
    train_stats = b.stats(train)
    validation_stats = b.stats(validation)
    stable = sum(
        value["trades"] >= 5 and value["expectancy_atr"] > 0
        for value in by_symbol.values()
    )
    if (
        train_stats["trades"] >= 180
        and validation_stats["trades"] >= 120
        and train_stats["expectancy_atr"] > 0
        and validation_stats["expectancy_atr"] > 0
    ):
        rows.append(
            {
                "params": params,
                "train": train_stats,
                "validation": validation_stats,
                "stable_symbols": stable,
                "by_symbol": by_symbol,
            }
        )

rows.sort(
    key=lambda item: (
        item["validation"]["win_rate"],
        item["validation"]["expectancy_atr"],
        item["stable_symbols"],
    ),
    reverse=True,
)
with open(_PROJECT_ROOT / "ths_1h_high_win_result.json", "w", encoding="utf-8") as output:
    json.dump({"tested": tested, "eligible": len(rows), "top": rows[:20]}, output, ensure_ascii=False, indent=2)
