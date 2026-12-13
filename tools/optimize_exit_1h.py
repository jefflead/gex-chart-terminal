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
base.update({"enter": 30, "confirm": 18, "er": 0.22, "vol_min": 1.0})
rows = []
for target, stop, hold in itertools.product([0.5, 0.65, 0.8, 1.0], [1.0, 1.2, 1.4], [4, 6, 8, 12]):
    params = {**base, "target_atr": target, "stop_atr": stop, "hold": hold}
    train, validation = [], []
    for frame in frames.values():
        split = int(len(frame) * 0.60)
        train.extend(b.trades(frame, params, 0, split))
        validation.extend(b.trades(frame, params, split, len(frame)))
    train_stats, validation_stats = b.stats(train), b.stats(validation)
    if (
        train_stats["expectancy_atr"] > 0
        and validation_stats["expectancy_atr"] > 0
        and train_stats["profit_factor"] > 1
        and validation_stats["profit_factor"] > 1
    ):
        rows.append({"params": params, "train": train_stats, "validation": validation_stats})
rows.sort(key=lambda row: (row["validation"]["win_rate"], row["validation"]["profit_factor"]), reverse=True)
with open(_PROJECT_ROOT / "ths_1h_exit_optimization_result.json", "w", encoding="utf-8") as output:
    json.dump({"tested": 48, "eligible": len(rows), "top": rows[:20]}, output, ensure_ascii=False, indent=2)
