import sys as _sys
from pathlib import Path as _Path
_SCRIPT_DIR = _Path(__file__).resolve().parent
_PROJECT_ROOT = _SCRIPT_DIR.parent
for _p in (str(_PROJECT_ROOT), str(_SCRIPT_DIR)):
    if _p not in _sys.path:
        _sys.path.insert(0, _p)

import json

import backtest_ths_1h as b


params = next(b.candidates())
params.update({"enter": 30, "confirm": 18, "er": 0.22, "vol_min": 1.0})
rows = {}
for symbol in b.SYMBOLS:
    frame = b.fetch(symbol)
    split = int(len(frame) * 0.60)
    rows[symbol] = {
        "train": b.stats(b.trades(frame, params, 0, split)),
        "validation_values": b.trades(frame, params, split, len(frame)),
    }

tests = []
for minimum_pf in [1.0, 1.05, 1.10, 1.15]:
    selected = [
        symbol
        for symbol, row in rows.items()
        if row["train"]["trades"] >= 20
        and row["train"]["expectancy_atr"] > 0
        and row["train"]["profit_factor"] >= minimum_pf
    ]
    values = [value for symbol in selected for value in rows[symbol]["validation_values"]]
    tests.append({"minimum_train_pf": minimum_pf, "symbols": selected, "validation": b.stats(values)})

serializable_rows = {
    symbol: {"train": row["train"], "validation": b.stats(row["validation_values"])}
    for symbol, row in rows.items()
}
with open(_PROJECT_ROOT / "ths_1h_symbol_filter_result.json", "w", encoding="utf-8") as output:
    json.dump({"params": params, "by_symbol": serializable_rows, "filters": tests}, output, ensure_ascii=False, indent=2)
