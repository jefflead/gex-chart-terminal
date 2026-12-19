"""补齐冷门品种的席位排名缓存（data/seat_daily）。

背景：部分品种（如 lh 生猪、sh 烧碱）本地只有 1 天席位缓存，
而成本估算 _seat_cost_estimates 要求至少 3 天，导致成本价一直为空。
本工具从天勤 query_symbol_ranking 拉取最近 N 个交易日排名，按项目
现有缓存格式落盘，补齐后席位面板与成本价即可正常显示。

用法：
  .venv/Scripts/python.exe tools/backfill_seat_daily.py DCE LH lh2703
  .venv/Scripts/python.exe tools/backfill_seat_daily.py CZCE SH SH703
"""
from __future__ import annotations

import json
import math
import os
import re
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

for _line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
    _line = _line.strip()
    if not _line or _line.startswith("#") or "=" not in _line:
        continue
    _k, _v = _line.split("=", 1)
    os.environ.setdefault(_k.strip(), _v.strip().strip('"').strip("'"))

from tq_proxy import TqApi, TqAuth  # noqa: E402

CACHE_DIR = ROOT / "data" / "seat_daily"


def clean_broker(broker: str, keep_daike: bool) -> str:
    s = str(broker or "").strip()
    s = re.sub(r"^[A-Za-z]", "", s)  # 去掉交易所前缀字母，如 Z中信期货（代客）
    if not keep_daike:
        s = s.replace("（代客）", "").replace("(代客)", "")
    return s.strip()


def num(v):
    try:
        f = float(v)
        if not math.isfinite(f):
            return None
        if f.is_integer():
            return int(f)
        return f
    except Exception:
        return None


def fetch_symbol(api, symbol: str, days: int):
    out = {}
    for rt in ("LONG", "SHORT"):
        df = api.query_symbol_ranking(symbol, ranking_type=rt, days=days, start_dt=None)
        rows = df if isinstance(df, list) else (df.to_dict("records") if hasattr(df, "to_dict") else list(df))
        out[rt] = rows
    return out


def build_daily(ex: str, var: str, instrument: str, keep_daike: bool, data: dict):
    """按交易日生成记录列表 {d8: [record, ...]}。"""
    long_rows = data.get("LONG") or []
    short_rows = data.get("SHORT") or []

    def group(rows):
        g = defaultdict(list)
        for r in rows:
            d8 = str(r.get("datetime") or "")[:8].replace("-", "")
            if len(d8) == 8 and d8.isdigit():
                g[d8].append(r)
        return g

    lg = group(long_rows)
    sg = group(short_rows)

    result = {}
    for d8 in sorted(set(lg) | set(sg)):
        lrows = lg.get(d8, [])
        srows = sg.get(d8, [])
        long_names = set()
        records = []
        for r in lrows:
            lr = num(r.get("long_ranking"))
            name = clean_broker(r.get("broker"), keep_daike)
            if not name:
                continue
            long_names.add(name)
            rank = int(lr) if lr and lr > 0 else 9999
            rec = {
                "symbol": instrument,
                "variety": var,
                "rank": rank,
                "long_party_name": name,
                "long_open_interest": num(r.get("long_oi")),
                "long_open_interest_chg": num(r.get("long_change")),
                "short_party_name": name,  # 同会员的多空持仓同行（大商所口径）
                "short_open_interest": num(r.get("short_oi")),
                "short_open_interest_chg": num(r.get("short_change")),
            }
            if keep_daike:  # 郑商所缓存带成交量榜
                vr = num(r.get("volume_ranking"))
                rec["vol_party_name"] = name
                rec["vol"] = num(r.get("volume"))
                rec["vol_chg"] = num(r.get("volume_change"))
            records.append(rec)
        # 空头榜里未进入多头前20的会员补 rank=9999（保留其空头持仓）
        for r in srows:
            name = clean_broker(r.get("broker"), keep_daike)
            if not name or name in long_names:
                continue
            records.append({
                "symbol": instrument,
                "variety": var,
                "rank": 9999,
                "long_party_name": name,
                "long_open_interest": None,
                "long_open_interest_chg": None,
                "short_party_name": name,
                "short_open_interest": num(r.get("short_oi")),
                "short_open_interest_chg": num(r.get("short_change")),
            })
        result[d8] = records
    return result


def main():
    if len(sys.argv) < 4:
        print(__doc__)
        sys.exit(1)
    ex, var = sys.argv[1].upper(), sys.argv[2].upper()
    contracts = [c.strip() for c in sys.argv[3].split(",") if c.strip()]
    days = int(sys.argv[4]) if len(sys.argv) > 4 else 20
    keep_daike = ex == "CZCE"

    api = TqApi(auth=TqAuth(os.environ.get("TQ_USER", ""), os.environ.get("TQ_PASS", "")), disable_print=True)
    try:
        merged: dict[str, list] = defaultdict(list)
        for contract in contracts:
            symbol = f"{ex}.{contract}"
            print(f"fetching {symbol} days={days} ...", flush=True)
            try:
                data = fetch_symbol(api, symbol, days)
            except Exception as e:
                print(f"  skip {symbol}: {str(e)[:120]}", flush=True)
                continue
            per_contract = build_daily(ex, var, contract.upper(), keep_daike, data)
            for d8, records in per_contract.items():
                merged[d8].extend(records)
    finally:
        api.close()

    written = 0
    for d8, records in sorted(merged.items()):
        if not records:
            continue
        path = CACHE_DIR / f"{ex}_{var}_{d8}.json"
        path.write_text(json.dumps(records, ensure_ascii=False), encoding="utf-8")
        written += 1
    dates = sorted(merged)
    print(f"done: wrote {written} files for {ex}_{var} (dates {dates[0] if dates else '-'}..{dates[-1] if dates else '-'}, contracts={contracts})", flush=True)


if __name__ == "__main__":
    main()
