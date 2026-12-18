"""交易所会员持仓排名（席位数据）读取工具。

app/services/seat.py 的 _seat_profile_records() 依赖本模块读取
data/seat_daily 下的每日排名缓存。

缓存文件命名：{EXCHANGE}_{VARIETY}_{YYYYMMDD}.json
文件内容：交易所每日会员排名记录列表（dict 的 list）。

历史背景：该模块此前缺失，导致席位查询导入失败并统一返回 no_seat_data，
即使 data/seat_daily 下已有缓存数据也无法展示。
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List

_ROOT = Path(__file__).resolve().parent.parent
_SEAT_DAILY_DIR = _ROOT / "data" / "seat_daily"


def _cache_path(exchange: str, variety: str, d8: str) -> Path:
    """返回 {EX}_{VAR}_{YYYYMMDD}.json 的缓存路径（交易所/品种统一大写）。"""
    ex = str(exchange or "").strip().upper()
    var = str(variety or "").strip().upper()
    return _SEAT_DAILY_DIR / f"{ex}_{var}_{d8}.json"


def fetch_day(exchange: str, variety: str, d8: str) -> List[Dict[str, Any]]:
    """读取某交易所/品种/交易日（YYYYMMDD 或 YYYY-MM-DD）的会员排名记录。

    仅负责读取调研/数据维护流程落盘的缓存文件；文件不存在或内容异常时
    返回空列表，由上层 seat_profile() 回退到最近一个有缓存的交易日。
    """
    date8 = str(d8 or "").replace("-", "").strip()
    if len(date8) != 8 or not date8.isdigit():
        return []
    path = _cache_path(exchange, variety, date8)
    try:
        if not path.is_file():
            return []
        with path.open("r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            return data
    except Exception:
        return []
    return []


def normalize_member(name: object) -> str:
    """将会员简称规范化（去括号、去公司后缀等），复用项目统一口径。"""
    try:
        from app.core.config import _normalize_ranking_broker
        return _normalize_ranking_broker(name)
    except Exception:
        return str(name or "").strip()


def member_group(name: object):
    """返回会员所属分组：institution / family / None。"""
    try:
        from app.core.config import _SEAT_GROUP_BY_BROKER, _normalize_ranking_broker
        return _SEAT_GROUP_BY_BROKER.get(_normalize_ranking_broker(name))
    except Exception:
        return None
