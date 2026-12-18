import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import queue
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from fastapi import APIRouter, FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from starlette.middleware.gzip import GZipMiddleware
from starlette.requests import Request
from starlette.responses import RedirectResponse, Response


import sixdim_llm
import sixdim_score
from tq_proxy import TqApi, TqAuth, configure_outbound_proxy
from indicators import candles_from_ohlcv, compute_volume_profile_range, cvd_oscillator, open_interest_flow
from symbol_resolver import resolve_main_underlying, resolve_secondary_underlying, resolve_underlying
from tq_service import SubKey, TqKlineService
try:
    from gex_core import fetch_snapshot, warm_snapshot_context, resolve_option_underlying
    GEX_CORE_IMPORT_ERROR = None
except Exception as _gex_exc:
    fetch_snapshot = None
    warm_snapshot_context = None
    resolve_option_underlying = None
    GEX_CORE_IMPORT_ERROR = str(_gex_exc)
try:
    from feishu_webhook import send_text as feishu_send_text, send_card as feishu_send_card
except Exception:
    feishu_send_text = None
    feishu_send_card = None


from app.core.config import (
    BITSTAMP_INTERVAL_STEPS,
    DAILY_SERIES_LIMIT_CAP,
    INTERVAL_TO_BAR_SECONDS,
    SERIES_CACHE_BAR_TTL_SEC,
    SERIES_CACHE_TTL_SEC,
    _SERIES_CACHE_MAX,
)
from app.core.state import _SERIES_CACHE, _SERIES_CACHE_LOCK, _SERIES_WARMING, _SERIES_WARMING_LOCK, _SIXDIM_GEX_WARMED, _WARM_POOL
from app.services.gex import _safe_fetch_gex_snapshot, _sixdim_gex_snapshot
from app.services.symbols import _resolve_chart_symbol
from app.services.utils import _aggregate_ohlcv_series, _bitstamp_pair, _coerce_float, _is_bitstamp, _json_safe_float_list, _normalize_symbol, _series_from_klines

def _fetch_bitstamp_series(symbol: str, bar_seconds: int, limit: int) -> dict:
    step = BITSTAMP_INTERVAL_STEPS.get(next((k for k,v in INTERVAL_TO_BAR_SECONDS.items() if v == int(bar_seconds)), "1h"), 3600)
    pair = _bitstamp_pair(symbol)
    url = f"https://www.bitstamp.net/api/v2/ohlc/{pair}/?step={step}&limit={min(1000, max(50, int(limit)))}"
    req = urllib.request.Request(url, headers={"User-Agent": "gex-chart-terminal/bitstamp"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    rows = list((payload or {}).get("data", {}).get("ohlc", []) or [])
    rows.sort(key=lambda x: int(x.get("timestamp", 0)))
    t_ms=[]; o=[]; h=[]; l=[]; c=[]; v=[]
    for row in rows[-int(limit):]:
        try:
            t_ms.append(int(row["timestamp"]) * 1000); o.append(float(row["open"])); h.append(float(row["high"])); l.append(float(row["low"])); c.append(float(row["close"])); v.append(float(row.get("volume", 0)))
        except Exception:
            continue
    oi = [float("nan")] * len(c)
    candles = candles_from_ohlcv(t_ms, o, h, l, c, v, int(bar_seconds))
    _, _, osc = cvd_oscillator(candles, fast=34, slow=200)
    rel_oi, _, st, bu, bd = open_interest_flow(c, oi, basis_length=10, sensitivity=3)
    return {"t_ms": t_ms, "open": o, "high": h, "low": l, "close": c, "volume": v, "open_interest": oi, "cvd_osc": osc, "oi_flow": rel_oi, "oi_flow_state": st, "oi_flow_burst": [1 if (bool(bu[i]) or bool(bd[i])) else 0 for i in range(min(len(bu), len(bd), len(rel_oi)))]}


def _schedule_series_prewarm(
    symbol: str,
    exchange: str = "AUTO",
    contract_mode: str = "main",
    interval: str = "1h",
) -> None:
    raw = _normalize_symbol(symbol)
    if not raw:
        return
    ex = str(exchange or "AUTO").strip().upper() or "AUTO"
    mode = str(contract_mode or "main").strip().lower() or "main"
    itv = str(interval or "1h").strip().lower() or "1h"
    cache_key = (raw.upper(), ex, mode, itv)
    now = time.time()
    with _SERIES_WARMING_LOCK:
        warming_at = float(_SERIES_WARMING.get(cache_key) or 0.0)
        if warming_at and (now - warming_at) <= 45:
            return
        _SERIES_WARMING[cache_key] = now

    def _runner():
        # 这个预热服务于 GEX 算分（只需要标的价格），走独立 scan 会话，
        # 不再占用前端共享行情队列，避免把用户切周期的请求堵在日线历史等待后面。
        try:
            resolved = _resolve_chart_symbol(raw, exchange=ex, contract_mode=mode)
            if resolved:
                fetch_snapshot(underlying=resolved, net_mode="flow_weighted", remember_recent=False, use_scan_session=True, wait_seconds=6)
        except Exception:
            pass
        finally:
            with _SERIES_WARMING_LOCK:
                _SERIES_WARMING.pop(cache_key, None)

    _WARM_POOL.submit(_runner)


def compute_series(
    svc0: TqKlineService,
    symbol: str,
    bar_seconds: int,
    limit: int = 2000,
    exchange: str = "AUTO",
    contract_mode: str = "main",
    include_gex: bool = True,
    background: bool = False,
) -> dict:
    if _is_bitstamp(exchange, symbol):
        series = _fetch_bitstamp_series(symbol, int(bar_seconds), int(limit))
        return {"ok": True, "params": {"requested_symbol": str(symbol), "symbol": f"BITSTAMP.{_bitstamp_pair(symbol).upper()}", "exchange": "BITSTAMP", "contract_mode": "exact", "bar_seconds": int(bar_seconds), "price_tick": 0.01, "volume_multiple": 1.0}, "series": {k: (_json_safe_float_list(v) if k not in ("t_ms", "oi_flow_state", "oi_flow_burst") else v) for k,v in series.items()}, "gex": None, "gex_error": "Bitstamp does not provide options GEX"}
    resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
    limit2 = max(50, min(5000, int(limit)))
    target_bar_seconds = int(bar_seconds)
    # 日线封顶：1d 按根数拉取跨度极大，limit 选到 2000/4000/5000 时会回溯到 2017 甚至更早，
    # 统一截到 DAILY_SERIES_LIMIT_CAP（默认 600 根≈2.5 年）。其它周期保持原逻辑。
    if target_bar_seconds == INTERVAL_TO_BAR_SECONDS["1d"]:
        limit2 = min(limit2, DAILY_SERIES_LIMIT_CAP)
    source_bar_seconds = INTERVAL_TO_BAR_SECONDS["1m"] if target_bar_seconds == INTERVAL_TO_BAR_SECONDS["2m"] else target_bar_seconds
    source_limit = limit2 * 2 + 40 if source_bar_seconds != target_bar_seconds else limit2 + 20
    # 订阅 K 线时只拉取必要长度，避免 1d 下默认 2000 根导致首屏等待过久/超时
    # (ws/HTTP 请求同时到来时会放大该问题)。2m 使用 1m 本地合成，规避部分品种 120s 历史过短。
    need_len = min(5000, max(120, source_limit))
    # 已订阅过的品种/周期直接用缓存返回，切回来秒开
    cached_pair = svc0.cached_klines(resolved_symbol, source_bar_seconds)
    if cached_pair is not None:
        klines, quote = cached_pair
    else:
        klines, quote = svc0.ensure(
            resolved_symbol,
            source_bar_seconds,
            data_length=need_len,
            background=bool(background),
        )
    t_ms: List[int] = []
    o: List[float] = []
    h: List[float] = []
    l: List[float] = []
    c: List[float] = []
    v: List[float] = []
    oi: List[float] = []
    osc: List[float] = []
    n = 0
    # 数据不足时只做少量快速重试，剩余缺口交给 WS 增量补齐，避免首屏被 sleep 拖长
    raw_limit = source_limit if source_bar_seconds != target_bar_seconds else limit2
    t_ms, o, h, l, c, v, oi = _series_from_klines(klines, raw_limit)
    if source_bar_seconds != target_bar_seconds:
        t_ms, o, h, l, c, v, oi = _aggregate_ohlcv_series(t_ms, o, h, l, c, v, oi, source_bar_seconds, target_bar_seconds)
        t_ms, o, h, l, c, v, oi = t_ms[-limit2:], o[-limit2:], h[-limit2:], l[-limit2:], c[-limit2:], v[-limit2:], oi[-limit2:]
    candles = candles_from_ohlcv(t_ms, o, h, l, c, v, target_bar_seconds)
    _, _, osc = cvd_oscillator(candles, fast=34, slow=200)
    n = min(len(t_ms), len(o), len(h), len(l), len(c), len(v), len(oi), len(osc))
    t_ms = t_ms[-n:]
    o = o[-n:]
    h = h[-n:]
    l = l[-n:]
    c = c[-n:]
    v = v[-n:]
    oi = oi[-n:]
    osc = osc[-n:]
    tick = _coerce_float(getattr(quote, "price_tick", None))
    if not math.isfinite(tick) or tick <= 0:
        tick = 0.0
    volume_multiple = _coerce_float(getattr(quote, "volume_multiple", None))
    if not math.isfinite(volume_multiple) or volume_multiple <= 0:
        volume_multiple = 0.0
    gex_payload = {"ok": False, "data": None, "error": ""}
    if include_gex:
        # 六维算分优先复用后台预热的 GEX 快照，缺失时再实时解析
        warmed = _sixdim_gex_snapshot(resolved_symbol)
        if warmed is not None:
            gex_payload = {"ok": True, "data": warmed, "error": ""}
        else:
            gex_payload = _safe_fetch_gex_snapshot(resolved_symbol)
            if gex_payload.get("ok"):
                _SIXDIM_GEX_WARMED[str(resolved_symbol or "").upper()] = time.time()
    return {
        "ok": True,
        "params": {
            "requested_symbol": str(symbol),
            "symbol": str(resolved_symbol),
            "exchange": str(exchange or "AUTO").strip().upper() or "AUTO",
            "contract_mode": str(contract_mode or "main").strip().lower() or "main",
            "bar_seconds": int(bar_seconds),
            "price_tick": float(tick),
            "volume_multiple": float(volume_multiple),
        },
        "series": {
            "t_ms": t_ms,
            "open": _json_safe_float_list(o),
            "high": _json_safe_float_list(h),
            "low": _json_safe_float_list(l),
            "close": _json_safe_float_list(c),
            "volume": _json_safe_float_list(v),
            "open_interest": _json_safe_float_list(oi),
            "cvd_osc": _json_safe_float_list(osc),
        },
        "gex": gex_payload.get("data"),
        "gex_error": gex_payload.get("error") or "",
        "options_underlying": str((gex_payload.get("data") or {}).get("underlying") or "") if gex_payload.get("ok") else "",
    }


def _latest_cached_bar_ms(svc0, symbol: str, bar_seconds: int) -> int:
    """从已订阅的 K 线里取最新一根的开盘时间（毫秒）。

    只读内存缓存，不联网、不等待。口径需与 compute_series 对齐：
    - symbol 必须是 _resolve_chart_symbol 的原始大小写（订阅 key 区分大小写）；
    - 2m 订阅的是 1m K 线，取到后向下对齐到 2m bucket，与聚合后的 t_ms 一致。
    拿不到订阅时返回 0，调用方会退回传统时间 TTL。
    """
    target = int(bar_seconds)
    source = INTERVAL_TO_BAR_SECONDS["1m"] if target == INTERVAL_TO_BAR_SECONDS["2m"] else target
    try:
        cached = svc0.cached_klines(symbol, source)
        if not cached:
            return 0
        klines, _ = cached
        if klines is None:
            return 0
        t_ms, _, _, _, _, _, _ = _series_from_klines(klines, 1)
        if not t_ms:
            return 0
        bar_ms = int(t_ms[-1])
        if source != target:
            bucket = target * 1000
            bar_ms = (bar_ms // bucket) * bucket
        return bar_ms
    except Exception:
        return 0


def _series_cache_get(key: tuple, current_bar_ms: int = 0) -> Optional[Dict[str, object]]:
    """读取 series 缓存。

    按 K 线判活：缓存写入时记录最新一根 K 线的开盘时间（bar_ms）；只要
    current_bar_ms 与之一致（还没出新 K 线），就一直命中，不再按分钟淘汰。
    这样切换品种/周期后，只要订阅里有 K 线，就能直接复用已算好的指标。
    current_bar_ms 传 0（如拿不到 K 线）时退回传统时间 TTL。
    """
    with _SERIES_CACHE_LOCK:
        entry = _SERIES_CACHE.get(key)
        if not entry:
            return None
        age = time.time() - float(entry.get("t") or 0.0)
        bar_ms = int(entry.get("bar_ms") or 0)
        if current_bar_ms > 0 and bar_ms > 0:
            if int(current_bar_ms) != bar_ms:
                return None
            if age > SERIES_CACHE_BAR_TTL_SEC:
                return None
        elif age > SERIES_CACHE_TTL_SEC:
            return None
        payload = entry.get("payload")
        return payload if isinstance(payload, dict) else None


def _series_cache_put(key: tuple, payload: Dict[str, object]) -> None:
    bar_ms = 0
    try:
        t_ms = ((payload.get("series") or {}).get("t_ms") or [])
        if t_ms:
            bar_ms = int(t_ms[-1])
    except Exception:
        bar_ms = 0
    with _SERIES_CACHE_LOCK:
        _SERIES_CACHE[key] = {"t": time.time(), "payload": payload, "bar_ms": bar_ms}
        if len(_SERIES_CACHE) > _SERIES_CACHE_MAX:
            for stale_key in sorted(_SERIES_CACHE, key=lambda k: float(_SERIES_CACHE[k].get("t") or 0.0))[:_SERIES_CACHE_MAX // 2]:
                _SERIES_CACHE.pop(stale_key, None)

