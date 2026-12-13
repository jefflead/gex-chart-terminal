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


router = APIRouter()

from app.core.state import _SERIES_FLIGHT, _SERIES_FLIGHT_LOCK
from app.services.market import _latest_cached_bar_ms, _series_cache_get, _series_cache_put, compute_series
from app.services.stream import svc
from app.services.symbols import _resolve_chart_symbol
from app.services.utils import _bar_seconds_of_interval, _bitstamp_pair, _coerce_float, _is_bitstamp, _profile_time_range_ms, _series_from_klines

@router.get("/api/series")
async def api_series(
    symbol: str = Query(default="au"),
    interval: str = Query(default="1h"),
    limit: int = Query(default=1200, ge=50, le=5000),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    include_gex: int = Query(default=0),
    refresh: int = Query(default=0),
):
    bar_seconds = _bar_seconds_of_interval(interval)
    try:
        # 同一合约/周期的短时间重复切换直接命中缓存，避免重复解析与指标计算。
        # 缓存按「最新 K 线」判活：同一根 K 线内一直复用，出新 K 线才重算。
        # refresh=1 时绕过缓存强制重算（供 OI 补偿等需要最新快照的调用使用）。
        cache_sym = ""
        sub_sym = ""  # 订阅用的原始大小写 symbol（区分大小写）
        if _is_bitstamp(exchange, symbol):
            cache_sym = f"BITSTAMP.{_bitstamp_pair(symbol).upper()}"
            sub_sym = cache_sym
            cache_key = (cache_sym, int(bar_seconds), int(limit), int(include_gex) != 0)
        else:
            sub_sym = str(_resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)).strip()
            cache_sym = sub_sym.upper()
            cache_key = (cache_sym, int(bar_seconds), int(limit), int(include_gex) != 0)
        current_bar_ms = _latest_cached_bar_ms(svc, sub_sym, bar_seconds) if not refresh else 0
        cached = None if refresh else _series_cache_get(cache_key, current_bar_ms)
        if cached is not None:
            return JSONResponse(cached)
        # 品种/周期刚切换时，同一份数据可能被多个请求同时拉取（首屏 + 预热 + 各指标接口），
        # 这里按 cache_key 合并成一次计算，其余请求等待结果，避免排队叠加变慢
        leader, flight = False, None
        with _SERIES_FLIGHT_LOCK:
            flight = _SERIES_FLIGHT.get(cache_key)
            if flight is None:
                flight = {"event": threading.Event(), "data": None, "error": None}
                _SERIES_FLIGHT[cache_key] = flight
                leader = True
        if not leader:
            # 等待共享计算结束用线程（不阻塞事件循环），否则本 async 路由会卡住其它请求
            await asyncio.to_thread(flight["event"].wait, 60)
            if flight["data"] is not None:
                return JSONResponse(flight["data"])
            if flight["error"]:
                return JSONResponse({"ok": False, "error": flight["error"]}, status_code=500)
        try:
            # compute_series 是同步阻塞的 CPU/IO 计算，放到线程池执行，避免拖慢事件循环
            data = await asyncio.to_thread(
                compute_series,
                svc,
                symbol,
                bar_seconds,
                limit=limit,
                exchange=exchange,
                contract_mode=contract_mode,
                include_gex=(int(include_gex) != 0),
            )
            if isinstance(data, dict) and data.get("ok"):
                _series_cache_put(cache_key, data)
            flight["data"] = data
            if data is None:  # 理论上不会发生；唤醒等待者避免其空等 60s
                flight["error"] = "empty series result"
            return JSONResponse(data)
        except Exception as e:
            flight["error"] = str(e)
            return JSONResponse({"ok": False, "error": str(e)}, status_code=500)
        finally:
            with _SERIES_FLIGHT_LOCK:
                _SERIES_FLIGHT.pop(cache_key, None)
            flight["event"].set()
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.get("/api/volume_profile")
def api_volume_profile(
    symbol: str = Query(default="au"),
    interval: str = Query(default="1h"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    lookback_days: int = Query(default=7, ge=1, le=365),
    max_bins: int = Query(default=260, ge=50, le=1200),
    value_area_pct: float = Query(default=0.68, ge=0.1, le=0.95),
    summary_only: int = Query(default=1),
):
    bar_seconds = _bar_seconds_of_interval(interval)
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        klines, quote = svc.ensure(resolved_symbol, bar_seconds)
        t_ms, o, h, l, c, v, _ = _series_from_klines(klines, 5000)
        candles = candles_from_ohlcv(t_ms, o, h, l, c, v, bar_seconds)
        tr = _profile_time_range_ms(candles, lookback_days=int(lookback_days))
        if not tr:
            return JSONResponse({"ok": False, "error": "no_kline"}, status_code=400)
        tick = _coerce_float(getattr(quote, "price_tick", None))
        if not math.isfinite(tick) or tick <= 0:
            return JSONResponse({"ok": False, "error": "no_price_tick"}, status_code=400)
        prof = compute_volume_profile_range(
            candles,
            start_ms=int(tr["start_ms"]),
            end_ms=int(tr["end_ms"]),
            bin_size=float(tick),
            max_bins=int(max_bins),
            value_area_pct=float(value_area_pct),
        )
        if not prof:
            return JSONResponse({"ok": False, "error": "no_profile"}, status_code=400)
        summary = {
            "poc": (round(float(prof.get("poc")), 6) if prof.get("poc") is not None else None),
            "vah": (round(float(prof.get("vah")), 6) if prof.get("vah") is not None else None),
            "val": (round(float(prof.get("val")), 6) if prof.get("val") is not None else None),
            "bin_size": (round(float(prof.get("bin_size")), 12) if prof.get("bin_size") is not None else None),
            "value_area_pct": (round(float(prof.get("value_area_pct")), 6) if prof.get("value_area_pct") is not None else None),
        }
        if int(summary_only) != 0:
            return JSONResponse({"ok": True, "symbol": resolved_symbol, "summary": summary})
        return JSONResponse({"ok": True, "symbol": resolved_symbol, "profile": prof, "summary": summary})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.get("/api/tick_profile")
def api_tick_profile(
    symbol: str = Query(default="au"),
    interval: str = Query(default="4h"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    max_bins: int = Query(default=400, ge=50, le=1200),
    window_hours: float = Query(default=24.0, ge=0.0, le=24.0),
    metric: str = Query(default="volume"),
    request: Request = None,
):
    """逐价位分布，metric 控制口径：
    - volume（默认）：long/short = 主动买/主动卖成交量
    - open：long/short = 主动买/主动卖开仓量（ΔOI>0，真持仓增量）
    支持 ETag 协商缓存：tick 无新增时返回 304，前端可直接复用本地结果。
    """
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        # tick 统计固定挂在 1m 订阅上，任何图表周期共享同一份数据
        svc.ensure_tick_subscription(resolved_symbol)
        prof = svc.compute_tick_profile(
            resolved_symbol,
            max_bins=int(max_bins),
            window_sec=int(max(0.0, float(window_hours)) * 3600),
            metric=str(metric or "volume"),
        )
        # ETag 由品种 + 参数 + tick 最新时间 + 分桶数生成，只有数据真正变化时才变
        etag = '"%s-%s-%s-%s-%s-%s"' % (
            resolved_symbol,
            int(max_bins),
            int(float(window_hours) * 3600),
            int(prof.get("end_ms") or 0),
            int(prof.get("tick_count") or 0),
            str(metric or "volume"),
        )
        headers = {"ETag": etag, "Cache-Control": "no-cache"}
        if request is not None:
            inm = request.headers.get("if-none-match")
            if inm and inm.strip() == etag:
                return Response(status_code=304, headers=headers)
        return JSONResponse({
            "ok": True,
            "symbol": resolved_symbol,
            "window_hours": float(window_hours),
            "metric": str(metric or "volume"),
            "bins": prof.get("bins") or [],
            "oi_bars": prof.get("oi_bars") or {},
            "tick_count": int(prof.get("tick_count") or 0),
            "start_ms": int(prof.get("start_ms") or 0),
            "end_ms": int(prof.get("end_ms") or 0),
            "pending": bool(prof.get("pending")),
            "diag": prof.get("diag") or {},
        }, headers=headers)
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.get("/api/kline_latest")
def api_kline_latest(
    symbol: str = Query(default="au"),
    interval: str = Query(default="1h"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
):
    bar_seconds = _bar_seconds_of_interval(interval)
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        bar = svc.snapshot_latest_bar(resolved_symbol, bar_seconds)
        if not bar:
            return JSONResponse({"ok": False, "error": "no bar"}, status_code=404)
        return JSONResponse({"ok": True, "symbol": resolved_symbol, "bar": bar})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)

