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

from app.core.config import logger
from app.services.gex import _schedule_gex_snapshot_warm
from app.services.market import _schedule_series_prewarm
from app.services.options import _ctamap_lookup_item
from app.services.sixdim import _sixdim_auto_enqueue, _sixdim_backfill_vol_metrics, _sixdim_cache_fresh_for_daily, _sixdim_cache_get, _sixdim_compute_cached_gex, _sixdim_summary_only, _sixdim_target_resolved, compute_sixdim_score
from app.services.symbols import _resolve_prewarm_symbols
from app.services.utils import _parse_pool_symbols, _safe_float, _sixdim_with_updated_at

@router.get("/api/sixdim_llm_status")
def api_sixdim_llm_status():
    """六维评分的大模型配置状态（不返回密钥）。"""
    return JSONResponse({"ok": True, **sixdim_llm.status()})


@router.get("/api/sixdim_score")
def api_sixdim_score(
    symbol: str = Query(default=""),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    detail: int = Query(default=1),
    force_refresh: int = Query(default=0),
    llm: int = Query(default=-1),
):
    symbols = _parse_pool_symbols(symbol)
    if not symbols:
        return JSONResponse({"ok": False, "error": "empty symbol", "items": []})
    # llm=-1：默认策略，批量列表走规则、单符号详情走大模型
    if int(llm) < 0:
        use_llm = len(symbols) == 1
    else:
        use_llm = int(llm) != 0
    force = int(force_refresh) != 0
    items: List[Dict[str, object]] = []
    # 单符号请求先看缓存：列表（llm=0）命中即秒回，避免列表轮询重复重算。
    # 详情（llm=1）只有命中大模型结果才直接复用，规则结果交给计算分支处理。
    if not force and len(symbols) == 1:
        cached = _sixdim_cache_get(symbols[0], exchange, contract_mode, use_llm)
        # 详情请求（llm=1）只有在缓存本身就是大模型结果时才直接复用；
        # 否则继续走计算分支补全基本面（模型失败后的冷却期内会快速返回上一次结果）。
        if cached is not None and (not use_llm or str(cached.get("engine") or "rule") == "llm"):
            item = cached if int(detail) != 0 else _sixdim_summary_only(cached)
            body = _sixdim_with_updated_at(item) if int(detail) != 0 else dict(item)
            body["items"] = [item]
            body["cached"] = True
            if not _sixdim_cache_fresh_for_daily(symbols[0]):
                # 今天还没算过：返回旧分数 + 入队补算，前端稍后再取一次
                _sixdim_auto_enqueue(symbols[0])
                body["stale_refreshing"] = True
            return JSONResponse(body)
    if force or (len(symbols) == 1 and use_llm):
        for sym in symbols:
            result = compute_sixdim_score(
                sym,
                exchange=exchange,
                contract_mode=contract_mode,
                force_refresh=force,
                use_llm=use_llm,
            )
            items.append(result if int(detail) != 0 else _sixdim_summary_only(result))
        if len(symbols) == 1:
            body = dict(items[0])
            body["items"] = items
            return JSONResponse(body)
        return JSONResponse({"ok": True, "items": items})
    # 批量请求：只返回缓存，未命中的交给后台线程补算，避免长时间阻塞
    pending = 0
    missing_iv: List[str] = []
    use_detail = int(detail) != 0
    for sym in symbols:
        result = _sixdim_cache_get(sym, exchange, contract_mode, use_llm)
        if result is None and not use_detail:
            # 列表要“打开就有分数”：先用已有 GEX 缓存算规则分，后台随后用新鲜快照刷新
            result = _sixdim_compute_cached_gex(sym, exchange, contract_mode, use_llm)
        if result is None:
            pending += 1
            # 未命中即入队（已在队列中的不会重复添加），前端轮询即可逐步拿到分数
            _sixdim_auto_enqueue(sym)
            continue
        if not isinstance(result.get("vol_metrics"), dict):
            missing_iv.append(sym)
        items.append(result if int(detail) != 0 else _sixdim_summary_only(result))
    if missing_iv:
        # 一次性从 ctamap 补齐隐波分位（不发额外网络请求），并写回缓存供后续命���
        try:
            _sixdim_backfill_vol_metrics(missing_iv)
        except Exception as exc:
            logger.info("sixdim vol_metrics backfill failed: %s", exc)
    # 摘要里的 atmv_percentile 统一在返回前补一次：不依赖缓存里是否已有 vol_metrics，
    # 也不会拿“全字段 None”的空对象去覆盖真实值。
    for item in items:
        if use_detail or not isinstance(item, dict):
            continue
        if item.get("atmv_percentile") is not None:
            continue
        try:
            ctamap_item = _ctamap_lookup_item(_sixdim_target_resolved(str(item.get("symbol") or "")))
        except Exception:
            ctamap_item = None
        if isinstance(ctamap_item, dict):
            iv = _safe_float(ctamap_item.get("atmv_percentile"))
            if iv is not None:
                item["atmv_percentile"] = iv
    return JSONResponse({"ok": True, "items": items, "pending": pending})


@router.get("/api/prewarm")
def api_prewarm(
    symbol: str = Query(default=""),
    interval: str = Query(default="1h"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    include_gex: int = Query(default=0),
    net_mode: str = Query(default="flow_weighted"),
    warm_secondary: int = Query(default=0),
):
    try:
        targets = _resolve_prewarm_symbols(
            symbol,
            exchange=exchange,
            contract_mode=contract_mode,
            warm_secondary=(int(warm_secondary) != 0),
        )
        for sym in targets:
            _schedule_series_prewarm(sym, exchange="AUTO", contract_mode="exact", interval=interval)
        if int(include_gex) != 0:
            for sym in targets:
                _schedule_gex_snapshot_warm(sym, net_mode=net_mode, force_refresh=False)
        return JSONResponse({"ok": True})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)



@router.get("/api/daily_picks")
def api_daily_picks(
    symbol: str = Query(default=""),
    universe: str = Query(default="all"),
    top: int = Query(default=3, ge=1, le=10),
    min_score: int = Query(default=50, ge=0, le=100),
    force_refresh: int = Query(default=0),
    entry_quality: str = Query(default="auto"),
):
    """当日精选（只读缓存）。

    数据由「六维自动评分」线程顺带生成：每算完一个主力品种，就用该次六维拉到的
    1d 日线做「自动支撑阻力分析」（位置性质研判框架），再结合席位持仓变动信号
    （机构/非机构对手盘、净持仓动能、成本、集中度）与六维结果压成一条精选行，
    写入 data/daily_picks_cache.json；本接口只读缓存返回，不建订阅、不拉 K 线、
    不触发任何后台计算。缓存为空（启动首轮还没算完 / 跨天）时返回 rows_ready=False。

    entry_quality 可传 S/A/B/C 按共振等级过滤，auto（默认）表示全部。
    """
    del symbol, force_refresh
    try:
        from app.services.picks import build_picks_response, picks_enabled

        if not picks_enabled():
            return JSONResponse(
                {
                    "ok": True,
                    "rows_ready": False,
                    "paused": True,
                    "picks": [],
                    "longs": [],
                    "shorts": [],
                    "error": "每日精选已暂停（DAILY_PICKS_ENABLED=0）",
                }
            )
        body = build_picks_response(
            universe=universe,
            top=top,
            min_score=min_score,
            grade=entry_quality,
        )
        body["paused"] = False
        return JSONResponse(body)
    except Exception as exc:
        logger.info("daily picks failed: %s", exc)
        return JSONResponse({"ok": False, "error": str(exc), "picks": [], "longs": [], "shorts": []})
