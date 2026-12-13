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

from app.core.config import GEX_ACTIVE_REFRESH_SEC, GEX_BACKGROUND_ERROR_RETRY_SEC, GEX_BACKGROUND_NO_OPTIONS_RECHECK_SEC, GEX_BACKGROUND_REFRESH_SEC, GEX_SNAPSHOT_CACHE_TTL_SEC
from app.core.state import _GEX_REGIME_FLIGHT, _GEX_REGIME_FLIGHT_LOCK
from app.services.gex import _cache_entry_meta, _get_gex_cache_entry, _get_gex_pool_items, _schedule_gex_snapshot_warm, _set_gex_pool
from app.services.regime import _gex_regime_cache_get, _gex_regime_cache_put, _gex_regime_prompt, _gex_regime_ttl_sec
from app.services.sixdim import _sixdim_cache_get
from app.services.symbols import _resolve_chart_symbol
from app.services.utils import _bar_seconds_of_interval, _parse_pool_symbols

@router.get("/api/gex_pool_sync")
def api_gex_pool_sync(items: str = Query(default="")):
    try:
        xs = _set_gex_pool(_parse_pool_symbols(items))
        return JSONResponse(
            {
                "ok": True,
                "items": xs,
                "count": len(xs),
                "refresh_sec": GEX_BACKGROUND_REFRESH_SEC,
            }
        )
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.get("/api/gex_pool")
def api_gex_pool():
    try:
        xs = _get_gex_pool_items()
        return JSONResponse({"ok": True, "items": xs, "count": len(xs)})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.get("/api/gex_snapshot")
def api_gex_snapshot(
    symbol: str = Query(default="au"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    net_mode: str = Query(default="flow_weighted"),
    active: int = Query(default=0),
    interval: str = Query(default="1h"),
):
    change_seconds = _bar_seconds_of_interval(interval)
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        cached = _get_gex_cache_entry(resolved_symbol, net_mode=net_mode)
        meta = _cache_entry_meta(cached)
        refresh_scheduled = False
        if cached:
            payload = cached.get("payload") or {}
            cache_status = str(meta.get("cache_status") or "")
            age_sec = int(meta.get("age_sec") or 0)
            if cache_status == "stale":
                _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True, change_seconds=change_seconds)
                refresh_scheduled = True
            elif cache_status == "error_cached":
                err_txt = str(payload.get("error") or "")
                # 某些冷门品种/盘后：期权能查到，但报价要过一会儿才齐。此类情况应当快速重试。
                if ("期权报价不足" in err_txt) and age_sec > max(6, GEX_SNAPSHOT_CACHE_TTL_SEC):
                    _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True)
                    refresh_scheduled = True
                elif age_sec > GEX_BACKGROUND_ERROR_RETRY_SEC:
                    _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True)
                    refresh_scheduled = True
            elif cache_status == "no_options_cached":
                if age_sec > GEX_BACKGROUND_NO_OPTIONS_RECHECK_SEC:
                    _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True)
                    refresh_scheduled = True
            # “正在看的品种”：即便还没到全局 stale，也允许更高频触发刷新
            # 这里用 force_refresh 走更短的去抖（15s），避免前端轮询时长时间卡在旧零轴。
            if (not refresh_scheduled) and int(active or 0) == 1:
                if age_sec > int(GEX_ACTIVE_REFRESH_SEC):
                    _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True, change_seconds=change_seconds)
                    refresh_scheduled = True
            gex_payload = payload.get("data")
            return JSONResponse(
                {
                    "ok": bool(payload.get("ok")),
                    "symbol": resolved_symbol,
                    "gex": gex_payload,
                    "error": payload.get("error") or "",
                    "cache_status": cache_status,
                    "cached_at_ms": int(meta.get("cached_at_ms") or 0),
                    "age_sec": age_sec,
                    "refresh_scheduled": refresh_scheduled,
                },
                status_code=(200 if payload.get("ok") or cache_status != "miss" else 500),
            )
        if GEX_CORE_IMPORT_ERROR:
            return JSONResponse(
                {
                    "ok": False,
                    "symbol": resolved_symbol,
                    "gex": None,
                    "error": f"GEX 核心能力加载失败：{GEX_CORE_IMPORT_ERROR}",
                    "cache_status": "miss",
                    "cached_at_ms": 0,
                    "age_sec": 0,
                    "refresh_scheduled": False,
                },
                status_code=500,
            )
        _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=False, change_seconds=change_seconds)
        return JSONResponse(
            {
                "ok": False,
                "symbol": resolved_symbol,
                "gex": None,
                "error": "",
                "cache_status": "miss",
                "cached_at_ms": 0,
                "age_sec": 0,
                "refresh_scheduled": True,
            },
            status_code=200,
        )
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.post("/api/gex_regime_analysis")
async def api_gex_regime_analysis(payload: dict):
    """GX 按钮分析：持仓分布 + 期权 GEX + 六维基本面 -> 大模型研判。"""
    body = payload or {}
    symbol = str(body.get("symbol") or "").strip()
    exchange = str(body.get("exchange") or "AUTO").strip() or "AUTO"
    contract_mode = str(body.get("contract_mode") or "main").strip() or "main"
    interval = str(body.get("interval") or "1h").strip() or "1h"
    force = bool(body.get("force"))
    try:
        resolved = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
    except Exception as e:
        return JSONResponse({"ok": False, "error": f"合约解析失败: {e}"}, status_code=400)

    position = body.get("position") if isinstance(body.get("position"), dict) else {}
    bars = body.get("bars") if isinstance(body.get("bars"), list) else []

    # 期权 GEX：直接读缓存，不触发刷新（按钮分析是即时快照）。
    # 关键：缓存 payload 的字段是 {ok, data, error}，gex 本体在 data 里，
    # 与 /api/gex_snapshot 返回给前端的 "gex" 是同一份数据。
    # （此前误取 "gex" 字段，缓存里并不存在该字段，导致期权维度永远为空）
    gex_payload = {}
    try:
        cached = _get_gex_cache_entry(resolved, net_mode="flow_weighted")
        cp = (cached or {}).get("payload") or {}
        gex_payload = cp.get("data") or cp.get("gex") or {}
        if not isinstance(gex_payload, dict):
            gex_payload = {}
    except Exception:
        gex_payload = {}

    # 把 gex 指纹纳入缓存 key：gex 从无到有、或报价更新后，旧结论自动失效
    gex_sig = str((gex_payload or {}).get("quote_time") or ("has" if gex_payload else "none"))
    # 缓存 key 只锁定「合约 + 周期 + 最新K线 + 期权快照」：
    # 结论只对「所属那根 K 线」有效——当前 K 线没变就一直能用，
    # 出新 K 线（lastBarTime 变）即换 key 重新分析。不按分钟计时。
    # 持仓分布 / 逐笔仓差 / 隐波快照这些摘要盘中持续漂移，若纳入 key 会让同一根 K 线反复换 key、
    # 频繁重新调用模型（表现为切周期后长时间「分析中」），因此不再参与 key 计算，
    # 它们仍完整传给模型，只是不决定「是否复用已有结论」。
    oi_change = body.get("oiChange") if isinstance(body.get("oiChange"), list) else []
    vol_payload = body.get("volatility") if isinstance(body.get("volatility"), dict) else {}
    # 最新 K 线时间纳入 key：新出 K 线即换 key 重新解读
    last_bar_time = str(body.get("lastBarTime") or "")
    ttl = _gex_regime_ttl_sec(interval)
    cache_key = "|".join([str(resolved), interval, gex_sig, last_bar_time])

    if not force:
        # 同一根 K 线内的结论一直有效：TTL 传 0 表示不做时间淘汰，仅按 K 线（key）区分
        hit = _gex_regime_cache_get(cache_key, 0.0)
        if hit:
            out = dict(hit)
            out["cached"] = True
            out["cache_ttl"] = int(ttl)
            return JSONResponse(out)

    # 模型调用是同步阻塞的（sixdim_llm.chat 内部用 urllib），直接放在 async 端点里
    # 会卡死 uvicorn 事件循环，让同期的 K线/GEX/指标请求全部排队（表现为图表加载变慢）。
    # 因此：① 计算放进 asyncio 独立线程池（不占 Starlette 服务同步端点的 anyio 线程池，
    # 避免首页/K线等 def 端点跟着排队）；② 同一 cache_key 的并发请求合并，只让首个调模型。
    with _GEX_REGIME_FLIGHT_LOCK:
        flight = None if force else _GEX_REGIME_FLIGHT.get(cache_key)
        is_leader = flight is None
        if is_leader and not force:
            flight = threading.Event()
            _GEX_REGIME_FLIGHT[cache_key] = flight

    def _compute():
        # 六维基本面：复用评分缓存，避免重新联网检索
        sixdim_item = None
        try:
            sixdim_item = _sixdim_cache_get(symbol, exchange, contract_mode, True)
        except Exception:
            sixdim_item = None

        prompt = _gex_regime_prompt(body, gex_payload, sixdim_item, interval)
        raw = sixdim_llm.chat(
            [
                {"role": "system", "content": "你是严谨的期货期权量化分析师，只输出要求的 JSON，不输出思考过程。"},
                {"role": "user", "content": prompt},
            ],
            temperature=0.2,
            max_tokens=1400,
            timeout=90,
        )
        text = str(raw or "").strip()
        # 容错：去掉可能的代码块围栏
        if text.startswith("```"):
            text = re.sub(r"^```(?:json)?\s*", "", text)
            text = re.sub(r"\s*```$", "", text)
        m = re.search(r"\{.*\}", text, re.S)
        data = json.loads(m.group(0) if m else text)
        if not isinstance(data, dict):
            raise ValueError("模型输出不是 JSON 对象")
        tone = str(data.get("tone") or "neutral").strip()
        if tone not in ("long", "short", "range", "neutral"):
            tone = "neutral"

        def _clean_levels(v):
            """把模型给的关键位数组清洗为有限数字，最多3个，去重排序。"""
            if not isinstance(v, list):
                return []
            nums = []
            for x in v:
                try:
                    n = float(x)
                except (TypeError, ValueError):
                    continue
                if math.isfinite(n):
                    nums.append(n)
            nums = sorted(set(round(n, 2) for n in nums))
            return nums[:3]

        resistances = _clean_levels(data.get("resistances"))
        supports = _clean_levels(data.get("supports"))
        # 降序：支撑位从最接近现价的往下排
        supports = sorted(supports, reverse=True)
        result = {
            "ok": True,
            "tone": tone,
            "title": str(data.get("title") or "")[:40],
            "sub": str(data.get("sub") or "")[:160],
            "detail": str(data.get("detail") or ""),
            "keyLevels": str(data.get("keyLevels") or "")[:120],
            "resistances": resistances,
            "supports": supports,
            "engine": "llm",
            "symbol": resolved,
            "interval": interval,
            "quote_time": (gex_payload or {}).get("quote_time", ""),
            # 模型真正产出这份结论的时间（落盘缓存后保持稳定，命中缓存不会刷新）
            "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
            "cache_ttl": int(ttl),
        }
        _gex_regime_cache_put(cache_key, ttl, interval, resolved, result)
        return result

    try:
        if is_leader:
            try:
                await asyncio.to_thread(_compute)
            finally:
                if flight is not None:
                    flight.set()
                    with _GEX_REGIME_FLIGHT_LOCK:
                        _GEX_REGIME_FLIGHT.pop(cache_key, None)
        else:
            # 跟随者等待首个请求完成；wait 同样放在线程里，不阻塞事件循环
            await asyncio.to_thread(flight.wait, 100.0)
        # 与首次读取同一口径：按 K 线判活，不按分钟淘汰
        hit = _gex_regime_cache_get(cache_key, 0.0)
        if not hit:
            return JSONResponse({"ok": False, "error": "分析暂不可用", "engine": "llm"}, status_code=200)
        out = dict(hit)
        out["cached"] = not is_leader
        out["cache_ttl"] = int(ttl)
        return JSONResponse(out)
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e), "engine": "llm"}, status_code=200)

