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

from app.core.config import GEX_ACTIVE_REFRESH_SEC, GEX_BACKGROUND_ERROR_RETRY_SEC, GEX_BACKGROUND_NO_OPTIONS_RECHECK_SEC, GEX_BACKGROUND_REFRESH_SEC, GEX_SNAPSHOT_CACHE_TTL_SEC, logger
from app.core.state import _GEX_REGIME_FLIGHT, _GEX_REGIME_FLIGHT_LOCK
from app.services.gex import _cache_entry_meta, _get_gex_cache_entry, _get_gex_pool_items, _schedule_gex_snapshot_warm, _set_gex_pool
from app.services.regime import _gex_regime_cache_get, _gex_regime_cache_get_any_for_bar, _gex_regime_cache_put, _gex_regime_prompt, _gex_regime_ttl_sec
from app.services.sixdim import _sixdim_cache_get, compute_sixdim_score
from app.services.symbols import _resolve_chart_symbol
from app.services.utils import _bar_seconds_of_interval, _parse_pool_symbols
from app.services.stream import svc
from app.services.pos_structure import tick_is_fresh



def _with_tick_split(payload: Dict[str, object], resolved: str) -> Dict[str, object]:
    """把逐笔开平分解（split bins）注入研判 payload，供提示词识别真实主动开平方向。

    前端 payload 目前不带该字段，因此这里服务端现取（tick 挂在 1m 订阅上，各周期共享）。
    无订阅 / 无数据时原样返回，保证旧行为完全兼容；前端若显式带上非空 tickSplit 则尊重前端。
    """
    if not isinstance(payload, dict):
        return payload
    incoming = payload.get("tickSplit")
    if isinstance(incoming, list) and incoming:
        return payload
    out = dict(payload)
    try:
        svc.ensure_tick_subscription(resolved)
        prof = svc.compute_tick_profile(resolved, max_bins=400, window_sec=86400, metric="split")
        bins = prof.get("bins") or []
        # 新鲜度闸门：隔夜/非交易时段的陈旧 tick 不作为反向证据注入提示词
        if bins and tick_is_fresh(prof.get("end_ms")):
            out["tickSplit"] = bins
    except Exception as exc:
        logger.debug("tick split inject failed %s: %s", resolved, exc)
    return out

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

    # GEX 只保留「有没有数据」这一粗粒度信号参与 key。
    # 不要把 quote_time 放进 key：GEX 快照盘中每几秒就刷新（TTL 只有 8 秒），
    # quote_time 一变 key 就变，同一根 K 线内会反复重算——表现为电脑上刚分析完、
    # 手机打开（或同一设备切走再回来）又要重新调模型，跨设备的落盘缓存形同虚设。
    # 结论真正的失效边界是「合约 + 周期 + 最新 K 线」，由 lastBarTime 负责；
    # GEX 从无到有属于结构性变化，仍通过 has/none 的变化触发一次重算。
    gex_sig = "has" if gex_payload else "none"
    # 缓存 key 只锁定「合约 + 周期 + 有无期权数据 + 最新K线」：
    # 结论只对「所属那根 K 线」有效——当前 K 线没变就一直能用，
    # 出新 K 线（lastBarTime 变）即换 key 重新分析。不按分钟计时。
    # 持仓分布 / 逐笔仓差 / 隐波快照 / GEX 报价时间这些摘要盘中持续漂移，若纳入 key 会让
    # 同一根 K 线反复换 key、频繁重新调用模型（表现为切周期后长时间「分析中」、跨设备不复用缓存），
    # 因此不再参与 key 计算，它们仍完整传给模型，只是不决定「是否复用已有结论」。
    oi_change = body.get("oiChange") if isinstance(body.get("oiChange"), list) else []
    vol_payload = body.get("volatility") if isinstance(body.get("volatility"), dict) else {}
    # 最新 K 线时间纳入 key：新出 K 线即换 key 重新解读
    last_bar_time = str(body.get("lastBarTime") or "")
    ttl = _gex_regime_ttl_sec(interval)
    cache_key = "|".join([str(resolved), interval, gex_sig, last_bar_time])

    if not force:
        # 同一根 K 线内的结论一直有效：TTL 传 0 表示不做时间淘汰，仅按 K 线（key）区分
        hit = _gex_regime_cache_get(cache_key, 0.0)
        if not hit:
            # 升级前用旧 key（含 quote_time）落盘的结论：同一根 K 线仍应复用，避免多算一次
            hit = _gex_regime_cache_get_any_for_bar(resolved, interval, last_bar_time)
            if hit:
                # 顺手按新 key 回写一份，后续请求直接走精确命中，不必每次扫描旧文件
                _gex_regime_cache_put(cache_key, ttl, interval, resolved, hit)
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
        # 六维基本面：先复用评分缓存；缓存未命中时补算一次「纯规则分」。
        # 规则分支只读本地已采集的数据与 GEX 快照，不联网、不调模型，成本极低。
        # 之前未命中就直接传 None，模型只能在「六维基本面暂不可用」的前提下推演，
        # 结论质量打折且白白多跑一轮；这里改为先补齐，让模型拿到真实六维分。
        sixdim_item = None
        try:
            sixdim_item = _sixdim_cache_get(symbol, exchange, contract_mode, True)
        except Exception:
            sixdim_item = None
        if sixdim_item is None:
            try:
                fallback = compute_sixdim_score(symbol, exchange=exchange, contract_mode=contract_mode, use_llm=False)
                if isinstance(fallback, dict) and fallback.get("ok"):
                    sixdim_item = fallback
            except Exception as exc:
                logger.info("regime sixdim rule fallback failed: %s", exc)
                sixdim_item = None

        prompt = _gex_regime_prompt(_with_tick_split(body, resolved), gex_payload, sixdim_item, interval, brief=True)
        # 首屏只要结论与关键位：brief 模式不产出 detail 长文。
        # 本地推理服务耗时与输出 token 数近似成正比（写 300-500 字约 30 秒，只给数字约 2-4 秒），
        # 所以这里先快速出线，详细解读改由 /api/gex_regime_detail 在用户点开卡片时按需生成。
        raw = sixdim_llm.chat(
            [
                {"role": "system", "content": "你是严谨的期货期权量化分析师，只输出要求的 JSON，不输出思考过程。"},
                {"role": "user", "content": prompt},
            ],
            temperature=0.2,
            max_tokens=700,
            timeout=90,
            search=False,
            max_rounds=1,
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
            # 首屏不生成长文：detail 留空，等用户点开卡片再单独按需拉取
            "detail": "",
            "detail_pending": True,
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


# 详细解读的并发合并：同一 cache_key 只让首个请求真正调模型，其余等待复用结果。
_GEX_REGIME_DETAIL_FLIGHT: Dict[str, threading.Event] = {}
_GEX_REGIME_DETAIL_LOCK = threading.Lock()


@router.post("/api/gex_regime_detail")
async def api_gex_regime_detail(payload: dict):
    """按需生成卡片里的「详细解读」（detail 长文）。

    首屏分析（/api/gex_regime_analysis）只产出结论与关键价位，不写长文——
    本地推理服务耗时与输出 token 数近似成正比，300-500 字的解读要 30 秒左右，
    而图上画线只需要几个数字。因此长文改为用户点开卡片时再单独生成：
    结论与价位可立刻上屏，长文按需拉取、并按 K 线缓存复用结果。

    入参与首屏分析保持一致（同一份 payload 直接转发即可）。
    """
    body = payload or {}
    symbol = str(body.get("symbol") or "").strip()
    exchange = str(body.get("exchange") or "AUTO").strip() or "AUTO"
    contract_mode = str(body.get("contract_mode") or "main").strip() or "main"
    interval = str(body.get("interval") or "1h").strip() or "1h"
    last_bar_time = str(body.get("lastBarTime") or "")
    force = bool(body.get("force"))
    try:
        resolved = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
    except Exception as e:
        return JSONResponse({"ok": False, "error": f"合约解析失败: {e}"}, status_code=400)

    ttl = _gex_regime_ttl_sec(interval)

    # 1) 已有长文直接返回：按「合约 + 周期 + 最新 K 线」定位首屏那份结论
    #    （gex_sig 未知，has/none 两种都试一遍，key 结构与首屏接口保持一致）
    if not force:
        for sig in ("has", "none"):
            cand_key = "|".join([str(resolved), interval, sig, last_bar_time])
            hit = _gex_regime_cache_get(cand_key, 0.0)
            if isinstance(hit, dict) and hit.get("ok") and str(hit.get("detail") or "").strip():
                return JSONResponse({
                    "ok": True,
                    "detail": str(hit.get("detail") or ""),
                    "cache_key": cand_key,
                    "detail_cached": True,
                    "generated_at": hit.get("generated_at", ""),
                })

    # 2) 生成：与首屏用同一份输入，brief=False 只要求输出 detail 字段
    gex_payload: Dict[str, object] = {}
    try:
        cached = _get_gex_cache_entry(resolved, net_mode="flow_weighted")
        cp = (cached or {}).get("payload") or {}
        gex_payload = cp.get("data") or cp.get("gex") or {}
        if not isinstance(gex_payload, dict):
            gex_payload = {}
    except Exception:
        gex_payload = {}

    with _GEX_REGIME_DETAIL_LOCK:
        flight = None if force else _GEX_REGIME_DETAIL_FLIGHT.get(last_bar_time or resolved)
        flight_key = last_bar_time or resolved
        is_leader = flight is None
        if is_leader and not force:
            flight = threading.Event()
            _GEX_REGIME_DETAIL_FLIGHT[flight_key] = flight

    def _compute_detail() -> str:
        sixdim_item = None
        try:
            sixdim_item = _sixdim_cache_get(symbol, exchange, contract_mode, True)
        except Exception:
            sixdim_item = None
        prompt = _gex_regime_prompt(_with_tick_split(body, resolved), gex_payload, sixdim_item, interval, brief=False)
        raw = sixdim_llm.chat(
            [
                {"role": "system", "content": "你是严谨的期货期权量化分析师，只输出要求的 JSON，不输出思考过程。"},
                {"role": "user", "content": prompt},
            ],
            temperature=0.2,
            max_tokens=1400,
            timeout=120,
            search=False,
            max_rounds=1,
        )
        text = str(raw or "").strip()
        if text.startswith("```"):
            text = re.sub(r"^```(?:json)?\s*", "", text)
            text = re.sub(r"\s*```$", "", text)
        m = re.search(r"\{.*\}", text, re.S)
        data = json.loads(m.group(0) if m else text)
        if not isinstance(data, dict):
            raise ValueError("模型输出不是 JSON 对象")
        detail = str(data.get("detail") or "").strip()
        if not detail:
            raise ValueError("模型未给出 detail")
        return detail

    try:
        if is_leader:
            try:
                detail = await asyncio.to_thread(_compute_detail)
            finally:
                if flight is not None:
                    flight.set()
                    with _GEX_REGIME_DETAIL_LOCK:
                        _GEX_REGIME_DETAIL_FLIGHT.pop(flight_key, None)
        else:
            await asyncio.to_thread(flight.wait, 130.0)
            detail = ""
            for sig in ("has", "none"):
                cand_key = "|".join([str(resolved), interval, sig, last_bar_time])
                hit = _gex_regime_cache_get(cand_key, 0.0)
                if isinstance(hit, dict) and str(hit.get("detail") or "").strip():
                    detail = str(hit.get("detail") or "")
                    break
            if not detail:
                return JSONResponse({"ok": False, "error": "解读生成超时，请稍后重试"}, status_code=200)

        # 3) 长文回写到首屏那份结论上，后续点开即秒回
        written = False
        for sig in ("has", "none"):
            cand_key = "|".join([str(resolved), interval, sig, last_bar_time])
            hit = _gex_regime_cache_get(cand_key, 0.0)
            if not isinstance(hit, dict) or not hit.get("ok"):
                continue
            merged = dict(hit)
            merged["detail"] = detail
            merged["detail_pending"] = False
            _gex_regime_cache_put(cand_key, ttl, interval, resolved, merged)
            written = True
        if not written:
            # 首屏结论已被 K 线推进淘汰：长文仍可用，只是无处回写，不影响本次返回
            pass
        return JSONResponse({"ok": True, "detail": detail, "detail_cached": False})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=200)

