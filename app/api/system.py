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

from app.core.config import AUTH_COOKIE_MAX_AGE_SEC, REGIME_AUTO_ANALYSIS_ENABLED, WEB_UI, _env
from app.core.security import _auth_token
from app.core.state import _GEX_CACHE, _GEX_CACHE_LOCK, _GEX_WARMING, _GEX_WARMING_LOCK, _RESOLVE_CACHE, _RESOLVE_CACHE_LOCK, _SEAT_NET_CACHE, _SEAT_NET_LAST_SUCCESS, _SEAT_NET_LOCK, _SERIES_WARMING, _SERIES_WARMING_LOCK
from app.services.seat import _prune_seat_net_memory_cache_locked
from app.services.stream import svc
from app.services.symbols import _prune_resolve_memory_cache_locked

@router.get("/")
def home(request: Request):
    p = WEB_UI / "index.html"
    if not p.exists():
        return HTMLResponse("<h1>missing web_ui/index.html</h1>", status_code=404)
    # 用 mtime+size 生成强 ETag；命中浏览器缓存条件请求时直接 304，
    # 避免每次刷新都重传 ~450KB 的单文件页面。
    try:
        st = p.stat()
        etag = '"%x-%x"' % (int(st.st_mtime), int(st.st_size))
    except Exception:
        etag = ""
    headers = {"Cache-Control": "no-cache"}
    if etag:
        headers["ETag"] = etag
        inm = str(request.headers.get("if-none-match") or "").strip()
        if inm and inm == etag:
            return Response(status_code=304, headers=headers)
    return FileResponse(str(p), headers=headers)


@router.get("/order_flow.js")
def order_flow_script():
    p = WEB_UI / "order_flow.js"
    if p.exists():
        return FileResponse(str(p), media_type="application/javascript")
    return HTMLResponse("// missing web_ui/order_flow.js", status_code=404, media_type="application/javascript")


@router.get("/vwap_stdev.js")
def vwap_stdev_script():
    p = WEB_UI / "vwap_stdev.js"
    if p.exists():
        return FileResponse(str(p), media_type="application/javascript")
    return HTMLResponse("// missing web_ui/vwap_stdev.js", status_code=404, media_type="application/javascript")


@router.get("/vendor/{filename}")
def vendor_asset(filename: str):
    # 本地化的第三方库（lightweight-charts / lucide），避免外网 CDN 阻塞首屏或离线不可用
    safe = os.path.basename(str(filename or ""))
    if not safe or safe != filename or not safe.endswith((".js", ".css")):
        return HTMLResponse("not found", status_code=404)
    p = WEB_UI / "vendor" / safe
    if not p.exists():
        return HTMLResponse("not found", status_code=404)
    # 版本固定，可长期缓存，减少重复下载
    return FileResponse(str(p), headers={"Cache-Control": "public, max-age=31536000, immutable"})


@router.get("/login")
def login_page():
    p = WEB_UI / "login.html"
    if p.exists():
        return FileResponse(str(p))
    return HTMLResponse("<h1>missing web_ui/login.html</h1>", status_code=404)


@router.post("/api/login")
async def api_login(payload: dict):
    expected = _env("APP_PASSWORD")
    if not expected:
        return JSONResponse({"ok": True})
    pwd = str((payload or {}).get("password") or "")
    if pwd != expected:
        return JSONResponse({"ok": False, "error": "密码错误"}, status_code=401)
    resp = JSONResponse({"ok": True})
    resp.set_cookie(
        "gex_auth",
        _auth_token(),
        max_age=AUTH_COOKIE_MAX_AGE_SEC,
        httponly=True,
        samesite="lax",
    )
    return resp


@router.post("/api/logout")
def api_logout():
    resp = JSONResponse({"ok": True})
    resp.delete_cookie("gex_auth")
    return resp


@router.get("/healthz")
def healthz():
    return {"ok": True}


@router.get("/api/runtime_stats")
def api_runtime_stats(detail: int = Query(default=0)):
    try:
        with _RESOLVE_CACHE_LOCK:
            _prune_resolve_memory_cache_locked(time.time())
            resolve_cache_count = len(_RESOLVE_CACHE)
        with _SEAT_NET_LOCK:
            _prune_seat_net_memory_cache_locked(time.time())
            seat_net_cache_count = len(_SEAT_NET_CACHE)
            seat_net_last_success_count = len(_SEAT_NET_LAST_SUCCESS)
        with _GEX_CACHE_LOCK:
            gex_cache_count = len(_GEX_CACHE)
        with _GEX_WARMING_LOCK:
            gex_warming_count = len(_GEX_WARMING)
        with _SERIES_WARMING_LOCK:
            series_warming_count = len(_SERIES_WARMING)
        tq_stats = svc.stats()
        # 排查用：detail=1 时展开当前订阅池的 (symbol, bar_seconds, 年龄) 明细，
        # 便于判断是哪些品种/周期占满了 60 个槽位、是否被后台预热占用
        if int(detail or 0) != 0:
            try:
                now_ms = int(time.time() * 1000)
                entries = []
                with svc._lock:  # type: ignore[attr-defined]
                    for key, sub in svc._subs.items():  # type: ignore[attr-defined]
                        ts = int(float((sub or {}).get("created_at") or 0.0) * 1000)
                        la = float((sub or {}).get("last_access_at") or 0.0)
                        entries.append(
                            {
                                "symbol": str(key.symbol),
                                "bar_seconds": int(key.bar_seconds),
                                "created_sec_ago": max(0.0, round((now_ms - ts) / 1000.0, 1)) if ts else 0.0,
                                "idle_sec": max(0.0, round(time.time() - la, 1)) if la else 0.0,
                                "has_ticks": (sub or {}).get("ticks") is not None,
                                "tick_pending": bool((sub or {}).get("tick_pending")),
                            }
                        )
                entries.sort(key=lambda e: e["idle_sec"])
                tq_stats["entries"] = entries
            except Exception as e:
                tq_stats["entries_error"] = str(e)
        return JSONResponse(
            {
                "ok": True,
                "regime_auto_analysis": bool(REGIME_AUTO_ANALYSIS_ENABLED),
                "runtime": {
                    "tq_service": tq_stats,
                    "resolve_cache_count": int(resolve_cache_count),
                    "seat_net_cache_count": int(seat_net_cache_count),
                    "seat_net_last_success_count": int(seat_net_last_success_count),
                    "gex_memory_cache_count": int(gex_cache_count),
                    "gex_warming_count": int(gex_warming_count),
                    "series_warming_count": int(series_warming_count),
                },
            }
        )
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)

