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

from app.services.favorites import _load_favorites, _save_favorites, _load_watch_hits, _record_watch_hit, _flush_watch_hits
from app.services.symbols import _resolve_chart_symbol
from app.services.utils import _normalize_symbol

@router.get("/api/favorites")
def api_favorites():
    return JSONResponse({"ok": True, "items": _load_favorites(), "hits": _load_watch_hits()})


@router.get("/api/watch_hits")
def api_watch_hits():
    return JSONResponse({"ok": True, "hits": _load_watch_hits()})


@router.post("/api/watch_hits/bump")
def api_watch_hits_bump(symbol: str = Query(default="")):
    """记录一次品种查看/点击：自选/主力池侧栏按访问次数自动排序。"""
    try:
        sym = _normalize_symbol(symbol)
        if not sym:
            return JSONResponse({"ok": False, "error": "symbol empty"}, status_code=400)
        hits = _record_watch_hit(sym, 1)
        return JSONResponse({"ok": True, "symbol": sym, "hits": hits})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.post("/api/favorites/add")
def api_favorites_add(
    symbol: str = Query(default=""),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
):
    try:
        sym = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        xs = _load_favorites()
        if sym.upper() not in {x.upper() for x in xs}:
            xs.insert(0, sym)
            _save_favorites(xs)
        return JSONResponse({"ok": True, "items": _load_favorites()})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.post("/api/favorites/remove")
def api_favorites_remove(symbol: str = Query(default="")):
    try:
        sym = _normalize_symbol(symbol)
        if not sym:
            return JSONResponse({"ok": False, "error": "symbol empty"}, status_code=400)
        xs = _load_favorites()
        xs2 = [x for x in xs if x.upper() != sym.upper()]
        _save_favorites(xs2)
        return JSONResponse({"ok": True, "items": _load_favorites()})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)

