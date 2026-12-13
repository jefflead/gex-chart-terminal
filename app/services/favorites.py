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


from app.core.config import DATA_DIR, FAV_PATH, MAIN_POOL_PATH
from app.core.state import _FAV_LOCK, _GEX_BACKGROUND_WAKE, _GEX_POOL_ITEMS, _GEX_POOL_LOCK, _MAIN_POOL_LOCK, _SIXDIM_AUTO_WAKE
from app.services.utils import _parse_pool_symbols

def _load_favorites() -> List[str]:
    with _FAV_LOCK:
        try:
            if not FAV_PATH.exists():
                return []
            raw = FAV_PATH.read_text(encoding="utf-8")
            j = json.loads(raw or "{}")
            items = j.get("items") if isinstance(j, dict) else []
            xs = [str(x).strip() for x in (items or []) if str(x).strip()]
            out: List[str] = []
            seen = set()
            for s in xs:
                k = s.upper()
                if k in seen:
                    continue
                seen.add(k)
                out.append(s)
            return out[:200]
        except Exception:
            return []


def _save_favorites(items: List[str]) -> None:
    with _FAV_LOCK:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        xs = [str(x).strip() for x in (items or []) if str(x).strip()]
        out: List[str] = []
        seen = set()
        for s in xs:
            k = s.upper()
            if k in seen:
                continue
            seen.add(k)
            out.append(s)
        payload = {"items": out[:200]}
        FAV_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    _GEX_BACKGROUND_WAKE.set()
    _SIXDIM_AUTO_WAKE.set()


def _load_main_pool() -> List[str]:
    with _MAIN_POOL_LOCK:
        try:
            if not MAIN_POOL_PATH.exists():
                return []
            raw = MAIN_POOL_PATH.read_text(encoding="utf-8")
            j = json.loads(raw or "{}")
            items = j.get("items") if isinstance(j, dict) else []
            xs = [str(x).strip() for x in (items or []) if str(x).strip()]
            # 与前端一致：按逗号/空格等分隔，做品种规范化与去重
            return _parse_pool_symbols(",".join(xs))[:500]
        except Exception:
            return []


def _save_main_pool(items: List[str]) -> None:
    with _MAIN_POOL_LOCK:
        try:
            DATA_DIR.mkdir(parents=True, exist_ok=True)
            xs = _parse_pool_symbols(",".join(items or []))[:500]
            MAIN_POOL_PATH.write_text(json.dumps({"items": xs}, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            pass
    _SIXDIM_AUTO_WAKE.set()


def _bootstrap_main_pool_from_disk() -> None:
    xs = _load_main_pool()
    if not xs:
        return
    with _GEX_POOL_LOCK:
        _GEX_POOL_ITEMS[:] = list(xs)

