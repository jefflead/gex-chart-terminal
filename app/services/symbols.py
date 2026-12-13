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


from app.core.config import CHART_SYMBOL_CACHE_TTL_SEC, CHART_SYMBOL_DISK_CACHE_TTL_SEC, CHART_SYMBOL_DISK_STALE_TTL_SEC, DATA_DIR, RESOLVE_CACHE_PATH, RESOLVE_MEMORY_CACHE_LIMIT, logger
from app.core.state import _RESOLVE_CACHE, _RESOLVE_CACHE_LOCK
from app.services.utils import _looks_like_contract_code, _normalize_symbol, _resolve_disk_cache_key

def _prune_resolve_memory_cache_locked(now: Optional[float] = None) -> None:
    now2 = float(now or time.time())
    expire_before = now2 - float(CHART_SYMBOL_CACHE_TTL_SEC)
    for cache_key, entry in list(_RESOLVE_CACHE.items()):
        at = float((entry or {}).get("t") or 0.0)
        if at <= 0 or at < expire_before:
            _RESOLVE_CACHE.pop(cache_key, None)
    overflow = len(_RESOLVE_CACHE) - int(RESOLVE_MEMORY_CACHE_LIMIT)
    if overflow > 0:
        victims = sorted(
            _RESOLVE_CACHE.items(),
            key=lambda kv: float((kv[1] or {}).get("t") or 0.0),
        )[:overflow]
        for cache_key, _ in victims:
            _RESOLVE_CACHE.pop(cache_key, None)


def _load_resolve_disk_cache() -> Dict[str, Dict[str, object]]:
    try:
        if not RESOLVE_CACHE_PATH.exists():
            return {}
        raw = RESOLVE_CACHE_PATH.read_text(encoding="utf-8")
        data = json.loads(raw or "{}")
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_resolve_disk_cache(cache: Dict[str, Dict[str, object]]) -> None:
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = RESOLVE_CACHE_PATH.with_suffix(RESOLVE_CACHE_PATH.suffix + ".tmp")
        tmp.write_text(json.dumps(cache, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        tmp.replace(RESOLVE_CACHE_PATH)
    except Exception:
        pass


def _get_resolve_cached_symbol(exchange: str, mode: str, raw: str, allow_stale: bool = False) -> str:
    cache_key = _resolve_disk_cache_key(exchange, mode, raw)
    try:
        data = _load_resolve_disk_cache()
        item = data.get(cache_key) if isinstance(data, dict) else None
        if not isinstance(item, dict):
            return ""
        t0 = float(item.get("t") or 0.0)
        symbol = str(item.get("symbol") or "").strip()
        age = max(0.0, time.time() - t0)
        ttl = CHART_SYMBOL_DISK_STALE_TTL_SEC if allow_stale else CHART_SYMBOL_DISK_CACHE_TTL_SEC
        if symbol and t0 > 0 and age <= ttl:
            return symbol
    except Exception:
        return ""
    return ""


def _set_resolve_cached_symbol(exchange: str, mode: str, raw: str, symbol: str) -> None:
    resolved = str(symbol or "").strip()
    if not resolved:
        return
    cache_key = _resolve_disk_cache_key(exchange, mode, raw)
    try:
        data = _load_resolve_disk_cache()
        data[cache_key] = {"t": time.time(), "symbol": resolved}
        _save_resolve_disk_cache(data)
    except Exception:
        pass


def _resolve_chart_symbol(symbol: str, exchange: str = "AUTO", contract_mode: str = "main") -> str:
    raw = _normalize_symbol(symbol)
    if not raw:
        raise RuntimeError("缺少合约/品种代码。可以输入完整代码如 SHFE.au2608，或输入品种代码如 au。")
    if "." in raw:
        return raw
    ex = str(exchange or "AUTO").strip().upper() or "AUTO"
    mode = str(contract_mode or "main").strip().lower() or "main"
    if mode == "main" and _looks_like_contract_code(raw):
        cached_exact = _normalize_symbol(raw)
        if "." in cached_exact:
            return cached_exact
    cache_key = (ex, mode, raw.lower())
    now = time.time()
    with _RESOLVE_CACHE_LOCK:
        _prune_resolve_memory_cache_locked(now)
        cached = _RESOLVE_CACHE.get(cache_key)
        if cached and (now - float(cached.get("t", 0.0))) <= CHART_SYMBOL_CACHE_TTL_SEC:
            resolved = str(cached.get("symbol") or "").strip()
            if resolved:
                return resolved
    cached_disk = _get_resolve_cached_symbol(ex, mode, raw, allow_stale=False)
    if cached_disk:
        with _RESOLVE_CACHE_LOCK:
            _RESOLVE_CACHE[cache_key] = {"t": now, "symbol": cached_disk}
            _prune_resolve_memory_cache_locked(now)
        return cached_disk
    try:
        if mode == "main":
            resolved = str(resolve_main_underlying(exchange_id=ex, raw=raw)).strip()
        elif mode in {"secondary", "main2", "submain"}:
            resolved = str(resolve_secondary_underlying(exchange_id=ex, raw=raw)).strip()
        else:
            resolved = str(resolve_underlying(exchange_id=ex, raw=raw, expired=False)).strip()
    except Exception:
        stale_symbol = _get_resolve_cached_symbol(ex, mode, raw, allow_stale=True)
        if stale_symbol:
            with _RESOLVE_CACHE_LOCK:
                _RESOLVE_CACHE[cache_key] = {"t": now, "symbol": stale_symbol}
                _prune_resolve_memory_cache_locked(now)
            logger.warning("resolve symbol fallback to stale disk cache: raw=%s, exchange=%s, mode=%s", raw, ex, mode)
            return stale_symbol
        raise
    with _RESOLVE_CACHE_LOCK:
        _RESOLVE_CACHE[cache_key] = {"t": now, "symbol": resolved}
        _prune_resolve_memory_cache_locked(now)
    _set_resolve_cached_symbol(ex, mode, raw, resolved)
    return resolved


def _resolve_gex_option_underlying(sym: str) -> str:
    """当传入的具体合约期权已到期时，回退到同品种仍有在市期权的合约，供 GEX 取数用。

    TQ 的期权链挂在具体期货合约上（如 DCE.ap2601）；月度合约期权到期后 query_options
    为空，六维「期权维度」会读不到数据。这里按最接近的月份回退，取不到时保留原合约。
    """
    if resolve_option_underlying is None:
        return sym
    try:
        alt = resolve_option_underlying(sym)
    except Exception:
        return sym
    alt = str(alt or "").strip()
    return alt or sym


def _resolve_prewarm_symbols(
    symbol: str,
    exchange: str = "AUTO",
    contract_mode: str = "main",
    warm_secondary: bool = False,
) -> List[str]:
    resolved_primary = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
    out: List[str] = []
    seen = set()
    for sym in [resolved_primary]:
        norm = _normalize_symbol(sym)
        key = norm.upper()
        if not norm or key in seen:
            continue
        seen.add(key)
        out.append(norm)
    mode = str(contract_mode or "main").strip().lower() or "main"
    if warm_secondary and mode == "main":
        try:
            resolved_secondary = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode="secondary")
        except Exception:
            resolved_secondary = ""
        norm = _normalize_symbol(resolved_secondary)
        key = norm.upper()
        if norm and key not in seen:
            seen.add(key)
            out.append(norm)
    return out

