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

# 品种访问频次（自选/主力池侧栏排序用）：{SYMBOL_UPPER: {"n": 次数, "t": 最近一次时间戳}}
# 持久化到 DATA_DIR/watch_hits.json，服务重启后仍保留
WATCH_HITS_PATH = DATA_DIR / "watch_hits.json"
_WATCH_HITS: Dict[str, Dict[str, float]] = {}
_WATCH_HITS_LOADED = False
_WATCH_HITS_LOCK = threading.Lock()
_WATCH_HITS_MAX = 2000
_WATCH_FLUSH_INTERVAL = 1.0
_WATCH_LAST_FLUSH = 0.0
_WATCH_DIRTY = False
_WATCH_DISK: Dict[str, int] = {}


def _watch_hit_key(symbol: str) -> str:
    return str(symbol or "").strip().upper()


def _load_watch_hits_unlocked() -> Dict[str, Dict[str, float]]:
    global _WATCH_HITS_LOADED
    if _WATCH_HITS_LOADED:
        return _WATCH_HITS
    _WATCH_HITS_LOADED = True
    try:
        if WATCH_HITS_PATH.exists():
            j = json.loads(WATCH_HITS_PATH.read_text(encoding="utf-8") or "{}")
            items = j.get("items") if isinstance(j, dict) else None
            if isinstance(items, dict):
                for k, v in items.items():
                    kk = _watch_hit_key(k)
                    if not kk:
                        continue
                    n = 0
                    t = 0.0
                    if isinstance(v, dict):
                        n = int(v.get("n") or 0)
                        t = float(v.get("t") or 0)
                    elif isinstance(v, (int, float)):
                        n = int(v)
                    if n > 0:
                        _WATCH_HITS[kk] = {"n": n, "t": t}
    except Exception:
        pass
    return _WATCH_HITS


def _save_watch_hits_unlocked() -> None:
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        payload = {"items": _WATCH_HITS}
        WATCH_HITS_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass


def _flush_watch_hits() -> None:
    """把尚未落盘的内存访问计数写回磁盘（进程退出时兜底）。"""
    global _WATCH_DISK, _WATCH_DIRTY, _WATCH_LAST_FLUSH
    with _WATCH_HITS_LOCK:
        if _WATCH_DIRTY:
            _save_watch_hits_unlocked()
            _WATCH_DIRTY = False
            _WATCH_LAST_FLUSH = time.time()
        _WATCH_DISK.clear()


def _watch_hit_delta_on_disk_only() -> None:
    """当前内存计数已包含在最新快照里：下次请求再生成增量。"""
    global _WATCH_DISK
    with _WATCH_HITS_LOCK:
        _WATCH_DISK = {}


def _load_watch_hits() -> Dict[str, int]:
    """返回 {SYMBOL_UPPER: 访问次数} 快照。"""
    with _WATCH_HITS_LOCK:
        hits = _load_watch_hits_unlocked()
        return {k: int(v.get("n") or 0) for k, v in hits.items() if int(v.get("n") or 0) > 0}


def _record_watch_hit(symbol: str, delta: int = 1) -> Dict[str, int]:
    """记录一次品种查看/点击（自动排序用），返回最新计数快照。"""
    key = _watch_hit_key(symbol)
    if not key:
        return _load_watch_hits()
    with _WATCH_HITS_LOCK:
        hits = _load_watch_hits_unlocked()
        cur = hits.get(key) or {"n": 0, "t": 0.0}
        cur["n"] = int(cur.get("n") or 0) + max(1, int(delta or 1))
        cur["t"] = time.time()
        hits[key] = cur
        if len(hits) > _WATCH_HITS_MAX:
            # 只保留访问次数最多的若干键，避免文件无限增长
            ordered = sorted(hits.items(), key=lambda kv: (int(kv[1].get("n") or 0), float(kv[1].get("t") or 0)), reverse=True)
            for k, _ in ordered[_WATCH_HITS_MAX:]:
                hits.pop(k, None)
        global _WATCH_LAST_FLUSH, _WATCH_DIRTY
        _WATCH_DIRTY = True
        # 高频点击时合并写盘：最多每秒落一次盘，避免每次请求都同步写文件
        if time.time() - _WATCH_LAST_FLUSH >= _WATCH_FLUSH_INTERVAL:
            _save_watch_hits_unlocked()
            _WATCH_LAST_FLUSH = time.time()
            _WATCH_DIRTY = False
        _WATCH_DISK.clear()
        return {k: int(v.get("n") or 0) for k, v in hits.items() if int(v.get("n") or 0) > 0}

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

