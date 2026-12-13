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


_FAV_LOCK = threading.RLock()


_MAIN_POOL_LOCK = threading.RLock()


_SEAT_NET_CACHE: Dict[tuple, Dict[str, object]] = {}


_SEAT_NET_LAST_SUCCESS: Dict[tuple, Dict[str, object]] = {}


_SEAT_NET_LOCK = threading.RLock()


_SEAT_NET_PREWARM_THREAD: Optional[threading.Thread] = None


_SEAT_NET_PREWARM_STOP = threading.Event()


_SEAT_NET_PREWARM_RUN_LOCK = threading.Lock()


_OPENVLAB_CTAMAP_LOCK = threading.RLock()


_OPENVLAB_CTAMAP_CACHE: Dict[str, object] = {"t": 0.0, "day": "", "items": None, "error": ""}


_OPENVLAB_HISTORY_ATMVOL_LOCK = threading.RLock()


_OPENVLAB_HISTORY_ATMVOL_CACHE: Dict[str, Dict[str, object]] = {}


_OPENVLAB_HISTORY_SKEW_LOCK = threading.RLock()


_OPENVLAB_HISTORY_SKEW_CACHE: Dict[str, Dict[str, object]] = {}


_RESOLVE_CACHE_LOCK = threading.RLock()


_RESOLVE_CACHE: Dict[tuple, Dict[str, object]] = {}


_SEAT_NET_PREWARM_STATUS_LOCK = threading.RLock()


_SEAT_NET_PREWARM_STATUS: Dict[str, object] = {
    "running": False,
    "thread_alive": False,
    "last_reason": "",
    "last_started_at_ms": 0,
    "last_finished_at_ms": 0,
    "last_processed": 0,
    "last_skipped": "",
    "last_error": "",
    "current_raw": "",
    "current_resolved": "",
    "favorites_count": 0,
    "main_pool_count": 0,
    "resolved": [],
}


_GEX_CACHE_LOCK = threading.RLock()


_GEX_CACHE: Dict[tuple, Dict[str, object]] = {}


_GEX_WARMING_LOCK = threading.RLock()


_GEX_WARMING: Dict[tuple, float] = {}


_SERIES_WARMING_LOCK = threading.RLock()


_SERIES_WARMING: Dict[tuple, float] = {}


_WARM_POOL = ThreadPoolExecutor(
    max_workers=max(1, int(os.environ.get("GEX_WARM_WORKERS", "4"))),
    thread_name_prefix="gex-warm",
)


_GEX_POOL_LOCK = threading.RLock()


_GEX_POOL_ITEMS: List[str] = []


_GEX_BACKGROUND_THREAD: Optional[threading.Thread] = None


_GEX_BACKGROUND_WAKE = threading.Event()


_GEX_BACKGROUND_STOP = threading.Event()


_GEX_HIT_MONITOR = None


_OPTION_METRICS_CACHE: Dict[str, object] = {}


_OPTION_METRICS_CACHE_LOCK = threading.RLock()


_SIXDIM_IV_BACKFILL_DAY = ""


_SIXDIM_IV_BACKFILL_LOCK = threading.RLock()


_OPENVLAB_CLIENT_TICKET_LOCK = threading.RLock()


_OPENVLAB_CLIENT_TICKET_STATE: Dict[str, object] = {"ticket_id": "", "secret": "", "expires_at": 0.0}


_SERIES_CACHE: Dict[tuple, Dict[str, object]] = {}


_SERIES_CACHE_LOCK = threading.RLock()


_SERIES_FLIGHT: Dict[tuple, Dict[str, object]] = {}


_SERIES_FLIGHT_LOCK = threading.RLock()


_SIXDIM_CACHE: Dict[str, Dict[str, object]] = {}


_SIXDIM_CACHE_LOCK = threading.RLock()


_SIXDIM_CACHE_SAVE_LOCK = threading.Lock()


_SIXDIM_CTX_POOL = ThreadPoolExecutor(max_workers=max(2, int(os.environ.get("SIXDIM_CTX_WORKERS", "6"))), thread_name_prefix="sixdim-ctx")


_SIXDIM_EM_POOL = ThreadPoolExecutor(max_workers=max(1, int(os.environ.get("SIXDIM_EM_WORKERS", "2"))), thread_name_prefix="sixdim-em")


_SIXDIM_GEX_WARMED: Dict[str, float] = {}


_SIXDIM_GEX_TASKS: set = set()


_SIXDIM_GEX_TASK_LOCK = threading.RLock()


_SIXDIM_GEX_POOL = ThreadPoolExecutor(max_workers=max(1, int(os.environ.get("SIXDIM_GEX_WORKERS", "3"))), thread_name_prefix="sixdim-gex")


_TERM_STRUCTURE_LOCK = threading.RLock()


_TERM_STRUCTURE_CACHE: Dict[str, Dict[str, object]] = {}  # product -> {"t": epoch, "value": dict|None}


_WAREHOUSE_LOCK = threading.RLock()


_WAREHOUSE_CACHE: Dict[str, object] = {"t": 0.0, "items": None}


_SIXDIM_EXT_COOLDOWN: Dict[str, float] = {}


_SPOT_PRICE_LOCK = threading.RLock()


_SPOT_PRICE_CACHE: Dict[str, object] = {"t": 0.0, "map": None}


_SPOT_BASE_CACHE: Dict[str, object] = {"t": 0.0, "map": None}


_EM_STOCK_CACHE: Dict[str, Dict[str, object]] = {}  # 品种 -> {"t": epoch, "value": dict|None}


_EM_STOCK_LOCK = threading.RLock()


_EM_SEGMENTS: Dict[int, List[int]] = {}  # 板块 -> 品种段编号


_SIXDIM_AUTO_THREAD: Optional[threading.Thread] = None


_SIXDIM_AUTO_WAKE = threading.Event()


_SIXDIM_AUTO_STOP = threading.Event()


_SIXDIM_AUTO_QUEUE: List[str] = []


_SIXDIM_AUTO_QUEUE_LOCK = threading.RLock()


_GEX_REGIME_FLIGHT: Dict[str, threading.Event] = {}


_GEX_REGIME_FLIGHT_LOCK = threading.RLock()

