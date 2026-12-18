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
from app.services.seat import _get_seat_net_prewarm_status, _seat_net_prewarm_once

@router.get("/api/seat_net_prewarm_now")
def api_seat_net_prewarm_now():
    try:
        result = _seat_net_prewarm_once(reason="manual_api", allow_weekend=True)
        return JSONResponse(result)
    except Exception as e:
        logger.exception("seat_net_prewarm manual api failed")
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.get("/api/seat_net_prewarm_status")
def api_seat_net_prewarm_status():
    try:
        return JSONResponse({"ok": True, "status": _get_seat_net_prewarm_status()})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.get("/api/seat_profile")
def api_seat_profile(
    symbol: str = Query(default="au"),
    date: str = Query(default=""),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="exact"),
):
    """1d-seat 机构持仓分布：某合约某交易日的会员持仓（多头/空头/净头寸）。

    数据源与调研一致（交易所会员排名前 20），按会员返回并按 |净头寸| 降序。
    """
    try:
        from app.services.seat import seat_profile as _seat_profile
        try:
            from app.services.symbols import _resolve_chart_symbol as _rcs
        except Exception:
            _rcs = None
    except Exception:
        from app.services.seat import seat_profile as _seat_profile
        _rcs = None
    try:
        resolved = None
        if _rcs is not None:
            try:
                resolved = _rcs(symbol, exchange=exchange, contract_mode=contract_mode)
            except Exception:
                resolved = None
        sym_for_profile = resolved or symbol
        data = _seat_profile(sym_for_profile, date_key=date, exchange=exchange)
        if not isinstance(data, dict):
            data = {"ok": False, "error": "empty seat_profile result"}
        return JSONResponse(data)
    except Exception as e:
        logger.exception("seat_profile api failed")
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)

