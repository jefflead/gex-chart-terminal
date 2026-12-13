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

from app.services.options import _fetch_openvlab_atmvol_history, _fetch_openvlab_skew_history, _interval_to_resolution_minutes, _match_openvlab_option_metrics
from app.services.symbols import _resolve_chart_symbol
from app.services.utils import _safe_float

@router.get("/api/iv_skew_snapshot")
def api_iv_skew_snapshot(
    symbol: str = Query(default="au"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
):
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        matched = _match_openvlab_option_metrics(resolved_symbol)
        return JSONResponse(
            {
                "ok": bool(matched.get("ok")),
                "symbol": resolved_symbol,
                "metrics": matched.get("metrics"),
                "source": matched.get("source"),
                "cache": matched.get("cache"),
                "error": str(matched.get("error") or ""),
            },
            status_code=(200 if matched.get("ok") else 404),
        )
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.get("/api/atmvol_history")
def api_atmvol_history(
    symbol: str = Query(default="au"),
    interval: str = Query(default="60m"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    from_sec: int = Query(default=0),
    to_sec: int = Query(default=0),
):
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        now_sec = int(time.time())
        from_ts = int(from_sec or 0)
        to_ts = int(to_sec or 0)
        if to_ts <= 0:
            to_ts = now_sec
        if from_ts <= 0 or from_ts >= to_ts:
            default_span = max(3 * 24 * 3600, _interval_to_resolution_minutes(interval) * 60 * 400)
            from_ts = max(0, to_ts - default_span)
        result = _fetch_openvlab_atmvol_history(resolved_symbol, interval, from_ts, to_ts)
        # 顺带带出当前隐波历史分位：前端自选列表的「隐波」列直接用这个值，
        # 与右上角 chip 同源，不必等六维评分算完。
        atmv_percentile = None
        try:
            matched = _match_openvlab_option_metrics(resolved_symbol)
            metrics = matched.get("metrics") if isinstance(matched, dict) else None
            if isinstance(metrics, dict):
                atmv_percentile = _safe_float(metrics.get("atmv_percentile"))
        except Exception:
            atmv_percentile = None
        status = 200 if result.get("ok") else 502
        return JSONResponse(
            {
                "ok": bool(result.get("ok")),
                "symbol": resolved_symbol,
                "source_symbol": result.get("symbol"),
                "resolution": result.get("resolution"),
                "source_resolution": result.get("source_resolution"),
                "points": result.get("points") or [],
                "atmv_percentile": atmv_percentile,
                "error": str(result.get("error") or ""),
            },
            status_code=status,
        )
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.get("/api/atm_metrics")
def api_atm_metrics(
    symbol: str = Query(default="au"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
):
    """返回指定品种当前的平值隐波指标（atmv_current / atmv_percentile / rv22 / skew），
    供前端图表右上角展示“隐波分位”。数据源为 OpenVLab ctamap（带签名鉴权）。"""
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        result = _match_openvlab_option_metrics(resolved_symbol)
        metrics = result.get("metrics") if isinstance(result, dict) else None
        return JSONResponse(
            {
                "ok": bool(result.get("ok")) if isinstance(result, dict) else False,
                "symbol": resolved_symbol,
                "metrics": metrics if isinstance(metrics, dict) else None,
                "error": str(result.get("error") or "") if isinstance(result, dict) else "no result",
            },
            status_code=200,
        )
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@router.get("/api/skew_history")
def api_skew_history(
    symbol: str = Query(default="au"),
    interval: str = Query(default="60m"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    from_sec: int = Query(default=0),
    to_sec: int = Query(default=0),
):
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        now_sec = int(time.time())
        from_ts = int(from_sec or 0)
        to_ts = int(to_sec or 0)
        if to_ts <= 0:
            to_ts = now_sec
        if from_ts <= 0 or from_ts >= to_ts:
            default_span = max(3 * 24 * 3600, _interval_to_resolution_minutes(interval) * 60 * 400)
            from_ts = max(0, to_ts - default_span)
        result = _fetch_openvlab_skew_history(resolved_symbol, interval, from_ts, to_ts)
        status = 200 if result.get("ok") else 502
        return JSONResponse(
            {
                "ok": bool(result.get("ok")),
                "symbol": resolved_symbol,
                "source_symbol": result.get("symbol"),
                "resolution": result.get("resolution"),
                "source_resolution": result.get("source_resolution"),
                "points": result.get("points") or [],
                "error": str(result.get("error") or ""),
            },
            status_code=status,
        )
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)

