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

from app.services.market import _fetch_bitstamp_series
from app.services.stream import hub, svc
from app.services.symbols import _resolve_chart_symbol
from app.services.utils import _bar_seconds_of_interval, _bitstamp_pair, _is_bitstamp, _series_from_klines

def _ws_bars_since(klines, since_ms: int = 0, limit: int = 300) -> List[Dict[str, object]]:
    """提取断线期间遗漏的 K 线，用于 WS 重连补帧。"""
    try:
        t_ms, o, h, l, c, v, oi = _series_from_klines(klines, 4000)
    except Exception:
        return []
    bars: List[Dict[str, object]] = []
    for i in range(len(t_ms)):
        tm = int(t_ms[i])
        if since_ms > 0 and tm <= since_ms:
            continue
        oo, hh, ll, cc = o[i], h[i], l[i], c[i]
        if not (math.isfinite(oo) and math.isfinite(hh) and math.isfinite(ll) and math.isfinite(cc)):
            continue
        vv = v[i]
        oiv = oi[i]
        bars.append(
            {
                "time": tm / 1000.0,
                "open": oo,
                "high": hh,
                "low": ll,
                "close": cc,
                "volume": vv if math.isfinite(vv) else 0.0,
                "open_interest": oiv if math.isfinite(oiv) else None,
            }
        )
    if limit > 0 and len(bars) > limit:
        bars = bars[-limit:]
    return bars


@router.websocket("/ws/stream")
async def ws_stream(ws: WebSocket):
    await ws.accept()
    sym = str(ws.query_params.get("symbol") or "au").strip()
    interval = str(ws.query_params.get("interval") or "1h").strip().lower()
    exchange = str(ws.query_params.get("exchange") or "AUTO").strip().upper() or "AUTO"
    contract_mode = str(ws.query_params.get("contract_mode") or "main").strip().lower() or "main"
    bar_seconds = _bar_seconds_of_interval(interval)
    try:
        since_ms = int(ws.query_params.get("since") or 0)
    except Exception:
        since_ms = 0
    key: Optional[SubKey] = None
    try:
        if _is_bitstamp(exchange, sym):
            pair = _bitstamp_pair(sym)
            last_ts = 0
            while True:
                try:
                    data = await asyncio.to_thread(_fetch_bitstamp_series, pair, bar_seconds, 2)
                    if data.get("t_ms"):
                        i = -1
                        ts = int(data["t_ms"][i])
                        if ts != last_ts:
                            last_ts = ts
                            await ws.send_json({"type": "kline", "symbol": f"BITSTAMP.{pair.upper()}", "bar": {"time": ts / 1000, "open_time_ms": ts, "open": data["open"][i], "high": data["high"][i], "low": data["low"][i], "close": data["close"][i], "volume": data["volume"][i]}})
                except Exception:
                    pass
                await asyncio.sleep(5)
        resolved_symbol = _resolve_chart_symbol(sym, exchange=exchange, contract_mode=contract_mode)
        key = SubKey(symbol=resolved_symbol, bar_seconds=bar_seconds)
        # svc.ensure() 是阻塞调用（会等待后台线程订阅完成），不能卡住 FastAPI 的事件循环线程
        klines, _ = await asyncio.to_thread(svc.ensure, resolved_symbol, bar_seconds, 800)
        await hub.add(key, ws)
        # 重连补帧：把断线期间错过的 K 线一次性补发给前端
        if since_ms > 0:
            try:
                bars = await asyncio.to_thread(_ws_bars_since, klines, since_ms, 300)
                if bars:
                    await ws.send_json({"type": "kline_snapshot", "symbol": resolved_symbol, "interval": interval, "bars": bars})
            except Exception:
                pass
        while True:
            try:
                await ws.receive_text()
            except Exception:
                await asyncio.sleep(5)
    except WebSocketDisconnect:
        pass
    finally:
        if key is not None:
            await hub.remove(key, ws)

