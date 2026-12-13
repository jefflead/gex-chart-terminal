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


class WsHub:
    def __init__(self, svc: TqKlineService) -> None:
        self.svc = svc
        self._lock = asyncio.Lock()
        self._clients: Dict[SubKey, List[WebSocket]] = {}
        self._task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        if self._task:
            return
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except Exception:
                pass
            self._task = None
        async with self._lock:
            self._clients = {}

    async def add(self, key: SubKey, ws: WebSocket) -> None:
        async with self._lock:
            xs = self._clients.get(key)
            if xs is None:
                xs = []
                self._clients[key] = xs
            xs.append(ws)

    async def remove(self, key: SubKey, ws: WebSocket) -> None:
        async with self._lock:
            xs = self._clients.get(key) or []
            self._clients[key] = [x for x in xs if x is not ws]
            if not self._clients[key]:
                self._clients.pop(key, None)

    async def _broadcast(self, key: SubKey, payload: dict) -> None:
        async with self._lock:
            xs = list(self._clients.get(key) or [])
        if not xs:
            return
        # 并发发送：单个慢客户端不再拖住同 key 的其它客户端。
        results = await asyncio.gather(
            *(ws.send_json(payload) for ws in xs), return_exceptions=True
        )
        failed = [ws for ws, r in zip(xs, results) if isinstance(r, BaseException)]
        for ws in failed:
            try:
                await self.remove(key, ws)
            except Exception:
                pass

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(0.5)
            async with self._lock:
                keys = list(self._clients.keys())
            for key in keys:
                bar = self.svc.check_and_mark_changed(key)
                quote = None
                try:
                    quote = self.svc.check_and_mark_quote_changed(key)
                except Exception:
                    quote = None
                if (not bar) and (not quote):
                    continue
                # 注意：这里不要在 ws 推送循环里计算完整指标（compute_series），否则容易把服务拖死。
                # ws 推送只负责增量 K 线更新；指标由前端用历史序列或重新拉取 /api/series 计算/刷新。
                osc_pt = None
                oi_pt = None
                if bar:
                    await self._broadcast(
                        key,
                        {
                            "type": "kline",
                            "bar": {
                                "time": int(bar["time"]),
                                "open": float(bar["open"]),
                                "high": float(bar["high"]),
                                "low": float(bar["low"]),
                                "close": float(bar["close"]),
                                "volume": float(bar["volume"]),
                                "open_interest": float(bar.get("open_interest", float("nan"))),
                            },
                            "quote": quote,
                            "cvd_osc": osc_pt,
                            "oi_flow": oi_pt,
                        },
                    )
                elif quote:
                    await self._broadcast(
                        key,
                        {
                            "type": "quote",
                            "quote": quote,
                        },
                    )


svc = TqKlineService()


hub = WsHub(svc)

