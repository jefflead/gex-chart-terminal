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


from app.core.config import AUTH_COOKIE_MAX_AGE_SEC, _env

def _auth_enabled() -> bool:
    return bool(_env("APP_PASSWORD"))


def _auth_token(issued_at: Optional[int] = None) -> str:
    expected = _env("APP_PASSWORD")
    if not expected:
        return ""
    timestamp = int(time.time()) if issued_at is None else int(issued_at)
    message = f"gex-chart-terminal:{timestamp}".encode("utf-8")
    signature = hmac.new(expected.encode("utf-8"), message, hashlib.sha256).hexdigest()
    return f"{timestamp}.{signature}"


def _cookie_ok(auth_cookie: str) -> bool:
    if not _auth_enabled():
        return True
    try:
        timestamp_text, signature = str(auth_cookie or "").split(".", 1)
        issued_at = int(timestamp_text)
    except (TypeError, ValueError):
        return False
    age_sec = int(time.time()) - issued_at
    if age_sec < 0 or age_sec >= AUTH_COOKIE_MAX_AGE_SEC:
        return False
    expected_token = _auth_token(issued_at)
    return hmac.compare_digest(str(auth_cookie or ""), expected_token)


def _trusted_ips() -> set[str]:
    raw = _env("APP_TRUSTED_IPS")
    if not raw:
        return set()
    return {
        _normalize_client_ip(part)
        for part in re.split(r"[,\s;]+", raw)
        if _normalize_client_ip(part)
    }


def _normalize_client_ip(raw_ip: str) -> str:
    ip = str(raw_ip or "").strip()
    if not ip:
        return ""
    if "," in ip:
        ip = ip.split(",", 1)[0].strip()
    ip = ip.strip("[]")
    if ip.startswith("::ffff:"):
        ip = ip[7:]
    if ip.count(":") == 1 and "." in ip:
        host, port = ip.rsplit(":", 1)
        if str(port or "").isdigit():
            ip = host.strip()
    return ip


def _request_client_ip(request: Request) -> str:
    for header in ("x-forwarded-for", "x-real-ip"):
        ip = _normalize_client_ip(request.headers.get(header, ""))
        if ip:
            return ip
    try:
        return _normalize_client_ip(getattr(request.client, "host", ""))
    except Exception:
        return ""


def _request_is_trusted(request: Request) -> bool:
    client_ip = _request_client_ip(request)
    if not client_ip:
        return False
    return client_ip in _trusted_ips()


class StaticCacheMiddleware:
    """为前端静态资源补充缓存策略，避免每次刷新重复下载。

    - HTML：no-cache，配合 home() 的 ETag 协商返回 304。
    - .js：no-cache + must-revalidate，浏览器每次校验，未改动则复用。
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        path = str(scope.get("path") or "")
        is_static = path == "/" or path.endswith(".html") or path.endswith(".js")
        if not is_static:
            await self.app(scope, receive, send)
            return

        async def send_wrapper(message):
            if message.get("type") == "http.response.start" and int(message.get("status") or 0) == 200:
                headers = list(message.get("headers") or [])
                names = {k.decode("latin-1").lower() for k, _ in headers}
                if "cache-control" not in names:
                    is_html = path == "/" or path.endswith(".html")
                    headers.append((b"cache-control", b"no-cache" if is_html else b"no-cache, must-revalidate"))
                    message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, send_wrapper)


async def auth_middleware(request: Request, call_next):
    if not _auth_enabled():
        return await call_next(request)
    if _request_is_trusted(request):
        return await call_next(request)
    path = str(request.url.path or "")
    if path in ("/login", "/api/login", "/healthz"):
        return await call_next(request)
    try:
        cookie = request.cookies.get("gex_auth", "")
    except Exception:
        cookie = ""
    if _cookie_ok(cookie):
        return await call_next(request)
    if path.startswith("/api/"):
        return JSONResponse({"ok": False, "error": "unauthorized"}, status_code=401)
    return RedirectResponse(url="/login", status_code=302)

