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


from app.core.config import IV_DAILY_ONLY, OPENVLAB_CLIENT_TICKET_URL, OPENVLAB_CTAMAP_SNAPSHOT_FILE, OPENVLAB_CTAMAP_TIMEOUT_SEC, OPENVLAB_CTAMAP_TTL_SEC, OPENVLAB_CTAMAP_URL, OPENVLAB_HISTORY_ATMVOL_1M_TTL_SEC, OPENVLAB_HISTORY_ATMVOL_TTL_SEC, OPENVLAB_HISTORY_ATMVOL_URL, OPENVLAB_HISTORY_SKEW_1M_TTL_SEC, OPENVLAB_HISTORY_SKEW_TTL_SEC, OPENVLAB_HISTORY_SKEW_URL, _OPENVLAB_CLIENT_ID, _OPENVLAB_SUPPORTED_RESOLUTIONS, logger
from app.core.state import _OPENVLAB_CLIENT_TICKET_LOCK, _OPENVLAB_CLIENT_TICKET_STATE, _OPENVLAB_CTAMAP_CACHE, _OPENVLAB_CTAMAP_LOCK, _OPENVLAB_HISTORY_ATMVOL_CACHE, _OPENVLAB_HISTORY_ATMVOL_LOCK, _OPENVLAB_HISTORY_SKEW_CACHE, _OPENVLAB_HISTORY_SKEW_LOCK, _OPTION_METRICS_CACHE, _OPTION_METRICS_CACHE_LOCK
from app.services.utils import _normalize_symbol, _safe_float, _today_str

def _openvlab_ctamap_snapshot_load() -> None:
    """启动时恢复当天已拉取的 ctamap 快照，避免重启后立刻又请求一次。

    只接受「当天」的快照；跨天或文件损坏则忽略，等首次使用时再拉。
    """
    try:
        if not OPENVLAB_CTAMAP_SNAPSHOT_FILE.exists():
            return
        raw = json.loads(OPENVLAB_CTAMAP_SNAPSHOT_FILE.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return
        day = str(raw.get("day") or "")
        items = raw.get("items")
        if day != _today_str() or not isinstance(items, list) or not items:
            return
        with _OPENVLAB_CTAMAP_LOCK:
            _OPENVLAB_CTAMAP_CACHE["t"] = float(raw.get("t") or 0.0)
            _OPENVLAB_CTAMAP_CACHE["day"] = day
            _OPENVLAB_CTAMAP_CACHE["items"] = items
            _OPENVLAB_CTAMAP_CACHE["error"] = ""
        logger.info("openvlab ctamap snapshot restored: %d items (%s)", len(items), day)
    except Exception as exc:
        logger.info("openvlab ctamap snapshot load failed: %r", exc)


def _openvlab_ctamap_snapshot_save(items: list, ts: float) -> None:
    """把当天 ctamap 快照落盘（每进程每天一次，开销可忽略）。"""
    try:
        payload = {"day": _today_str(), "t": float(ts or 0.0), "items": items}
        tmp = OPENVLAB_CTAMAP_SNAPSHOT_FILE.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        tmp.replace(OPENVLAB_CTAMAP_SNAPSHOT_FILE)
    except Exception as exc:
        logger.info("openvlab ctamap snapshot save failed: %r", exc)


def _ctamap_lookup_item(symbol: str) -> Optional[Dict[str, object]]:
    """直接用已拉取的 ctamap 列表匹配品种（不触发网络请求，仅内存遍历）。

    匹配优先级与 `_match_openvlab_option_metrics_raw` 一致，但只要求「品种代码相同」：
    ctamap 只有每个品种的一个代表性月份（如 AP 只给 202703），
    若强行要求交易所/月份一致，AP701、AP705 这类同品种其他月份就会匹配不到。
    因此交易所相同只作为加分项，先保证同品种能拿到隐波分位。

    `symbol` 可以是解析后的合约（CZCE.AP701）或裸品种代码（ap）。
    """
    sym = _normalize_symbol(symbol)
    if not sym:
        return None
    root = _symbol_root(sym)
    if not root:
        return None
    exchange = str(sym.split(".", 1)[0] or "").strip().upper() if "." in sym else ""
    exp = _contract_exp_yyyymm(sym)
    with _OPENVLAB_CTAMAP_LOCK:
        items = _OPENVLAB_CTAMAP_CACHE.get("items")
    if not isinstance(items, list) or not items:
        return None
    best_item = None
    best_key = None
    for item in items:
        if not isinstance(item, dict):
            continue
        item_root = str(item.get("prodUnd") or "").strip().upper()
        if item_root != root:
            continue
        if _safe_float(item.get("atmv_percentile")) is None:
            continue
        item_exchange = str(item.get("exchange") or "").strip().upper()
        item_exp = str(item.get("exp") or "").strip()
        score = 0
        if exchange and item_exchange == exchange:
            score += 10
        if exp and item_exp == exp:
            score += 100
        elif exp and item_exp and item_exp[:4] == exp[:4]:
            score += 4
        sort_key = (score, str(item.get("last_time") or ""))
        if best_key is None or sort_key > best_key:
            best_key = sort_key
            best_item = item
    return best_item


def _fetch_openvlab_ctamap(force_refresh: bool = False) -> Dict[str, object]:
    now = time.time()
    with _OPENVLAB_CTAMAP_LOCK:
        cached_items = _OPENVLAB_CTAMAP_CACHE.get("items")
        cached_error = str(_OPENVLAB_CTAMAP_CACHE.get("error") or "")
        cached_at = float(_OPENVLAB_CTAMAP_CACHE.get("t") or 0.0)
        cached_day = str(_OPENVLAB_CTAMAP_CACHE.get("day") or "")
        # 隐波百分位按天更新：同一天内始终复用已拉取的数据，不再按分钟级 TTL 反复请求。
        # 跨天后 cached_day 与今天不一致，自动穿透去拉新数据（每个进程每天最多一次）。
        if (not force_refresh) and isinstance(cached_items, list) and cached_items:
            if IV_DAILY_ONLY:
                if cached_day == _today_str():
                    return {"ok": True, "items": cached_items, "error": "", "cached": True, "cached_at": cached_at}
            elif (now - cached_at) <= OPENVLAB_CTAMAP_TTL_SEC:
                return {"ok": True, "items": cached_items, "error": "", "cached": True, "cached_at": cached_at}
        if (not force_refresh) and cached_error and (now - cached_at) <= min(15, OPENVLAB_CTAMAP_TTL_SEC):
            return {
                "ok": False,
                "items": cached_items if isinstance(cached_items, list) else None,
                "error": cached_error,
                "cached": True,
                "cached_at": cached_at,
            }
    signed = _openvlab_signed_get(OPENVLAB_CTAMAP_URL)
    if not signed.get("ok"):
        with _OPENVLAB_CTAMAP_LOCK:
            stale_items = _OPENVLAB_CTAMAP_CACHE.get("items")
            stale_at = float(_OPENVLAB_CTAMAP_CACHE.get("t") or 0.0)
            _OPENVLAB_CTAMAP_CACHE["error"] = str(signed.get("error") or "")
        if isinstance(stale_items, list) and stale_items:
            return {"ok": True, "items": stale_items, "error": str(signed.get("error") or ""), "cached": True, "cached_at": stale_at, "stale": True}
        return {"ok": False, "items": None, "error": str(signed.get("error") or ""), "cached": False, "cached_at": stale_at}
    try:
        payload = signed.get("payload") or {}
        items = payload.get("result")
        if not isinstance(items, list):
            raise RuntimeError("OpenVLab 返回格式异常：缺少 result 列表")
        with _OPENVLAB_CTAMAP_LOCK:
            _OPENVLAB_CTAMAP_CACHE["t"] = now
            _OPENVLAB_CTAMAP_CACHE["day"] = _today_str()
            _OPENVLAB_CTAMAP_CACHE["items"] = items
            _OPENVLAB_CTAMAP_CACHE["error"] = ""
        if IV_DAILY_ONLY:
            _openvlab_ctamap_snapshot_save(items, now)
        return {"ok": True, "items": items, "error": "", "cached": False, "cached_at": now}
    except Exception as exc:
        err = f"OpenVLab 拉取失败：{exc}"
    with _OPENVLAB_CTAMAP_LOCK:
        stale_items = _OPENVLAB_CTAMAP_CACHE.get("items")
        stale_at = float(_OPENVLAB_CTAMAP_CACHE.get("t") or 0.0)
        _OPENVLAB_CTAMAP_CACHE["error"] = err
    if isinstance(stale_items, list) and stale_items:
        return {"ok": True, "items": stale_items, "error": err, "cached": True, "cached_at": stale_at, "stale": True}
    return {"ok": False, "items": None, "error": err, "cached": False, "cached_at": stale_at}


def _contract_exp_yyyymm(symbol: str) -> str:
    raw = str(symbol or "").strip()
    code = raw.split(".", 1)[1] if "." in raw else raw
    m = re.match(r"^[A-Za-z]+(\d+)$", code)
    if not m:
        return ""
    digits = str(m.group(1) or "").strip()
    now_year = datetime.now().year
    if len(digits) >= 4:
        yy = int(digits[-4:-2])
        mm = int(digits[-2:])
        if 1 <= mm <= 12:
            return f"{2000 + yy:04d}{mm:02d}"
        return ""
    if len(digits) == 3:
        y1 = int(digits[0])
        mm = int(digits[1:])
        if not (1 <= mm <= 12):
            return ""
        decade = (now_year // 10) * 10
        candidates = [decade - 10 + y1, decade + y1, decade + 10 + y1]
        year = min(candidates, key=lambda y: abs(y - now_year))
        return f"{year:04d}{mm:02d}"
    return ""


def _symbol_root(symbol: str) -> str:
    raw = str(symbol or "").strip()
    code = raw.split(".", 1)[1] if "." in raw else raw
    m = re.match(r"^([A-Za-z]+)", code)
    return str(m.group(1) or "").strip().upper() if m else ""


def _openvlab_history_symbol(symbol: str) -> str:
    root = _symbol_root(symbol)
    exp = _contract_exp_yyyymm(symbol)
    if root and exp and len(exp) >= 6:
        return f"{root}{exp[-4:]}"
    raw = str(symbol or "").strip()
    code = raw.split(".", 1)[1] if "." in raw else raw
    return str(code or "").strip().upper()


def _interval_to_resolution_minutes(interval: str) -> int:
    raw = str(interval or "").strip().lower()
    mapping = {
        "1m": 1,
        "2m": 2,
        "3m": 3,
        "5m": 5,
        "10m": 10,
        "15m": 15,
        "30m": 30,
        "45m": 45,
        "60m": 60,
        "1h": 60,
        "2h": 120,
        "4h": 240,
        "1d": 1440,
    }
    return int(mapping.get(raw, 60))


def _openvlab_source_resolution_minutes(interval: str) -> int:
    requested = _interval_to_resolution_minutes(interval)
    if requested >= 1440:
        return 1440
    best = 0
    for res in _OPENVLAB_SUPPORTED_RESOLUTIONS:
        if res <= requested and requested % res == 0 and res > best:
            best = res
    # 兜底：没有能整除的（理论上不会发生），用最小的 1 分钟源分辨率再聚合
    return best or 1


def _openvlab_source_resolution_param(interval: str) -> str:
    if _interval_to_resolution_minutes(interval) >= 1440:
        return "1D"
    return str(_openvlab_source_resolution_minutes(interval))


def _bucket_openvlab_history_points(points: list, source_resolution_min: int, target_resolution_min: int) -> list:
    src = max(1, int(source_resolution_min or 1))
    dst = max(src, int(target_resolution_min or src))
    if dst <= src or dst % src != 0:
        return list(points or [])
    bucket_sec = dst * 60
    buckets: Dict[int, Dict[str, float]] = {}
    for p in points or []:
        ts = p.get("time") if isinstance(p, dict) else None
        val = p.get("value") if isinstance(p, dict) else None
        t = int(ts) if isinstance(ts, int) or (isinstance(ts, float) and math.isfinite(ts)) else None
        v = _safe_float(val)
        if t is None or v is None:
            continue
        bucket = ((int(t) - 1) // bucket_sec) * bucket_sec
        prev = buckets.get(bucket)
        if prev is None or int(t) >= int(prev.get("source_time") or 0):
            buckets[bucket] = {"source_time": int(t), "value": float(v)}
    return [{"time": int(k + bucket_sec), "value": float(v["value"])} for k, v in sorted(buckets.items())]


def _openvlab_history_ttl_sec(kind: str, resolution_min: int) -> int:
    resolution = max(1, int(resolution_min or 60))
    # 分钟周期需要在 K 线边界后尽快拿到新 IV/Skew。15m 这类周期不能沿用普通长 TTL，
    # 否则前端即使到点拉取也可能命中旧缓存。
    if resolution <= 30:
        if str(kind or "").strip().lower() == "skew":
            return int(OPENVLAB_HISTORY_SKEW_1M_TTL_SEC)
        return int(OPENVLAB_HISTORY_ATMVOL_1M_TTL_SEC)
    if str(kind or "").strip().lower() == "skew":
        return int(OPENVLAB_HISTORY_SKEW_TTL_SEC)
    return int(OPENVLAB_HISTORY_ATMVOL_TTL_SEC)


def _parse_openvlab_time_to_epoch_sec(value: object) -> Optional[int]:
    text = str(value or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(text, fmt).replace(tzinfo=timezone(timedelta(hours=8)))
            return int(dt.timestamp())
        except ValueError:
            continue
    return None


def _openvlab_canonicalize_sign_path(path_with_query: str) -> str:
    raw = str(path_with_query or "")
    pos = raw.find("?")
    if pos < 0:
        path, query = raw, ""
    else:
        path, query = raw[:pos], raw[pos:]
    try:
        path = urllib.parse.unquote(path)
    except Exception:
        pass
    return path + query


def _openvlab_client_ticket(force_refresh: bool = False) -> Optional[Dict[str, object]]:
    now = time.time()
    with _OPENVLAB_CLIENT_TICKET_LOCK:
        state = _OPENVLAB_CLIENT_TICKET_STATE
        if (
            not force_refresh
            and state.get("ticket_id")
            and state.get("secret")
            and float(state.get("expires_at") or 0.0) - now > 30
        ):
            return {"ticket_id": state["ticket_id"], "secret": state["secret"]}
        req = urllib.request.Request(
            OPENVLAB_CLIENT_TICKET_URL,
            data=b"",
            headers={"Accept": "application/json", "X-Client-Id": _OPENVLAB_CLIENT_ID},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=float(OPENVLAB_CTAMAP_TIMEOUT_SEC)) as resp:
                payload = json.loads(resp.read().decode("utf-8", errors="replace") or "{}")
        except Exception:
            return None
        result = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(result, dict):
            return None
        ticket_id = str(result.get("ticket_id") or "").strip()
        secret = str(result.get("secret") or "").strip()
        expires_in = _safe_float(result.get("expires_in")) or 900.0
        if not ticket_id or not secret:
            return None
        state.update({"ticket_id": ticket_id, "secret": secret, "expires_at": now + float(expires_in)})
        return {"ticket_id": ticket_id, "secret": secret}


def _openvlab_signed_headers(method: str, path_with_query: str, body_text: str = "") -> Dict[str, str]:
    ticket = _openvlab_client_ticket()
    headers = {
        "Accept": "application/json",
        "User-Agent": "gex-chart-terminal/openvlab-signed",
        "X-Client-Id": _OPENVLAB_CLIENT_ID,
    }
    if not ticket:
        return headers
    body_hash = hashlib.sha256(body_text.encode("utf-8")).hexdigest()
    msg = f"{method.upper()}\n{_openvlab_canonicalize_sign_path(path_with_query)}\n{body_hash}"
    sign = hmac.new(
        str(ticket["secret"]).encode("utf-8"), msg.encode("utf-8"), hashlib.sha256
    ).hexdigest()
    headers["X-Ticket-Id"] = str(ticket["ticket_id"])
    headers["X-Sign"] = sign
    return headers


def _openvlab_signed_get(url: str) -> Dict[str, object]:
    """带 client-ticket 签名请求 OpenVLab；遇 460 刷新 ticket 后重试一次。"""
    parsed = urllib.parse.urlsplit(url)
    path_with_query = parsed.path + ("?" + parsed.query if parsed.query else "")
    for attempt in range(2):
        req = urllib.request.Request(url, headers=_openvlab_signed_headers("GET", path_with_query), method="GET")
        try:
            with urllib.request.urlopen(req, timeout=float(OPENVLAB_CTAMAP_TIMEOUT_SEC)) as resp:
                raw = resp.read()
            text = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
            return {"ok": True, "payload": json.loads(text or "{}"), "error": ""}
        except urllib.error.HTTPError as exc:
            try:
                body = exc.read().decode("utf-8", errors="replace")
            except Exception:
                body = ""
            if attempt == 0 and ("bad_signature" in body or "missing_headers" in body or exc.code == 460):
                with _OPENVLAB_CLIENT_TICKET_LOCK:
                    _OPENVLAB_CLIENT_TICKET_STATE.update({"ticket_id": "", "secret": "", "expires_at": 0.0})
                continue
            return {"ok": False, "payload": None, "error": f"OpenVLab HTTP {getattr(exc, 'code', '')}: {body or str(exc)}"}
        except Exception as exc:
            return {"ok": False, "payload": None, "error": f"OpenVLab 拉取失败：{exc}"}
    return {"ok": False, "payload": None, "error": "OpenVLab 签名请求失败"}


def _openvlab_history_max_window_days(source_resolution: int) -> int:
    """OpenVLab 历史接口对查询跨度有限制（按 resolution 分钟数），超出直接 400。"""
    sr = int(source_resolution or 0)
    if sr <= 0:
        return 0
    if sr <= 5:
        return 21
    if sr <= 30:
        return 62
    if sr <= 60:
        return 186
    return 0  # 日线及以上不限


def _openvlab_clamp_history_window(source_resolution: int, from_sec: int, to_sec: int) -> int:
    """按 resolution 允许的最大跨度裁剪 from，保留最近的 to 端。"""
    max_days = _openvlab_history_max_window_days(source_resolution)
    if max_days <= 0:
        return int(from_sec)
    max_span = max_days * 86400
    if int(to_sec) - int(from_sec) <= max_span:
        return int(from_sec)
    return int(to_sec) - max_span


def _fetch_openvlab_atmvol_history(symbol: str, interval: str, from_sec: int, to_sec: int) -> Dict[str, object]:
    history_symbol = _openvlab_history_symbol(symbol)
    resolution = _interval_to_resolution_minutes(interval)
    source_resolution = _openvlab_source_resolution_minutes(interval)
    from_sec = _openvlab_clamp_history_window(source_resolution, from_sec, to_sec)
    ttl_sec = _openvlab_history_ttl_sec("atmvol", source_resolution)
    key = f"{history_symbol}|{source_resolution}->{resolution}|{int(from_sec)}|{int(to_sec)}"
    now = time.time()
    with _OPENVLAB_HISTORY_ATMVOL_LOCK:
        cached = _OPENVLAB_HISTORY_ATMVOL_CACHE.get(key) or {}
        cached_at = float(cached.get("t") or 0.0)
        if ttl_sec > 0 and cached and (now - cached_at) <= ttl_sec:
            return dict(cached.get("payload") or {})
    params = urllib.parse.urlencode(
        {
            "symbol": history_symbol,
            "resolution": _openvlab_source_resolution_param(interval),
            "from": str(int(from_sec)),
            "to": str(int(to_sec)),
        }
    )
    req_url = f"{OPENVLAB_HISTORY_ATMVOL_URL}?{params}"
    signed = _openvlab_signed_get(req_url)
    if not signed.get("ok"):
        return {"ok": False, "symbol": history_symbol, "resolution": resolution, "points": [], "error": str(signed.get("error") or "")}
    payload = signed.get("payload") or {}
    data = payload.get("result", {}).get("data")
    if not isinstance(data, list):
        return {"ok": False, "symbol": history_symbol, "resolution": resolution, "points": [], "error": "OpenVLab 历史隐波返回格式异常"}
    points = []
    for row in data:
        if not (isinstance(row, (list, tuple)) and len(row) >= 2):
            continue
        ts = _parse_openvlab_time_to_epoch_sec(row[0])
        val = _safe_float(row[1])
        if ts is None or val is None:
            continue
        points.append({"time": int(ts), "value": float(val)})
    out_points = _bucket_openvlab_history_points(points, source_resolution, resolution)
    result = {
        "ok": True,
        "symbol": history_symbol,
        "resolution": resolution,
        "source_resolution": source_resolution,
        "points": out_points,
        "error": "",
    }
    with _OPENVLAB_HISTORY_ATMVOL_LOCK:
        _OPENVLAB_HISTORY_ATMVOL_CACHE[key] = {"t": now, "payload": result}
    return result


def _fetch_openvlab_skew_history(symbol: str, interval: str, from_sec: int, to_sec: int) -> Dict[str, object]:
    history_symbol = _openvlab_history_symbol(symbol)
    resolution = _interval_to_resolution_minutes(interval)
    source_resolution = _openvlab_source_resolution_minutes(interval)
    from_sec = _openvlab_clamp_history_window(source_resolution, from_sec, to_sec)
    ttl_sec = _openvlab_history_ttl_sec("skew", source_resolution)
    key = f"{history_symbol}|{source_resolution}->{resolution}|{int(from_sec)}|{int(to_sec)}"
    now = time.time()
    with _OPENVLAB_HISTORY_SKEW_LOCK:
        cached = _OPENVLAB_HISTORY_SKEW_CACHE.get(key) or {}
        cached_at = float(cached.get("t") or 0.0)
        if ttl_sec > 0 and cached and (now - cached_at) <= ttl_sec:
            return dict(cached.get("payload") or {})
    params = urllib.parse.urlencode(
        {
            "symbol": history_symbol,
            "resolution": _openvlab_source_resolution_param(interval),
            "from": str(int(from_sec)),
            "to": str(int(to_sec)),
        }
    )
    req_url = f"{OPENVLAB_HISTORY_SKEW_URL}?{params}"
    signed = _openvlab_signed_get(req_url)
    if not signed.get("ok"):
        return {"ok": False, "symbol": history_symbol, "resolution": resolution, "points": [], "error": str(signed.get("error") or "")}
    payload = signed.get("payload") or {}
    data = payload.get("result", {}).get("data")
    if not isinstance(data, list):
        return {"ok": False, "symbol": history_symbol, "resolution": resolution, "points": [], "error": "OpenVLab 历史偏度返回格式异常"}
    points = []
    for row in data:
        if not (isinstance(row, (list, tuple)) and len(row) >= 2):
            continue
        ts = _parse_openvlab_time_to_epoch_sec(row[0])
        val = _safe_float(row[1])
        if ts is None or val is None:
            continue
        points.append({"time": int(ts), "value": float(val)})
    out_points = _bucket_openvlab_history_points(points, source_resolution, resolution)
    result = {
        "ok": True,
        "symbol": history_symbol,
        "resolution": resolution,
        "source_resolution": source_resolution,
        "points": out_points,
        "error": "",
    }
    with _OPENVLAB_HISTORY_SKEW_LOCK:
        _OPENVLAB_HISTORY_SKEW_CACHE[key] = {"t": now, "payload": result}
    return result


def _match_openvlab_option_metrics(resolved_symbol: str) -> Dict[str, object]:
    res = _match_openvlab_option_metrics_raw(resolved_symbol)
    # 逐品读取自选行隐波分位时会大量调用：按合约缓存，避免每次重新遍历 80+ 条 ctamap
    try:
        key = str(resolved_symbol or "").strip().upper()
        ttl = 60.0 if res.get("ok") else 15.0
        with _OPTION_METRICS_CACHE_LOCK:
            _OPTION_METRICS_CACHE[key] = (time.time() + ttl, res)
    except Exception:
        pass
    return res


def _match_openvlab_option_metrics_raw(resolved_symbol: str) -> Dict[str, object]:
    sym = _normalize_symbol(resolved_symbol)
    if not sym or "." not in sym:
        return {"ok": False, "metrics": None, "error": "无法识别合约代码", "source": None}
    exchange, _ = sym.split(".", 1)
    exchange = str(exchange or "").strip().upper()
    root = _symbol_root(sym)
    exp = _contract_exp_yyyymm(sym)
    fetched = _fetch_openvlab_ctamap(force_refresh=False)
    if not fetched.get("ok"):
        return {
            "ok": False,
            "metrics": None,
            "error": str(fetched.get("error") or "OpenVLab 数据暂不可用"),
            "source": None,
            "cache": {
                "cached": bool(fetched.get("cached")),
                "stale": bool(fetched.get("stale")),
                "cached_at": float(fetched.get("cached_at") or 0.0),
            },
        }
    items = fetched.get("items") or []
    candidates = []
    for item in items if isinstance(items, list) else []:
        if not isinstance(item, dict):
            continue
        item_exchange = str(item.get("exchange") or "").strip().upper()
        item_root = str(item.get("prodUnd") or "").strip().upper()
        if exchange and item_exchange and item_exchange != exchange:
            continue
        if root and item_root and item_root != root:
            continue
        item_exp = str(item.get("exp") or "").strip()
        score = 0
        if item_exchange == exchange:
            score += 10
        if item_root == root:
            score += 20
        if exp and item_exp == exp:
            score += 100
        elif exp and item_exp and item_exp[:4] == exp[:4]:
            score += 4
        elif not exp:
            score += 1
        last_time = str(item.get("last_time") or "")
        candidates.append((score, last_time, item))
    if not candidates:
        return {
            "ok": False,
            "metrics": None,
            "error": f"OpenVLab 未匹配到 {exchange}.{root or '?'}{('/' + exp) if exp else ''} 的波动率数据",
            "source": None,
            "cache": {
                "cached": bool(fetched.get("cached")),
                "stale": bool(fetched.get("stale")),
                "cached_at": float(fetched.get("cached_at") or 0.0),
            },
        }
    candidates.sort(key=lambda x: (x[0], x[1]), reverse=True)
    best = candidates[0][2]
    metrics = {
        "atmv_percentile": _safe_float(best.get("atmv_percentile")),
        "atmv_current": _safe_float(best.get("atmv_current")),
        "rv22": _safe_float(best.get("rv22")),
        "skew_current": _safe_float(best.get("skew_current")),
        "skew_percentile": _safe_float(best.get("skew_percentile")),
    }
    return {
        "ok": all(v is not None for v in metrics.values()),
        "metrics": metrics,
        "error": "" if all(v is not None for v in metrics.values()) else "OpenVLab 返回字段不完整",
        "source": {
            "exchange": str(best.get("exchange") or ""),
            "prod_und": str(best.get("prodUnd") or ""),
            "product": str(best.get("product") or ""),
            "product_alias": str(best.get("product_alias") or ""),
            "exp": str(best.get("exp") or ""),
            "expiry_date": str(best.get("expiry_date") or ""),
            "last_time": str(best.get("last_time") or ""),
        },
        "cache": {
            "cached": bool(fetched.get("cached")),
            "stale": bool(fetched.get("stale")),
            "cached_at": float(fetched.get("cached_at") or 0.0),
        },
    }

