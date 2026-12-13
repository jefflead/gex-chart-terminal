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


from app.core.config import FEISHU_GEX_HIT_ENABLED, FEISHU_GEX_HIT_NOTIFY_ENABLED, FEISHU_WEBHOOK_URL, GEX_BACKGROUND_BATCH_SIZE, GEX_BACKGROUND_ERROR_RETRY_SEC, GEX_BACKGROUND_NO_OPTIONS_RECHECK_SEC, GEX_BACKGROUND_REFRESH_SEC, GEX_BACKGROUND_SCAN_INTERVAL_SEC, GEX_DISK_CACHE_DIR, GEX_DISK_RETENTION_SEC, GEX_ENTRY_BAR_SECONDS, GEX_ENTRY_MIN_SCORE, GEX_HISTORY_MAX_AGE_SEC, GEX_HIT_COOLDOWN_SEC, GEX_HIT_MONITOR_INTERVAL_SEC, GEX_HIT_RATIO_EPS, GEX_HIT_TICK_MULT, GEX_HIT_WALL_FIELD, GEX_MEMORY_HOT_LIMIT, GEX_SNAPSHOT_CACHE_TTL_SEC, GEX_SNAPSHOT_STALE_TTL_SEC, GEX_WALL_HISTORY_PATH, INTERVAL_TO_BAR_SECONDS, SIXDIM_GEX_WARMED_TTL_SEC, logger
from app.core.state import _GEX_BACKGROUND_STOP, _GEX_BACKGROUND_THREAD, _GEX_BACKGROUND_WAKE, _GEX_CACHE, _GEX_CACHE_LOCK, _GEX_HIT_MONITOR, _GEX_POOL_ITEMS, _GEX_POOL_LOCK, _GEX_WARMING, _GEX_WARMING_LOCK, _OPTION_METRICS_CACHE, _OPTION_METRICS_CACHE_LOCK, _SIXDIM_GEX_TASKS, _SIXDIM_GEX_TASK_LOCK, _SIXDIM_GEX_WARMED, _WARM_POOL
from app.services.favorites import _load_favorites, _save_main_pool
from app.services.options import _fetch_openvlab_atmvol_history, _fetch_openvlab_skew_history, _match_openvlab_option_metrics
from app.services.stream import svc
from app.services.symbols import _resolve_gex_option_underlying, _resolve_prewarm_symbols
from app.services.utils import _bar_seconds_of_interval, _coerce_float, _error_has_no_options, _is_gex_background_trading_time, _median_finite, _normalize_pool_symbol, _normalize_symbol, _parse_pool_symbols, _safe_float, _seconds_until_next_gex_trading_window, _series_from_klines

def _gex_cache_key(symbol: str, net_mode: str = "flow_weighted") -> tuple:
    return (_normalize_symbol(symbol).upper(), str(net_mode or "flow_weighted").strip().lower() or "flow_weighted")


def _gex_cache_file_path(symbol: str, net_mode: str = "flow_weighted") -> Path:
    cache_key = _gex_cache_key(symbol, net_mode)
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", f"{cache_key[0]}__{cache_key[1]}")
    digest = hashlib.sha1(f"{cache_key[0]}|{cache_key[1]}".encode("utf-8")).hexdigest()[:12]
    return GEX_DISK_CACHE_DIR / f"{slug}__{digest}.json"


def _normalize_gex_cache_entry(entry: Optional[Dict[str, object]], cache_key: tuple) -> Optional[Dict[str, object]]:
    if not isinstance(entry, dict):
        return None
    t0 = float(entry.get("t") or 0.0)
    payload = entry.get("payload") or {}
    if t0 <= 0 or not isinstance(payload, dict):
        return None
    return {
        "t": t0,
        "symbol": cache_key[0],
        "payload": {
            "ok": bool(payload.get("ok")),
            "data": payload.get("data"),
            "error": str(payload.get("error") or ""),
        },
    }


def _prune_gex_memory_cache_locked() -> None:
    if GEX_MEMORY_HOT_LIMIT <= 0:
        _GEX_CACHE.clear()
        return
    overflow = len(_GEX_CACHE) - GEX_MEMORY_HOT_LIMIT
    if overflow <= 0:
        return
    victims = sorted(
        _GEX_CACHE.items(),
        key=lambda kv: float((kv[1] or {}).get("t") or 0.0),
    )[:overflow]
    for cache_key, _ in victims:
        _GEX_CACHE.pop(cache_key, None)


def _prune_gex_disk_cache() -> None:
    try:
        if not GEX_DISK_CACHE_DIR.exists():
            return
        expire_before = time.time() - float(GEX_DISK_RETENTION_SEC)
        for fp in GEX_DISK_CACHE_DIR.glob("*.json"):
            try:
                if fp.stat().st_mtime < expire_before:
                    fp.unlink(missing_ok=True)
            except Exception:
                continue
    except Exception:
        pass


def _load_gex_cache_entry_from_disk(symbol: str, net_mode: str = "flow_weighted") -> Optional[Dict[str, object]]:
    cache_key = _gex_cache_key(symbol, net_mode)
    fp = _gex_cache_file_path(symbol, net_mode)
    if not fp.exists():
        return None
    try:
        raw = fp.read_text(encoding="utf-8")
        entry = json.loads(raw or "{}")
    except Exception:
        return None
    return _normalize_gex_cache_entry(entry, cache_key)


def _write_gex_cache_entry_to_disk(symbol: str, net_mode: str, entry: Dict[str, object]) -> None:
    fp = _gex_cache_file_path(symbol, net_mode)
    try:
        GEX_DISK_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        tmp_fp = fp.with_suffix(".tmp")
        tmp_fp.write_text(json.dumps(entry, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        tmp_fp.replace(fp)
        _prune_gex_disk_cache()
    except Exception:
        pass


def _append_gex_wall_history(symbol: str, net_mode: str, entry: Dict[str, object]) -> None:
    payload = (entry or {}).get("payload") or {}
    data = payload.get("data") if payload.get("ok") else None
    if not isinstance(data, dict):
        return
    compact = {
        key: data.get(key)
        for key in ("strongest_wall", "strongest_call_wall", "strongest_put_wall", "gamma_flip", "net_gamma_flip", "top_call_walls", "top_put_walls")
        if data.get(key) is not None
    }
    if not compact:
        return
    raw = json.dumps(compact, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha1(raw.encode("utf-8")).hexdigest()
    t_ms = int(float((entry or {}).get("t") or time.time()) * 1000)
    try:
        with sqlite3.connect(str(GEX_WALL_HISTORY_PATH), timeout=3.0) as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS gex_wall_history (symbol TEXT NOT NULL, net_mode TEXT NOT NULL, t_ms INTEGER NOT NULL, sha1 TEXT NOT NULL, gex_json TEXT NOT NULL, PRIMARY KEY(symbol, net_mode, t_ms))"
            )
            last = db.execute(
                "SELECT t_ms, sha1 FROM gex_wall_history WHERE symbol=? AND net_mode=? ORDER BY t_ms DESC LIMIT 1",
                (str(symbol).upper(), str(net_mode)),
            ).fetchone()
            # 同一墙结构每 30 分钟最多记录一次；墙变化则立即留档。
            if last and str(last[1]) == digest and t_ms - int(last[0]) < 1_800_000:
                return
            db.execute(
                "INSERT OR IGNORE INTO gex_wall_history(symbol, net_mode, t_ms, sha1, gex_json) VALUES(?,?,?,?,?)",
                (str(symbol).upper(), str(net_mode), t_ms, digest, raw),
            )
    except Exception as exc:
        logger.warning("append gex wall history failed: symbol=%s error=%s", symbol, exc)


def _get_gex_cache_entry(symbol: str, net_mode: str = "flow_weighted") -> Optional[Dict[str, object]]:
    cache_key = _gex_cache_key(symbol, net_mode)
    with _GEX_CACHE_LOCK:
        cached = _GEX_CACHE.get(cache_key)
        if cached:
            return dict(cached)
    cached = _load_gex_cache_entry_from_disk(symbol, net_mode=cache_key[1])
    if not cached:
        return None
    with _GEX_CACHE_LOCK:
        _GEX_CACHE[cache_key] = cached
        _prune_gex_memory_cache_locked()
        return dict(cached)


def _cache_gex_payload(symbol: str, net_mode: str, payload: Dict[str, object]) -> Dict[str, object]:
    cache_key = _gex_cache_key(symbol, net_mode)
    entry = {
        "t": time.time(),
        "symbol": cache_key[0],
        "payload": {
            "ok": bool(payload.get("ok")),
            "data": payload.get("data"),
            "error": str(payload.get("error") or ""),
        },
    }
    _write_gex_cache_entry_to_disk(cache_key[0], cache_key[1], entry)
    with _GEX_CACHE_LOCK:
        _GEX_CACHE[cache_key] = entry
        _prune_gex_memory_cache_locked()
    return dict(entry)


def _cache_entry_meta(entry: Optional[Dict[str, object]]) -> Dict[str, object]:
    if not entry:
        return {"cached_at_ms": 0, "age_sec": 0, "cache_status": "miss"}
    t0 = float(entry.get("t") or 0.0)
    age = max(0.0, time.time() - t0)
    payload = entry.get("payload") or {}
    ok = bool(payload.get("ok"))
    err = str(payload.get("error") or "")
    if ok:
        status = "fresh" if age <= GEX_BACKGROUND_REFRESH_SEC else "stale"
    elif _error_has_no_options(err):
        status = "no_options_cached"
    else:
        status = "error_cached"
    return {"cached_at_ms": int(t0 * 1000) if t0 > 0 else 0, "age_sec": int(age), "cache_status": status}


def _set_gex_pool(items: List[str]) -> List[str]:
    xs = _parse_pool_symbols(",".join(items or []))
    with _GEX_POOL_LOCK:
        _GEX_POOL_ITEMS[:] = xs
    _save_main_pool(xs)
    _GEX_BACKGROUND_WAKE.set()
    return list(xs)


def _get_gex_pool_items() -> List[str]:
    with _GEX_POOL_LOCK:
        return list(_GEX_POOL_ITEMS)


def _get_gex_background_items() -> List[str]:
    out: List[str] = []
    seen = set()
    # 优先预热收藏（更贴合用户常用），再覆盖主力池
    for raw in (_load_favorites() + _get_gex_pool_items()):
        norm = _normalize_pool_symbol(raw)
        key = norm.upper()
        if not norm or key in seen:
            continue
        seen.add(key)
        out.append(norm)
    return out


def _safe_fetch_gex_snapshot(
    symbol: str,
    net_mode: str = "flow_weighted",
    force_refresh: bool = False,
    allow_stale_on_error: bool = True,
    change_seconds: int = 0,
) -> Dict[str, object]:
    sym = _normalize_symbol(symbol)
    if not sym:
        return {"ok": False, "data": None, "error": "empty symbol"}
    if GEX_CORE_IMPORT_ERROR:
        return {"ok": False, "data": None, "error": f"GEX 核心能力加载失败：{GEX_CORE_IMPORT_ERROR}"}
    # 具体合约期权已到期时，回退到可交易的期权标的，保证 GEX/期权维度仍有数据
    sym = _resolve_gex_option_underlying(sym)
    cache_key = _gex_cache_key(sym, net_mode)
    now = time.time()
    cached = _get_gex_cache_entry(sym, net_mode=cache_key[1])
    if (not force_refresh) and cached and (now - float(cached.get("t", 0.0))) <= GEX_SNAPSHOT_CACHE_TTL_SEC:
        payload = cached.get("payload") or {}
        return {
            "ok": bool(payload.get("ok")),
            "data": payload.get("data"),
            "error": str(payload.get("error") or ""),
        }
    try:
        snap = fetch_snapshot(underlying=sym, net_mode=cache_key[1], remember_recent=False, change_seconds=change_seconds)
        payload = {"ok": True, "data": snap, "error": ""}
        _cache_gex_payload(sym, cache_key[1], payload)
        return payload
    except Exception as exc:
        if allow_stale_on_error and cached and (time.time() - float(cached.get("t", 0.0))) <= GEX_SNAPSHOT_STALE_TTL_SEC:
            payload = cached.get("payload") or {}
            if payload.get("ok"):
                return {
                    "ok": True,
                    "data": payload.get("data"),
                    "error": "",
                }
        payload = {"ok": False, "data": None, "error": str(exc)}
        _cache_gex_payload(sym, cache_key[1], payload)
        return payload


def _cached_option_metrics(resolved_symbol: str) -> Optional[Dict[str, object]]:
    """读取 `_match_openvlab_option_metrics` 的短缓存（过期返回 None）。"""
    key = str(resolved_symbol or "").strip().upper()
    if not key:
        return None
    with _OPTION_METRICS_CACHE_LOCK:
        hit = _OPTION_METRICS_CACHE.get(key)
    if not hit:
        return None
    expires_at, payload = hit
    if time.time() > float(expires_at):
        with _OPTION_METRICS_CACHE_LOCK:
            _OPTION_METRICS_CACHE.pop(key, None)
        return None
    return payload  # type: ignore[return-value]


def _feishu_tag_color_by_level(level_name: str) -> str:
    raw = str(level_name or "").strip().lower()
    if "call" in raw:
        return "red"
    if "put" in raw:
        return "green"
    if "flip" in raw:
        return "purple"
    return "orange"


def _feishu_tag_color_by_direction(direction: str) -> str:
    raw = str(direction or "").strip()
    if raw == "上穿":
        return "red"
    if raw == "下穿":
        return "green"
    return "orange"


def _feishu_header_template_by_direction(direction: str) -> str:
    raw = str(direction or "").strip()
    if raw == "上穿":
        return "red"
    if raw == "下穿":
        return "green"
    return "orange"


def _schedule_gex_snapshot_warm(symbol: str, net_mode: str = "flow_weighted", force_refresh: bool = False, change_seconds: int = 0) -> None:
    sym = _normalize_symbol(symbol)
    if not sym or GEX_CORE_IMPORT_ERROR:
        return
    cache_key = _gex_cache_key(sym, net_mode)
    now = time.time()
    cached = _get_gex_cache_entry(sym, net_mode=cache_key[1])
    if (not force_refresh) and cached and (now - float(cached.get("t", 0.0))) <= GEX_SNAPSHOT_CACHE_TTL_SEC:
        return
    with _GEX_WARMING_LOCK:
        warming_at = float(_GEX_WARMING.get(cache_key) or 0.0)
        # 默认 90s 去抖，避免频繁 warm；但遇到 force_refresh（例如“期权报价不足”等短暂状态）
        # 需要更快重试，否则前端会表现为“墙一直加载不出来”。
        dedupe_sec = 15 if force_refresh else 90
        if warming_at and (now - warming_at) <= dedupe_sec:
            return
        _GEX_WARMING[cache_key] = now

    def _runner():
        try:
            if callable(warm_snapshot_context):
                try:
                    warm_snapshot_context(sym, bar_seconds=_bar_seconds_of_interval("2m"), remember_recent=False)
                except Exception:
                    pass
            _safe_fetch_gex_snapshot(sym, net_mode=cache_key[1], force_refresh=force_refresh, allow_stale_on_error=True, change_seconds=change_seconds)
        finally:
            with _GEX_WARMING_LOCK:
                _GEX_WARMING.pop(cache_key, None)

    _WARM_POOL.submit(_runner)


def _gex_background_targets(limit: int = GEX_BACKGROUND_BATCH_SIZE) -> List[str]:
    raws = _get_gex_background_items()
    if not raws:
        return []
    out: List[str] = []
    seen = set()
    for raw in raws:
        try:
            resolved_items = _resolve_prewarm_symbols(raw, exchange="AUTO", contract_mode="main", warm_secondary=True)
        except Exception:
            continue
        for resolved in resolved_items:
            key = resolved.upper()
            if not key or key in seen:
                continue
            seen.add(key)
            cache_entry = _get_gex_cache_entry(resolved, net_mode="flow_weighted")
            meta = _cache_entry_meta(cache_entry)
            cache_status = str(meta.get("cache_status") or "")
            age_sec = int(meta.get("age_sec") or 0)
            if cache_status == "fresh":
                continue
            if cache_status == "stale":
                out.append(resolved)
            elif cache_status == "no_options_cached":
                if age_sec > GEX_BACKGROUND_NO_OPTIONS_RECHECK_SEC:
                    out.append(resolved)
            elif cache_status == "error_cached":
                if age_sec > GEX_BACKGROUND_ERROR_RETRY_SEC:
                    out.append(resolved)
            else:
                out.append(resolved)
            if len(out) >= max(1, int(limit or 1)):
                break
        if len(out) >= max(1, int(limit or 1)):
            break
    return out


def _gex_background_has_uncached_targets() -> bool:
    raws = _get_gex_background_items()
    if not raws:
        return False
    seen = set()
    for raw in raws:
        try:
            resolved_items = _resolve_prewarm_symbols(raw, exchange="AUTO", contract_mode="main", warm_secondary=True)
        except Exception:
            continue
        for resolved in resolved_items:
            key = resolved.upper()
            if not key or key in seen:
                continue
            seen.add(key)
            if not _get_gex_cache_entry(resolved, net_mode="flow_weighted"):
                return True
    return False


def _run_gex_background_loop() -> None:
    while not _GEX_BACKGROUND_STOP.is_set():
        if (not _is_gex_background_trading_time()) and (not _gex_background_has_uncached_targets()):
            wait_sec = _seconds_until_next_gex_trading_window()
            _GEX_BACKGROUND_WAKE.wait(timeout=max(1, wait_sec))
            _GEX_BACKGROUND_WAKE.clear()
            continue
        try:
            targets = _gex_background_targets()
            for sym in targets:
                if _GEX_BACKGROUND_STOP.is_set():
                    break
                _schedule_gex_snapshot_warm(sym, net_mode="flow_weighted", force_refresh=True)
                time.sleep(0.2)
        except Exception:
            pass
        _GEX_BACKGROUND_WAKE.wait(timeout=GEX_BACKGROUND_SCAN_INTERVAL_SEC)
        _GEX_BACKGROUND_WAKE.clear()


def _start_gex_background_thread() -> None:
    global _GEX_BACKGROUND_THREAD
    if _GEX_BACKGROUND_THREAD and _GEX_BACKGROUND_THREAD.is_alive():
        return
    _GEX_BACKGROUND_STOP.clear()
    _GEX_BACKGROUND_WAKE.set()
    _GEX_BACKGROUND_THREAD = threading.Thread(target=_run_gex_background_loop, name="gex-background-cache", daemon=True)
    _GEX_BACKGROUND_THREAD.start()


def _stop_gex_background_thread() -> None:
    global _GEX_BACKGROUND_THREAD
    _GEX_BACKGROUND_STOP.set()
    _GEX_BACKGROUND_WAKE.set()
    th = _GEX_BACKGROUND_THREAD
    if th and th.is_alive():
        th.join(timeout=2.0)
    _GEX_BACKGROUND_THREAD = None


def _start_gex_hit_monitor() -> None:
    global _GEX_HIT_MONITOR
    if not FEISHU_GEX_HIT_ENABLED:
        return
    try:
        monitor = _GEX_HIT_MONITOR
        if monitor is not None and getattr(monitor, "_thread", None) is not None and monitor._thread.is_alive():
            return
    except Exception:
        pass
    _GEX_HIT_MONITOR = GexWallHitMonitor(svc)
    _GEX_HIT_MONITOR.start()


def _stop_gex_hit_monitor() -> None:
    global _GEX_HIT_MONITOR
    monitor = _GEX_HIT_MONITOR
    _GEX_HIT_MONITOR = None
    try:
        if monitor is not None:
            monitor.stop()
    except Exception:
        pass


def _score_wall_entry(direction: str, metrics: dict, market: dict) -> dict:
    """Score a wall touch without treating IV or skew as directional predictors."""
    score = 20
    reasons: List[str] = ["触达 GEX 墙 +20"]
    atmv_pct = _safe_float((metrics or {}).get("atmv_percentile"))
    skew_pct = _safe_float((metrics or {}).get("skew_percentile"))
    volume_ratio = _safe_float((market or {}).get("volume_ratio"))
    oi_change_pct = _safe_float((market or {}).get("oi_change_pct"))
    momentum_pct = _safe_float((market or {}).get("momentum_pct"))

    if atmv_pct is not None:
        points = 20 if atmv_pct >= 75 else (12 if atmv_pct >= 50 else (5 if atmv_pct >= 25 else 0))
        score += points
        reasons.append(f"IV百分位 {atmv_pct:.0f}% +{points}")
    if skew_pct is not None:
        extremity = abs(skew_pct - 50.0)
        points = 15 if extremity >= 30 else (8 if extremity >= 20 else 2)
        score += points
        reasons.append(f"偏度分位 {skew_pct:.0f}% +{points}")
    if volume_ratio is not None:
        points = 25 if volume_ratio >= 1.8 else (15 if volume_ratio >= 1.3 else (7 if volume_ratio >= 1.0 else (-8 if volume_ratio < 0.7 else 0)))
        score += points
        reasons.append(f"15m量比 {volume_ratio:.2f} {points:+d}")

    requested_sign = 1 if direction == "上穿" else (-1 if direction == "下穿" else 0)
    momentum_sign = 1 if momentum_pct is not None and momentum_pct > 0 else (-1 if momentum_pct is not None and momentum_pct < 0 else 0)
    effective_sign = requested_sign or momentum_sign
    if momentum_pct is not None and effective_sign:
        aligned = momentum_sign == effective_sign
        points = 20 if aligned else -15
        score += points
        reasons.append(f"15m动量 {momentum_pct:+.2f}% {points:+d}")
    if oi_change_pct is not None and effective_sign:
        aligned = momentum_sign == effective_sign
        if oi_change_pct > 0.05 and aligned:
            points = 20
            label = "增仓确认"
        elif oi_change_pct < -0.05 and aligned:
            points = 5
            label = "减仓推动"
        elif not aligned:
            points = -10
            label = "量仓方向冲突"
        else:
            points = 0
            label = "持仓中性"
        score += points
        reasons.append(f"OI {oi_change_pct:+.2f}% {label} {points:+d}")

    score = max(0, min(100, int(round(score))))
    grade = "强" if score >= 75 else ("可关注" if score >= GEX_ENTRY_MIN_SCORE else "弱")
    requested_sign = 1 if direction == "上穿" else (-1 if direction == "下穿" else 0)
    momentum_sign = 1 if momentum_pct is not None and momentum_pct > 0 else (-1 if momentum_pct is not None and momentum_pct < 0 else 0)
    side = "观望"
    if score >= GEX_ENTRY_MIN_SCORE and (not requested_sign or not momentum_sign or requested_sign == momentum_sign):
        sign = requested_sign or momentum_sign
        side = "做多" if sign > 0 else ("做空" if sign < 0 else "观望")
    return {"score": score, "grade": grade, "side": side, "reasons": reasons}


def _historical_entry_signals(symbol: str, t_ms: list, closes: list, highs: list, lows: list, volumes: list, oi: list, wall_field: str = "strongest_wall", bar_seconds: int = 900) -> dict:
    """Replay persisted wall snapshots against bars; snapshots are never projected beyond max age."""
    if not GEX_WALL_HISTORY_PATH.exists() or not t_ms:
        return {"signals": [], "stats": {"covered_snapshots": 0, "signal_count": 0}}
    rows = []
    try:
        with sqlite3.connect(str(GEX_WALL_HISTORY_PATH), timeout=2.0) as db:
            rows = db.execute(
                "SELECT t_ms, gex_json FROM gex_wall_history WHERE symbol=? AND net_mode=? ORDER BY t_ms",
                (str(symbol).upper(), "flow_weighted"),
            ).fetchall()
    except Exception as exc:
        logger.warning("historical wall replay unavailable: %s", exc)
        return {"signals": [], "stats": {"covered_snapshots": 0, "signal_count": 0, "error": str(exc)}}
    if not rows:
        return {"signals": [], "stats": {"covered_snapshots": 0, "signal_count": 0}}

    snapshots = []
    for raw_t, raw_json in rows:
        try:
            snap = json.loads(raw_json or "{}")
            ts = int(raw_t)
        except Exception:
            continue
        calls = snap.get("top_call_walls") or []
        puts = snap.get("top_put_walls") or []
        by_strike: Dict[float, Dict[str, float]] = {}
        for item, side in [(calls, "call"), (puts, "put")]:
            for wall in item:
                strike = _safe_float((wall or {}).get("strike"))
                gex = _safe_float((wall or {}).get("gex"))
                if strike is None or gex is None or strike <= 0:
                    continue
                entry = by_strike.setdefault(float(strike), {"call": 0.0, "put": 0.0})
                entry[side] += abs(float(gex))
        if not by_strike:
            continue
        if wall_field == "strongest_call_wall":
            strike = max(by_strike, key=lambda x: by_strike[x]["call"])
        elif wall_field == "strongest_put_wall":
            strike = max(by_strike, key=lambda x: by_strike[x]["put"])
        else:
            strike = max(by_strike, key=lambda x: by_strike[x]["call"] + by_strike[x]["put"])
        snapshots.append((ts, float(strike)))
    if not snapshots:
        return {"signals": [], "stats": {"covered_snapshots": 0, "signal_count": 0}}

    interval = next((name for name, seconds in INTERVAL_TO_BAR_SECONDS.items() if int(seconds) == int(bar_seconds)), "15m")
    from_sec, to_sec = int(t_ms[0] // 1000), int(t_ms[-1] // 1000)
    try:
        iv_points = (_fetch_openvlab_atmvol_history(symbol, interval, from_sec, to_sec).get("points") or [])
    except Exception:
        iv_points = []
    try:
        skew_points = (_fetch_openvlab_skew_history(symbol, interval, from_sec, to_sec).get("points") or [])
    except Exception:
        skew_points = []

    def _rolling_percentile(points: list, ts_sec: int) -> Optional[float]:
        values = []
        current = None
        for point in points:
            pt = int((point or {}).get("time") or 0)
            value = _safe_float((point or {}).get("value"))
            if pt > ts_sec:
                break
            if value is not None:
                values.append(value)
                current = value
        if current is None or len(values) < 5:
            return None
        return sum(1 for value in values if value <= current) / len(values) * 100.0

    signals = []
    covered = 0
    prev_touch = False
    for i, tm in enumerate(t_ms):
        ts = int(tm)
        eligible = [(st, strike) for st, strike in snapshots if 0 <= ts - st <= GEX_HISTORY_MAX_AGE_SEC * 1000]
        if not eligible:
            prev_touch = False
            continue
        st, strike = eligible[-1]
        covered += 1
        close = _safe_float(closes[i]); high = _safe_float(highs[i]); low = _safe_float(lows[i])
        if close is None or high is None or low is None:
            continue
        tol = max(abs(close) * GEX_HIT_RATIO_EPS, abs(strike) * GEX_HIT_RATIO_EPS)
        touch = low <= strike + tol and high >= strike - tol
        if not touch or prev_touch:
            prev_touch = touch
            continue
        prev_close = _safe_float(closes[i - 1]) if i else None
        direction = "上穿" if prev_close is not None and prev_close < strike <= close else ("下穿" if prev_close is not None and prev_close > strike >= close else "触碰")
        base_volume = _median_finite(volumes[max(0, i - 21):i - 1])
        last_volume = _safe_float(volumes[i - 1]) if i else None
        volume_ratio = None if base_volume is None or base_volume <= 0 or last_volume is None else last_volume / base_volume
        anchor = max(0, i - 4)
        anchor_close = _safe_float(closes[anchor])
        last_close = _safe_float(closes[i - 1])
        momentum = None if not anchor_close or last_close is None else (last_close / anchor_close - 1.0) * 100.0
        oi_change = None
        if i >= 2 and _safe_float(oi[i - 1]) is not None and _safe_float(oi[i - 2]) not in (None, 0):
            oi_change = (_safe_float(oi[i - 1]) / _safe_float(oi[i - 2]) - 1.0) * 100.0
        metrics = {
            "atmv_percentile": _rolling_percentile(iv_points, ts // 1000),
            "skew_percentile": _rolling_percentile(skew_points, ts // 1000),
        }
        result = _score_wall_entry(direction, metrics, {"volume_ratio": volume_ratio, "momentum_pct": momentum, "oi_change_pct": oi_change})
        forward = {}
        for horizon in (1, 3, 6):
            j = i + horizon
            if j < len(closes) and _safe_float(closes[i]) not in (None, 0) and _safe_float(closes[j]) is not None:
                forward[f"return_{horizon}"] = (_safe_float(closes[j]) / _safe_float(closes[i]) - 1.0) * 100.0
        signals.append({"time": int(ts // 1000), "strike": strike, "direction": direction, "side": result["side"], "score": result["score"], "grade": result["grade"], "atmv_percentile": metrics["atmv_percentile"], "skew_percentile": metrics["skew_percentile"], **forward})
        prev_touch = True
    actionable = [s for s in signals if s.get("side") in ("做多", "做空") and s.get("return_3") is not None]
    directional_returns = [s["return_3"] if s["side"] == "做多" else -s["return_3"] for s in actionable]
    wins = [value for value in directional_returns if value > 0]
    return {"signals": signals, "stats": {"covered_bars": covered, "covered_snapshots": len(snapshots), "signal_count": len(signals), "actionable_count": len(actionable), "win_rate_3": (len(wins) / len(actionable) * 100.0 if actionable else None), "avg_return_3": (sum(directional_returns) / len(directional_returns) if directional_returns else None)}}


class GexWallHitMonitor:
    """后台监控：当实时价格触达 GEX 墙位时，通过飞书 webhook 通知。

    设计目标：
    - 价格使用 TqKlineService 的 Quote（更实时、更轻量）
    - 墙位来自 gex_snapshot 缓存（后台线程已负责定期 warm）
    - 进入“命中带”时只通知一次，并带冷却时间，避免刷屏
    """

    def __init__(self, svc: TqKlineService) -> None:
        self.svc = svc
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.RLock()
        self._last_dist: Dict[str, float] = {}
        self._last_hit_at: Dict[tuple, float] = {}
        self._last_strike: Dict[str, float] = {}
        self._resolved_cache: Dict[str, Dict[str, object]] = {}

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="gex-wall-hit-monitor", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        th = self._thread
        if th and th.is_alive():
            th.join(timeout=2.0)
        self._thread = None

    def _levels_from_cache(self, symbol: str) -> List[tuple[str, float]]:
        cache_entry = _get_gex_cache_entry(symbol, net_mode="flow_weighted")
        payload = (cache_entry or {}).get("payload") if isinstance(cache_entry, dict) else None
        data = (payload or {}).get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            return []
        out: List[tuple[str, float]] = []
        seen = set()

        def _add_level(name: str, raw) -> None:
            if not isinstance(raw, dict):
                return
            try:
                strike = float(raw.get("strike"))
            except Exception:
                return
            if not (math.isfinite(strike) and strike > 0):
                return
            key = (str(name), round(float(strike), 6))
            if key in seen:
                return
            seen.add(key)
            out.append((str(name), float(strike)))

        _add_level(GEX_HIT_WALL_FIELD, data.get(GEX_HIT_WALL_FIELD))
        # CP0（call-put balance 零轴 / gamma_flip）只在图上显示，不触发飞书通知。
        return out

    def _market_entry_snapshot(self, symbol: str) -> dict:
        try:
            klines, _ = self.svc.ensure(symbol, GEX_ENTRY_BAR_SECONDS, data_length=40)
            t_ms, _, _, _, closes, volumes, oi = _series_from_klines(klines, 32)
        except Exception:
            return {}
        # TqSdk 最后一根通常仍在形成，评分只使用最近已完成的 K 线。
        n = min(len(t_ms), len(closes), len(volumes), len(oi))
        if n < 5:
            return {}
        end = n - 1
        last = end - 1
        base_volume = _median_finite(volumes[max(0, last - 20):last])
        volume_ratio = None
        if base_volume is not None and base_volume > 0 and math.isfinite(_coerce_float(volumes[last])):
            volume_ratio = float(volumes[last]) / base_volume
        momentum_pct = None
        anchor = max(0, last - 3)
        if closes[anchor] and math.isfinite(_coerce_float(closes[last])) and math.isfinite(_coerce_float(closes[anchor])):
            momentum_pct = (float(closes[last]) / float(closes[anchor]) - 1.0) * 100.0
        oi_change_pct = None
        if last >= 1 and math.isfinite(_coerce_float(oi[last])) and math.isfinite(_coerce_float(oi[last - 1])) and float(oi[last - 1]) != 0:
            oi_change_pct = (float(oi[last]) / float(oi[last - 1]) - 1.0) * 100.0
        return {
            "volume_ratio": volume_ratio,
            "momentum_pct": momentum_pct,
            "oi_change_pct": oi_change_pct,
        }

    @staticmethod
    def _latest_macd_signal(closes: list) -> Optional[str]:
        """Return a signal only when the latest completed bar crosses MACD signal line."""
        xs = []
        for value in closes or []:
            try:
                value = float(value)
            except Exception:
                continue
            if math.isfinite(value):
                xs.append(value)
        if len(xs) < 35:
            return None
        def _ema(values, period):
            alpha = 2.0 / (float(period) + 1.0)
            out = [float(values[0])]
            for value in values[1:]:
                out.append(out[-1] + alpha * (float(value) - out[-1]))
            return out
        fast = _ema(xs, 12)
        slow = _ema(xs, 26)
        macd = [fast[i] - slow[i] for i in range(len(xs))]
        signal = _ema(macd, 9)
        prev_diff = macd[-2] - signal[-2]
        curr_diff = macd[-1] - signal[-1]
        if prev_diff < 0 <= curr_diff:
            return "金叉"
        if prev_diff > 0 >= curr_diff:
            return "死叉"
        return None

    def _send_hit(self, symbol: str, level_name: str, price: float, strike: float, dist: float, tol: float, direction: str, macd_signal: str = "") -> None:
        if (not FEISHU_GEX_HIT_NOTIFY_ENABLED) or (not FEISHU_WEBHOOK_URL) or (feishu_send_text is None and feishu_send_card is None):
            return
        now = time.time()
        strike2 = round(float(strike), 6)
        key = (str(symbol).upper(), strike2, str(level_name))
        with self._lock:
            last = float(self._last_hit_at.get(key) or 0.0)
            if last > 0 and (now - last) < float(GEX_HIT_COOLDOWN_SEC):
                return
            self._last_hit_at[key] = now
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        iv_skew_lines: List[str] = []
        metrics: Dict[str, object] = {}
        atmv_percentile = None
        skew_current = None
        skew_percentile = None
        try:
            matched = _match_openvlab_option_metrics(symbol)
            metrics = matched.get("metrics") or {}
            atmv_percentile = _safe_float(metrics.get("atmv_percentile"))
            skew_current = _safe_float(metrics.get("skew_current"))
            skew_percentile = _safe_float(metrics.get("skew_percentile"))
            if atmv_percentile is not None:
                iv_skew_lines.append(f"隐波百分位：{atmv_percentile:.2f}%")
            if skew_current is not None:
                iv_skew_lines.append(f"偏度：{skew_current:.2f}")
            if skew_percentile is not None:
                iv_skew_lines.append(f"偏度分位：{skew_percentile:.2f}%")
        except Exception:
            pass
        text_lines = [
            f"合约：{symbol}",
            f"现价：{price:g}",
            f"墙位：{strike2:g}（{level_name}）",
            f"距离：{dist:+g}（容忍：{tol:g}）",
            f"方向：{direction}",
            *iv_skew_lines,
            f"时间：{ts}",
        ]
        ok = False
        resp = ""
        if feishu_send_card is not None:
            tags = [
                {
                    "tag": "text_tag",
                    "text": {"tag": "plain_text", "content": str(level_name)},
                    "color": _feishu_tag_color_by_level(level_name),
                },
                {
                    "tag": "text_tag",
                    "text": {"tag": "plain_text", "content": str(direction)},
                    "color": _feishu_tag_color_by_direction(direction),
                },
            ]
            if skew_current is not None:
                tags.append(
                    {
                        "tag": "text_tag",
                        "text": {"tag": "plain_text", "content": ("负偏" if skew_current < 0 else ("正偏" if skew_current > 0 else "中性"))},
                        "color": ("green" if skew_current < 0 else ("red" if skew_current > 0 else "neutral")),
                    }
                )
            card = {
                "config": {"wide_screen_mode": True},
                "header": {
                    "template": _feishu_header_template_by_direction(direction),
                    "title": {"tag": "plain_text", "content": f"{symbol} 墙位提醒"},
                    "text_tag_list": tags[:3],
                },
                "elements": [
                    {
                        "tag": "markdown",
                        "content": "\n".join(
                            [
                                f"**现价**：{price:g}",
                                f"**墙位**：{strike2:g}（{level_name}）",
                                f"**距离**：{dist:+g}（容忍 {tol:g}）",
                                f"**方向**：{direction}",
                                *[f"**{line.split('：', 1)[0]}**：{line.split('：', 1)[1]}" for line in iv_skew_lines if '：' in line],
                                f"**时间**：{ts}",
                            ]
                        ),
                    }
                ],
            }
            ok, resp = feishu_send_card(FEISHU_WEBHOOK_URL, card, timeout_sec=6.0, retries=2)
        if (not ok) and feishu_send_text is not None:
            text = "\n".join(text_lines)
            ok, resp = feishu_send_text(FEISHU_WEBHOOK_URL, text, timeout_sec=6.0, retries=2)
        if not ok:
            logger.warning("feishu webhook send failed: symbol=%s resp=%s", symbol, resp)

    def _run(self) -> None:
        interval = float(GEX_HIT_MONITOR_INTERVAL_SEC)
        bar_seconds = _bar_seconds_of_interval("2m")
        while not self._stop.is_set():
            # 非交易时段 + 没有未缓存目标时，就不刷屏式订阅
            if (not _is_gex_background_trading_time()) and (not _gex_background_has_uncached_targets()):
                self._stop.wait(timeout=max(1.0, interval))
                continue
            raws = _get_gex_background_items()
            for raw in raws:
                if self._stop.is_set():
                    break
                resolved_list = self._resolve_targets_cached(raw)
                if not resolved_list:
                    continue
                for symbol in resolved_list:
                    if self._stop.is_set():
                        break
                    self._check_symbol(symbol, bar_seconds=bar_seconds)
                    # 降低抖动：单次循环里每个合约间隔一点点
                    time.sleep(0.03)
            self._stop.wait(timeout=max(1.0, interval))

    def _resolve_targets_cached(self, raw: str) -> List[str]:
        now = time.time()
        key = str(raw or "").strip()
        if not key:
            return []
        with self._lock:
            cached = self._resolved_cache.get(key)
            if cached and (now - float(cached.get("t") or 0.0)) <= 60.0:
                xs = cached.get("symbols") or []
                return [str(x) for x in xs if str(x).strip()]
        try:
            resolved_list = _resolve_prewarm_symbols(key, exchange="AUTO", contract_mode="main", warm_secondary=True)
        except Exception:
            resolved_list = []
        with self._lock:
            self._resolved_cache[key] = {"t": now, "symbols": list(resolved_list)}
        return list(resolved_list)

    def _check_symbol(self, symbol: str, bar_seconds: int) -> None:
        levels = self._levels_from_cache(symbol)
        if not levels:
            # 墙还没算出来（或过期），交给 warm 线程刷新一下
            _schedule_gex_snapshot_warm(symbol, net_mode="flow_weighted", force_refresh=False)
            return
        try:
            klines, quote = self.svc.ensure(symbol, int(bar_seconds), data_length=80)
            price = float(getattr(quote, "last_price", float("nan")))
            tick = float(getattr(quote, "price_tick", float("nan")))
        except Exception:
            return
        if (not math.isfinite(price)) or price <= 0:
            return
        tol_tick = float(tick) * float(GEX_HIT_TICK_MULT) if math.isfinite(tick) and tick > 0 else 0.0
        tol_ratio = abs(price) * float(GEX_HIT_RATIO_EPS) if float(GEX_HIT_RATIO_EPS) > 0 else 0.0
        tol = max(tol_tick, tol_ratio, 0.0)
        if tol <= 0:
            return
        try:
            _, _, _, _, closes, _, _ = _series_from_klines(klines, 80)
            # TqSdk 最后一根通常仍在形成，MACD 信号只使用上一根已完成 K 线。
            macd_signal = self._latest_macd_signal(closes[:-1])
        except Exception:
            macd_signal = None
        if not macd_signal:
            return
        for level_name, strike in levels:
            dist = float(price) - float(strike)
            state_key = f"{str(symbol).upper()}::{str(level_name)}"

            with self._lock:
                prev_dist = self._last_dist.get(state_key)
                prev_strike = self._last_strike.get(state_key)
                # 若墙位发生变化，避免“墙更新导致的瞬时误触发”
                if prev_strike is not None and math.isfinite(prev_strike) and abs(prev_strike - strike) > tol:
                    prev_dist = None
                self._last_strike[state_key] = float(strike)
                self._last_dist[state_key] = float(dist)

            prev_in_band = prev_dist is not None and abs(float(prev_dist)) <= tol
            in_band = abs(dist) <= tol
            if not (in_band and (not prev_in_band)):
                continue

            direction = "触碰"
            if prev_dist is not None:
                if float(prev_dist) < 0 <= dist:
                    direction = "上穿"
                elif float(prev_dist) > 0 >= dist:
                    direction = "下穿"
            self._send_hit(symbol, level_name=level_name, price=price, strike=strike, dist=dist, tol=tol, direction=direction, macd_signal=macd_signal)


def _sixdim_warm_gex(resolved_symbol: str) -> None:
    """解析期权链并写入 GEX 缓存；调用方需传入解析后的合约（如 DCE.pp2701）。"""
    sym = str(resolved_symbol or "").strip()
    if not sym or "." not in sym:
        return
    res = _safe_fetch_gex_snapshot(sym, allow_stale_on_error=True)
    if res.get("ok"):
        _SIXDIM_GEX_WARMED[sym.upper()] = time.time()
        # 期权已到期回退到其他月份时，把预热标记也写到实际期权标的键上，供读取命中
        opt_u = str(((res.get("data") or {}).get("underlying")) or "").strip().upper()
        if opt_u and opt_u != sym.upper():
            _SIXDIM_GEX_WARMED[opt_u] = time.time()


def _sixdim_gex_snapshot(resolved_symbol: str) -> Optional[Dict[str, object]]:
    """六维评分专用 GEX 读取：优先用后台预热的结果，避免逐品种重新解析期权链。

    名单页 GEX 快照 TTL 只有 8 秒，后台预热后到该品种算分时往往已过期，
    这里单独保留一份较长的有效期（只用于算分，不影响页面 GEX 刷新）。
    """
    sym = str(resolved_symbol or "").strip()
    if not sym:
        return None
    warmed_at = float(_SIXDIM_GEX_WARMED.get(sym.upper()) or 0.0)
    if warmed_at and (time.time() - warmed_at) <= SIXDIM_GEX_WARMED_TTL_SEC:
        cached = _get_gex_cache_entry(sym)
        if cached:
            payload = cached.get("payload") or {}
            if payload.get("ok") and payload.get("data"):
                return payload.get("data")
    if not warmed_at and not _sixdim_gex_snapshot_task_running(sym):
        _sixdim_warm_gex_async(sym)
    return None


def _sixdim_gex_snapshot_task_running(sym: str) -> bool:
    with _SIXDIM_GEX_TASK_LOCK:
        return sym.upper() in _SIXDIM_GEX_TASKS


def _sixdim_warm_gex_async(sym: str) -> None:
    key = sym.upper()
    with _SIXDIM_GEX_TASK_LOCK:
        if key in _SIXDIM_GEX_TASKS:
            return
        _SIXDIM_GEX_TASKS.add(key)

    def _runner() -> None:
        try:
            _sixdim_warm_gex(sym)
        finally:
            with _SIXDIM_GEX_TASK_LOCK:
                _SIXDIM_GEX_TASKS.discard(key)

    _WARM_POOL.submit(_runner)

