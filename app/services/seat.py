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


from app.core.config import DATA_DIR, INTERVAL_TO_BAR_SECONDS, SEAT_NET_DISK_CACHE_DIR, SEAT_NET_LAST_SUCCESS_LIMIT, SEAT_NET_MEMORY_CACHE_LIMIT, SEAT_NET_PREWARM_DAILY_LIMIT, SEAT_NET_PREWARM_ENABLED, SEAT_NET_PREWARM_LIMIT, SEAT_NET_PREWARM_META_PATH, SEAT_NET_PREWARM_ON_START, SEAT_NET_PREWARM_TIME, _SEAT_GROUP_BY_BROKER, _SEAT_NET_CACHE_TTL_SEC, _SEAT_NET_CACHE_VERSION, _SEAT_NET_FAILURE_TTL_SEC, _SEAT_NET_MAX_LOOKBACK_DAYS, _SEAT_NET_STALE_TTL_SEC, _env, _normalize_ranking_broker, _parse_hhmm_to_minutes, logger
from app.core.state import _SEAT_NET_CACHE, _SEAT_NET_LAST_SUCCESS, _SEAT_NET_LOCK, _SEAT_NET_PREWARM_RUN_LOCK, _SEAT_NET_PREWARM_STATUS, _SEAT_NET_PREWARM_STATUS_LOCK, _SEAT_NET_PREWARM_STOP, _SEAT_NET_PREWARM_THREAD
from app.services.favorites import _load_favorites
from app.services.gex import _get_gex_pool_items
from app.services.market import compute_series
from app.services.stream import svc
from app.services.symbols import _resolve_prewarm_symbols
from app.services.utils import _bar_date_key, _coerce_float, _looks_like_contract_code, _normalize_pool_symbol, _normalize_symbol, _ranking_date_key, _safe_float, _series_from_klines

class _SeatRankingService:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._tasks: "queue.Queue[Optional[dict]]" = queue.Queue()
        self._thread: Optional[threading.Thread] = None
        self._closing = False
        self._api: Optional[TqApi] = None

    def close(self) -> None:
        with self._lock:
            self._closing = True
            self._tasks.put(None)
            thread = self._thread
        if thread and thread.is_alive():
            thread.join(timeout=3.0)
        self._close_api()

    def query_symbol_ranking(self, symbol: str, ranking_type: str, days: int, start_dt, timeout_sec: float = 90.0):
        with self._lock:
            if self._closing:
                raise RuntimeError("席位排名查询服务已关闭")
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(target=self._worker, name="seat-ranking-service", daemon=True)
                self._thread.start()
        task = {
            "symbol": str(symbol),
            "ranking_type": str(ranking_type),
            "days": int(days),
            "start_dt": start_dt,
            "event": threading.Event(),
            "result": None,
            "error": "",
        }
        self._tasks.put(task)
        if not task["event"].wait(timeout=max(5.0, float(timeout_sec))):
            raise TimeoutError(f"获取 {symbol}, {ranking_type} 持仓排名信息信息超时，请检查客户端及网络是否正常")
        if task["error"]:
            raise RuntimeError(str(task["error"]))
        return task["result"]

    def _worker(self) -> None:
        while True:
            task = self._tasks.get()
            if task is None:
                if self._closing:
                    break
                continue
            try:
                task["result"] = self._execute_query(
                    symbol=task["symbol"],
                    ranking_type=task["ranking_type"],
                    days=task["days"],
                    start_dt=task["start_dt"],
                )
            except Exception as exc:
                task["error"] = str(exc)
            finally:
                task["event"].set()
        self._close_api()

    def _execute_query(self, symbol: str, ranking_type: str, days: int, start_dt):
        last_exc: Optional[Exception] = None
        for attempt in range(2):
            try:
                api = self._get_api(reset=(attempt > 0))
                return api.query_symbol_ranking(symbol, ranking_type=ranking_type, days=days, start_dt=start_dt)
            except Exception as exc:
                last_exc = exc
                self._close_api()
                time.sleep(0.4 * (attempt + 1))
        raise RuntimeError(str(last_exc or f"获取 {symbol}, {ranking_type} 持仓排名信息失败"))

    def _get_api(self, reset: bool = False) -> TqApi:
        if reset:
            self._close_api()
        if self._api is not None:
            return self._api
        user, password = _env("TQ_USER"), _env("TQ_PASS")
        if not (user and password):
            raise RuntimeError("缺少 TQ_USER / TQ_PASS")
        self._api = TqApi(auth=TqAuth(user, password), disable_print=True)
        return self._api

    def _close_api(self) -> None:
        api = self._api
        self._api = None
        if api is not None:
            try:
                api.close()
            except Exception:
                pass


_SEAT_RANKING_SERVICE = _SeatRankingService()


def _seat_net_cache_file(cache_key: tuple) -> Path:
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", f"v{cache_key[0]}__{cache_key[1]}__{cache_key[2]}__{cache_key[3]}__{cache_key[4]}")
    digest = hashlib.sha1(json.dumps(list(cache_key), ensure_ascii=False).encode("utf-8")).hexdigest()[:12]
    return SEAT_NET_DISK_CACHE_DIR / f"{slug}__{digest}.json"


def _load_seat_net_disk_cache(cache_key: tuple) -> Optional[Dict[str, object]]:
    fp = _seat_net_cache_file(cache_key)
    if not fp.exists():
        return None
    try:
        entry = json.loads(fp.read_text(encoding="utf-8"))
    except Exception:
        return None
    try:
        at = float(entry.get("at", 0.0))
        value = dict(entry.get("value") or {})
    except Exception:
        return None
    if at <= 0 or not isinstance(value, dict):
        return None
    return {"at": at, "value": value}


def _save_seat_net_disk_cache(cache_key: tuple, value: Dict[str, object], at: float) -> None:
    try:
        SEAT_NET_DISK_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        fp = _seat_net_cache_file(cache_key)
        tmp = fp.with_suffix(fp.suffix + ".tmp")
        tmp.write_text(json.dumps({"at": float(at), "value": value}, ensure_ascii=False), encoding="utf-8")
        tmp.replace(fp)
    except Exception:
        pass


def _seat_net_symbol_cache_file(symbol: str) -> Path:
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(symbol or ""))
    return SEAT_NET_DISK_CACHE_DIR / f"{slug}__v{_SEAT_NET_CACHE_VERSION}__by_symbol.json"


def _seat_group_strength(group: object) -> float:
    values = group if isinstance(group, dict) else {}
    long_oi = max(0.0, float(_safe_float(values.get("long")) or 0.0))
    short_oi = max(0.0, float(_safe_float(values.get("short")) or 0.0))
    gross = long_oi + short_oi
    if gross <= 0:
        return float("nan")
    return (long_oi - short_oi) / gross * 100.0


def _seat_net_value_from_totals(date_keys: List[str], totals: Dict[str, Dict[str, object]], error: str = "") -> Dict[str, object]:
    return {
        "family": [_seat_group_strength((totals.get(key) or {}).get("family")) if key in totals else float("nan") for key in date_keys],
        "institution": [_seat_group_strength((totals.get(key) or {}).get("institution")) if key in totals else float("nan") for key in date_keys],
        "error": str(error or ""),
    }


def _load_seat_net_symbol_cache(symbol: str, date_keys: List[str]) -> Optional[Dict[str, object]]:
    fp = _seat_net_symbol_cache_file(symbol)
    if not fp.exists():
        return None
    try:
        entry = json.loads(fp.read_text(encoding="utf-8"))
        at = float(entry.get("at", 0.0))
        totals = dict(entry.get("totals") or {})
    except Exception:
        return None
    if at <= 0 or not totals:
        return None
    return {"at": at, "value": _seat_net_value_from_totals(date_keys, totals)}


def _save_seat_net_symbol_cache(symbol: str, totals: Dict[str, Dict[str, float]], at: float) -> None:
    try:
        SEAT_NET_DISK_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        fp = _seat_net_symbol_cache_file(symbol)
        tmp = fp.with_suffix(fp.suffix + ".tmp")
        tmp.write_text(json.dumps({"at": float(at), "totals": totals}, ensure_ascii=False), encoding="utf-8")
        tmp.replace(fp)
    except Exception:
        pass


def _seat_net_series(symbol: str, bar_times_ms: List[int]) -> Dict[str, object]:
    """Return daily net positions for the two configured broker groups.

    Ranking data is a post-close daily dataset, so this is deliberately called only
    for daily bars and cached independently from live K-line subscriptions.
    """
    date_keys = [_bar_date_key(t) for t in bar_times_ms if int(t or 0) > 0]
    if not date_keys:
        return {"family": [], "institution": [], "error": ""}
    cache_key = (_SEAT_NET_CACHE_VERSION, str(symbol), date_keys[0], date_keys[-1], len(date_keys))
    now = time.time()
    with _SEAT_NET_LOCK:
        _prune_seat_net_memory_cache_locked(now)
        cached = _SEAT_NET_CACHE.get(cache_key)
        if cached:
            age = now - float(cached.get("at", 0.0))
            ttl = _SEAT_NET_CACHE_TTL_SEC if bool(cached.get("ok")) else _SEAT_NET_FAILURE_TTL_SEC
            if age < ttl:
                return dict(cached["value"])
        stale_success = _SEAT_NET_LAST_SUCCESS.get(cache_key)
        if stale_success and now - float(stale_success.get("at", 0.0)) >= _SEAT_NET_STALE_TTL_SEC:
            stale_success = None
        if stale_success is None:
            stale_success = _load_seat_net_symbol_cache(str(symbol), date_keys)
            if stale_success and now - float(stale_success.get("at", 0.0)) >= _SEAT_NET_STALE_TTL_SEC:
                stale_success = None
        if stale_success is None:
            stale_success = _load_seat_net_disk_cache(cache_key)
            if stale_success and now - float(stale_success.get("at", 0.0)) >= _SEAT_NET_STALE_TTL_SEC:
                stale_success = None
        if cached and (not bool(cached.get("ok"))) and stale_success:
            return dict(stale_success["value"])
        if stale_success:
            _SEAT_NET_LAST_SUCCESS[cache_key] = dict(stale_success)
            return dict(stale_success["value"])

    unique_date_keys = sorted(set(date_keys))
    # 席位排名属于日级补充数据，页面即使请求 1200 根 1d K 线，也只查询最近一段窗口，
    # 避免把上千个交易日的排名一次性拉取到超时。
    query_days = min(_SEAT_NET_MAX_LOOKBACK_DAYS, max(20, len(unique_date_keys)))
    try:
        df_long = _SEAT_RANKING_SERVICE.query_symbol_ranking(symbol, ranking_type="LONG", days=query_days, start_dt=None)
        df_short = _SEAT_RANKING_SERVICE.query_symbol_ranking(symbol, ranking_type="SHORT", days=query_days, start_dt=None)

        # A broker can appear in only one of the two top-20 lists. Merge both query
        # results by day/broker before aggregating, rather than counting duplicates.
        broker_days: Dict[tuple, Dict[str, float]] = {}
        available_dates = set()
        for df in (df_long, df_short):
            for _, row in df.iterrows():
                date_key = _ranking_date_key(row.get("datetime"))
                broker_key = _normalize_ranking_broker(row.get("broker"))
                if not date_key:
                    continue
                available_dates.add(date_key)
                if broker_key not in _SEAT_GROUP_BY_BROKER:
                    continue
                item = broker_days.setdefault((date_key, broker_key), {})
                long_oi = _coerce_float(row.get("long_oi"))
                short_oi = _coerce_float(row.get("short_oi"))
                if math.isfinite(long_oi):
                    item["long"] = long_oi
                if math.isfinite(short_oi):
                    item["short"] = short_oi

        totals: Dict[str, Dict[str, object]] = {
            date_key: {
                "family": {"long": 0.0, "short": 0.0},
                "institution": {"long": 0.0, "short": 0.0},
            }
            for date_key in available_dates
        }
        for (date_key, broker_key), values in broker_days.items():
            group = _SEAT_GROUP_BY_BROKER[broker_key]
            group_totals = totals[date_key][group]
            group_totals["long"] += max(0.0, float(values.get("long", 0.0)))
            group_totals["short"] += max(0.0, float(values.get("short", 0.0)))

        value = _seat_net_value_from_totals(date_keys, totals)
        with _SEAT_NET_LOCK:
            _SEAT_NET_LAST_SUCCESS[cache_key] = {"at": now, "value": dict(value)}
            _prune_seat_net_memory_cache_locked(now)
        _save_seat_net_disk_cache(cache_key, dict(value), now)
        _save_seat_net_symbol_cache(str(symbol), totals, now)
    except Exception as exc:
        if stale_success:
            value = dict(stale_success["value"])
        else:
            value = {
                "family": [float("nan")] * len(date_keys),
                "institution": [float("nan")] * len(date_keys),
                "error": str(exc),
            }
    with _SEAT_NET_LOCK:
        _SEAT_NET_CACHE[cache_key] = {"at": now, "value": dict(value), "ok": not bool(value.get("error"))}
        _prune_seat_net_memory_cache_locked(now)
    return value


def _prune_seat_net_memory_cache_locked(now: Optional[float] = None) -> None:
    now2 = float(now or time.time())
    expire_fail_before = now2 - float(_SEAT_NET_FAILURE_TTL_SEC)
    expire_ok_before = now2 - float(_SEAT_NET_CACHE_TTL_SEC)
    expire_success_before = now2 - float(_SEAT_NET_STALE_TTL_SEC)

    for cache_key, entry in list(_SEAT_NET_CACHE.items()):
        at = float((entry or {}).get("at") or 0.0)
        ttl_edge = expire_ok_before if bool((entry or {}).get("ok")) else expire_fail_before
        if at <= 0 or at < ttl_edge:
            _SEAT_NET_CACHE.pop(cache_key, None)

    for cache_key, entry in list(_SEAT_NET_LAST_SUCCESS.items()):
        at = float((entry or {}).get("at") or 0.0)
        if at <= 0 or at < expire_success_before:
            _SEAT_NET_LAST_SUCCESS.pop(cache_key, None)

    overflow_cache = len(_SEAT_NET_CACHE) - int(SEAT_NET_MEMORY_CACHE_LIMIT)
    if overflow_cache > 0:
        victims = sorted(
            _SEAT_NET_CACHE.items(),
            key=lambda kv: float((kv[1] or {}).get("at") or 0.0),
        )[:overflow_cache]
        for cache_key, _ in victims:
            _SEAT_NET_CACHE.pop(cache_key, None)

    overflow_success = len(_SEAT_NET_LAST_SUCCESS) - int(SEAT_NET_LAST_SUCCESS_LIMIT)
    if overflow_success > 0:
        victims = sorted(
            _SEAT_NET_LAST_SUCCESS.items(),
            key=lambda kv: float((kv[1] or {}).get("at") or 0.0),
        )[:overflow_success]
        for cache_key, _ in victims:
            _SEAT_NET_LAST_SUCCESS.pop(cache_key, None)


def _seat_net_prewarm_seconds_until_next_run(now: Optional[datetime] = None) -> int:
    """Compute seconds until next prewarm time in local machine time."""
    dt = (now or datetime.now()).replace(microsecond=0)
    target_min = _parse_hhmm_to_minutes(SEAT_NET_PREWARM_TIME)
    if target_min is None:
        target_min = 3 * 60
    target = dt.replace(hour=0, minute=0, second=0) + timedelta(minutes=int(target_min))
    if target <= dt:
        target = target + timedelta(days=1)
    return max(1, int((target - dt).total_seconds()))


def _seat_net_has_disk_cache() -> bool:
    try:
        if not SEAT_NET_DISK_CACHE_DIR.exists():
            return False
        for _ in SEAT_NET_DISK_CACHE_DIR.glob("*.json"):
            return True
    except Exception:
        return False
    return False


def _update_seat_net_prewarm_status(**kwargs) -> Dict[str, object]:
    with _SEAT_NET_PREWARM_STATUS_LOCK:
        _SEAT_NET_PREWARM_STATUS.update(kwargs)
        _SEAT_NET_PREWARM_STATUS["thread_alive"] = bool(_SEAT_NET_PREWARM_THREAD and _SEAT_NET_PREWARM_THREAD.is_alive())
        return dict(_SEAT_NET_PREWARM_STATUS)


def _get_seat_net_prewarm_status() -> Dict[str, object]:
    with _SEAT_NET_PREWARM_STATUS_LOCK:
        out = dict(_SEAT_NET_PREWARM_STATUS)
    out["thread_alive"] = bool(_SEAT_NET_PREWARM_THREAD and _SEAT_NET_PREWARM_THREAD.is_alive())
    out["has_disk_cache"] = _seat_net_has_disk_cache()
    out["cache_dir"] = str(SEAT_NET_DISK_CACHE_DIR)
    meta = _load_seat_net_prewarm_meta()
    out["last_success_day"] = str(meta.get("last_success_day") or "")
    out["last_meta_reason"] = str(meta.get("last_reason") or "")
    out["last_meta_processed"] = int(meta.get("last_processed") or 0)
    return out


def _seat_net_today_key(now: Optional[datetime] = None) -> str:
    return (now or datetime.now()).strftime("%Y-%m-%d")


def _seat_net_target_signature(favs: List[str], pools: List[str]) -> str:
    payload = {
        "modes": ["main", "secondary"],
        "favorites": [str(x or "").strip().upper() for x in (favs or [])],
        "main_pool": [str(x or "").strip().upper() for x in (pools or [])],
    }
    return hashlib.sha1(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()


def _load_seat_net_prewarm_meta() -> Dict[str, object]:
    try:
        if not SEAT_NET_PREWARM_META_PATH.exists():
            return {}
        raw = SEAT_NET_PREWARM_META_PATH.read_text(encoding="utf-8")
        data = json.loads(raw or "{}")
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_seat_net_prewarm_meta(meta: Dict[str, object]) -> None:
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = SEAT_NET_PREWARM_META_PATH.with_suffix(SEAT_NET_PREWARM_META_PATH.suffix + ".tmp")
        tmp.write_text(json.dumps(meta or {}, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(SEAT_NET_PREWARM_META_PATH)
    except Exception:
        pass


def _should_run_startup_seat_net_prewarm(favs: List[str], pools: List[str]) -> bool:
    if (not favs) and (not pools):
        return False
    if not _seat_net_has_disk_cache():
        return True
    meta = _load_seat_net_prewarm_meta()
    today_key = _seat_net_today_key()
    target_sig = _seat_net_target_signature(favs, pools)
    if str(meta.get("last_success_day") or "") != today_key:
        return True
    if str(meta.get("target_signature") or "") != target_sig:
        return True
    return False


def _seat_net_prewarm_items_fav_then_pool() -> tuple[List[str], List[str]]:
    """Return (favorites, main_pool) items, normalized and de-duplicated with favorites priority."""
    fav_raws = _load_favorites()
    pool_raws = _get_gex_pool_items()
    seen = set()
    favs: List[str] = []
    pools: List[str] = []
    for raw in fav_raws:
        normalized = _normalize_symbol(raw)
        if not normalized:
            continue
        target = normalized if (_looks_like_contract_code(normalized) or "." in normalized) else _normalize_pool_symbol(normalized)
        if not target:
            continue
        key = str(target).upper()
        if key in seen:
            continue
        seen.add(key)
        favs.append(target)
    for raw in pool_raws:
        norm = _normalize_pool_symbol(raw)
        if not norm:
            continue
        key = norm.upper()
        if key in seen:
            continue
        seen.add(key)
        pools.append(norm)
    return favs, pools


def _seat_net_prewarm_once(reason: str = "scheduled", allow_weekend: bool = False) -> Dict[str, object]:
    """Prewarm seat net cache: first favorites, then main pool; each raw warms main+secondary."""
    favs, pools = _seat_net_prewarm_items_fav_then_pool()
    target_signature = _seat_net_target_signature(favs, pools)
    summary: Dict[str, object] = {
        "ok": True,
        "reason": str(reason or ""),
        "favorites_count": len(favs),
        "main_pool_count": len(pools),
        "processed": 0,
        "resolved": [],
        "skipped": "",
    }
    if (not favs) and (not pools):
        summary["skipped"] = "no_targets"
        _update_seat_net_prewarm_status(
            running=False,
            last_reason=str(reason or ""),
            last_skipped="no_targets",
            last_error="",
            current_raw="",
            current_resolved="",
            favorites_count=len(favs),
            main_pool_count=len(pools),
        )
        logger.info("seat_net_prewarm skip: no targets, reason=%s", reason)
        return summary
    # 定时任务周末仍可跳过；启动首次/手动触发不受周末限制
    if not allow_weekend:
        try:
            if datetime.now().weekday() >= 5:
                summary["skipped"] = "weekend"
                _update_seat_net_prewarm_status(
                    running=False,
                    last_reason=str(reason or ""),
                    last_skipped="weekend",
                    last_error="",
                    current_raw="",
                    current_resolved="",
                    favorites_count=len(favs),
                    main_pool_count=len(pools),
                )
                logger.info(
                    "seat_net_prewarm skip: weekend, reason=%s, favorites=%s, main_pool=%s",
                    reason, len(favs), len(pools)
                )
                return summary
        except Exception:
            pass
    if not _SEAT_NET_PREWARM_RUN_LOCK.acquire(blocking=False):
        summary["skipped"] = "already_running"
        _update_seat_net_prewarm_status(
            last_reason=str(reason or ""),
            last_skipped="already_running",
            favorites_count=len(favs),
            main_pool_count=len(pools),
        )
        logger.info("seat_net_prewarm skip: already running, reason=%s", reason)
        return summary
    _update_seat_net_prewarm_status(
        running=True,
        last_reason=str(reason or ""),
        last_started_at_ms=int(time.time() * 1000),
        last_finished_at_ms=0,
        last_processed=0,
        last_skipped="",
        last_error="",
        current_raw="",
        current_resolved="",
        favorites_count=len(favs),
        main_pool_count=len(pools),
        resolved=[],
        target_signature=target_signature,
    )
    logger.info(
        "seat_net_prewarm start: reason=%s, allow_weekend=%s, favorites=%s, main_pool=%s, limit=%s",
        reason, bool(allow_weekend), len(favs), len(pools), SEAT_NET_PREWARM_LIMIT
    )
    count = 0
    seen_resolved = set()
    try:
        # 先跑收藏列表，再跑主力池（用户体感更好：常用的先热起来）
        # 每个品种展开为主力 + 次主力，提前生成日线席位缓存。
        for raw in (favs + pools):
            if _SEAT_NET_PREWARM_STOP.is_set():
                summary["skipped"] = "stopped"
                break
            if count >= SEAT_NET_PREWARM_LIMIT:
                summary["skipped"] = "limit_reached"
                break
            _update_seat_net_prewarm_status(current_raw=str(raw or ""), current_resolved="")
            try:
                resolved_items = _resolve_prewarm_symbols(raw, exchange="AUTO", contract_mode="main", warm_secondary=True)
            except Exception as exc:
                _update_seat_net_prewarm_status(last_error=str(exc), current_raw=str(raw or ""), current_resolved="")
                logger.warning("seat_net_prewarm resolve failed: raw=%s, reason=%s, error=%s", raw, reason, exc)
                continue
            for resolved in resolved_items:
                if _SEAT_NET_PREWARM_STOP.is_set():
                    summary["skipped"] = "stopped"
                    break
                if count >= SEAT_NET_PREWARM_LIMIT:
                    summary["skipped"] = "limit_reached"
                    break
                resolved_norm = _normalize_symbol(resolved)
                resolved_key = resolved_norm.upper()
                if not resolved_norm or resolved_key in seen_resolved:
                    continue
                seen_resolved.add(resolved_key)
                _update_seat_net_prewarm_status(current_raw=str(raw or ""), current_resolved=resolved_norm)
                # 触发日线序列计算，从而生成/刷新席位净持仓缓存（data/seat_net_cache）
                try:
                    compute_series(
                        svc,
                        resolved_norm,
                        INTERVAL_TO_BAR_SECONDS["1d"],
                        limit=SEAT_NET_PREWARM_DAILY_LIMIT,
                        exchange="AUTO",
                        contract_mode="exact",
                        include_gex=False,
                    )
                    count += 1
                    (summary["resolved"]).append(resolved_norm)
                except Exception as exc:
                    # 席位排名依赖 TQ 查询/网络，失败时不阻塞其它品种
                    _update_seat_net_prewarm_status(last_error=str(exc), current_raw=str(raw or ""), current_resolved=resolved_norm)
                    logger.warning("seat_net_prewarm compute failed: symbol=%s, reason=%s, error=%s", resolved_norm, reason, exc)
                time.sleep(0.15)
            if summary["skipped"] in {"stopped", "limit_reached"}:
                break
    finally:
        _SEAT_NET_PREWARM_RUN_LOCK.release()
    summary["processed"] = count
    _update_seat_net_prewarm_status(
        running=False,
        last_reason=str(reason or ""),
        last_finished_at_ms=int(time.time() * 1000),
        last_processed=count,
        last_skipped=str(summary["skipped"] or ""),
        current_raw="",
        current_resolved="",
        favorites_count=len(favs),
        main_pool_count=len(pools),
        resolved=list(summary["resolved"]),
        target_signature=target_signature,
    )
    if count > 0:
        _save_seat_net_prewarm_meta(
            {
                "last_reason": str(reason or ""),
                "last_success_day": _seat_net_today_key(),
                "last_finished_at_ms": int(time.time() * 1000),
                "last_processed": int(count),
                "favorites_count": len(favs),
                "main_pool_count": len(pools),
                "target_signature": target_signature,
            }
        )
    logger.info(
        "seat_net_prewarm done: reason=%s, processed=%s, favorites=%s, main_pool=%s, skipped=%s",
        reason, count, len(favs), len(pools), summary["skipped"] or "-"
    )
    return summary


def _run_seat_net_prewarm_loop() -> None:
    # 启动时按“今天是否已预热 + 目标是否变化”决定是否补跑，避免被旧缓存误判跳过
    if SEAT_NET_PREWARM_ON_START:
        try:
            favs, pools = _seat_net_prewarm_items_fav_then_pool()
            if _should_run_startup_seat_net_prewarm(favs, pools):
                _seat_net_prewarm_once(reason="startup_auto", allow_weekend=True)
            else:
                _update_seat_net_prewarm_status(
                    running=False,
                    last_reason="startup_auto",
                    last_skipped="startup_already_warmed_today",
                    favorites_count=len(favs),
                    main_pool_count=len(pools),
                    target_signature=_seat_net_target_signature(favs, pools),
                )
                logger.info(
                    "seat_net_prewarm skip startup: already warmed today, favorites=%s, main_pool=%s",
                    len(favs), len(pools)
                )
        except Exception:
            logger.exception("seat_net_prewarm startup run failed")
    while not _SEAT_NET_PREWARM_STOP.is_set():
        wait_sec = _seat_net_prewarm_seconds_until_next_run()
        _SEAT_NET_PREWARM_STOP.wait(timeout=max(1, wait_sec))
        if _SEAT_NET_PREWARM_STOP.is_set():
            break
        try:
            _seat_net_prewarm_once(reason="scheduled_3am", allow_weekend=False)
        except Exception:
            logger.exception("seat_net_prewarm scheduled run failed")


def _start_seat_net_prewarm_thread() -> None:
    global _SEAT_NET_PREWARM_THREAD
    if not SEAT_NET_PREWARM_ENABLED:
        _update_seat_net_prewarm_status(running=False, thread_alive=False, last_skipped="disabled")
        logger.info("seat_net_prewarm thread disabled by config")
        return
    if _SEAT_NET_PREWARM_THREAD and _SEAT_NET_PREWARM_THREAD.is_alive():
        return
    _SEAT_NET_PREWARM_STOP.clear()
    logger.info(
        "seat_net_prewarm thread starting: on_start=%s, time=%s, limit=%s, daily_limit=%s",
        bool(SEAT_NET_PREWARM_ON_START), SEAT_NET_PREWARM_TIME, SEAT_NET_PREWARM_LIMIT, SEAT_NET_PREWARM_DAILY_LIMIT
    )
    _SEAT_NET_PREWARM_THREAD = threading.Thread(target=_run_seat_net_prewarm_loop, name="seat-net-prewarm", daemon=True)
    _SEAT_NET_PREWARM_THREAD.start()
    _update_seat_net_prewarm_status(thread_alive=True)


def _stop_seat_net_prewarm_thread() -> None:
    global _SEAT_NET_PREWARM_THREAD
    _SEAT_NET_PREWARM_STOP.set()
    th = _SEAT_NET_PREWARM_THREAD
    if th and th.is_alive():
        th.join(timeout=2.0)
    _SEAT_NET_PREWARM_THREAD = None
    _update_seat_net_prewarm_status(running=False, thread_alive=False, current_raw="", current_resolved="")
    logger.info("seat_net_prewarm thread stopped")



# ============================================================================
# 1d-seat：机构席位持仓分布（按会员）
# 数据源与调研脚本一致：tools/seat_data.py 的交易所会员排名（前20名），
# 缓存 data/seat_daily/{EX}_{VAR}_{DATE}.json；本函数只做读缓存 + 轻量补齐。
# ============================================================================

# ============================================================================

def _seat_price_by_date(exchange: str, variety: str, date_key: str, contract_sym: str = ""):
    """取该品种日线收盘价映射 {YYYY-MM-DD: close}（用于席位成本估算）。

    只读主图已有的日线缓存，绝不主动订阅任何行情。席位分布只在 1d-seat 周期展示，
    此时主图订阅的正是日线，缓存天然存在；缓存未命中（刚切品种、主图日线尚未就绪）
    就返回空成本，前端 6.5s 后会自动重拉补齐。这样席位请求永不往行情队列插任务，
    切品种时不会把主图 K 线订阅堵在后面。
    """
    try:
        ex = str(exchange or "AUTO").strip().upper()
        var = str(variety or "").strip().upper()
        var_code = var.lower() if ex != "CZCE" else var   # 郑商所品种代码行情用大写
        sym = f"{ex}.{var_code}" if ex and ex != "AUTO" else var_code
        bar_seconds = int(INTERVAL_TO_BAR_SECONDS.get("1d") or 86400)
        if contract_sym:
            # 指定了具体合约（如次主力 rb2703）时直接用它取价，和席位聚合口径保持一致。
            # 大小写必须和主图日线订阅一致：SHFE/DCE/INE 等用小写(rb2705)，
            # 但郑商所 CZCE 的行情代码是大写(MA703/AP705)，小写会取不到日线缓存，
            # 导致 MA/AP 等郑商所品种成本价一直为空。
            cs = str(contract_sym).strip()
            cs = cs.upper() if ex == "CZCE" else cs.lower()
            cand = f"{ex}.{cs}" if ex and ex != "AUTO" else cs
        else:
            # 直接传品种代码会被 tq 服务拒（SHFE.rb 不存在），先解析成主力合约
            try:
                from app.services.symbols import _resolve_chart_symbol
                resolved = _resolve_chart_symbol(variety, exchange=exchange or "AUTO", contract_mode="main")
            except Exception:
                resolved = ""
            cand = resolved if (resolved and "." in resolved) else sym
        # 只读主图已有的日线缓存：未命中就返回空（前端稍后自动重拉），
        # 绝不主动订阅——席位请求往行情队列插任务会堵住切品种。
        cached = svc.cached_klines(cand, bar_seconds)
        if cached is None:
            return {}
        klines, _quote = cached
        tms, _o, _h, _l, closes, _v, _oi = _series_from_klines(klines, 2000)
        out: Dict[str, float] = {}
        for t, c in zip(tms, closes):
            try:
                k = _bar_date_key(int(t))
                v = float(c)
            except Exception:
                continue
            if k and math.isfinite(v):
                out[k] = v
        return out
    except Exception:
        return {}


def _seat_dates_back(exchange: str, variety: str, end_date: str, n: int = 20):
    """从 end_date 往前收集 n 个有席位缓存文件的交易日（含 end_date），升序返回。"""
    try:
        cache_dir = _seat_daily_cache_dir()
        ex_norm = str(exchange or "").strip().upper()
        found = []
        d = datetime.strptime(end_date, "%Y-%m-%d")
        for _ in range(400):
            if len(found) >= n:
                break
            d8 = d.strftime("%Y%m%d")
            if (cache_dir / f"{ex_norm}_{variety}_{d8}.json").exists():
                found.append(d.strftime("%Y-%m-%d"))
            d -= timedelta(days=1)
        found.reverse()
        return found
    except Exception:
        return []


# 席位历史缓存异步补齐：冷门品种 seat_daily 文件不足时，后台补最近交易日，
# 不阻塞当前 seat_profile 响应；同一品种同一 end_date 只补一次，失败静默。
_SEAT_BACKFILL_LOCK = threading.Lock()
_SEAT_BACKFILL_BUSY = set()


def _seat_history_backfill_async(exchange: str, variety: str, end_date: str, want: int = 5, lookback: int = 21):
    key = f"{exchange}|{variety}|{end_date}"
    with _SEAT_BACKFILL_LOCK:
        if key in _SEAT_BACKFILL_BUSY:
            return
        _SEAT_BACKFILL_BUSY.add(key)

    def _work():
        try:
            cache_dir = _seat_daily_cache_dir()
            ex_norm = str(exchange or "").strip().upper()
            end = datetime.strptime(end_date, "%Y-%m-%d")
            missing = []
            for i in range(lookback):
                d = end - timedelta(days=i)
                if d.weekday() >= 5:
                    continue
                d8 = d.strftime("%Y%m%d")
                if not (cache_dir / f"{ex_norm}_{variety}_{d8}.json").exists():
                    missing.append(d8)
            # fetch_day 内部缓存命中会直接返回；只补最近若干工作日，控制网络开销
            for d8 in missing[:max(want * 2, 6)]:
                try:
                    _seat_profile_records(exchange, variety, d8)
                except Exception:
                    continue
        except Exception:
            pass
        finally:
            with _SEAT_BACKFILL_LOCK:
                _SEAT_BACKFILL_BUSY.discard(key)

    try:
        threading.Thread(target=_work, daemon=True, name=f"seat-backfill-{variety}").start()
    except Exception:
        with _SEAT_BACKFILL_LOCK:
            _SEAT_BACKFILL_BUSY.discard(key)


def _seat_cost_estimates(exchange: str, variety: str, date_key: str, price_by_date: Dict[str, float], contract_sym: str = ""):
    """按会员的每日持仓变化近似估算其当前多/空头寸成本。

    原理：把会员每日「持仓变化量」当作在当日收盘价附近成交，
        cost = Σ(Δ_t × close_t) / Σ(Δ_t)（只累计 Δ>0 的加仓日，减仓日不计入分母）
    真实成交价未知，这里只给出趋势性参考值。
    返回 {"members": {member: {"long_cost": float, "short_cost": float}}, "days": int}
    """
    try:
        dates = _seat_dates_back(exchange, variety, date_key, 20)
        if len(dates) < 3:
            return {"members": {}, "days": 0}
        long_sum: Dict[str, float] = {}
        long_amt: Dict[str, float] = {}
        short_sum: Dict[str, float] = {}
        short_amt: Dict[str, float] = {}
        used_days = 0
        for d in dates:
            price = price_by_date.get(d)
            if not price:
                continue
            try:
                recs, _ex = _seat_profile_records(exchange, variety, d.replace("-", ""))
            except Exception:
                continue
            if not recs:
                continue
            used_days += 1
            by_sym: Dict[str, float] = {}
            for r in recs:
                if r.get("rank") in (999, 9999):
                    continue
                s = str(r.get("symbol") or "").strip().upper()
                if not s or s == variety or not any(ch.isdigit() for ch in s):
                    continue
                lo = _seat_num(r.get("long_open_interest"))
                so = _seat_num(r.get("short_open_interest"))
                by_sym[s] = by_sym.get(s, 0.0) + lo + so
            main_sym = max(by_sym, key=lambda k: by_sym[k]) if by_sym else ""
            if contract_sym and contract_sym in by_sym:
                main_sym = contract_sym
            if not main_sym:
                continue
            for r in recs:
                if r.get("rank") in (999, 9999):
                    continue
                _rsym = str(r.get("symbol") or "").strip().upper()
                if _rsym != main_sym:
                    continue
                ln = str(r.get("long_party_name") or "").strip()
                sn = str(r.get("short_party_name") or "").strip()
                ld = _seat_num(r.get("long_open_interest_chg"))
                sd = _seat_num(r.get("short_open_interest_chg"))
                if ln and ld > 0:
                    long_sum[ln] = long_sum.get(ln, 0.0) + ld
                    long_amt[ln] = long_amt.get(ln, 0.0) + ld * price
                if sn and sd > 0:
                    short_sum[sn] = short_sum.get(sn, 0.0) + sd
                    short_amt[sn] = short_amt.get(sn, 0.0) + sd * price
        out: Dict[str, Dict[str, float]] = {}
        for nm, s in long_sum.items():
            if s > 0 and long_amt.get(nm):
                out.setdefault(nm, {})["long_cost"] = round(long_amt[nm] / s, 4)
        for nm, s in short_sum.items():
            if s > 0 and short_amt.get(nm):
                out.setdefault(nm, {})["short_cost"] = round(short_amt[nm] / s, 4)
        return {"members": out, "days": used_days}
    except Exception:
        return {"members": {}, "days": 0}


def _seat_num(v):
    try:
        x = float(v)
        return x if math.isfinite(x) else 0.0
    except Exception:
        return 0.0


def _seat_profile_parse_symbol(symbol: str) -> Tuple[str, str]:
    """把已解析的合约/品种代码拆成 (exchange, variety)。

    接受 "SHFE.rb2701" / "RB2701" / "rb" 等写法；返回大写 exchange 与大写品种。
    """
    raw = str(symbol or "").strip()
    if "." in raw:
        ex, code = raw.split(".", 1)
        ex = ex.strip().upper()
        code = code.strip().upper()
    else:
        ex, code = "AUTO", raw.upper()
    # 品种 = 去掉合约数字后的前缀（rb2701 -> rb）
    m = re.match(r"^([A-Za-z]+)", code)
    variety = (m.group(1) if m else code).upper()
    return ex, variety


def _seat_requested_contract(symbol: str) -> str:
    """从已解析 symbol 中取具体合约代码（如 SHFE.rb2703 -> RB2703）；只给品种时返回空串。"""
    raw = str(symbol or "").strip()
    code = raw.split(".", 1)[1] if "." in raw else raw
    code = code.strip().upper()
    return code if re.match(r"^[A-Z]+\d+$", code) else ""


def _seat_daily_cache_dir() -> Path:
    return DATA_DIR.parent / "data" / "seat_daily"


def _seat_profile_records(exchange: str, variety: str, date_key: str):
    """读取某交易所/品种/日期的会员排名原始记录。

    优先读 data/seat_daily 缓存（调研时落盘）；缓存缺失时用 tools/seat_data.py 的
    fetch_day 补拉一次并写回缓存。
    """
    try:
        import sys
        tools_dir = str(DATA_DIR.parent / "tools")
        if tools_dir not in sys.path:
            sys.path.insert(0, tools_dir)
        import seat_data as _sd  # noqa: F401
    except Exception:
        return [], ""
    ex = str(exchange or "AUTO").strip().upper()
    d8 = str(date_key or "").replace("-", "")
    if len(d8) != 8 or not d8.isdigit():
        return [], ""
    if ex == "AUTO":
        # 交易所未知时按三所尝试（缓存命中即返回）
        for cand in ("SHFE", "CZCE", "DCE"):
            recs = _sd.fetch_day(cand, variety, d8)
            if recs:
                return recs, cand
        return [], ""
    try:
        recs = _sd.fetch_day(ex, variety, d8)
    except Exception as exc:
        return [], str(exc)
    return recs or [], ex


def seat_profile(symbol: str, date_key: str = "", exchange: str = "AUTO") -> Dict[str, object]:
    """按会员返回某合约某交易日的持仓分布（多头 / 空头 / 净头寸）。

    - 只取「主力合约」当日排名（按多空持仓合计最大，跳过 rank=999 汇总行）
    - member 为交易所原始会员简称（郑商所带「代客」后缀），另给 group 字段
    - 返回按 |net| 降序的 members 列表
    """
    ex_raw, variety = _seat_profile_parse_symbol(symbol)
    ex_force = str(exchange or "AUTO").strip().upper()
    if ex_force and ex_force != "AUTO":
        ex_raw = ex_force
    if ex_raw == "AUTO" and "." in str(symbol or ""):
        ex_raw = str(symbol).split(".", 1)[0].strip().upper()
    if ex_raw == "AUTO":
        ex_raw = ""
    date_key = _ranking_date_key(date_key) or _ranking_date_key(datetime.now().strftime("%Y-%m-%d"))
    date8 = date_key.replace("-", "")

    recs, used_ex = _seat_profile_records(ex_raw or "AUTO", variety, date8)
    # 收盘前当天排名尚未发布：回退到最近一个有缓存数据的交易日（最多往前找 10 天）
    if not recs:
        ex_try = ex_raw or "AUTO"
        for back in range(1, 11):
            prev = (datetime.strptime(date8, "%Y%m%d") - timedelta(days=back)).strftime("%Y%m%d")
            recs_b, used_b = _seat_profile_records(ex_try, variety, prev)
            if recs_b:
                recs, used_ex = recs_b, used_b
                date_key = f"{prev[:4]}-{prev[4:6]}-{prev[6:8]}"
                date8 = prev
                break
    if not recs:
        return {
            "ok": False, "symbol": symbol, "exchange": ex_raw or "", "variety": variety,
            "date": date_key, "members": [], "totals": {}, "error": "no_seat_data",
        }
    ex_used = str(used_ex or ex_raw or "").strip().upper()

    try:
        import sys
        tools_dir = str(DATA_DIR.parent / "tools")
        if tools_dir not in sys.path:
            sys.path.insert(0, tools_dir)
        from seat_data import member_group as _member_group, normalize_member as _norm_member  # noqa: F401
    except Exception:
        _member_group = lambda _x: None
        _norm_member = lambda x: str(x or "")

    def _num(v):
        try:
            x = float(v)
            return x if math.isfinite(x) else 0.0
        except Exception:
            return 0.0

    # 逐合约：按多空合计选主力合约（跳过品种汇总行，如郑商所的 symbol=="MA"）
    by_sym: Dict[str, float] = {}
    for r in recs:
        if r.get("rank") in (999, 9999):
            continue
        s = str(r.get("symbol") or "").strip().upper()
        if not s or s == variety or not any(ch.isdigit() for ch in s):
            continue
        lo = _num(r.get("long_open_interest"))
        so = _num(r.get("short_open_interest"))
        by_sym[s] = by_sym.get(s, 0.0) + lo + so
    main_sym = max(by_sym, key=lambda k: by_sym[k]) if by_sym else ""
    # 请求里带了具体合约（例如切到次主力 rb2703）时，按该合约聚合；
    # 但若该合约当日没有交易所会员排名（交易所只公布前 20 名，合约未上榜），
    # 不能静默回退到主力合约——否则切换合约后席位栏看起来「没跟着切」。
    # 这里明确返回 contract_missing，由前端提示「该合约暂无排名数据」。
    req_contract = _seat_requested_contract(symbol)
    if req_contract:
        if req_contract in by_sym:
            main_sym = req_contract
        elif by_sym:
            return {
                "ok": True,
                "symbol": symbol,
                "exchange": ex_raw or "",
                "variety": variety,
                "date": date_key,
                "main_contract": main_sym,
                "requested_contract": req_contract,
                "available_contracts": sorted(by_sym.keys()),
                "contract_missing": True,
                "members": [],
                "totals": {},
            }

    # 按会员聚合：同一会员可能出现在 long 榜或 short 榜（甚至同时出现）
    agg: Dict[str, Dict[str, float]] = {}

    def _add(name, key_long, key_short, long_val, short_val):
        nm = str(name or "").strip()
        if not nm or nm.lower() == "nan":
            return
        slot = agg.setdefault(nm, {"long": 0.0, "short": 0.0})
        if key_long and long_val is not None:
            slot["long"] += _num(long_val)
        if key_short and short_val is not None:
            slot["short"] += _num(short_val)

    for r in recs:
        if r.get("rank") in (999, 9999):
            continue
        _rsym = str(r.get("symbol") or "").strip().upper()
        if not _rsym or _rsym == variety or not any(ch.isdigit() for ch in _rsym):
            continue
        if main_sym and _rsym != main_sym:
            continue
        ln = r.get("long_party_name")
        sn = r.get("short_party_name")
        _add(ln, "long", None, r.get("long_open_interest"), None)
        _add(sn, None, "short", None, r.get("short_open_interest"))

    # 某些所（大商所）一行里 long/short 可能是同一会员，上面按名分别入账已覆盖
    members = []
    totals = {"long": 0.0, "short": 0.0, "net": 0.0}
    for nm, v in agg.items():
        lo = float(v.get("long", 0.0))
        so = float(v.get("short", 0.0))
        net = lo - so
        totals["long"] += lo
        totals["short"] += so
        totals["net"] += net
        members.append({
            "member": nm,
            "group": _member_group(nm),
            "long": round(lo, 1),
            "short": round(so, 1),
            "net": round(net, 1),
        })
    members.sort(key=lambda x: abs(x["net"]), reverse=True)

    # 近似成本：把每日「持仓变化量」当作当日收盘价附近成交，加权得到会员当前多/空头寸成本。
    cost_map = {}
    try:
        prices = _seat_price_by_date(ex_used, variety, date_key, main_sym)
        if prices:
            est = _seat_cost_estimates(ex_used, variety, date_key, prices, main_sym)
            cost_map = est.get("members") or {}
    except Exception:
        cost_map = {}
    for m in members:
        c = cost_map.get(m.get("member") or "") or {}
        m["long_cost"] = c.get("long_cost")
        m["short_cost"] = c.get("short_cost")

    # 最近一次净持仓变化：与前一个有席位数据的交易日相比的 net 差值
    # （按会员名匹配；前一日不在榜的会员视为前值 0）
    # 同时给每行附带近 5 个交易日（含当日）的 net 序列，用于迷你趋势
    prev_date = ""
    prev_net: Dict[str, float] = {}
    try:
        back_dates = _seat_dates_back(ex_used, variety, date_key, 2)
        # back_dates 升序且含 date_key；取日期早于 date_key 的最近一天
        cand = [d for d in back_dates if d < date_key]
        if cand:
            prev_date = cand[-1]
            prev_recs, _pe = _seat_profile_records(ex_used, variety, prev_date.replace("-", ""))
            for r in prev_recs:
                if r.get("rank") in (999, 9999):
                    continue
                _rs = str(r.get("symbol") or "").strip().upper()
                if main_sym and _rs != main_sym:
                    continue
                for key in ("long", "short"):
                    nm = str(r.get(f"{key}_party_name") or "").strip()
                    if not nm or nm.lower() == "nan":
                        continue
                    sign = 1.0 if key == "long" else -1.0
                    prev_net[nm] = prev_net.get(nm, 0.0) + sign * _seat_num(r.get(f"{key}_open_interest"))
    except Exception:
        prev_date = ""
        prev_net = {}

    # 近 5 个交易日（含当日）的 net 序列（升序：最早→当日）。
    # 某会员在某日未上榜（前 20 名之外）则该日留 None，前端只画真实上榜的点，
    # 不再用最早值补齐——否则补齐出来的平直线会被误读成"真的有 5 天数据"。
    net5: Dict[str, Dict[str, float]] = {}
    # 当日净持仓变化（交易所公布的当日增减）：long_chg - short_chg，
    # 与 net5 同日期对齐，供前端柱状图画「当日变化」而非持仓存量。
    net5_chg: Dict[str, Dict[str, float]] = {}
    d5_dates: List[str] = []
    try:
        d5_dates = _seat_dates_back(ex_used, variety, date_key, 5)
        # 历史缓存不足 5 天：后台异步补拉最近缺失交易日，不阻塞本次响应，
        # 下次查询即可拿到更完整的 net5（交易所接口可能有历史下限，失败静默）。
        if len(d5_dates) < 5:
            _seat_history_backfill_async(ex_used, variety, date_key)
        for dd in d5_dates:
            d_recs, _de = _seat_profile_records(ex_used, variety, dd.replace("-", ""))
            acc: Dict[str, float] = {}
            acc_chg: Dict[str, float] = {}
            for r in d_recs:
                if r.get("rank") in (999, 9999):
                    continue
                _rs = str(r.get("symbol") or "").strip().upper()
                if main_sym and _rs != main_sym:
                    continue
                for key in ("long", "short"):
                    nm = str(r.get(f"{key}_party_name") or "").strip()
                    if not nm or nm.lower() == "nan":
                        continue
                    sign = 1.0 if key == "long" else -1.0
                    acc[nm] = acc.get(nm, 0.0) + sign * _seat_num(r.get(f"{key}_open_interest"))
                    acc_chg[nm] = acc_chg.get(nm, 0.0) + sign * _seat_num(r.get(f"{key}_open_interest_chg"))
            for nm, v in acc.items():
                net5.setdefault(nm, {})[dd] = round(v, 1)
                net5_chg.setdefault(nm, {})[dd] = round(acc_chg.get(nm, 0.0), 1)
    except Exception:
        net5 = {}
        net5_chg = {}
        d5_dates = []

    for m in members:
        nm = m.get("member") or ""
        m["net_chg"] = round(float(m.get("net") or 0.0) - float(prev_net.get(nm, 0.0)), 1)
        # 按日期精确对齐：某会员某日未上榜（前 20 名之外）则该日留 None，
        # 前端只画真实上榜的点；不再用最早值补齐（补齐会造出平直线，误以为真有 5 天数据）。
        by_date = net5.get(nm) or {}
        chg_by_date = net5_chg.get(nm) or {}
        m["net5"] = [by_date.get(dd) for dd in d5_dates]
        # 当日净持仓变化序列（多增减 - 空增减），与 net5 同日期对齐，供柱状图画"当日变化"
        m["net5_chg"] = [chg_by_date.get(dd) for dd in d5_dates]
        # 该会员在近 5 个交易日里真实上榜的天数（用于"4/5日"之类标注）
        m["net5_days"] = sum(1 for dd in d5_dates if dd in by_date)

    return {
        "ok": True,
        "symbol": str(symbol),
        "resolved_symbol": f"{ex_used}.{main_sym.lower()}" if main_sym else str(symbol),
        "exchange": ex_used,
        "variety": variety,
        "date": date_key,
        "prev_date": prev_date,
        "main_contract": main_sym,
        "members": members,
        "totals": {k: round(float(v), 1) for k, v in totals.items()},
        "error": "",
        "net5_dates": d5_dates,
    }
