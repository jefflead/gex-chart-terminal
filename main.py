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
from functools import lru_cache
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional

from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from starlette.middleware.gzip import GZipMiddleware
from starlette.requests import Request
from starlette.responses import RedirectResponse

import sixdim_llm
import sixdim_score

logger = logging.getLogger("gex-terminal")


ROOT = Path(__file__).resolve().parent
WEB_UI = ROOT / "web_ui"
DATA_DIR = ROOT / "data"
SEAT_NET_DISK_CACHE_DIR = DATA_DIR / "seat_net_cache"
FAV_PATH = DATA_DIR / "favorites.json"
MAIN_POOL_PATH = DATA_DIR / "main_pool.json"
RESOLVE_CACHE_PATH = DATA_DIR / "resolve_symbol_cache.json"
SEAT_NET_PREWARM_META_PATH = DATA_DIR / "seat_net_prewarm_meta.json"

_FAV_LOCK = threading.RLock()
_MAIN_POOL_LOCK = threading.RLock()

if not logging.getLogger().handlers:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

AUTH_COOKIE_MAX_AGE_SEC = 24 * 60 * 60


def _env(name: str) -> str:
    return str(os.environ.get(name, "") or "").strip()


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


def _load_local_env() -> None:
    env_path = ROOT / ".env"
    if not env_path.exists():
        return
    try:
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = str(raw_line or "").strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            key = str(k or "").strip()
            val = str(v or "").strip().strip('"').strip("'")
            # 启动命令已显式指定的变量优先，其余由 .env 补齐
            if key:
                os.environ.setdefault(key, val)
    except Exception:
        pass


_load_local_env()

from tq_proxy import TqApi, TqAuth, configure_outbound_proxy

configure_outbound_proxy()

from indicators import (
    candles_from_ohlcv,
    compute_volume_profile_range,
    cvd_oscillator,
    open_interest_flow,
)
from symbol_resolver import resolve_main_underlying, resolve_secondary_underlying, resolve_underlying
from tq_service import SubKey, TqKlineService

try:
    from feishu_webhook import send_text as feishu_send_text, send_card as feishu_send_card
except Exception:  # pragma: no cover
    feishu_send_text = None
    feishu_send_card = None

GEX_CORE_IMPORT_ERROR: Optional[str] = None
warm_snapshot_context = None
try:
    from gex_core import fetch_snapshot, warm_snapshot_context
except Exception as exc_local:
    GEX_CORE_IMPORT_ERROR = str(exc_local)
    fetch_snapshot = None
    warm_snapshot_context = None


INTERVAL_TO_BAR_SECONDS: Dict[str, int] = {
    "1m": 60,
    "2m": 2 * 60,
    "5m": 5 * 60,
    "15m": 15 * 60,
    "30m": 30 * 60,
    "1h": 60 * 60,
    "4h": 4 * 60 * 60,
    "1d": 24 * 60 * 60,
}

BITSTAMP_INTERVAL_STEPS = {"1m": 60, "2m": 120, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400, "1d": 86400}

def _is_bitstamp(exchange: str, symbol: str) -> bool:
    return str(exchange or "").strip().upper() == "BITSTAMP" or str(symbol or "").strip().upper().startswith("BITSTAMP.")

def _bitstamp_pair(symbol: str) -> str:
    raw = str(symbol or "BTCUSD").strip().upper()
    if "." in raw:
        raw = raw.split(".", 1)[1]
    raw = raw.replace("/", "").replace("-", "")
    return raw.lower() if raw in ("BTCUSD", "BTCEUR", "BTCGBP", "ETHUSD", "ETHEUR") else "btcusd"

def _fetch_bitstamp_series(symbol: str, bar_seconds: int, limit: int) -> dict:
    step = BITSTAMP_INTERVAL_STEPS.get(next((k for k,v in INTERVAL_TO_BAR_SECONDS.items() if v == int(bar_seconds)), "1h"), 3600)
    pair = _bitstamp_pair(symbol)
    url = f"https://www.bitstamp.net/api/v2/ohlc/{pair}/?step={step}&limit={min(1000, max(50, int(limit)))}"
    req = urllib.request.Request(url, headers={"User-Agent": "gex-chart-terminal/bitstamp"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    rows = list((payload or {}).get("data", {}).get("ohlc", []) or [])
    rows.sort(key=lambda x: int(x.get("timestamp", 0)))
    t_ms=[]; o=[]; h=[]; l=[]; c=[]; v=[]
    for row in rows[-int(limit):]:
        try:
            t_ms.append(int(row["timestamp"]) * 1000); o.append(float(row["open"])); h.append(float(row["high"])); l.append(float(row["low"])); c.append(float(row["close"])); v.append(float(row.get("volume", 0)))
        except Exception:
            continue
    oi = [float("nan")] * len(c)
    candles = candles_from_ohlcv(t_ms, o, h, l, c, v, int(bar_seconds))
    _, _, osc = cvd_oscillator(candles, fast=34, slow=200)
    rel_oi, _, st, bu, bd = open_interest_flow(c, oi, basis_length=10, sensitivity=3)
    return {"t_ms": t_ms, "open": o, "high": h, "low": l, "close": c, "volume": v, "open_interest": oi, "cvd_osc": osc, "oi_flow": rel_oi, "oi_flow_state": st, "oi_flow_burst": [1 if (bool(bu[i]) or bool(bd[i])) else 0 for i in range(min(len(bu), len(bd), len(rel_oi)))]}

# 交易所持仓排名中的公司名称会随交易所略有差异。这里将常见公司后缀移除，
# 再按用户定义的两组席位归类。
RETAIL_SEAT_BROKERS = (
    "\u4e0a\u6d77\u4e1c\u65b9\u8d22\u5bcc\u671f\u8d27\u6709\u9650\u516c\u53f8",
    "\u5e73\u5b89\u671f\u8d27\u6709\u9650\u516c\u53f8",
    "\u65b9\u6b63\u4e2d\u671f\u671f\u8d27\u6709\u9650\u516c\u53f8",
)
INSTITUTION_SEAT_BROKERS = (
    "\u56fd\u6cf0\u541b\u5b89\u671f\u8d27\u6709\u9650\u516c\u53f8",
    "\u4e2d\u4fe1\u671f\u8d27\u6709\u9650\u516c\u53f8",
    "\u6c38\u5b89\u671f\u8d27\u80a1\u4efd\u6709\u9650\u516c\u53f8",
    "\u534e\u6cf0\u671f\u8d27\u6709\u9650\u516c\u53f8",
    "\u4e0a\u6d77\u4e1c\u8bc1\u671f\u8d27\u6709\u9650\u516c\u53f8",
    "\u56fd\u6295\u5b89\u4fe1\u671f\u8d27\u6709\u9650\u516c\u53f8",
    "\u4e2d\u4fe1\u5efa\u6295\u671f\u8d27\u6709\u9650\u516c\u53f8",
    "\u6d77\u901a\u671f\u8d27\u6709\u9650\u516c\u53f8",
)
_SEAT_NET_CACHE: Dict[tuple, Dict[str, object]] = {}
_SEAT_NET_LAST_SUCCESS: Dict[tuple, Dict[str, object]] = {}
_SEAT_NET_LOCK = threading.RLock()
_SEAT_NET_CACHE_TTL_SEC = 30 * 60
_SEAT_NET_FAILURE_TTL_SEC = 90
_SEAT_NET_STALE_TTL_SEC = 24 * 60 * 60
_SEAT_NET_CACHE_VERSION = 2
_SEAT_NET_MAX_LOOKBACK_DAYS = max(30, int(os.environ.get("SEAT_NET_MAX_LOOKBACK_DAYS", "180")))
SEAT_NET_PREWARM_TIME = str(os.environ.get("SEAT_NET_PREWARM_TIME", "03:00")).strip() or "03:00"
SEAT_NET_PREWARM_ENABLED = str(os.environ.get("SEAT_NET_PREWARM_ENABLED", "1")).strip().lower() not in ("0", "false", "off", "no")
SEAT_NET_PREWARM_ON_START = str(os.environ.get("SEAT_NET_PREWARM_ON_START", "1")).strip().lower() not in ("0", "false", "off", "no")
SEAT_NET_PREWARM_LIMIT = max(1, int(os.environ.get("SEAT_NET_PREWARM_LIMIT", "60")))
SEAT_NET_PREWARM_DAILY_LIMIT = max(60, min(5000, int(os.environ.get("SEAT_NET_PREWARM_DAILY_LIMIT", "240"))))
_SEAT_NET_PREWARM_THREAD: Optional[threading.Thread] = None
_SEAT_NET_PREWARM_STOP = threading.Event()
_SEAT_NET_PREWARM_RUN_LOCK = threading.Lock()
OPENVLAB_CTAMAP_URL = str(
    os.environ.get("OPENVLAB_CTAMAP_URL", "https://www.openvlab.cn/api/ctamap-all?add_overseas=true")
).strip() or "https://www.openvlab.cn/api/ctamap-all?add_overseas=true"
OPENVLAB_CTAMAP_TTL_SEC = max(10, int(os.environ.get("OPENVLAB_CTAMAP_TTL_SEC", "45")))
OPENVLAB_CTAMAP_TIMEOUT_SEC = max(2.0, float(os.environ.get("OPENVLAB_CTAMAP_TIMEOUT_SEC", "6")))
_OPENVLAB_CTAMAP_LOCK = threading.RLock()
_OPENVLAB_CTAMAP_CACHE: Dict[str, object] = {"t": 0.0, "items": None, "error": ""}
OPENVLAB_HISTORY_ATMVOL_URL = str(
    os.environ.get("OPENVLAB_HISTORY_ATMVOL_URL", "https://www.openvlab.cn/api/history-atmvol")
).strip() or "https://www.openvlab.cn/api/history-atmvol"
OPENVLAB_HISTORY_ATMVOL_TTL_SEC = max(10, int(os.environ.get("OPENVLAB_HISTORY_ATMVOL_TTL_SEC", "60")))
OPENVLAB_HISTORY_ATMVOL_1M_TTL_SEC = max(0, int(os.environ.get("OPENVLAB_HISTORY_ATMVOL_1M_TTL_SEC", "5")))
_OPENVLAB_HISTORY_ATMVOL_LOCK = threading.RLock()
_OPENVLAB_HISTORY_ATMVOL_CACHE: Dict[str, Dict[str, object]] = {}
OPENVLAB_HISTORY_SKEW_URL = str(
    os.environ.get("OPENVLAB_HISTORY_SKEW_URL", "https://www.openvlab.cn/api/history-skew")
).strip() or "https://www.openvlab.cn/api/history-skew"
OPENVLAB_HISTORY_SKEW_TTL_SEC = max(10, int(os.environ.get("OPENVLAB_HISTORY_SKEW_TTL_SEC", "60")))
OPENVLAB_HISTORY_SKEW_1M_TTL_SEC = max(0, int(os.environ.get("OPENVLAB_HISTORY_SKEW_1M_TTL_SEC", "5")))
_OPENVLAB_HISTORY_SKEW_LOCK = threading.RLock()
_OPENVLAB_HISTORY_SKEW_CACHE: Dict[str, Dict[str, object]] = {}


def _normalize_ranking_broker(name: object) -> str:
    value = str(name or "").strip().replace(" ", "")
    value = re.sub(r"[\uff08(].*?[\uff09)]", "", value)
    value = re.sub(r"^[A-Z]+(?=[\u4e00-\u9fff])", "", value)
    for suffix in ("\u6709\u9650\u8d23\u4efb\u516c\u53f8", "\u80a1\u4efd\u6709\u9650\u516c\u53f8", "\u6709\u9650\u516c\u53f8", "\u671f\u8d27\u516c\u53f8"):
        value = value.replace(suffix, "")
    return value


_SEAT_GROUP_BY_BROKER = {
    **{_normalize_ranking_broker(name): "family" for name in RETAIL_SEAT_BROKERS},
    **{_normalize_ranking_broker(name): "institution" for name in INSTITUTION_SEAT_BROKERS},
}


def _ranking_date_key(value: object) -> str:
    if hasattr(value, "strftime"):
        try:
            return value.strftime("%Y-%m-%d")
        except Exception:
            pass
    text = str(value or "").strip()
    m = re.search(r"(20\d{2})\D?(\d{2})\D?(\d{2})", text)
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else ""


def _bar_date_key(timestamp_ms: int) -> str:
    tz_cn = timezone(timedelta(hours=8))
    return datetime.fromtimestamp(float(timestamp_ms) / 1000.0, tz=tz_cn).strftime("%Y-%m-%d")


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

CHART_SYMBOL_CACHE_TTL_SEC = max(5, int(os.environ.get("CHART_SYMBOL_CACHE_TTL_SEC", "120")))
CHART_SYMBOL_DISK_CACHE_TTL_SEC = max(
    CHART_SYMBOL_CACHE_TTL_SEC,
    int(os.environ.get("CHART_SYMBOL_DISK_CACHE_TTL_SEC", "43200")),
)
CHART_SYMBOL_DISK_STALE_TTL_SEC = max(
    CHART_SYMBOL_DISK_CACHE_TTL_SEC,
    int(os.environ.get("CHART_SYMBOL_DISK_STALE_TTL_SEC", "604800")),
)
RESOLVE_MEMORY_CACHE_LIMIT = max(32, int(os.environ.get("RESOLVE_MEMORY_CACHE_LIMIT", "512")))
GEX_SNAPSHOT_CACHE_TTL_SEC = max(1, int(os.environ.get("GEX_SNAPSHOT_CACHE_TTL_SEC", "8")))
GEX_SNAPSHOT_STALE_TTL_SEC = max(GEX_SNAPSHOT_CACHE_TTL_SEC, int(os.environ.get("GEX_SNAPSHOT_STALE_TTL_SEC", "1800")))
GEX_BACKGROUND_REFRESH_SEC = max(GEX_SNAPSHOT_CACHE_TTL_SEC, int(os.environ.get("GEX_BACKGROUND_REFRESH_SEC", "3600")))
# 前端当前正在查看的品种，可用更高频率刷新（只影响 /api/gex_snapshot?active=1 的刷新触发）
GEX_ACTIVE_REFRESH_SEC = max(5, int(os.environ.get("GEX_ACTIVE_REFRESH_SEC", "120")))
GEX_BACKGROUND_ERROR_RETRY_SEC = max(
    GEX_BACKGROUND_REFRESH_SEC,
    int(os.environ.get("GEX_BACKGROUND_ERROR_RETRY_SEC", "3600")),
)
GEX_BACKGROUND_NO_OPTIONS_RECHECK_SEC = max(
    GEX_BACKGROUND_REFRESH_SEC,
    int(os.environ.get("GEX_BACKGROUND_NO_OPTIONS_RECHECK_SEC", "21600")),
)
GEX_BACKGROUND_SCAN_INTERVAL_SEC = max(5, int(os.environ.get("GEX_BACKGROUND_SCAN_INTERVAL_SEC", "15")))
GEX_BACKGROUND_BATCH_SIZE = max(1, int(os.environ.get("GEX_BACKGROUND_BATCH_SIZE", "4")))
GEX_MEMORY_HOT_LIMIT = max(0, int(os.environ.get("GEX_MEMORY_HOT_LIMIT", "24")))
GEX_DISK_RETENTION_SEC = max(
    GEX_BACKGROUND_NO_OPTIONS_RECHECK_SEC,
    int(os.environ.get("GEX_DISK_RETENTION_SEC", "172800")),
)
GEX_DISK_CACHE_DIR = DATA_DIR / "gex_snapshot_cache"
SEAT_NET_MEMORY_CACHE_LIMIT = max(8, int(os.environ.get("SEAT_NET_MEMORY_CACHE_LIMIT", "128")))
SEAT_NET_LAST_SUCCESS_LIMIT = max(8, int(os.environ.get("SEAT_NET_LAST_SUCCESS_LIMIT", "128")))

# ============ 飞书通知：GEX 墙触达监控 ============
# 默认 webhook 来自用户需求；如需替换可在 .env 里设置 FEISHU_WEBHOOK_URL 覆盖。
FEISHU_WEBHOOK_URL = _env("FEISHU_WEBHOOK_URL") or "https://open.feishu.cn/open-apis/bot/v2/hook/03b2628c-2d2b-4921-b484-3338d3c9aee8"
FEISHU_GEX_HIT_ENABLED = str(os.environ.get("FEISHU_GEX_HIT_ENABLED", "1")).strip().lower() not in ("0", "false", "off", "no")
# 仅控制是否发送飞书消息；关闭后仍保留后台 GEX 缓存/监控能力。
FEISHU_GEX_HIT_NOTIFY_ENABLED = str(os.environ.get("FEISHU_GEX_HIT_NOTIFY_ENABLED", "1")).strip().lower() not in ("0", "false", "off", "no")
# 监控轮询间隔（秒）：越小越“实时”，但订阅/解析开销越高
GEX_HIT_MONITOR_INTERVAL_SEC = max(1.0, float(os.environ.get("GEX_HIT_MONITOR_INTERVAL_SEC", "2.0")))
# 同一合约同一墙位的通知冷却（秒），避免刷屏
GEX_HIT_COOLDOWN_SEC = max(30, int(os.environ.get("GEX_HIT_COOLDOWN_SEC", "900")))
# 命中容忍：以 price_tick 为主（tick_mult * tick），若 price_tick 缺失则退化为比例容忍
GEX_HIT_TICK_MULT = max(0.1, float(os.environ.get("GEX_HIT_TICK_MULT", "1.5")))
GEX_HIT_RATIO_EPS = max(0.0, float(os.environ.get("GEX_HIT_RATIO_EPS", "0.00015")))
# 选择哪一类触达通知墙位：strongest_wall / closest_wall / strongest_call_wall / strongest_put_wall
# CP0（gamma_flip）只做图上展示，不进入飞书通知。
GEX_HIT_WALL_FIELD = str(os.environ.get("GEX_HIT_WALL_FIELD", "strongest_wall") or "strongest_wall").strip()
# 触墙只作为候选事件；IV/偏度判断波动环境，15m 量价/OI 判断入场确认。
GEX_ENTRY_FILTER_ENABLED = str(os.environ.get("GEX_ENTRY_FILTER_ENABLED", "1")).strip().lower() not in ("0", "false", "off", "no")
GEX_ENTRY_MIN_SCORE = max(0, min(100, int(os.environ.get("GEX_ENTRY_MIN_SCORE", "60"))))
GEX_ENTRY_BAR_SECONDS = max(60, int(os.environ.get("GEX_ENTRY_BAR_SECONDS", "900")))
GEX_HISTORY_MAX_AGE_SEC = max(60, int(os.environ.get("GEX_HISTORY_MAX_AGE_SEC", "7200")))
GEX_WALL_HISTORY_PATH = DATA_DIR / "gex_wall_history.sqlite"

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
_GEX_POOL_LOCK = threading.RLock()
_GEX_POOL_ITEMS: List[str] = []
_GEX_BACKGROUND_THREAD: Optional[threading.Thread] = None
_GEX_BACKGROUND_WAKE = threading.Event()
_GEX_BACKGROUND_STOP = threading.Event()
_GEX_HIT_MONITOR = None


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


def _prune_resolve_memory_cache_locked(now: Optional[float] = None) -> None:
    now2 = float(now or time.time())
    expire_before = now2 - float(CHART_SYMBOL_CACHE_TTL_SEC)
    for cache_key, entry in list(_RESOLVE_CACHE.items()):
        at = float((entry or {}).get("t") or 0.0)
        if at <= 0 or at < expire_before:
            _RESOLVE_CACHE.pop(cache_key, None)
    overflow = len(_RESOLVE_CACHE) - int(RESOLVE_MEMORY_CACHE_LIMIT)
    if overflow > 0:
        victims = sorted(
            _RESOLVE_CACHE.items(),
            key=lambda kv: float((kv[1] or {}).get("t") or 0.0),
        )[:overflow]
        for cache_key, _ in victims:
            _RESOLVE_CACHE.pop(cache_key, None)


def _parse_hhmm_to_minutes(text: str) -> Optional[int]:
    s = str(text or "").strip()
    if not s or ":" not in s:
        return None
    try:
        hh_text, mm_text = s.split(":", 1)
        hh = int(hh_text)
        mm = int(mm_text)
    except Exception:
        return None
    if hh < 0 or hh > 23 or mm < 0 or mm > 59:
        return None
    return hh * 60 + mm


def _parse_trading_windows(raw: str, fallback: List[tuple]) -> List[tuple]:
    text = str(raw or "").strip()
    if not text:
        return list(fallback)
    out: List[tuple] = []
    for part in re.split(r"[,\s;；，]+", text):
        chunk = str(part or "").strip()
        if not chunk or "-" not in chunk:
            continue
        start_text, end_text = chunk.split("-", 1)
        start_min = _parse_hhmm_to_minutes(start_text)
        end_min = _parse_hhmm_to_minutes(end_text)
        if start_min is None or end_min is None:
            continue
        out.append((start_min, end_min))
    return out or list(fallback)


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


GEX_BACKGROUND_DAY_WINDOWS = _parse_trading_windows(
    os.environ.get("GEX_BACKGROUND_DAY_WINDOWS", "09:00-11:30,13:30-15:00"),
    [(9 * 60, 11 * 60 + 30), (13 * 60 + 30, 15 * 60)],
)
GEX_BACKGROUND_NIGHT_WINDOWS = _parse_trading_windows(
    os.environ.get("GEX_BACKGROUND_NIGHT_WINDOWS", "21:00-23:59,00:00-02:30"),
    [(21 * 60, 23 * 60 + 59), (0, 2 * 60 + 30)],
)


def _bar_seconds_of_interval(interval: str) -> int:
    itv = str(interval or "").strip().lower()
    return int(INTERVAL_TO_BAR_SECONDS.get(itv) or INTERVAL_TO_BAR_SECONDS["1h"])


def _coerce_float(v) -> float:
    try:
        return float(v)
    except Exception:
        return float("nan")


def _json_safe_float(v):
    x = _coerce_float(v)
    if math.isfinite(x):
        return float(x)
    return None


def _json_safe_float_list(values):
    return [_json_safe_float(x) for x in (values or [])]


def _normalize_symbol(raw: str) -> str:
    s = str(raw or "").strip()
    if "." in s:
        ex, tail = s.split(".", 1)
        return f"{str(ex).strip().upper()}.{str(tail).strip()}"
    return s


def _normalize_pool_symbol(raw: str) -> str:
    s = str(raw or "").strip()
    if not s:
        return ""
    if "." in s:
        s = str(s.split(".", 1)[1] or "").strip()
    m = re.match(r"^[A-Za-z]+", s)
    if not m:
        return ""
    letters = str(m.group(0) or "").strip()
    if not letters:
        return ""
    return letters.upper() if any(ch.isupper() for ch in letters) else letters.lower()


def _parse_pool_symbols(text: str) -> List[str]:
    xs = [(_normalize_pool_symbol(x)) for x in re.split(r"[\s,，;；、|/]+", str(text or ""))]
    out: List[str] = []
    seen = set()
    for s in xs:
        if not s:
            continue
        k = s.upper()
        if k in seen:
            continue
        seen.add(k)
        out.append(s)
    return out


def _gex_cache_key(symbol: str, net_mode: str = "flow_weighted") -> tuple:
    return (_normalize_symbol(symbol).upper(), str(net_mode or "flow_weighted").strip().lower() or "flow_weighted")


def _error_has_no_options(err: str) -> bool:
    txt = str(err or "").strip()
    if not txt:
        return False
    return ("未查询到" in txt and "在市期权" in txt) or ("no option" in txt.lower())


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


def _looks_like_contract_code(raw: str) -> bool:
    text = str(raw or "").strip()
    if not text:
        return False
    if "." in text:
        return True
    return bool(re.match(r"^[A-Za-z]{1,4}\d{2,4}$", text))


def _load_resolve_disk_cache() -> Dict[str, Dict[str, object]]:
    try:
        if not RESOLVE_CACHE_PATH.exists():
            return {}
        raw = RESOLVE_CACHE_PATH.read_text(encoding="utf-8")
        data = json.loads(raw or "{}")
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_resolve_disk_cache(cache: Dict[str, Dict[str, object]]) -> None:
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = RESOLVE_CACHE_PATH.with_suffix(RESOLVE_CACHE_PATH.suffix + ".tmp")
        tmp.write_text(json.dumps(cache, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        tmp.replace(RESOLVE_CACHE_PATH)
    except Exception:
        pass


def _resolve_disk_cache_key(exchange: str, mode: str, raw: str) -> str:
    return f"{str(exchange or '').strip().upper()}|{str(mode or '').strip().lower()}|{str(raw or '').strip().lower()}"


def _get_resolve_cached_symbol(exchange: str, mode: str, raw: str, allow_stale: bool = False) -> str:
    cache_key = _resolve_disk_cache_key(exchange, mode, raw)
    try:
        data = _load_resolve_disk_cache()
        item = data.get(cache_key) if isinstance(data, dict) else None
        if not isinstance(item, dict):
            return ""
        t0 = float(item.get("t") or 0.0)
        symbol = str(item.get("symbol") or "").strip()
        age = max(0.0, time.time() - t0)
        ttl = CHART_SYMBOL_DISK_STALE_TTL_SEC if allow_stale else CHART_SYMBOL_DISK_CACHE_TTL_SEC
        if symbol and t0 > 0 and age <= ttl:
            return symbol
    except Exception:
        return ""
    return ""


def _set_resolve_cached_symbol(exchange: str, mode: str, raw: str, symbol: str) -> None:
    resolved = str(symbol or "").strip()
    if not resolved:
        return
    cache_key = _resolve_disk_cache_key(exchange, mode, raw)
    try:
        data = _load_resolve_disk_cache()
        data[cache_key] = {"t": time.time(), "symbol": resolved}
        _save_resolve_disk_cache(data)
    except Exception:
        pass


def _resolve_chart_symbol(symbol: str, exchange: str = "AUTO", contract_mode: str = "main") -> str:
    raw = _normalize_symbol(symbol)
    if not raw:
        raise RuntimeError("缺少合约/品种代码。可以输入完整代码如 SHFE.au2608，或输入品种代码如 au。")
    if "." in raw:
        return raw
    ex = str(exchange or "AUTO").strip().upper() or "AUTO"
    mode = str(contract_mode or "main").strip().lower() or "main"
    if mode == "main" and _looks_like_contract_code(raw):
        cached_exact = _normalize_symbol(raw)
        if "." in cached_exact:
            return cached_exact
    cache_key = (ex, mode, raw.lower())
    now = time.time()
    with _RESOLVE_CACHE_LOCK:
        _prune_resolve_memory_cache_locked(now)
        cached = _RESOLVE_CACHE.get(cache_key)
        if cached and (now - float(cached.get("t", 0.0))) <= CHART_SYMBOL_CACHE_TTL_SEC:
            resolved = str(cached.get("symbol") or "").strip()
            if resolved:
                return resolved
    cached_disk = _get_resolve_cached_symbol(ex, mode, raw, allow_stale=False)
    if cached_disk:
        with _RESOLVE_CACHE_LOCK:
            _RESOLVE_CACHE[cache_key] = {"t": now, "symbol": cached_disk}
            _prune_resolve_memory_cache_locked(now)
        return cached_disk
    try:
        if mode == "main":
            resolved = str(resolve_main_underlying(exchange_id=ex, raw=raw)).strip()
        elif mode in {"secondary", "main2", "submain"}:
            resolved = str(resolve_secondary_underlying(exchange_id=ex, raw=raw)).strip()
        else:
            resolved = str(resolve_underlying(exchange_id=ex, raw=raw, expired=False)).strip()
    except Exception:
        stale_symbol = _get_resolve_cached_symbol(ex, mode, raw, allow_stale=True)
        if stale_symbol:
            with _RESOLVE_CACHE_LOCK:
                _RESOLVE_CACHE[cache_key] = {"t": now, "symbol": stale_symbol}
                _prune_resolve_memory_cache_locked(now)
            logger.warning("resolve symbol fallback to stale disk cache: raw=%s, exchange=%s, mode=%s", raw, ex, mode)
            return stale_symbol
        raise
    with _RESOLVE_CACHE_LOCK:
        _RESOLVE_CACHE[cache_key] = {"t": now, "symbol": resolved}
        _prune_resolve_memory_cache_locked(now)
    _set_resolve_cached_symbol(ex, mode, raw, resolved)
    return resolved


def _safe_fetch_gex_snapshot(
    symbol: str,
    net_mode: str = "flow_weighted",
    force_refresh: bool = False,
    allow_stale_on_error: bool = True,
) -> Dict[str, object]:
    sym = _normalize_symbol(symbol)
    if not sym:
        return {"ok": False, "data": None, "error": "empty symbol"}
    if GEX_CORE_IMPORT_ERROR:
        return {"ok": False, "data": None, "error": f"GEX 核心能力加载失败：{GEX_CORE_IMPORT_ERROR}"}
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
        snap = fetch_snapshot(underlying=sym, net_mode=cache_key[1], remember_recent=False)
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


def _fetch_openvlab_ctamap(force_refresh: bool = False) -> Dict[str, object]:
    now = time.time()
    with _OPENVLAB_CTAMAP_LOCK:
        cached_items = _OPENVLAB_CTAMAP_CACHE.get("items")
        cached_error = str(_OPENVLAB_CTAMAP_CACHE.get("error") or "")
        cached_at = float(_OPENVLAB_CTAMAP_CACHE.get("t") or 0.0)
        if (not force_refresh) and isinstance(cached_items, list) and cached_items and (now - cached_at) <= OPENVLAB_CTAMAP_TTL_SEC:
            return {"ok": True, "items": cached_items, "error": "", "cached": True, "cached_at": cached_at}
        if (not force_refresh) and cached_error and (now - cached_at) <= min(15, OPENVLAB_CTAMAP_TTL_SEC):
            return {
                "ok": False,
                "items": cached_items if isinstance(cached_items, list) else None,
                "error": cached_error,
                "cached": True,
                "cached_at": cached_at,
            }
    req = urllib.request.Request(
        OPENVLAB_CTAMAP_URL,
        headers={
            "Accept": "application/json",
            "User-Agent": "gex-chart-terminal/openvlab-iv-skew",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=float(OPENVLAB_CTAMAP_TIMEOUT_SEC)) as resp:
            raw = resp.read()
            text = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
        payload = json.loads(text or "{}")
        items = payload.get("result")
        if not isinstance(items, list):
            raise RuntimeError("OpenVLab 返回格式异常：缺少 result 列表")
        with _OPENVLAB_CTAMAP_LOCK:
            _OPENVLAB_CTAMAP_CACHE["t"] = now
            _OPENVLAB_CTAMAP_CACHE["items"] = items
            _OPENVLAB_CTAMAP_CACHE["error"] = ""
        return {"ok": True, "items": items, "error": "", "cached": False, "cached_at": now}
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read().decode("utf-8", errors="replace")
        except Exception:
            body = ""
        err = f"OpenVLab HTTP {getattr(exc, 'code', '')}: {body or str(exc)}"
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


def _safe_float(v) -> Optional[float]:
    try:
        x = float(v)
        if math.isfinite(x):
            return x
    except Exception:
        return None
    return None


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
    if requested == 2:
        return 1
    if requested == 240:
        return 60
    return requested


def _openvlab_source_resolution_param(interval: str) -> str:
    if str(interval or "").strip().lower() == "1d":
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


def _fetch_openvlab_atmvol_history(symbol: str, interval: str, from_sec: int, to_sec: int) -> Dict[str, object]:
    history_symbol = _openvlab_history_symbol(symbol)
    resolution = _interval_to_resolution_minutes(interval)
    source_resolution = _openvlab_source_resolution_minutes(interval)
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
    req = urllib.request.Request(
        f"{OPENVLAB_HISTORY_ATMVOL_URL}?{params}",
        headers={
            "Accept": "application/json",
            "User-Agent": "gex-chart-terminal/openvlab-atmvol-history",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=float(OPENVLAB_CTAMAP_TIMEOUT_SEC)) as resp:
            raw = resp.read()
            text = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
        payload = json.loads(text or "{}")
        data = payload.get("result", {}).get("data")
        if not isinstance(data, list):
            raise RuntimeError("OpenVLab 历史隐波返回格式异常")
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
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read().decode("utf-8", errors="replace")
        except Exception:
            body = ""
        err = f"OpenVLab ATMVOL HTTP {getattr(exc, 'code', '')}: {body or str(exc)}"
    except Exception as exc:
        err = f"OpenVLab ATMVOL 拉取失败：{exc}"
    return {"ok": False, "symbol": history_symbol, "resolution": resolution, "points": [], "error": err}


def _fetch_openvlab_skew_history(symbol: str, interval: str, from_sec: int, to_sec: int) -> Dict[str, object]:
    history_symbol = _openvlab_history_symbol(symbol)
    resolution = _interval_to_resolution_minutes(interval)
    source_resolution = _openvlab_source_resolution_minutes(interval)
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
    req = urllib.request.Request(
        f"{OPENVLAB_HISTORY_SKEW_URL}?{params}",
        headers={
            "Accept": "application/json",
            "User-Agent": "gex-chart-terminal/openvlab-skew-history",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=float(OPENVLAB_CTAMAP_TIMEOUT_SEC)) as resp:
            raw = resp.read()
            text = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
        payload = json.loads(text or "{}")
        data = payload.get("result", {}).get("data")
        if not isinstance(data, list):
            raise RuntimeError("OpenVLab 历史偏度返回格式异常")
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
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read().decode("utf-8", errors="replace")
        except Exception:
            body = ""
        err = f"OpenVLab SKEW HTTP {getattr(exc, 'code', '')}: {body or str(exc)}"
    except Exception as exc:
        err = f"OpenVLab SKEW 拉取失败：{exc}"
    return {"ok": False, "symbol": history_symbol, "resolution": resolution, "points": [], "error": err}


def _match_openvlab_option_metrics(resolved_symbol: str) -> Dict[str, object]:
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


def _schedule_gex_snapshot_warm(symbol: str, net_mode: str = "flow_weighted", force_refresh: bool = False) -> None:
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
            _safe_fetch_gex_snapshot(sym, net_mode=cache_key[1], force_refresh=force_refresh, allow_stale_on_error=True)
        finally:
            with _GEX_WARMING_LOCK:
                _GEX_WARMING.pop(cache_key, None)

    threading.Thread(target=_runner, name=f"gex-warm-{cache_key[0]}", daemon=True).start()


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


def _minute_of_day(dt: datetime) -> int:
    return dt.hour * 60 + dt.minute


def _minute_in_windows(minute_of_day: int, windows: List[tuple]) -> bool:
    for start_min, end_min in windows:
        if start_min <= end_min and start_min <= minute_of_day <= end_min:
            return True
        if start_min > end_min and (minute_of_day >= start_min or minute_of_day <= end_min):
            return True
    return False


def _split_night_windows(windows: List[tuple]) -> tuple[List[tuple], List[tuple]]:
    evening_windows: List[tuple] = []
    early_morning_windows: List[tuple] = []
    for start_min, end_min in windows:
        if start_min > end_min:
            evening_windows.append((start_min, 23 * 60 + 59))
            early_morning_windows.append((0, end_min))
            continue
        if start_min >= 12 * 60:
            evening_windows.append((start_min, end_min))
        else:
            early_morning_windows.append((start_min, end_min))
    return evening_windows, early_morning_windows


def _is_gex_background_trading_time(now: Optional[datetime] = None) -> bool:
    dt = now or datetime.now()
    weekday = dt.weekday()
    minute_of_day = _minute_of_day(dt)
    night_evening_windows, night_early_morning_windows = _split_night_windows(GEX_BACKGROUND_NIGHT_WINDOWS)
    if weekday <= 4 and _minute_in_windows(minute_of_day, GEX_BACKGROUND_DAY_WINDOWS):
        return True
    if weekday <= 4 and _minute_in_windows(minute_of_day, night_evening_windows):
        return True
    if weekday >= 1 and weekday <= 5 and _minute_in_windows(minute_of_day, night_early_morning_windows):
        return True
    return False


def _seconds_until_next_gex_trading_window(now: Optional[datetime] = None) -> int:
    dt = (now or datetime.now()).replace(microsecond=0)
    if _is_gex_background_trading_time(dt):
        return 0
    probe = dt
    for _ in range(7 * 24 * 60):
        probe = probe + timedelta(minutes=1)
        if _is_gex_background_trading_time(probe):
            return max(1, int((probe - dt).total_seconds()))
    return GEX_BACKGROUND_SCAN_INTERVAL_SEC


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


def _schedule_series_prewarm(
    symbol: str,
    exchange: str = "AUTO",
    contract_mode: str = "main",
    interval: str = "1h",
) -> None:
    raw = _normalize_symbol(symbol)
    if not raw:
        return
    ex = str(exchange or "AUTO").strip().upper() or "AUTO"
    mode = str(contract_mode or "main").strip().lower() or "main"
    itv = str(interval or "1h").strip().lower() or "1h"
    cache_key = (raw.upper(), ex, mode, itv)
    now = time.time()
    with _SERIES_WARMING_LOCK:
        warming_at = float(_SERIES_WARMING.get(cache_key) or 0.0)
        if warming_at and (now - warming_at) <= 45:
            return
        _SERIES_WARMING[cache_key] = now

    def _runner():
        try:
            resolved = _resolve_chart_symbol(raw, exchange=ex, contract_mode=mode)
            svc.ensure(resolved, _bar_seconds_of_interval(itv), data_length=500)
        except Exception:
            pass
        finally:
            with _SERIES_WARMING_LOCK:
                _SERIES_WARMING.pop(cache_key, None)

    threading.Thread(target=_runner, name=f"series-warm-{raw}", daemon=True).start()


def _resolve_prewarm_symbols(
    symbol: str,
    exchange: str = "AUTO",
    contract_mode: str = "main",
    warm_secondary: bool = False,
) -> List[str]:
    resolved_primary = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
    out: List[str] = []
    seen = set()
    for sym in [resolved_primary]:
        norm = _normalize_symbol(sym)
        key = norm.upper()
        if not norm or key in seen:
            continue
        seen.add(key)
        out.append(norm)
    mode = str(contract_mode or "main").strip().lower() or "main"
    if warm_secondary and mode == "main":
        try:
            resolved_secondary = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode="secondary")
        except Exception:
            resolved_secondary = ""
        norm = _normalize_symbol(resolved_secondary)
        key = norm.upper()
        if norm and key not in seen:
            seen.add(key)
            out.append(norm)
    return out


def _median_finite(values) -> Optional[float]:
    xs = sorted(float(x) for x in (values or []) if math.isfinite(_coerce_float(x)))
    if not xs:
        return None
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2.0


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
        for ws in xs:
            try:
                await ws.send_json(payload)
            except Exception:
                await self.remove(key, ws)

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


@asynccontextmanager
async def lifespan(_: FastAPI):
    _bootstrap_main_pool_from_disk()
    _start_gex_background_thread()
    _start_gex_hit_monitor()
    _sixdim_cache_load()
    _start_sixdim_auto_thread()
    # 启动 ws 推送循环（K 线增量推送），否则前端订阅后收不到实时更新
    await hub.start()
    # 自选品种先订阅日线让行情连接就绪，再解析合约预热 GEX
    try:
        threading.Thread(
            target=_sixdim_warm_series,
            args=(list(_load_favorites()),),
            name="sixdim-series-prewarm",
            daemon=True,
        ).start()
    except Exception:
        pass
    # 后端完全启动后再预热主力池，避免与启动初始化抢天勤连接
    threading.Thread(
        target=lambda: (
            time.sleep(45),
            _sixdim_warm_series(list(_load_main_pool())),
        ),
        name="sixdim-pool-prewarm",
        daemon=True,
    ).start()
    yield
    await hub.stop()
    _stop_sixdim_auto_thread()
    _stop_gex_background_thread()
    _stop_gex_hit_monitor()
    _SEAT_RANKING_SERVICE.close()
    svc.close()


app = FastAPI(lifespan=lifespan)
# /api/series 等接口返回的 JSON 体积较大，开启 gzip 可显著减少传输时间
app.add_middleware(GZipMiddleware, minimum_size=1024)


@app.middleware("http")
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


@app.get("/")
def home():
    p = WEB_UI / "index.html"
    if p.exists():
        return FileResponse(str(p))
    return HTMLResponse("<h1>missing web_ui/index.html</h1>", status_code=404)


@app.get("/order_flow.js")
def order_flow_script():
    p = WEB_UI / "order_flow.js"
    if p.exists():
        return FileResponse(str(p), media_type="application/javascript")
    return HTMLResponse("// missing web_ui/order_flow.js", status_code=404, media_type="application/javascript")


@app.get("/vwap_stdev.js")
def vwap_stdev_script():
    p = WEB_UI / "vwap_stdev.js"
    if p.exists():
        return FileResponse(str(p), media_type="application/javascript")
    return HTMLResponse("// missing web_ui/vwap_stdev.js", status_code=404, media_type="application/javascript")


@app.get("/login")
def login_page():
    p = WEB_UI / "login.html"
    if p.exists():
        return FileResponse(str(p))
    return HTMLResponse("<h1>missing web_ui/login.html</h1>", status_code=404)


@app.post("/api/login")
async def api_login(payload: dict):
    expected = _env("APP_PASSWORD")
    if not expected:
        return JSONResponse({"ok": True})
    pwd = str((payload or {}).get("password") or "")
    if pwd != expected:
        return JSONResponse({"ok": False, "error": "密码错误"}, status_code=401)
    resp = JSONResponse({"ok": True})
    resp.set_cookie(
        "gex_auth",
        _auth_token(),
        max_age=AUTH_COOKIE_MAX_AGE_SEC,
        httponly=True,
        samesite="lax",
    )
    return resp


@app.post("/api/logout")
def api_logout():
    resp = JSONResponse({"ok": True})
    resp.delete_cookie("gex_auth")
    return resp


@app.get("/healthz")
def healthz():
    return {"ok": True}


def _series_from_klines(klines, limit: int):
    try:
        df = klines.tail(int(limit))
    except Exception:
        df = klines
    t_ms: List[int] = []
    o: List[float] = []
    h: List[float] = []
    l: List[float] = []
    c: List[float] = []
    v: List[float] = []
    oi: List[float] = []
    for _, row in df.iterrows():
        dt = row.get("datetime")
        tm = None
        try:
            x = int(dt)
            tm = x // 1_000_000 if x > 10_000_000_000_000 else (x if x > 10_000_000_000 else x * 1000)
        except Exception:
            tm = None
        oo = _coerce_float(row.get("open"))
        hh = _coerce_float(row.get("high"))
        ll = _coerce_float(row.get("low"))
        cc = _coerce_float(row.get("close"))
        vv = _coerce_float(row.get("volume"))
        oiv = _coerce_float(
            row.get("open_interest")
            if row.get("open_interest") is not None
            else (row.get("open_oi") if row.get("open_oi") is not None else row.get("oi"))
        )
        if tm is None or tm <= 0:
            continue
        if not (math.isfinite(oo) and math.isfinite(hh) and math.isfinite(ll) and math.isfinite(cc) and math.isfinite(vv)):
            continue
        t_ms.append(int(tm))
        o.append(float(oo))
        h.append(float(hh))
        l.append(float(ll))
        c.append(float(cc))
        v.append(float(vv))
        oi.append(float(oiv) if math.isfinite(oiv) else float("nan"))
    return t_ms, o, h, l, c, v, oi


def _aggregate_ohlcv_series(
    t_ms: List[int],
    o: List[float],
    h: List[float],
    l: List[float],
    c: List[float],
    v: List[float],
    oi: List[float],
    source_bar_seconds: int,
    target_bar_seconds: int,
):
    src = max(1, int(source_bar_seconds or 1))
    dst = max(src, int(target_bar_seconds or src))
    if dst <= src or dst % src != 0:
        return t_ms, o, h, l, c, v, oi
    n = min(len(t_ms or []), len(o or []), len(h or []), len(l or []), len(c or []), len(v or []), len(oi or []))
    bucket_ms = int(dst * 1000)
    buckets: Dict[int, Dict[str, float]] = {}
    order: List[int] = []
    for i in range(n):
        tm = int(t_ms[i])
        oo = _coerce_float(o[i])
        hh = _coerce_float(h[i])
        ll = _coerce_float(l[i])
        cc = _coerce_float(c[i])
        vv = _coerce_float(v[i])
        oiv = _coerce_float(oi[i])
        if tm <= 0 or not (math.isfinite(oo) and math.isfinite(hh) and math.isfinite(ll) and math.isfinite(cc) and math.isfinite(vv)):
            continue
        bucket = (tm // bucket_ms) * bucket_ms
        cur = buckets.get(bucket)
        if cur is None:
            buckets[bucket] = {
                "time": float(bucket),
                "open": float(oo),
                "high": float(hh),
                "low": float(ll),
                "close": float(cc),
                "volume": float(vv),
                "open_interest": float(oiv) if math.isfinite(oiv) else float("nan"),
            }
            order.append(bucket)
            continue
        cur["high"] = max(float(cur["high"]), float(hh))
        cur["low"] = min(float(cur["low"]), float(ll))
        cur["close"] = float(cc)
        cur["volume"] = float(cur["volume"]) + float(vv)
        cur["open_interest"] = float(oiv) if math.isfinite(oiv) else float("nan")
    out_t: List[int] = []
    out_o: List[float] = []
    out_h: List[float] = []
    out_l: List[float] = []
    out_c: List[float] = []
    out_v: List[float] = []
    out_oi: List[float] = []
    for key in order:
        item = buckets.get(key) or {}
        out_t.append(int(item.get("time") or key))
        out_o.append(float(item.get("open")))
        out_h.append(float(item.get("high")))
        out_l.append(float(item.get("low")))
        out_c.append(float(item.get("close")))
        out_v.append(float(item.get("volume")))
        out_oi.append(float(item.get("open_interest", float("nan"))))
    return out_t, out_o, out_h, out_l, out_c, out_v, out_oi


def compute_series(
    svc0: TqKlineService,
    symbol: str,
    bar_seconds: int,
    limit: int = 2000,
    exchange: str = "AUTO",
    contract_mode: str = "main",
    include_gex: bool = True,
) -> dict:
    if _is_bitstamp(exchange, symbol):
        series = _fetch_bitstamp_series(symbol, int(bar_seconds), int(limit))
        return {"ok": True, "params": {"requested_symbol": str(symbol), "symbol": f"BITSTAMP.{_bitstamp_pair(symbol).upper()}", "exchange": "BITSTAMP", "contract_mode": "exact", "bar_seconds": int(bar_seconds), "price_tick": 0.01, "volume_multiple": 1.0}, "series": {k: (_json_safe_float_list(v) if k not in ("t_ms", "oi_flow_state", "oi_flow_burst") else v) for k,v in series.items()}, "gex": None, "gex_error": "Bitstamp does not provide options GEX"}
    resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
    limit2 = max(50, min(5000, int(limit)))
    target_bar_seconds = int(bar_seconds)
    source_bar_seconds = INTERVAL_TO_BAR_SECONDS["1m"] if target_bar_seconds == INTERVAL_TO_BAR_SECONDS["2m"] else target_bar_seconds
    source_limit = limit2 * 2 + 40 if source_bar_seconds != target_bar_seconds else limit2 + 20
    # 订阅 K 线时只拉取必要长度，避免 1d 下默认 2000 根导致首屏等待过久/超时
    # (ws/HTTP 请求同时到来时会放大该问题)。2m 使用 1m 本地合成，规避部分品种 120s 历史过短。
    klines, quote = svc0.ensure(resolved_symbol, source_bar_seconds, data_length=min(5000, max(120, source_limit)))
    t_ms: List[int] = []
    o: List[float] = []
    h: List[float] = []
    l: List[float] = []
    c: List[float] = []
    v: List[float] = []
    oi: List[float] = []
    osc: List[float] = []
    n = 0
    # 数据不足时只做少量快速重试，剩余缺口交给 WS 增量补齐，避免首屏被 sleep 拖长
    for _ in range(4):
        raw_limit = source_limit if source_bar_seconds != target_bar_seconds else limit2
        t_ms, o, h, l, c, v, oi = _series_from_klines(klines, raw_limit)
        if source_bar_seconds != target_bar_seconds:
            t_ms, o, h, l, c, v, oi = _aggregate_ohlcv_series(t_ms, o, h, l, c, v, oi, source_bar_seconds, target_bar_seconds)
            t_ms, o, h, l, c, v, oi = t_ms[-limit2:], o[-limit2:], h[-limit2:], l[-limit2:], c[-limit2:], v[-limit2:], oi[-limit2:]
        candles = candles_from_ohlcv(t_ms, o, h, l, c, v, target_bar_seconds)
        _, _, osc = cvd_oscillator(candles, fast=34, slow=200)
        n = min(len(t_ms), len(o), len(h), len(l), len(c), len(v), len(oi), len(osc))
        if n >= 30:
            break
        time.sleep(0.15)
    t_ms = t_ms[-n:]
    o = o[-n:]
    h = h[-n:]
    l = l[-n:]
    c = c[-n:]
    v = v[-n:]
    oi = oi[-n:]
    osc = osc[-n:]
    tick = _coerce_float(getattr(quote, "price_tick", None))
    if not math.isfinite(tick) or tick <= 0:
        tick = 0.0
    volume_multiple = _coerce_float(getattr(quote, "volume_multiple", None))
    if not math.isfinite(volume_multiple) or volume_multiple <= 0:
        volume_multiple = 0.0
    gex_payload = {"ok": False, "data": None, "error": ""}
    if include_gex:
        # 六维算分优先复用后台预热的 GEX 快照，缺失时再实时解析
        warmed = _sixdim_gex_snapshot(resolved_symbol)
        if warmed is not None:
            gex_payload = {"ok": True, "data": warmed, "error": ""}
        else:
            gex_payload = _safe_fetch_gex_snapshot(resolved_symbol)
            if gex_payload.get("ok"):
                _SIXDIM_GEX_WARMED[str(resolved_symbol or "").upper()] = time.time()
    return {
        "ok": True,
        "params": {
            "requested_symbol": str(symbol),
            "symbol": str(resolved_symbol),
            "exchange": str(exchange or "AUTO").strip().upper() or "AUTO",
            "contract_mode": str(contract_mode or "main").strip().lower() or "main",
            "bar_seconds": int(bar_seconds),
            "price_tick": float(tick),
            "volume_multiple": float(volume_multiple),
        },
        "series": {
            "t_ms": t_ms,
            "open": _json_safe_float_list(o),
            "high": _json_safe_float_list(h),
            "low": _json_safe_float_list(l),
            "close": _json_safe_float_list(c),
            "volume": _json_safe_float_list(v),
            "open_interest": _json_safe_float_list(oi),
            "cvd_osc": _json_safe_float_list(osc),
        },
        "gex": gex_payload.get("data"),
        "gex_error": gex_payload.get("error") or "",
    }


def _profile_time_range_ms(candles, lookback_days: int) -> Optional[Dict[str, int]]:
    xs = list(candles or [])
    if not xs:
        return None
    end_ms = int(xs[-1].close_time_ms)
    if end_ms <= 0:
        return None
    d = max(1, min(int(lookback_days), 365))
    start_ms = int(end_ms - d * 86400000 + 1)
    return {"start_ms": start_ms, "end_ms": end_ms}


SERIES_CACHE_TTL_SEC = max(1.0, float(os.environ.get("SERIES_CACHE_TTL_SEC", "10") or 10))
_SERIES_CACHE: Dict[tuple, Dict[str, object]] = {}
_SERIES_CACHE_LOCK = threading.RLock()
_SERIES_CACHE_MAX = 128


def _series_cache_get(key: tuple) -> Optional[Dict[str, object]]:
    with _SERIES_CACHE_LOCK:
        entry = _SERIES_CACHE.get(key)
        if not entry:
            return None
        if (time.time() - float(entry.get("t") or 0.0)) > SERIES_CACHE_TTL_SEC:
            return None
        payload = entry.get("payload")
        return payload if isinstance(payload, dict) else None


def _series_cache_put(key: tuple, payload: Dict[str, object]) -> None:
    with _SERIES_CACHE_LOCK:
        _SERIES_CACHE[key] = {"t": time.time(), "payload": payload}
        if len(_SERIES_CACHE) > _SERIES_CACHE_MAX:
            for stale_key in sorted(_SERIES_CACHE, key=lambda k: float(_SERIES_CACHE[k].get("t") or 0.0))[:_SERIES_CACHE_MAX // 2]:
                _SERIES_CACHE.pop(stale_key, None)


@app.get("/api/series")
def api_series(
    symbol: str = Query(default="au"),
    interval: str = Query(default="1h"),
    limit: int = Query(default=1200, ge=50, le=5000),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    include_gex: int = Query(default=0),
):
    bar_seconds = _bar_seconds_of_interval(interval)
    try:
        # 同一合约/周期的短时间重复切换直接命中缓存，避免重复解析与指标计算
        if _is_bitstamp(exchange, symbol):
            cache_key = (f"BITSTAMP.{_bitstamp_pair(symbol).upper()}", int(bar_seconds), int(limit), int(include_gex) != 0)
        else:
            resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
            cache_key = (str(resolved_symbol).upper(), int(bar_seconds), int(limit), int(include_gex) != 0)
        cached = _series_cache_get(cache_key)
        if cached is not None:
            return JSONResponse(cached)
        data = compute_series(
            svc,
            symbol,
            bar_seconds,
            limit=limit,
            exchange=exchange,
            contract_mode=contract_mode,
            include_gex=(int(include_gex) != 0),
        )
        if isinstance(data, dict) and data.get("ok"):
            _series_cache_put(cache_key, data)
        return JSONResponse(data)
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


SIXDIM_CACHE_TTL_SEC = float(os.environ.get("SIXDIM_CACHE_TTL_SEC", "600") or 600)
SIXDIM_CACHE_PATH = DATA_DIR / "sixdim_cache.json"
_SIXDIM_CACHE: Dict[str, Dict[str, object]] = {}
_SIXDIM_CACHE_LOCK = threading.RLock()
_SIXDIM_CACHE_SAVE_LOCK = threading.Lock()


def _sixdim_cache_load() -> None:
    """启动时从磁盘恢复评分缓存，便于重启后立即展示。"""
    try:
        if not SIXDIM_CACHE_PATH.exists():
            return
        raw = json.loads(SIXDIM_CACHE_PATH.read_text(encoding="utf-8"))
        items = raw.get("items") if isinstance(raw, dict) else None
        if not isinstance(items, dict):
            return
        with _SIXDIM_CACHE_LOCK:
            for key, item in items.items():
                if not isinstance(item, dict):
                    continue
                payload = item.get("payload")
                if not isinstance(payload, dict) or not payload.get("ok"):
                    continue
                _SIXDIM_CACHE[str(key)] = {"t": float(item.get("t") or 0.0), "payload": payload}
        logger.info("sixdim cache loaded: %d entries", len(_SIXDIM_CACHE))
    except Exception as exc:
        logger.info("sixdim cache load failed: %s", exc)


def _sixdim_cache_save() -> None:
    """把评分缓存写回磁盘（后台线程调用，失败静默）。"""
    try:
        with _SIXDIM_CACHE_LOCK:
            items = {k: dict(v) for k, v in _SIXDIM_CACHE.items()}
        if not items:
            return
        with _SIXDIM_CACHE_SAVE_LOCK:
            SIXDIM_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
            tmp = SIXDIM_CACHE_PATH.with_suffix(".tmp")
            tmp.write_text(json.dumps({"items": items}, ensure_ascii=False), encoding="utf-8")
            tmp.replace(SIXDIM_CACHE_PATH)
    except Exception as exc:
        logger.info("sixdim cache save failed: %s", exc)


# 复用 opvlab 的 OpenVLab 公共接口（与 openvlab_client/base.py 的 BASE_URL 一致）
SIXDIM_OPENVLAB_BASE_URL = str(
    os.environ.get("SIXDIM_OPENVLAB_BASE_URL", "https://api.openvlab.cn/public-api/v1")
).strip() or "https://api.openvlab.cn/public-api/v1"
SIXDIM_OPENVLAB_TERM_URL = f"{SIXDIM_OPENVLAB_BASE_URL.rstrip('/')}/futures/term-structures"
SIXDIM_OPENVLAB_WAREHOUSE_URL = f"{SIXDIM_OPENVLAB_BASE_URL.rstrip('/')}/futures/warehouse/daily"
SIXDIM_OPENVLAB_WAREHOUSE_HISTORY_ALL_URL = f"{SIXDIM_OPENVLAB_BASE_URL.rstrip('/')}/futures/warehouse/history-all"
SIXDIM_EXT_TTL_SEC = max(60, int(os.environ.get("SIXDIM_EXT_TTL_SEC", "1800")))
# OpenVLab 公共接口有每日额度，命中 429 后要冷却一段时间再试，否则会一直撞额度。
SIXDIM_EXT_COOLDOWN_SEC = max(60, int(os.environ.get("SIXDIM_EXT_COOLDOWN_SEC", "1800")))
SIXDIM_EXT_TIMEOUT_SEC = max(3.0, float(os.environ.get("SIXDIM_EXT_TIMEOUT_SEC", "8")))
# 外部数据拉取失败后的重试冷却，避免批量算分时反复请求拖慢行情线程
SIXDIM_EXT_RETRY_SEC = max(30, int(os.environ.get("SIXDIM_EXT_RETRY_SEC", "300")))
# 六维评分的期限结构/仓单/席位查询放到线程池并发执行（tqsdk 的 K 线订阅不在此池内）
_SIXDIM_CTX_POOL = ThreadPoolExecutor(max_workers=max(2, int(os.environ.get("SIXDIM_CTX_WORKERS", "6"))), thread_name_prefix="sixdim-ctx")
# 单个品种等待外部上下文（期限结构/仓单/席位）的上限，超时就先出分，缺失维度按剩余权重归一化
SIXDIM_CTX_WAIT_SEC = max(1.0, float(os.environ.get("SIXDIM_CTX_WAIT_SEC", "6")))
# 后台预热等待 GEX 期权链解析的上限（单个品种约 20 秒）
GEX_WARM_WAIT_SEC = max(5.0, float(os.environ.get("GEX_WARM_WAIT_SEC", "45")))
# 六维算分复用的 GEX 快照有效期（后台预热 → 逐品种算分之间的间隔）
SIXDIM_GEX_WARMED_TTL_SEC = max(60, int(os.environ.get("SIXDIM_GEX_WARMED_TTL_SEC", "900")))
SIXDIM_GEX_WARM_BATCH = max(1, int(os.environ.get("SIXDIM_GEX_WARM_BATCH", "4")))
_SIXDIM_GEX_WARMED: Dict[str, float] = {}
_SIXDIM_GEX_TASKS: set = set()
_SIXDIM_GEX_TASK_LOCK = threading.RLock()
# GEX 预热单独用一个小线程池，避免把上下文预热的槽位占满
_SIXDIM_GEX_POOL = ThreadPoolExecutor(max_workers=max(1, int(os.environ.get("SIXDIM_GEX_WORKERS", "3"))), thread_name_prefix="sixdim-gex")

_TERM_STRUCTURE_LOCK = threading.RLock()
_TERM_STRUCTURE_CACHE: Dict[str, Dict[str, object]] = {}  # product -> {"t": epoch, "value": dict|None}
_WAREHOUSE_LOCK = threading.RLock()
_WAREHOUSE_CACHE: Dict[str, object] = {"t": 0.0, "items": None}
# OpenVLab 额度冷却：网址 -> 冷却截止时间戳
_SIXDIM_EXT_COOLDOWN: Dict[str, float] = {}


def _sixdim_openvlab_token() -> str:
    """OpenVLab 公共接口鉴权：项目环境优先，其次复用 opvlab 的 OpenAI/API 密钥配置。"""
    for name in ("SIXDIM_OPENVLAB_API_KEY", "OPENVLAB_API_KEY"):
        val = _env(name)
        if val:
            return val
    for name in ("OPENVLAB_LLM_API_KEY",):
        val = sixdim_llm.env_value(name)
        if val:
            return val
    return ""


def _sixdim_openvlab_request(path: str, payload: Optional[Dict[str, object]] = None, timeout: Optional[float] = None):
    token = _sixdim_openvlab_token()
    if not token:
        raise RuntimeError("缺少 OpenVLab API Key")
    if _SIXDIM_EXT_COOLDOWN.get(path, 0.0) > time.time():
        raise RuntimeError("OpenVLab 额度冷却中")
    headers = {
        "Accept": "application/json",
        "User-Agent": "gex-chart-terminal/sixdim",
        "Authorization": f"Bearer {token}",
    }
    data = None
    if payload is None:
        req = urllib.request.Request(path, headers=headers, method="GET")
    else:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
        req = urllib.request.Request(path, headers=headers, data=data, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout or SIXDIM_EXT_TIMEOUT_SEC) as resp:
            body = json.loads(resp.read().decode("utf-8", errors="replace") or "{}")
    except urllib.error.HTTPError as exc:
        if exc.code == 429:
            _SIXDIM_EXT_COOLDOWN[path] = time.time() + SIXDIM_EXT_COOLDOWN_SEC
        raise
    if not isinstance(body, dict):
        return None
    if body.get("error"):
        err = body.get("error")
        if isinstance(err, dict) and "quota" in str(err.get("code") or ""):
            _SIXDIM_EXT_COOLDOWN[path] = time.time() + SIXDIM_EXT_COOLDOWN_SEC
        raise RuntimeError(str(err)[:200])
    return body.get("data")


def _openvlab_term_structure(product: str) -> Optional[Dict[str, object]]:
    """从 OpenVLab 拉取该品种的期限结构（全市场返回，按品种切片）。"""
    key = str(product or "").strip().upper()
    if not key:
        return None
    now = time.time()
    with _TERM_STRUCTURE_LOCK:
        cached = _TERM_STRUCTURE_CACHE.get(key)
        if cached and (now - float(cached.get("t") or 0.0)) <= SIXDIM_EXT_TTL_SEC:
            value = cached.get("value")
            return dict(value) if isinstance(value, dict) else None
    url = f"{SIXDIM_OPENVLAB_TERM_URL}?add_overseas=false"
    value: Optional[Dict[str, object]] = None
    try:
        data = _sixdim_openvlab_request(url)
        exps = None
        if isinstance(data, dict):
            if isinstance(data.get(key), dict):
                exps = (data.get(key) or {}).get("exps")
            elif isinstance(data.get("exps"), dict):
                exps = data.get("exps")
        if isinstance(exps, dict) and exps:
            value = {"product": key, "exps": exps}
    except Exception:
        value = None
    with _TERM_STRUCTURE_LOCK:
        # 失败时不要缓存空结果，下一次仍可重试
        if value is not None:
            _TERM_STRUCTURE_CACHE[key] = {"t": now, "value": value}
            if len(_TERM_STRUCTURE_CACHE) > 64:
                for k in sorted(_TERM_STRUCTURE_CACHE, key=lambda x: float(_TERM_STRUCTURE_CACHE[x].get("t") or 0.0))[:32]:
                    _TERM_STRUCTURE_CACHE.pop(k, None)
    return dict(value) if value else None


def _openvlab_warehouse_daily() -> Optional[List[Dict[str, object]]]:
    with _WAREHOUSE_LOCK:
        cached_items = _WAREHOUSE_CACHE.get("items")
        if isinstance(cached_items, list) and cached_items and (time.time() - float(_WAREHOUSE_CACHE.get("t") or 0.0)) <= SIXDIM_EXT_TTL_SEC:
            return cached_items
    items: Optional[List[Dict[str, object]]] = None
    try:
        data = _sixdim_openvlab_request(SIXDIM_OPENVLAB_WAREHOUSE_URL, {"date": None})
        if isinstance(data, list):
            items = data
    except Exception:
        items = None
    if isinstance(items, list) and items:
        with _WAREHOUSE_LOCK:
            _WAREHOUSE_CACHE["t"] = time.time()
            _WAREHOUSE_CACHE["items"] = items
    return items


def _sixdim_warehouse_series(product: str) -> Optional[List[float]]:
    """该品种的仓单历史数值序列（按年分桶，与 opvlab `_warehouse_block` 一致）。"""
    key = str(product or "").strip().upper()
    if not key:
        return None
    now = time.time()
    with _WAREHOUSE_LOCK:
        all_products = _WAREHOUSE_CACHE.get("all_products")
        if not isinstance(all_products, dict) or not all_products or (now - float(_WAREHOUSE_CACHE.get("all_t") or 0.0)) > SIXDIM_EXT_TTL_SEC:
            all_products = None
        fetched_recently = (now - float(_WAREHOUSE_CACHE.get("all_t") or 0.0)) <= SIXDIM_EXT_RETRY_SEC
    if all_products is None and fetched_recently:
        return _openvlab_warehouse_daily_for_product(key)
    if all_products is None:
        try:
            data = _sixdim_openvlab_request(SIXDIM_OPENVLAB_WAREHOUSE_HISTORY_ALL_URL, timeout=8.0)
        except Exception:
            data = None
        all_products = data.get("products") if isinstance(data, dict) else data
        if isinstance(data, dict) and isinstance(data.get("asof"), str) and data.get("asof"):
            with _WAREHOUSE_LOCK:
                _WAREHOUSE_CACHE["asof"] = data.get("asof")
        if isinstance(all_products, dict) and all_products:
            with _WAREHOUSE_LOCK:
                _WAREHOUSE_CACHE["all_products"] = all_products
                _WAREHOUSE_CACHE["all_t"] = now
        else:
            # 失败也做短冷却，避免后台批量算分时每个品种都重新请求、把行情线程占满
            with _WAREHOUSE_LOCK:
                _WAREHOUSE_CACHE["all_t"] = now
    if isinstance(all_products, dict) and key not in all_products:
        # 只拉了前若干页（接口分页），没命中就退回当日仓单日报
        return _openvlab_warehouse_daily_for_product(key)
    if not isinstance(all_products, dict):
        return None
    bucket = all_products.get(key)
    if not isinstance(bucket, dict):
        return None
    series: List[float] = []
    for name in sorted(k for k in bucket if str(k).startswith("year")):
        arr = bucket.get(name)
        if not isinstance(arr, list):
            continue
        for raw in arr:
            try:
                val = float(raw)
            except (TypeError, ValueError):
                continue
            if math.isfinite(val):
                series.append(val)
    return series or None


@lru_cache(maxsize=1)
def _sixdim_warehouse_latest_day() -> str:
    """仓单数据的实际最新日期（该接口不带日期字段，用最新交易日近似）。"""
    today = datetime.now()
    for back in range(0, 8):
        day = today - timedelta(days=back)
        if day.weekday() < 5:
            return day.strftime("%Y-%m-%d")
    return today.strftime("%Y-%m-%d")


def _openvlab_warehouse_for_product(product: str) -> Optional[Dict[str, object]]:
    """仓单库存：优先按品种历史序列取最新值与周变化，取不到再退回当日日报。"""
    key = str(product or "").strip().upper()
    if not key:
        return None
    series = _sixdim_warehouse_series(key)
    if series:
        latest = series[-1]
        prev = series[-2] if len(series) >= 2 else None
        week_change = round(latest - series[-6], 2) if len(series) >= 6 else (round(latest - series[0], 2) if len(series) >= 2 else None)
        return {
            "product": key,
            "product_name": key,
            "type": "history",
            "latest": latest,
            "week_change": week_change,
            "increaseNumber": None if prev is None else round(latest - prev, 2),
            "increaseRatio": (round((latest - prev) / prev, 4) if prev else None),
            "asof": _sixdim_warehouse_latest_day(),
            "points": len(series),
        }
    return _openvlab_warehouse_daily_for_product(key)


def _openvlab_warehouse_daily_for_product(key: str) -> Optional[Dict[str, object]]:
    """退回当日仓单日报匹配（仅覆盖少数品种）。"""
    items = _openvlab_warehouse_daily() or []
    if not items:
        return None
    for item in items:
        if not isinstance(item, dict):
            continue
        name = str(item.get("productName") or "")
        if not name:
            continue
        if re.search(rf"(?<![A-Z]){re.escape(key)}(?![A-Z])", name.upper()) or key in name.upper():
            return {
                "product": key,
                "product_name": name,
                "type": item.get("type"),
                "latest": None,
                "week_change": None,
                "increaseNumber": item.get("increaseNumber"),
                "increaseRatio": item.get("increaseRatio"),
                "asof": item.get("trading_day"),
            }
    return None


def _sixdim_seat_net(product: str, bar_times_ms: List[int], contract: str = "") -> Optional[Dict[str, object]]:
    """席位净持仓（机构/散户分组），取最近若干交易日的变化。

    席位排名按具体合约查询（如 SHFE.v2701），品种码只作为兜底。
    """
    resolved_contract = str(contract or product or "").strip().lower()
    # 天勤席位排名要求具体合约（如 DCE.v2701 / SHFE.v2701），
    # 传品种码会走两次 20 秒级的失败重试，必须先解析合约。
    if not resolved_contract or "." not in resolved_contract:
        try:
            resolved_contract = str(_resolve_chart_symbol(resolved_contract or product, exchange="AUTO", contract_mode="main") or "").strip().lower()
        except Exception:
            return None
    if not resolved_contract or "." not in resolved_contract or not bar_times_ms:
        return None
    times = [int(t) for t in bar_times_ms[-10:] if int(t or 0) > 0]
    if not times:
        return None
    try:
        series = _seat_net_series(resolved_contract, times)
    except Exception:
        return None
    if not isinstance(series, dict):
        return None
    inst = list(series.get("institution") or [])
    family = list(series.get("family") or [])

    def _last_valid(seq):
        for val in reversed(seq):
            if isinstance(val, (int, float)) and val == val:
                return float(val)
        return None

    inst_now = _last_valid(inst)
    if inst_now is None:
        return None
    inst_prev = _last_valid(inst[:-1]) if len(inst) > 1 else None
    fam_now = _last_valid(family)
    fam_prev = _last_valid(family[:-1]) if len(family) > 1 else None
    return {
        "institution_net": round(inst_now, 2),
        "institution_net_change": round(inst_now - inst_prev, 2) if inst_prev is not None else None,
        "retail_net": round(fam_now, 2) if fam_now is not None else None,
        "retail_net_change": round(fam_now - fam_prev, 2) if (fam_now is not None and fam_prev is not None) else None,
        "day": _bar_date_key(int(times[-1])) if times else "",
        "days": len(inst),
    }


def compute_sixdim_score(
    symbol: str,
    exchange: str = "AUTO",
    contract_mode: str = "main",
    force_refresh: bool = False,
    use_llm: bool = False,
) -> Dict[str, object]:
    """取日线序列 + GEX 快照 + 期限结构/仓单/席位，交给 sixdim_score 计算六维评分。

    use_llm=True 时再交给大模型判读六维（复用 opvlab 的 OpenAI 兼容配置），
    模型不可用则自动降级为纯规则结果。
    """
    sym = _normalize_symbol(symbol)
    if not sym:
        return {"ok": False, "error": "empty symbol"}
    cache_key = f"{exchange}|{contract_mode}|{'llm' if use_llm else 'rule'}|{sym.lower()}"
    now = time.time()
    with _SIXDIM_CACHE_LOCK:
        cached = _SIXDIM_CACHE.get(cache_key)
        if (not force_refresh) and cached and (now - float(cached.get("t", 0.0))) <= SIXDIM_CACHE_TTL_SEC:
            return dict(cached.get("payload") or {})
    try:
        raw = compute_series(
            svc,
            sym,
            INTERVAL_TO_BAR_SECONDS["1d"],
            limit=260,
            exchange=exchange,
            contract_mode=contract_mode,
            include_gex=True,
        )
    except Exception as exc:
        return {"ok": False, "symbol": sym, "error": str(exc)}
    if not raw.get("ok"):
        return {"ok": False, "symbol": sym, "error": str(raw.get("error") or "series unavailable")}
    series = raw.get("series") or {}
    gex = raw.get("gex")
    resolved = str((raw.get("params") or {}).get("symbol") or sym)
    ctx = _sixdim_collect_context(sym, resolved, series, gex)
    dims = sixdim_score.rule_dimensions(
        series,
        gex=gex,
        term_structure=ctx.get("term_structure"),
        seat_net=ctx.get("seat_net"),
        warehouse=ctx.get("warehouse"),
        spot=ctx.get("spot"),
    )
    engine = "rule"
    llm_info: Dict[str, object] = {}
    if use_llm:
        try:
            llm_out = sixdim_llm.analyze({**ctx, "rule_dims": dims})
            dims = sixdim_llm.merge_dims(dims, llm_out)
            engine = "llm"
            llm_info = {"model": llm_out.get("model"), "summary": llm_out.get("summary")}
        except Exception as exc:
            llm_info = {"model": "", "error": str(exc)}
    t_ms = list(series.get("t_ms") or [])
    last_bar_ms = int(t_ms[-1]) if t_ms else None
    result = sixdim_score.aggregate(sym, dims, last_bar_ms=last_bar_ms, now_ms=int(now * 1000))
    result["ok"] = True
    result["engine"] = engine
    result["llm"] = llm_info
    result["resolved_symbol"] = resolved
    result["gex_error"] = str(raw.get("gex_error") or "")
    result["context_status"] = dict(ctx.get("context_status") or {})
    if engine == "rule" and use_llm:
        result["llm_error"] = str(llm_info.get("error") or "")
    with _SIXDIM_CACHE_LOCK:
        # 同时写入本次键与解析后品种键，保证后台预计算与前端请求共享缓存
        resolved_key = f"{exchange}|{contract_mode}|{'llm' if use_llm else 'rule'}|{resolved.lower()}"
        _SIXDIM_CACHE[cache_key] = {"t": now, "payload": result}
        if resolved_key != cache_key:
            _SIXDIM_CACHE[resolved_key] = {"t": now, "payload": result}
        if len(_SIXDIM_CACHE) > 512:
            for k in sorted(_SIXDIM_CACHE, key=lambda x: float(_SIXDIM_CACHE[x].get("t", 0.0)))[:256]:
                _SIXDIM_CACHE.pop(k, None)
    return result


def _sixdim_summary_only(result: Dict[str, object]) -> Dict[str, object]:
    return {"symbol": result.get("symbol"), "ok": bool(result.get("ok")), "error": result.get("error"), **sixdim_score.summarize(result)}


def _sixdim_cached_gex_only(resolved: str):
    """只读已有 GEX 缓存（含较旧数据），不触发期权链重新解析。"""
    cached = _get_gex_cache_entry(resolved)
    if not cached:
        return None
    if (time.time() - float(cached.get("t", 0.0))) > GEX_SNAPSHOT_STALE_TTL_SEC:
        return None
    payload = cached.get("payload") or {}
    return payload.get("data") if payload.get("ok") else None


def _sixdim_compute_cached_gex(sym: str, exchange: str, contract_mode: str, use_llm: bool) -> Optional[Dict[str, object]]:
    """列表首次加载的快速出分：复用已有 GEX 缓存，跳过耗时的期权链解析。

    没有 GEX 缓存时返回 None，交由后台线程按正常流程补算。
    """
    try:
        resolved = _resolve_chart_symbol(_normalize_pool_symbol(sym) or sym, exchange=exchange, contract_mode=contract_mode)
    except Exception:
        resolved = ""
    gex = _sixdim_cached_gex_only(resolved) if resolved else None
    if gex is None:
        return None
    try:
        raw = compute_series(
            svc,
            sym,
            INTERVAL_TO_BAR_SECONDS["1d"],
            limit=260,
            exchange=exchange,
            contract_mode=contract_mode,
            include_gex=False,
        )
    except Exception:
        return None
    if not raw.get("ok"):
        return None
    series = raw.get("series") or {}
    resolved = str((raw.get("params") or {}).get("symbol") or resolved or sym)
    ctx = _sixdim_collect_context(sym, resolved, series, gex)
    dims = sixdim_score.rule_dimensions(
        series,
        gex=gex,
        term_structure=ctx.get("term_structure"),
        seat_net=ctx.get("seat_net"),
        warehouse=ctx.get("warehouse"),
        spot=ctx.get("spot"),
    )
    t_ms = list(series.get("t_ms") or [])
    result = sixdim_score.aggregate(sym, dims, last_bar_ms=(int(t_ms[-1]) if t_ms else None), now_ms=int(time.time() * 1000))
    result["ok"] = True
    result["engine"] = "rule"
    result["llm"] = {}
    result["resolved_symbol"] = resolved
    result["partial"] = True
    return result


def _sixdim_product(symbol: str) -> str:
    """从合约代码取品种，如 SHFE.au2702 -> AU。"""
    text = str(symbol or "").strip()
    if "." in text:
        text = text.split(".", 1)[1]
    match = re.match(r"^([A-Za-z]+)", text)
    return (match.group(1) if match else text).upper()


def _sixdim_trend_summary(series: Dict[str, object]) -> Dict[str, object]:
    closes = [v for v in (series.get("close") or []) if isinstance(v, (int, float))]
    highs = [v for v in (series.get("high") or []) if isinstance(v, (int, float))]
    lows = [v for v in (series.get("low") or []) if isinstance(v, (int, float))]
    if not closes:
        return {}
    out: Dict[str, object] = {"close": round(float(closes[-1]), 4)}

    def _avg(seq, n):
        return round(sum(seq[-n:]) / n, 4) if len(seq) >= n else None

    out["ma20"] = _avg(closes, 20)
    out["ma60"] = _avg(closes, 60)
    if len(closes) >= 6 and closes[-6]:
        out["chg_5d_pct"] = round((closes[-1] / closes[-6] - 1) * 100, 2)
    if len(closes) >= 21 and closes[-21]:
        out["chg_20d_pct"] = round((closes[-1] / closes[-21] - 1) * 100, 2)
    window = closes[-21:]
    if len(window) >= 20 and max(window) > min(window):
        out["range20_pos"] = round((closes[-1] - min(window)) / (max(window) - min(window)), 3)
    if highs and lows:
        n = min(len(highs), len(lows), len(closes))
        trs = [
            max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
            for i in range(max(1, n - 14), n)
        ]
        if trs:
            out["atr14"] = round(sum(trs) / len(trs), 4)
        out["high60"] = round(max(highs[-60:]), 4)
        out["low60"] = round(min(lows[-60:]), 4)
    return out


def _sixdim_safe_call(fn, *args):
    """在线程池中调用可能失败的外部数据函数，异常一律忽略。"""
    try:
        return fn(*args)
    except Exception:
        return None


def _sixdim_future_value(fut):
    try:
        return fut.result()
    except Exception:
        return None


def _sixdim_collect_context(sym: str, resolved: str, series: Dict[str, object], gex) -> Dict[str, object]:
    """采集期限结构 / 席位净持仓 / 仓单，供规则预填与大模型判读共用。"""
    ctx: Dict[str, object] = {
        "symbol": resolved,
        "resolved_symbol": resolved,
        "spot": None,
        "trend": _sixdim_trend_summary(series),
        "gex": gex if isinstance(gex, dict) else None,
    }
    if isinstance(gex, dict):
        spot = gex.get("spot")
        if isinstance(spot, (int, float)) and spot > 0:
            ctx["spot"] = float(spot)
    product = _sixdim_product(resolved)
    ctx["product"] = product

    # 期限结构 / 仓单 / 席位排名都是网络请求：席位查询首次较慢，
    # 放到独立线程并发执行，避免串行叠加导致单个品种要等 20 秒以上。
    bar_times = list(series.get("t_ms") or [])
    term_fut = _SIXDIM_CTX_POOL.submit(_sixdim_safe_call, _openvlab_term_structure, product)
    wh_fut = _SIXDIM_CTX_POOL.submit(_sixdim_safe_call, _openvlab_warehouse_for_product, product)
    seat_fut = _SIXDIM_CTX_POOL.submit(_sixdim_safe_call, _sixdim_seat_net, product, bar_times, resolved)

    try:
        term = term_fut.result(timeout=SIXDIM_CTX_WAIT_SEC)
    except Exception:
        term = None
    if term:
        ctx["term_structure"] = term
    try:
        wh = wh_fut.result(timeout=SIXDIM_CTX_WAIT_SEC)
    except Exception:
        wh = None
    if wh:
        ctx["warehouse"] = wh
    try:
        seat = seat_fut.result(timeout=SIXDIM_CTX_WAIT_SEC)
    except Exception:
        seat = None
    if seat:
        ctx["seat_net"] = seat
    ctx["context_status"] = {
        "term_structure": bool(ctx.get("term_structure")),
        "seat_net": bool(ctx.get("seat_net")),
        "warehouse": bool(ctx.get("warehouse")),
    }
    return ctx


@app.get("/api/sixdim_llm_status")
def api_sixdim_llm_status():
    """六维评分的大模型配置状态（不返回密钥）。"""
    return JSONResponse({"ok": True, **sixdim_llm.status()})


@app.get("/api/sixdim_score")
def api_sixdim_score(
    symbol: str = Query(default=""),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    detail: int = Query(default=1),
    force_refresh: int = Query(default=0),
    llm: int = Query(default=-1),
):
    symbols = _parse_pool_symbols(symbol)
    if not symbols:
        return JSONResponse({"ok": False, "error": "empty symbol", "items": []})
    # llm=-1：默认策略，批量列表走规则、单符号详情走大模型
    if int(llm) < 0:
        use_llm = len(symbols) == 1
    else:
        use_llm = int(llm) != 0
    force = int(force_refresh) != 0
    items: List[Dict[str, object]] = []
    if force or (len(symbols) == 1 and use_llm):
        for sym in symbols:
            result = compute_sixdim_score(
                sym,
                exchange=exchange,
                contract_mode=contract_mode,
                force_refresh=force,
                use_llm=use_llm,
            )
            items.append(result if int(detail) != 0 else _sixdim_summary_only(result))
        if len(symbols) == 1:
            body = dict(items[0])
            body["items"] = items
            return JSONResponse(body)
        return JSONResponse({"ok": True, "items": items})
    # 批量请求：只返回缓存，未命中的交给后台线程补算，避免长时间阻塞
    pending = 0
    use_detail = int(detail) != 0
    for sym in symbols:
        result = _sixdim_cache_get(sym, exchange, contract_mode, use_llm)
        if result is None and not use_detail:
            # 列表要“打开就有分数”：先用已有 GEX 缓存算规则分，后台随后用新鲜快照刷新
            result = _sixdim_compute_cached_gex(sym, exchange, contract_mode, use_llm)
        if result is None:
            pending += 1
            # 未命中即入队（已在队列中的不会重复添加），前端轮询即可逐步拿到分数
            _sixdim_auto_enqueue(sym)
            continue
        items.append(result if int(detail) != 0 else _sixdim_summary_only(result))
    return JSONResponse({"ok": True, "items": items, "pending": pending})


# ===== 六维评分：启动后自动后台预计算（自选 + 主力池） =====
SIXDIM_AUTO_ON_START = str(os.environ.get("SIXDIM_AUTO_ON_START", "1")).strip().lower() not in ("0", "false", "off", "no")
SIXDIM_AUTO_LIMIT = max(1, int(os.environ.get("SIXDIM_AUTO_LIMIT", "80")))
SIXDIM_AUTO_USE_LLM = str(os.environ.get("SIXDIM_AUTO_USE_LLM", "1")).strip().lower() not in ("0", "false", "off", "no")
SIXDIM_AUTO_SCAN_INTERVAL_SEC = max(60, int(os.environ.get("SIXDIM_AUTO_SCAN_INTERVAL_SEC", "900")))
SIXDIM_AUTO_GEX_POLL_SEC = max(2, int(os.environ.get("SIXDIM_AUTO_GEX_POLL_SEC", "5")))
SIXDIM_AUTO_SYMBOL_GAP_SEC = max(0.0, float(os.environ.get("SIXDIM_AUTO_SYMBOL_GAP_SEC", "3")))
_SIXDIM_AUTO_THREAD: Optional[threading.Thread] = None
_SIXDIM_AUTO_WAKE = threading.Event()
_SIXDIM_AUTO_STOP = threading.Event()
_SIXDIM_AUTO_QUEUE: List[str] = []
_SIXDIM_AUTO_QUEUE_LOCK = threading.RLock()


def _sixdim_cache_get(sym: str, exchange: str, contract_mode: str, use_llm: bool) -> Optional[Dict[str, object]]:
    """读取评分缓存，未命中返回 None（不触发计算）。

    先按请求的 llm/rule 键找；未命中再回退到另一个键，过期的结果同样返回。
    列表要的是“打开就有分数”，后台补算完成前先展示已有结果，由后台刷新。
    """
    base = f"{exchange}|{contract_mode}"
    norm = _normalize_pool_symbol(sym).lower()
    keys = [f"{base}|{'llm' if use_llm else 'rule'}|{norm}", f"{base}|{'rule' if use_llm else 'llm'}|{norm}"]
    found = None
    with _SIXDIM_CACHE_LOCK:
        for key in keys:
            cached = _SIXDIM_CACHE.get(key)
            if not cached:
                continue
            payload = cached.get("payload") or {}
            if not payload.get("ok"):
                continue
            if (time.time() - float(cached.get("t", 0.0))) <= SIXDIM_CACHE_TTL_SEC:
                return dict(payload)
            found = found or dict(payload)
    return found


def _sixdim_auto_enqueue(sym: str) -> None:
    """把品种加入后台补算队列并唤醒线程。"""
    s = _normalize_pool_symbol(sym)
    if not s:
        return
    with _SIXDIM_AUTO_QUEUE_LOCK:
        if not any(x.upper() == s.upper() for x in _SIXDIM_AUTO_QUEUE):
            _SIXDIM_AUTO_QUEUE.append(s)
    _SIXDIM_AUTO_WAKE.set()


def _sixdim_auto_targets() -> List[str]:
    """自选 + 主力池（自选优先，与前端请求的 symbol 一致，去重、限量）。"""
    out: List[str] = []
    seen = set()
    for raw in list(_load_favorites()) + list(_load_main_pool()):
        sym = _normalize_pool_symbol(raw)
        k = sym.upper()
        if not sym or k in seen:
            continue
        seen.add(k)
        out.append(sym)
        if len(out) >= SIXDIM_AUTO_LIMIT:
            break
    return out


def _sixdim_cache_fresh(sym: str, use_llm: bool) -> bool:
    key = f"AUTO|main|{'llm' if use_llm else 'rule'}|{sym.lower()}"
    with _SIXDIM_CACHE_LOCK:
        cached = _SIXDIM_CACHE.get(key)
    if not cached:
        return False
    return (time.time() - float(cached.get("t", 0.0))) <= SIXDIM_CACHE_TTL_SEC


def _sixdim_warm_gex(resolved_symbol: str) -> None:
    """解析期权链并写入 GEX 缓存；调用方需传入解析后的合约（如 DCE.pp2701）。"""
    sym = str(resolved_symbol or "").strip()
    if not sym or "." not in sym:
        return
    res = _safe_fetch_gex_snapshot(sym, allow_stale_on_error=True)
    if res.get("ok"):
        _SIXDIM_GEX_WARMED[sym.upper()] = time.time()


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

    threading.Thread(target=_runner, name=f"sixdim-gex-{key}", daemon=True).start()


def _sixdim_warm_series(targets: List[str]) -> None:
    """预热日线订阅，让行情连接在算分前就绪；顺带预热 GEX 快照。"""
    ok = False
    for raw in targets:
        sym = _normalize_pool_symbol(raw) or raw
        try:
            res = compute_series(svc, sym, INTERVAL_TO_BAR_SECONDS["1d"], limit=260, exchange="AUTO", contract_mode="main", include_gex=False)
            ok = ok or bool(res.get("ok"))
        except Exception:
            continue
    # 行情可用后再预热 GEX，否则期权链解析会卡在订阅超时上
    if ok:
        _sixdim_start_gex_prewarm(targets)


def _sixdim_start_gex_prewarm(targets: List[str], wake_on_done: bool = False) -> None:
    """在独立线程池里异步预热 GEX 快照，不阻塞算分队列。

    wake_on_done 时，全部预热结束后唤醒后台算分循环，让它立刻回来出分。
    """
    resolves = []
    for raw in targets:
        try:
            resolved = _resolve_chart_symbol(_normalize_pool_symbol(raw) or raw, exchange="AUTO", contract_mode="main")
        except Exception:
            resolved = ""
        if resolved:
            resolves.append(resolved)

    def _runner(items: List[str]) -> None:
        try:
            for resolved in items:
                _sixdim_safe_call(_sixdim_warm_gex, resolved)
        finally:
            if wake_on_done:
                _SIXDIM_AUTO_WAKE.set()

    for i in range(0, len(resolves), max(1, SIXDIM_GEX_WARM_BATCH)):
        _SIXDIM_GEX_POOL.submit(_runner, resolves[i:i + max(1, SIXDIM_GEX_WARM_BATCH)])


def _run_sixdim_auto_loop() -> None:
    while not _SIXDIM_AUTO_STOP.is_set():
        # 本轮是否还有 GEX 预热在后台跑（决定下一轮是否短睡快查）
        resolving = set()
        try:
            queued: List[str] = []
            with _SIXDIM_AUTO_QUEUE_LOCK:
                queued = list(_SIXDIM_AUTO_QUEUE)
                _SIXDIM_AUTO_QUEUE.clear()
            # 前端请求触发的品种优先补算，其余按池子顺序
            targets = queued + [s for s in _sixdim_auto_targets() if s.upper() not in {q.upper() for q in queued}]
            queued_keys = {q.upper() for q in queued}
            # 前端点选的品种优先，本轮至少算一个
            order = [s for s in targets if s.upper() in queued_keys] + [s for s in targets if s.upper() not in queued_keys]
            need = [
                s
                for s in order
                if (s.upper() in queued_keys)
                or not _sixdim_cache_fresh(s, False)
                or (SIXDIM_AUTO_USE_LLM and not _sixdim_cache_fresh(s, True))
            ]
            # 队列里的品种同步补算；池子里其余品种仅提交 GEX 预热，
            # 等预热线程唤醒本循环后再算，避免在无快照时白跑一次慢算分
            warm_list = [s for s in need if s.upper() not in queued_keys]
            if warm_list:
                _sixdim_start_gex_prewarm(warm_list, wake_on_done=True)
                resolving = set(warm_list)
            for sym in need:
                if _SIXDIM_AUTO_STOP.is_set():
                    break
                if sym.upper() not in queued_keys and warm_list:
                    break
                try:
                    res = compute_sixdim_score(
                        sym,
                        exchange="AUTO",
                        contract_mode="main",
                        force_refresh=False,
                        use_llm=SIXDIM_AUTO_USE_LLM,
                    )
                    if res.get("ok"):
                        # 计算结果同时供列表（规则）与详情（大模型）缓存键复用
                        with _SIXDIM_CACHE_LOCK:
                            for mode in ("rule", "llm"):
                                _SIXDIM_CACHE[f"AUTO|main|{mode}|{sym.lower()}"] = {
                                    "t": time.time(),
                                    "payload": res,
                                }
                        logger.info(
                            "sixdim auto: %s score=%s bias=%s engine=%s",
                            sym,
                            res.get("score"),
                            res.get("bias"),
                            res.get("engine"),
                        )
                    else:
                        logger.info("sixdim auto: %s failed: %s", sym, res.get("error"))
                except Exception as exc:
                    logger.info("sixdim auto: %s error: %s", sym, exc)
                _sixdim_cache_save()
                _SIXDIM_AUTO_STOP.wait(timeout=SIXDIM_AUTO_SYMBOL_GAP_SEC)
        except Exception as exc:
            logger.info("sixdim auto round error: %r", exc)
            resolving = set()
        # GEX 还在预热时不睡整轮，稍等后再看快照是否就绪
        wait_sec = SIXDIM_AUTO_GEX_POLL_SEC if resolving else SIXDIM_AUTO_SCAN_INTERVAL_SEC
        _SIXDIM_AUTO_WAKE.wait(timeout=wait_sec)
        _SIXDIM_AUTO_WAKE.clear()
        _sixdim_cache_save()


def _start_sixdim_auto_thread() -> None:
    global _SIXDIM_AUTO_THREAD
    if not SIXDIM_AUTO_ON_START:
        return
    if _SIXDIM_AUTO_THREAD and _SIXDIM_AUTO_THREAD.is_alive():
        return
    _SIXDIM_AUTO_STOP.clear()
    _SIXDIM_AUTO_WAKE.set()
    _SIXDIM_AUTO_THREAD = threading.Thread(target=_run_sixdim_auto_loop, name="sixdim-auto-score", daemon=True)
    _SIXDIM_AUTO_THREAD.start()
    logger.info("sixdim auto thread started")


def _stop_sixdim_auto_thread() -> None:
    global _SIXDIM_AUTO_THREAD
    _SIXDIM_AUTO_STOP.set()
    _SIXDIM_AUTO_WAKE.set()
    th = _SIXDIM_AUTO_THREAD
    if th and th.is_alive():
        th.join(timeout=2.0)
    _SIXDIM_AUTO_THREAD = None
    _sixdim_cache_save()


@app.get("/api/prewarm")
def api_prewarm(
    symbol: str = Query(default=""),
    interval: str = Query(default="1h"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    include_gex: int = Query(default=0),
    net_mode: str = Query(default="flow_weighted"),
    warm_secondary: int = Query(default=0),
):
    try:
        targets = _resolve_prewarm_symbols(
            symbol,
            exchange=exchange,
            contract_mode=contract_mode,
            warm_secondary=(int(warm_secondary) != 0),
        )
        for sym in targets:
            _schedule_series_prewarm(sym, exchange="AUTO", contract_mode="exact", interval=interval)
        if int(include_gex) != 0:
            for sym in targets:
                _schedule_gex_snapshot_warm(sym, net_mode=net_mode, force_refresh=False)
        return JSONResponse({"ok": True})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@app.get("/api/seat_net_prewarm_now")
def api_seat_net_prewarm_now():
    try:
        result = _seat_net_prewarm_once(reason="manual_api", allow_weekend=True)
        return JSONResponse(result)
    except Exception as e:
        logger.exception("seat_net_prewarm manual api failed")
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@app.get("/api/seat_net_prewarm_status")
def api_seat_net_prewarm_status():
    try:
        return JSONResponse({"ok": True, "status": _get_seat_net_prewarm_status()})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@app.get("/api/gex_pool_sync")
def api_gex_pool_sync(items: str = Query(default="")):
    try:
        xs = _set_gex_pool(_parse_pool_symbols(items))
        return JSONResponse(
            {
                "ok": True,
                "items": xs,
                "count": len(xs),
                "refresh_sec": GEX_BACKGROUND_REFRESH_SEC,
            }
        )
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@app.get("/api/gex_pool")
def api_gex_pool():
    try:
        xs = _get_gex_pool_items()
        return JSONResponse({"ok": True, "items": xs, "count": len(xs)})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@app.get("/api/gex_snapshot")
def api_gex_snapshot(
    symbol: str = Query(default="au"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    net_mode: str = Query(default="flow_weighted"),
    active: int = Query(default=0),
):
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        cached = _get_gex_cache_entry(resolved_symbol, net_mode=net_mode)
        meta = _cache_entry_meta(cached)
        refresh_scheduled = False
        if cached:
            payload = cached.get("payload") or {}
            cache_status = str(meta.get("cache_status") or "")
            age_sec = int(meta.get("age_sec") or 0)
            if cache_status == "stale":
                _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True)
                refresh_scheduled = True
            elif cache_status == "error_cached":
                err_txt = str(payload.get("error") or "")
                # 某些冷门品种/盘后：期权能查到，但报价要过一会儿才齐。此类情况应当快速重试。
                if ("期权报价不足" in err_txt) and age_sec > max(6, GEX_SNAPSHOT_CACHE_TTL_SEC):
                    _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True)
                    refresh_scheduled = True
                elif age_sec > GEX_BACKGROUND_ERROR_RETRY_SEC:
                    _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True)
                    refresh_scheduled = True
            elif cache_status == "no_options_cached":
                if age_sec > GEX_BACKGROUND_NO_OPTIONS_RECHECK_SEC:
                    _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True)
                    refresh_scheduled = True
            # “正在看的品种”：即便还没到全局 stale，也允许更高频触发刷新
            # 这里用 force_refresh 走更短的去抖（15s），避免前端轮询时长时间卡在旧零轴。
            if (not refresh_scheduled) and int(active or 0) == 1:
                if age_sec > int(GEX_ACTIVE_REFRESH_SEC):
                    _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True)
                    refresh_scheduled = True
            return JSONResponse(
                {
                    "ok": bool(payload.get("ok")),
                    "symbol": resolved_symbol,
                    "gex": payload.get("data"),
                    "error": payload.get("error") or "",
                    "cache_status": cache_status,
                    "cached_at_ms": int(meta.get("cached_at_ms") or 0),
                    "age_sec": age_sec,
                    "refresh_scheduled": refresh_scheduled,
                },
                status_code=(200 if payload.get("ok") or cache_status != "miss" else 500),
            )
        if GEX_CORE_IMPORT_ERROR:
            return JSONResponse(
                {
                    "ok": False,
                    "symbol": resolved_symbol,
                    "gex": None,
                    "error": f"GEX 核心能力加载失败：{GEX_CORE_IMPORT_ERROR}",
                    "cache_status": "miss",
                    "cached_at_ms": 0,
                    "age_sec": 0,
                    "refresh_scheduled": False,
                },
                status_code=500,
            )
        _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=False)
        return JSONResponse(
            {
                "ok": False,
                "symbol": resolved_symbol,
                "gex": None,
                "error": "",
                "cache_status": "miss",
                "cached_at_ms": 0,
                "age_sec": 0,
                "refresh_scheduled": True,
            },
            status_code=200,
        )
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@app.get("/api/iv_skew_snapshot")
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


@app.get("/api/atmvol_history")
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


@app.get("/api/skew_history")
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


@app.get("/api/volume_profile")
def api_volume_profile(
    symbol: str = Query(default="au"),
    interval: str = Query(default="1h"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    lookback_days: int = Query(default=7, ge=1, le=365),
    max_bins: int = Query(default=260, ge=50, le=1200),
    value_area_pct: float = Query(default=0.68, ge=0.1, le=0.95),
    summary_only: int = Query(default=1),
):
    bar_seconds = _bar_seconds_of_interval(interval)
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        klines, quote = svc.ensure(resolved_symbol, bar_seconds)
        t_ms, o, h, l, c, v, _ = _series_from_klines(klines, 5000)
        candles = candles_from_ohlcv(t_ms, o, h, l, c, v, bar_seconds)
        tr = _profile_time_range_ms(candles, lookback_days=int(lookback_days))
        if not tr:
            return JSONResponse({"ok": False, "error": "no_kline"}, status_code=400)
        tick = _coerce_float(getattr(quote, "price_tick", None))
        if not math.isfinite(tick) or tick <= 0:
            return JSONResponse({"ok": False, "error": "no_price_tick"}, status_code=400)
        prof = compute_volume_profile_range(
            candles,
            start_ms=int(tr["start_ms"]),
            end_ms=int(tr["end_ms"]),
            bin_size=float(tick),
            max_bins=int(max_bins),
            value_area_pct=float(value_area_pct),
        )
        if not prof:
            return JSONResponse({"ok": False, "error": "no_profile"}, status_code=400)
        summary = {
            "poc": (round(float(prof.get("poc")), 6) if prof.get("poc") is not None else None),
            "vah": (round(float(prof.get("vah")), 6) if prof.get("vah") is not None else None),
            "val": (round(float(prof.get("val")), 6) if prof.get("val") is not None else None),
            "bin_size": (round(float(prof.get("bin_size")), 12) if prof.get("bin_size") is not None else None),
            "value_area_pct": (round(float(prof.get("value_area_pct")), 6) if prof.get("value_area_pct") is not None else None),
        }
        if int(summary_only) != 0:
            return JSONResponse({"ok": True, "symbol": resolved_symbol, "summary": summary})
        return JSONResponse({"ok": True, "symbol": resolved_symbol, "profile": prof, "summary": summary})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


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


@app.get("/api/favorites")
def api_favorites():
    return JSONResponse({"ok": True, "items": _load_favorites()})


@app.post("/api/favorites/add")
def api_favorites_add(
    symbol: str = Query(default=""),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
):
    try:
        sym = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        xs = _load_favorites()
        if sym.upper() not in {x.upper() for x in xs}:
            xs.insert(0, sym)
            _save_favorites(xs)
        return JSONResponse({"ok": True, "items": _load_favorites()})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@app.post("/api/favorites/remove")
def api_favorites_remove(symbol: str = Query(default="")):
    try:
        sym = _normalize_symbol(symbol)
        if not sym:
            return JSONResponse({"ok": False, "error": "symbol empty"}, status_code=400)
        xs = _load_favorites()
        xs2 = [x for x in xs if x.upper() != sym.upper()]
        _save_favorites(xs2)
        return JSONResponse({"ok": True, "items": _load_favorites()})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@app.get("/api/runtime_stats")
def api_runtime_stats():
    try:
        with _RESOLVE_CACHE_LOCK:
            _prune_resolve_memory_cache_locked(time.time())
            resolve_cache_count = len(_RESOLVE_CACHE)
        with _SEAT_NET_LOCK:
            _prune_seat_net_memory_cache_locked(time.time())
            seat_net_cache_count = len(_SEAT_NET_CACHE)
            seat_net_last_success_count = len(_SEAT_NET_LAST_SUCCESS)
        with _GEX_CACHE_LOCK:
            gex_cache_count = len(_GEX_CACHE)
        with _GEX_WARMING_LOCK:
            gex_warming_count = len(_GEX_WARMING)
        with _SERIES_WARMING_LOCK:
            series_warming_count = len(_SERIES_WARMING)
        return JSONResponse(
            {
                "ok": True,
                "runtime": {
                    "tq_service": svc.stats(),
                    "resolve_cache_count": int(resolve_cache_count),
                    "seat_net_cache_count": int(seat_net_cache_count),
                    "seat_net_last_success_count": int(seat_net_last_success_count),
                    "gex_memory_cache_count": int(gex_cache_count),
                    "gex_warming_count": int(gex_warming_count),
                    "series_warming_count": int(series_warming_count),
                },
            }
        )
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


@app.get("/api/kline_latest")
def api_kline_latest(
    symbol: str = Query(default="au"),
    interval: str = Query(default="1h"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
):
    bar_seconds = _bar_seconds_of_interval(interval)
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        bar = svc.snapshot_latest_bar(resolved_symbol, bar_seconds)
        if not bar:
            return JSONResponse({"ok": False, "error": "no bar"}, status_code=404)
        return JSONResponse({"ok": True, "symbol": resolved_symbol, "bar": bar})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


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


@app.websocket("/ws/stream")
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


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8012"))
    uvicorn.run("main:app", host="0.0.0.0", port=port, reload=False)
