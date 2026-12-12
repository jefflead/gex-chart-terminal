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
from starlette.responses import RedirectResponse, Response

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
        # 用 utf-8-sig 读取：兼容被编辑器写成带 BOM 的 .env（否则首个键名会带上 \ufeff 导致读不到）
        for raw_line in env_path.read_text(encoding="utf-8-sig").splitlines():
            line = str(raw_line or "").strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            key = str(k or "").strip()
            val = str(v or "").strip()
            # 去掉行尾注释：未加引号的值遇到 " #" 即视为注释开始（否则 "0  # 说明" 会被当成非 0 的真值）
            if val and val[0] not in ('"', "'"):
                val = val.split(" #", 1)[0].split("\t#", 1)[0].strip()
            val = val.strip('"').strip("'")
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
resolve_option_underlying = None
try:
    from gex_core import fetch_snapshot, warm_snapshot_context, resolve_option_underlying
except Exception as exc_local:
    GEX_CORE_IMPORT_ERROR = str(exc_local)
    fetch_snapshot = None
    warm_snapshot_context = None
    resolve_option_underlying = None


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
# 隐波百分位按「天」更新：同一天内所有请求复用同一份 ctamap 数据，
# 跨天（本地日期变化）才重新拉取一次；进程重启后从磁盘恢复当天快照，不会重复请求。
IV_DAILY_ONLY = str(os.environ.get("IV_DAILY_ONLY", "1")).strip().lower() not in ("0", "false", "off", "no")
OPENVLAB_CTAMAP_TIMEOUT_SEC = max(2.0, float(os.environ.get("OPENVLAB_CTAMAP_TIMEOUT_SEC", "6")))
_OPENVLAB_CTAMAP_LOCK = threading.RLock()
_OPENVLAB_CTAMAP_CACHE: Dict[str, object] = {"t": 0.0, "day": "", "items": None, "error": ""}
OPENVLAB_CTAMAP_SNAPSHOT_FILE = DATA_DIR / "_openvlab_ctamap_snapshot.json"


def _today_str() -> str:
    """本地日期字符串（YYYY-MM-DD），用于「每日一次」判定。"""
    return datetime.now().strftime("%Y-%m-%d")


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
# 品种预热（GEX 快照 / 日线订阅）共享的有界线程池，替代“一次任务一个裸线程”。
# 主力池轮播 + 六维自动打分时短时间会起几十个线程，裸线程创建/销毁有实开销且无并发上限。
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
    if not values:
        return []
    # 快路径：列表推导（C 层循环）+ math.isfinite 内联，比逐个函数调用快数倍。
    # 非有限值统一替换为 None（JSON null），与 _json_safe_float 语义一致。
    isfinite = math.isfinite
    try:
        return [x if isfinite(x) else None for x in values]
    except TypeError:
        # 兜底：包含 None/字符串等非数值元素时走慢路径
        return [_json_safe_float(x) for x in values]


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


def _resolve_gex_option_underlying(sym: str) -> str:
    """当传入的具体合约期权已到期时，回退到同品种仍有在市期权的合约，供 GEX 取数用。

    TQ 的期权链挂在具体期货合约上（如 DCE.ap2601）；月度合约期权到期后 query_options
    为空，六维「期权维度」会读不到数据。这里按最接近的月份回退，取不到时保留原合约。
    """
    if resolve_option_underlying is None:
        return sym
    try:
        alt = resolve_option_underlying(sym)
    except Exception:
        return sym
    alt = str(alt or "").strip()
    return alt or sym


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


_OPTION_METRICS_CACHE: Dict[str, object] = {}
_OPTION_METRICS_CACHE_LOCK = threading.RLock()
# 六维隐波补齐的「每天一次」闸门（记录已补齐的本地日期）
_SIXDIM_IV_BACKFILL_DAY = ""
_SIXDIM_IV_BACKFILL_LOCK = threading.RLock()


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


# OpenVLab 历史隐波接口仅支持这些 resolution（分钟）：1/5/15/30/60，以及日线 1D。
# 我们系统里其它周期（2m/3m/10m/45m/2h/4h 等）无法直接请求，
# 需要映射到能整除该周期的最大受支持分辨率，再在后端聚合回目标周期。
_OPENVLAB_SUPPORTED_RESOLUTIONS = (1, 5, 15, 30, 60)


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


# ===== OpenVLab 匿名 client-ticket 签名 =====
# /api/history-atmvol、/api/history-skew 等接口要求携带 X-Ticket-Id + X-Sign。
# 匿名流程：先 POST /api/security/client-ticket 领 ticket_id/secret，再对每个请求
# 用 HMAC-SHA256(secret, "METHOD\npathWithQuery\nbodyHashHex") 计算 X-Sign。
OPENVLAB_CLIENT_TICKET_URL = str(
    os.environ.get("OPENVLAB_CLIENT_TICKET_URL", "https://www.openvlab.cn/api/security/client-ticket")
).strip() or "https://www.openvlab.cn/api/security/client-ticket"
_OPENVLAB_CLIENT_TICKET_LOCK = threading.RLock()
_OPENVLAB_CLIENT_TICKET_STATE: Dict[str, object] = {"ticket_id": "", "secret": "", "expires_at": 0.0}
_OPENVLAB_CLIENT_ID = "gex-chart-terminal-8012"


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
        # 这个预热服务于 GEX 算分（只需要标的价格），走独立 scan 会话，
        # 不再占用前端共享行情队列，避免把用户切周期的请求堵在日线历史等待后面。
        try:
            resolved = _resolve_chart_symbol(raw, exchange=ex, contract_mode=mode)
            if resolved:
                fetch_snapshot(underlying=resolved, net_mode="flow_weighted", remember_recent=False, use_scan_session=True, wait_seconds=6)
        except Exception:
            pass
        finally:
            with _SERIES_WARMING_LOCK:
                _SERIES_WARMING.pop(cache_key, None)

    _WARM_POOL.submit(_runner)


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


@asynccontextmanager
async def lifespan(_: FastAPI):
    _bootstrap_main_pool_from_disk()
    _start_gex_background_thread()
    _start_gex_hit_monitor()
    _sixdim_cache_load()
    # 恢复当天 ctamap 快照：进程重启后不必再向 OpenVLab 请求一次隐波分位
    if IV_DAILY_ONLY:
        _openvlab_ctamap_snapshot_load()
    _start_sixdim_auto_thread()
    # 启动后先补齐隐波分位：老缓存没有 vol_metrics，等第一轮算分太慢，这里一次 ctamap 全补
    threading.Thread(
        target=lambda: _sixdim_backfill_vol_metrics(_sixdim_auto_targets()),
        name="sixdim-iv-backfill",
        daemon=True,
    ).start()
    # 启动 ws 推送循环（K 线增量推送），否则前端订阅后收不到实时更新
    await hub.start()
    # 天勤登录 + 建连需十几秒到几十秒，启动即预热，避免首个切换请求干等超时
    try:
        svc.prewarm()
    except Exception:
        pass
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


app.add_middleware(StaticCacheMiddleware)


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
def home(request: Request):
    p = WEB_UI / "index.html"
    if not p.exists():
        return HTMLResponse("<h1>missing web_ui/index.html</h1>", status_code=404)
    # 用 mtime+size 生成强 ETag；命中浏览器缓存条件请求时直接 304，
    # 避免每次刷新都重传 ~450KB 的单文件页面。
    try:
        st = p.stat()
        etag = '"%x-%x"' % (int(st.st_mtime), int(st.st_size))
    except Exception:
        etag = ""
    headers = {"Cache-Control": "no-cache"}
    if etag:
        headers["ETag"] = etag
        inm = str(request.headers.get("if-none-match") or "").strip()
        if inm and inm == etag:
            return Response(status_code=304, headers=headers)
    return FileResponse(str(p), headers=headers)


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


@app.get("/vendor/{filename}")
def vendor_asset(filename: str):
    # 本地化的第三方库（lightweight-charts / lucide），避免外网 CDN 阻塞首屏或离线不可用
    safe = os.path.basename(str(filename or ""))
    if not safe or safe != filename or not safe.endswith((".js", ".css")):
        return HTMLResponse("not found", status_code=404)
    p = WEB_UI / "vendor" / safe
    if not p.exists():
        return HTMLResponse("not found", status_code=404)
    # 版本固定，可长期缓存，减少重复下载
    return FileResponse(str(p), headers={"Cache-Control": "public, max-age=31536000, immutable"})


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
    if df is None:
        return [], [], [], [], [], [], []
    try:
        n_rows = int(len(df))
    except Exception:
        return [], [], [], [], [], [], []
    if n_rows <= 0:
        return [], [], [], [], [], [], []
    # 列式取数：一次性 tolist() 比 iterrows() 逐行 row.get() 快一个数量级。
    # 缺列时退回等长占位，保持与原先“缺列 -> nan”的语义一致。
    def col(name):
        try:
            if name in df.columns:
                return df[name].tolist()
        except Exception:
            pass
        return [float("nan")] * n_rows

    raw_dt = col("datetime")
    o_col = col("open")
    h_col = col("high")
    l_col = col("low")
    c_col = col("close")
    v_col = col("volume")
    # open_interest 兼容老字段：open_interest > open_oi > oi
    try:
        if "open_interest" in df.columns:
            oi_col = df["open_interest"].tolist()
        elif "open_oi" in df.columns:
            oi_col = df["open_oi"].tolist()
        elif "oi" in df.columns:
            oi_col = df["oi"].tolist()
        else:
            oi_col = [float("nan")] * n_rows
    except Exception:
        oi_col = [float("nan")] * n_rows

    t_ms: List[int] = []
    o: List[float] = []
    h: List[float] = []
    l: List[float] = []
    c: List[float] = []
    v: List[float] = []
    oi: List[float] = []
    to_float = float
    isfinite = math.isfinite
    nan = float("nan")
    for i in range(n_rows):
        # 时间单位推断：ns > 1e13 转 ms，秒级 < 1e10 转 ms，其余视为 ms 原值
        try:
            x = int(raw_dt[i])
            tm = x // 1_000_000 if x > 10_000_000_000_000 else (x if x > 10_000_000_000 else x * 1000)
        except Exception:
            continue
        if tm <= 0:
            continue
        try:
            oo = to_float(o_col[i])
            hh = to_float(h_col[i])
            ll = to_float(l_col[i])
            cc = to_float(c_col[i])
            vv = to_float(v_col[i])
        except Exception:
            continue
        if not (isfinite(oo) and isfinite(hh) and isfinite(ll) and isfinite(cc) and isfinite(vv)):
            continue
        try:
            oiv = to_float(oi_col[i])
        except Exception:
            oiv = nan
        t_ms.append(int(tm))
        o.append(oo)
        h.append(hh)
        l.append(ll)
        c.append(cc)
        v.append(vv)
        oi.append(oiv if isfinite(oiv) else nan)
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
    # 每个 bucket 用一个定长 list 直接存 [time, open, high, low, close, volume, oi]，
    # 避免原先“建 dict -> 再遍历拆回 7 个 list”的两次全量往返。
    buckets: Dict[int, List[float]] = {}
    order: List[int] = []
    isfinite = math.isfinite
    nan = float("nan")
    for i in range(n):
        tm = int(t_ms[i])
        oo = float(o[i])
        hh = float(h[i])
        ll = float(l[i])
        cc = float(c[i])
        vv = float(v[i])
        if tm <= 0 or not (isfinite(oo) and isfinite(hh) and isfinite(ll) and isfinite(cc) and isfinite(vv)):
            continue
        try:
            oiv = float(oi[i])
        except Exception:
            oiv = nan
        if not isfinite(oiv):
            oiv = nan
        bucket = (tm // bucket_ms) * bucket_ms
        cur = buckets.get(bucket)
        if cur is None:
            buckets[bucket] = [float(bucket), oo, hh, ll, cc, vv, oiv]
            order.append(bucket)
            continue
        if hh > cur[2]:
            cur[2] = hh
        if ll < cur[3]:
            cur[3] = ll
        cur[4] = cc
        cur[5] = cur[5] + vv
        cur[6] = oiv
    out_t: List[int] = []
    out_o: List[float] = []
    out_h: List[float] = []
    out_l: List[float] = []
    out_c: List[float] = []
    out_v: List[float] = []
    out_oi: List[float] = []
    for key in order:
        item = buckets[key]
        out_t.append(int(item[0]))
        out_o.append(item[1])
        out_h.append(item[2])
        out_l.append(item[3])
        out_c.append(item[4])
        out_v.append(item[5])
        out_oi.append(item[6])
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
    need_len = min(5000, max(120, source_limit))
    # 已订阅过的品种/周期直接用缓存返回，切回来秒开
    cached_pair = svc0.cached_klines(resolved_symbol, source_bar_seconds)
    if cached_pair is not None:
        klines, quote = cached_pair
    else:
        klines, quote = svc0.ensure(resolved_symbol, source_bar_seconds, data_length=need_len)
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
    raw_limit = source_limit if source_bar_seconds != target_bar_seconds else limit2
    t_ms, o, h, l, c, v, oi = _series_from_klines(klines, raw_limit)
    if source_bar_seconds != target_bar_seconds:
        t_ms, o, h, l, c, v, oi = _aggregate_ohlcv_series(t_ms, o, h, l, c, v, oi, source_bar_seconds, target_bar_seconds)
        t_ms, o, h, l, c, v, oi = t_ms[-limit2:], o[-limit2:], h[-limit2:], l[-limit2:], c[-limit2:], v[-limit2:], oi[-limit2:]
    candles = candles_from_ohlcv(t_ms, o, h, l, c, v, target_bar_seconds)
    _, _, osc = cvd_oscillator(candles, fast=34, slow=200)
    n = min(len(t_ms), len(o), len(h), len(l), len(c), len(v), len(oi), len(osc))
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
        "options_underlying": str((gex_payload.get("data") or {}).get("underlying") or "") if gex_payload.get("ok") else "",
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


SERIES_CACHE_TTL_SEC = max(1.0, float(os.environ.get("SERIES_CACHE_TTL_SEC", "30") or 30))
_SERIES_CACHE: Dict[tuple, Dict[str, object]] = {}
_SERIES_CACHE_LOCK = threading.RLock()
_SERIES_CACHE_MAX = 128
# 同一 cache_key 的并发请求合并（single-flight），避免重复计算排队
_SERIES_FLIGHT: Dict[tuple, Dict[str, object]] = {}
_SERIES_FLIGHT_LOCK = threading.RLock()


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
async def api_series(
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
        # 品种/周期刚切换时，同一份数据可能被多个请求同时拉取（首屏 + 预热 + 各指标接口），
        # 这里按 cache_key 合并成一次计算，其余请求等待结果，避免排队叠加变慢
        leader, flight = False, None
        with _SERIES_FLIGHT_LOCK:
            flight = _SERIES_FLIGHT.get(cache_key)
            if flight is None:
                flight = {"event": threading.Event(), "data": None, "error": None}
                _SERIES_FLIGHT[cache_key] = flight
                leader = True
        if not leader:
            # 等待共享计算结束用线程（不阻塞事件循环），否则本 async 路由会卡住其它请求
            await asyncio.to_thread(flight["event"].wait, 60)
            if flight["data"] is not None:
                return JSONResponse(flight["data"])
            if flight["error"]:
                return JSONResponse({"ok": False, "error": flight["error"]}, status_code=500)
        try:
            # compute_series 是同步阻塞的 CPU/IO 计算，放到线程池执行，避免拖慢事件循环
            data = await asyncio.to_thread(
                compute_series,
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
            flight["data"] = data
            if data is None:  # 理论上不会发生；唤醒等待者避免其空等 60s
                flight["error"] = "empty series result"
            return JSONResponse(data)
        except Exception as e:
            flight["error"] = str(e)
            return JSONResponse({"ok": False, "error": str(e)}, status_code=500)
        finally:
            with _SERIES_FLIGHT_LOCK:
                _SERIES_FLIGHT.pop(cache_key, None)
            flight["event"].set()
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


SIXDIM_CACHE_TTL_SEC = float(os.environ.get("SIXDIM_CACHE_TTL_SEC", "600") or 600)
# 大模型调用失败后的重试冷却：冷却期内详情直接返回上一次结果，避免每次请求都卡满模型超时
SIXDIM_LLM_RETRY_COOLDOWN_SEC = max(0.0, float(os.environ.get("SIXDIM_LLM_RETRY_COOLDOWN_SEC", "60") or 60))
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
# 东方财富兜底单独一个池：兜底请求再慢也挤不掉期限结构/仓单/席位这些主链路请求
_SIXDIM_EM_POOL = ThreadPoolExecutor(max_workers=max(1, int(os.environ.get("SIXDIM_EM_WORKERS", "2"))), thread_name_prefix="sixdim-em")
# 单个品种等待外部上下文（期限结构/仓单/席位）的上限，超时就先出分，缺失维度按剩余权重归一化
SIXDIM_CTX_WAIT_SEC = max(1.0, float(os.environ.get("SIXDIM_CTX_WAIT_SEC", "8")))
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

# 生意社「现期表」：商品中文名 -> 现货价（元/吨，部分品种单位不同，仅作展示）
SIXDIM_SPOT_URL = str(os.environ.get("SIXDIM_SPOT_URL", "https://www.100ppi.com/sf/"))
SIXDIM_SPOT_TTL_SEC = max(300, int(os.environ.get("SIXDIM_SPOT_TTL_SEC", "86400")))
SIXDIM_SPOT_TIMEOUT_SEC = max(3.0, float(os.environ.get("SIXDIM_SPOT_TIMEOUT_SEC", "10")))
# 现期表中商品名与期货品种代码的对应关系
SIXDIM_SPOT_NAMES = {
    "CU": "铜", "AL": "铝", "ZN": "锌", "PB": "铅", "NI": "镍", "SN": "锡",
    "AU": "黄金", "AG": "白银", "RB": "螺纹钢", "WR": "线材", "HC": "热轧卷板",
    "SS": "不锈钢", "RU": "天然橡胶", "BR": "丁二烯橡胶", "FU": "燃料油", "BU": "石油沥青", "SP": "纸浆",
    "TA": "PTA", "SR": "白糖", "CF": "棉花", "OI": "菜籽油OI", "MA": "甲醇MA", "CY": "棉纱",
    "FG": "玻璃", "RM": "菜籽粕", "SF": "硅铁", "SM": "锰硅", "UR": "尿素", "SA": "纯碱",
    "PF": "涤纶短纤", "PX": "PX", "SH": "烧碱", "PR": "瓶片",
    "P": "棕榈油", "V": "聚氯乙烯", "L": "聚乙烯", "PP": "聚丙烯", "A": "豆一", "M": "豆粕",
    "Y": "豆油", "C": "玉米", "J": "焦炭", "JM": "焦煤", "I": "铁矿石", "JD": "鸡蛋",
    "EG": "乙二醇", "EB": "苯乙烯", "PG": "液化石油气", "LH": "生猪", "BZ": "纯苯",
    "SI": "工业硅", "LC": "碳酸锂", "PS": "多晶硅",
}
_SPOT_PRICE_LOCK = threading.RLock()
_SPOT_PRICE_CACHE: Dict[str, object] = {"t": 0.0, "map": None}
_SPOT_BASE_CACHE: Dict[str, object] = {"t": 0.0, "map": None}
# 生意社基准价「行情一览」（m1 移动站）：一次返回全部品种当日基准价，作为现期表未覆盖品种的补充
SIXDIM_SPOT_BASE_URL = str(os.environ.get("SIXDIM_SPOT_BASE_URL", "https://m1.100ppi.com/monitor"))
# 基准价表中商品名与期货品种代码的对应关系
SIXDIM_SPOT_BASE_NAMES = {
    "CU": "铜", "AL": "铝", "ZN": "锌", "PB": "铅", "NI": "镍", "SN": "锡",
    "AU": "黄金", "AG": "白银", "RB": "螺纹钢", "WR": "线材", "HC": "热轧板卷",
    "SS": "不锈钢卷", "RU": "天然橡胶", "FU": "燃料油", "BU": "沥青", "SP": "木浆",
    "TA": "PTA", "SR": "白糖", "CF": "皮棉", "CY": "棉纱",
    "FG": "玻璃", "RM": "菜籽粕", "SF": "硅铁", "SM": "锰硅", "UR": "尿素",
    "PF": "涤纶短纤", "PX": "PX", "PR": "PET", "V": "PVC", "L": "LLDPE",
    "P": "棕榈油", "M": "豆粕", "Y": "大豆油", "A": "大豆", "C": "玉米",
    "I": "铁矿石", "JD": "鸡蛋", "EG": "乙二醇", "EB": "苯乙烯", "LH": "生猪",
    "BZ": "纯苯", "SI": "金属硅", "LC": "碳酸锂", "PS": "多晶硅",
}


def _sixdim_fetch_html(url: str, cookie: str = "") -> str:
    """抓取生意社页面；站点有 JS 反爬，首次响应会下发 HW_CHECK cookie，需带上再请求一次。"""
    ua = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
          "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")

    def _get(cookie_value: str = "") -> str:
        headers = {"User-Agent": ua, "Referer": "https://www.100ppi.com/"}
        if cookie_value:
            headers["Cookie"] = cookie_value
        req = urllib.request.Request(url, headers=headers, method="GET")
        with urllib.request.build_opener().open(req, timeout=SIXDIM_SPOT_TIMEOUT_SEC) as resp:
            return resp.read().decode("utf-8", errors="replace")

    html = _get(cookie)
    if "HW_CHECK" in html:
        m = re.search(r'_0x2\s*=\s*"([0-9a-f]{8,})"', html)
        token = (m.group(1) if m else "") or cookie.replace("HW_CHECK=", "") or "46e2ced1f148bd9a0b7f46eb7d922d44"
        html = _get(f"HW_CHECK={token}")
    return html


def _fetch_sixdim_spot_table() -> Optional[Dict[str, float]]:
    """抓取生意社现期表，返回 {商品名: 现货价}。"""
    html = _sixdim_fetch_html(SIXDIM_SPOT_URL)
    # 表格中没有嵌套结构：直接从表头开始切到本表结束，
    # 但需跳过行内用于展示现期差的嵌套 <table>，因此用「下一个主表头行」做边界
    marker = 'id="fdata"'
    if marker not in html:
        return None
    table = html.split(marker, 1)[1]
    table = table.split("</table>", 1)[0] if table.count("<tr") <= 2 else table
    rows = re.split(r"(?i)<tr\b", table)[1:]
    result: Dict[str, float] = {}
    for row in rows:
        cells = re.split(r"(?i)<td\b", row)[1:]
        if len(cells) < 2:
            continue
        name = re.sub(r"<[^>]+>", "", cells[0].split(">", 1)[-1]).replace("&nbsp;", "").strip()
        spot = re.sub(r"<[^>]+>", "", cells[1].split(">", 1)[-1]).replace("&nbsp;", "").replace(",", "").strip()
        if not name or name.startswith(("商品", "价格")):
            continue
        try:
            price = float(spot)
        except Exception:
            continue
        if math.isfinite(price) and price > 0:
            result[name] = price
    return result or None


def _fetch_sixdim_spot_base_table() -> Optional[Dict[str, float]]:
    """抓取生意社基准价行情一览，返回 {商品名: 当日基准价}。"""
    html = _sixdim_fetch_html(SIXDIM_SPOT_BASE_URL)
    result: Dict[str, float] = {}
    for row in re.findall(r"(?s)<tr\b.*?</tr>", html):
        pair = re.search(r'(?s)<p class="vhjiap2">(.*?)</p>\s*<p class="jiap1">', row)
        price = re.search(r'(?s)class="vhjiaitem2"[^>]*>\s*([\d.]+)', row)
        if not pair or not price:
            continue
        name = re.sub(r"<[^>]+>", "", pair.group(1)).replace("&nbsp;", "").strip()
        try:
            value = float(price.group(1))
        except Exception:
            continue
        # 同名商品可能出现多规格，取首次出现的（列表已按默认口径排序）
        if name and math.isfinite(value) and value > 0 and name not in result:
            result[name] = value
    return result or None


def _cached_spot_table(cache: Dict[str, object], fetcher) -> Optional[Dict[str, float]]:
    """现货价按自然日缓存：当天已成功抓取过就直接复用，次日首次调用才重新抓取。"""
    today = datetime.now().strftime("%Y-%m-%d")
    now = time.time()
    with _SPOT_PRICE_LOCK:
        cached = cache.get("map")
        if isinstance(cached, dict) and cached:
            if cache.get("day") == today:
                return dict(cached)
            # 兼容不以自然日为准的 TTL 配置
            if float(cache.get("t") or 0.0) and (now - float(cache.get("t"))) <= SIXDIM_SPOT_TTL_SEC:
                return dict(cached)
    try:
        table = fetcher()
    except Exception:
        table = None
    if not table:
        return dict(cached) if isinstance(cached, dict) and cached else None
    with _SPOT_PRICE_LOCK:
        cache["t"] = now
        cache["day"] = today
        cache["map"] = table
    return dict(table)


def _sixdim_spot_table() -> Optional[Dict[str, float]]:
    """现期表现货价（主来源）。"""
    return _cached_spot_table(_SPOT_PRICE_CACHE, _fetch_sixdim_spot_table)


def _sixdim_spot_base_table() -> Optional[Dict[str, float]]:
    """基准价行情一览（现期表未覆盖的品种从这取）。"""
    return _cached_spot_table(_SPOT_BASE_CACHE, _fetch_sixdim_spot_base_table)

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


def _sixdim_spot_price(product: str, exchange: str, term_structure: Optional[Dict[str, object]] = None) -> Optional[Dict[str, object]]:
    """现货价格：先取生意社现期表，未覆盖的品种再取生意社基准价，最后才用期限结构外推兜底。"""
    product = str(product or "").strip().upper()
    exchange = str(exchange or "").strip().upper()
    if not product:
        return None
    name = SIXDIM_SPOT_NAMES.get(product)
    table = _sixdim_spot_table()
    if table and name and table.get(name):
        return {"spot": float(table[name]), "source": "100ppi", "name": name}
    base_name = SIXDIM_SPOT_BASE_NAMES.get(product)
    base_table = _sixdim_spot_base_table()
    if base_table and base_name and base_table.get(base_name):
        return {"spot": float(base_table[base_name]), "source": "100ppi_base", "name": base_name}
    implied = _sixdim_implied_spot(product, exchange, term_structure)
    if isinstance(implied, dict):
        implied["source"] = "implied"
    return implied


def _sixdim_implied_spot(product: str, exchange: str, term_structure: Optional[Dict[str, object]] = None) -> Optional[Dict[str, object]]:
    """由最近月合约与远期曲线推算现货（基差）。

    现货 ≈ 近月合约价 - (远月价 - 近月价) / 月份间隔 * 近月交割距今月数；
    即用曲线斜率把近月价格外推回“今天”，可近似免去仓储/利率假设。
    """
    if not product or not isinstance(term_structure, dict):
        return None
    exps = term_structure.get("exps")
    if not isinstance(exps, dict) or not exps:
        return None
    rows: List[Tuple[str, float, float]] = []
    for exp, info in exps.items():
        if not isinstance(info, dict):
            continue
        price = None
        for key in ("future_tday", "future_yday", "bid", "ask"):
            try:
                num = float(info.get(key))
            except Exception:
                continue
            if math.isfinite(num) and num > 0:
                price = num
                break
        if price is None:
            continue
        m = re.match(r"^(\d{4})(\d{2})$", str(exp))
        if not m:
            continue
        try:
            maturity_ts = datetime(int(m.group(1)), int(m.group(2)), 15).timestamp()
        except Exception:
            continue
        rows.append((str(exp), maturity_ts, price))
    if not rows:
        return None
    rows.sort(key=lambda item: item[1])
    now_ts = time.time()
    front = rows[0]
    months_to_front = max(0.0, (front[1] - now_ts) / (30.4 * 86400))
    base = front[2]
    slope = 0.0
    ref = None
    for row in rows[1:]:
        months = (row[1] - front[1]) / (30.4 * 86400)
        if months >= 1.0:
            ref = (months, row[2])
            break
    if ref is not None:
        slope = (ref[1] - base) / ref[0]
    spot = base - slope * months_to_front
    if not math.isfinite(spot) or spot <= 0:
        return None
    return {
        "spot": round(spot, 4),
        "contract": str(term_structure.get("front") or front[0]),
        "basis": round(spot - base, 4),
    }


# ---------------- 东方财富兜底：OpenVLab 额度耗尽/缺数据时使用 ----------------
EM_DATACENTER_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
EM_FUTSSE_URL = "https://futsseapi.eastmoney.com"
EM_TOKEN = str(os.environ.get("EM_FUTURES_TOKEN", "1101ffec61617c93d76e2a629e83fb8b")).strip()
# 东方财富行情板块代码：115 郑商所 / 113 大商所 / 114 上期所 / 8 中金所 / 225 广期所 / 142 上期能源
EM_MARKET_SECTORS = (115, 113, 114, 8, 225, 142)
_EM_STOCK_CACHE: Dict[str, Dict[str, object]] = {}  # 品种 -> {"t": epoch, "value": dict|None}
_EM_STOCK_LOCK = threading.RLock()
_EM_SEGMENTS: Dict[int, List[int]] = {}  # 板块 -> 品种段编号


def _sixdim_em_get_json(url: str, params: Optional[Dict[str, object]] = None, referer: str = "https://data.eastmoney.com/") -> Optional[Dict[str, object]]:
    query = f"?{urllib.parse.urlencode(params)}" if params else ""
    headers = {
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36",
        "Referer": referer,
    }
    req = urllib.request.Request(f"{url}{query}", headers=headers, method="GET")
    with urllib.request.urlopen(req, timeout=SIXDIM_EXT_TIMEOUT_SEC) as resp:
        body = json.loads(resp.read().decode("utf-8", errors="replace") or "{}")
    return body if isinstance(body, dict) else None


def _em_report(report: str, columns: str, filter_expr: str, page_size: int = 3, sort_columns: str = "TRADE_DATE") -> List[Dict[str, object]]:
    params = {
        "reportName": report,
        "columns": columns,
        "filter": filter_expr,
        "pageNumber": 1,
        "pageSize": page_size,
        "sortColumns": sort_columns,
        "sortTypes": -1,
    }
    body = _sixdim_em_get_json(EM_DATACENTER_URL, params) or {}
    result = body.get("result")
    rows = result.get("data") if isinstance(result, dict) else None
    return [row for row in rows or [] if isinstance(row, dict)]


def _em_warehouse_for_product(product: str) -> Optional[Dict[str, object]]:
    """东方财富仓单日报（RPT_FUTU_STOCKDATA）：取最近 31 个交易日的仓单量，口径与 OpenVLab 仓单一致。"""
    key = str(product or "").strip().upper()
    if not key:
        return None
    now = time.time()
    with _EM_STOCK_LOCK:
        cached = _EM_STOCK_CACHE.get(key)
        if cached and (now - float(cached.get("t") or 0.0)) <= SIXDIM_EXT_TTL_SEC:
            value = cached.get("value")
            return dict(value) if isinstance(value, dict) else None
    rows: List[Dict[str, object]] = []
    try:
        rows = _em_report(
            "RPT_FUTU_STOCKDATA",
            "SECURITY_CODE,TRADE_DATE,ON_WARRANT_NUM,ADDCHANGE,UNIT",
            f'(SECURITY_CODE="{key}")',
            page_size=60,
        )
    except Exception:
        rows = []
    # 接口已按交易日倒序且每个品种每日一行，直接取最近 31 个交易日
    by_day: Dict[str, float] = {}
    for row in rows:
        day = str(row.get("TRADE_DATE") or "")[:10]
        try:
            num = float(row.get("ON_WARRANT_NUM"))
        except (TypeError, ValueError):
            continue
        if day and math.isfinite(num) and num >= 0:
            by_day[day] = num
    series: List[float] = []
    days: List[str] = []
    unit = ""
    for day in sorted(by_day):
        series.append(by_day[day])
        days.append(day)
    for row in rows:
        if row.get("UNIT"):
            unit = str(row.get("UNIT"))
            break
    if len(series) > 31:
        series = series[-31:]
        days = days[-31:]
    asof = days[-1] if days else ""
    value: Optional[Dict[str, object]] = None
    if series:
        latest = series[-1]
        if latest <= 0:
            # 仓单已清零（如苹果），持续期为 0 且截至日期长期不变，说明不再更新，视为无有效库存数据
            value = None
            series = []
        else:
            prev = series[-2] if len(series) >= 2 else None
            # 周变化：以 5 个交易日前为基准；东财仓单含 0 值，按相对基准的变化率计算
            week_base = series[-6] if len(series) >= 6 else None
            week_change = round(latest - week_base, 2) if week_base is not None else None
            ratio: Optional[float] = None
            if week_base:
                ratio = round((latest - week_base) / week_base, 4)
            elif week_base == 0 and latest > 0:
                ratio = 1.0
            elif prev:
                ratio = 0.0
            value = {
                "product": key,
                "product_name": key,
                "type": "em_warehouse",
                "source": "eastmoney",
                "unit": unit,
                "latest": latest,
                "week_change": week_change,
                "increaseNumber": None if prev is None else round(latest - prev, 2),
                "increaseRatio": ratio,
                "weekRatio": ratio,
                "asof": asof or _sixdim_warehouse_latest_day(),
                "points": len(series),
            }
    if value is None and not series:
        # 仓单存量缺失时，用最近一日的仓单变化量判断累库/去库
        for row in rows:
            try:
                inc = float(row.get("ADDCHANGE"))
            except (TypeError, ValueError):
                continue
            if math.isfinite(inc) and inc != 0:
                value = {
                    "product": key,
                    "product_name": key,
                    "type": "em_warehouse",
                    "source": "eastmoney",
                    "unit": str(row.get("UNIT") or ""),
                    "latest": 0.0,
                    "week_change": None,
                    "increaseNumber": inc,
                    "increaseRatio": None,
                    "asof": str(row.get("TRADE_DATE") or "")[:10],
                    "points": 1,
                }
                break
    with _EM_STOCK_LOCK:
        _EM_STOCK_CACHE[key] = {"t": now, "value": value}
        if len(_EM_STOCK_CACHE) > 256:
            for k in sorted(_EM_STOCK_CACHE, key=lambda x: float(_EM_STOCK_CACHE[x].get("t") or 0.0))[:128]:
                _EM_STOCK_CACHE.pop(k, None)
    return dict(value) if value else None


def _em_market_list(sector: int) -> List[Dict[str, object]]:
    """东方财富某交易所板块的全部合约（含品种、持仓量、成交量）。"""
    body = _sixdim_em_get_json(
        f"{EM_FUTSSE_URL}/list/{int(sector)}",
        {"orderBy": "dm", "sort": "asc", "pageSize": 1000, "pageIndex": 0, "token": EM_TOKEN, "field": "dm,sc,name,p,vol,ccl"},
    ) or {}
    rows = body.get("list")
    return [row for row in rows or [] if isinstance(row, dict)]


def _em_variety_segments(sector: int) -> List[int]:
    """返回板块下的品种段编号。

    首条合约的 sc 字段就是板块内最后一个品种段，按 1..sc 逐个探测可覆盖全部品种；
    探测结果缓存 6 小时，避免每个品种都重复扫描。
    """
    sector = int(sector)
    with _EM_STOCK_LOCK:
        if sector in _EM_SEGMENTS:
            return list(_EM_SEGMENTS[sector])
    body = _sixdim_em_get_json(
        f"{EM_FUTSSE_URL}/list/{sector}",
        {"orderBy": "dm", "sort": "asc", "pageSize": 1, "pageIndex": 0, "token": EM_TOKEN, "field": "dm,sc,name"},
    ) or {}
    rows = body.get("list") or []
    last_seg = 0
    for row in rows:
        if isinstance(row, dict) and str(row.get("sc") or "").isdigit():
            last_seg = int(row.get("sc"))
    segments: List[int] = []
    for seg in range(1, last_seg + 1):
        try:
            body = _sixdim_em_get_json(
                f"{EM_FUTSSE_URL}/list/variety/{sector}/{seg}",
                {"orderBy": "dm", "sort": "asc", "pageSize": 300, "pageIndex": 0, "token": EM_TOKEN, "field": "dm,name,p"},
            ) or {}
        except Exception:
            continue
        if body.get("list"):
            segments.append(seg)
    if segments:
        with _EM_STOCK_LOCK:
            _EM_SEGMENTS[sector] = segments
    return segments


def _em_variety_contracts(sector: int, segment: int) -> List[Dict[str, object]]:
    body = _sixdim_em_get_json(
        f"{EM_FUTSSE_URL}/list/variety/{int(sector)}/{int(segment)}",
        {"orderBy": "dm", "sort": "asc", "pageSize": 200, "pageIndex": 0, "token": EM_TOKEN, "field": "dm,name,p,vol,ccl"},
    ) or {}
    rows = body.get("list")
    return [row for row in rows or [] if isinstance(row, dict)]


def _num_or_zero(value: object) -> float:
    try:
        num = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0.0
    return num if math.isfinite(num) else 0.0


def _em_contract_oi(sector: int, code: str) -> Optional[float]:
    """单个合约的持仓量；行情接口路径固定为 {板块}_{合约}。"""
    try:
        body = _sixdim_em_get_json(f"{EM_FUTSSE_URL}/static/{int(sector)}_{urllib.parse.quote(code)}_qt", {"token": EM_TOKEN}) or {}
    except Exception:
        return None
    qt = body.get("qt")
    if not isinstance(qt, dict):
        return None
    try:
        oi = float(qt.get("ccl"))
    except (TypeError, ValueError):
        return None
    return oi if math.isfinite(oi) and oi > 0 else None


def _em_options_dim_payload(product: str) -> Optional[Dict[str, object]]:
    """东方财富兜底：同品种各月期货的持仓量与成交活跃度。

    东方财富期货接口的合约列表只含期货，期权需按 品种+月份+C/P+行权价 拼代码，
    期货持仓量无法区分多空方向，因此这里把“期权情绪”降级为“资金参与度”参考，
    由大模型结合其他维度判读，不单独给出方向。
    取不到结果时不影响主评分：调用方只做非阻塞取值，超时即放弃。
    结果按品种缓存，避免每次评分都重新请求。
    """
    match = re.match(r"^([A-Za-z]+)", str(product or "").strip())
    if not match:
        return None
    prefix = match.group(1).upper()
    key = f"opt:{prefix}"
    now = time.time()
    with _EM_STOCK_LOCK:
        cached = _EM_STOCK_CACHE.get(key)
        if cached and (now - float(cached.get("t") or 0.0)) <= SIXDIM_EXT_TTL_SEC:
            value = cached.get("value")
            return dict(value) if isinstance(value, dict) else None
    code_pattern = re.compile(rf"^{re.escape(prefix)}\d+$")
    total_oi = 0.0
    total_vol = 0.0
    contracts = 0
    for sector in EM_MARKET_SECTORS:
        try:
            rows = _em_market_list(sector)
        except Exception:
            continue
        matched = [row for row in rows if code_pattern.match(str(row.get("dm") or "").strip().upper())]
        if not matched:
            continue
        for row in matched:
            total_oi += max(0.0, _num_or_zero(row.get("ccl")))
            total_vol += max(0.0, _num_or_zero(row.get("vol")))
            contracts += 1
        break
    value: Optional[Dict[str, object]] = None
    if contracts >= 2 and total_oi > 0:
        turnover = round(total_vol / total_oi, 4) if total_oi else None
        evidence = (
            f"东方财富期货持仓合计 {total_oi:.0f}、成交 {total_vol:.0f}"
            f"（{contracts} 个合约；成交/持仓 {turnover if turnover is not None else '—'}；"
            "期货持仓不区分多空，仅作资金参与度参考）"
        )
        value = {
            "signal": 0,
            "signal_code": "neutral",
            "label": "中性",
            "score": 0.0,
            "evidence": evidence,
            "desc": evidence,
            "source": "eastmoney",
            "available": True,
            "stale": False,
            "proxy": "futures_oi",
        }
    with _EM_STOCK_LOCK:
        _EM_STOCK_CACHE[key] = {"t": now, "value": value}
    return dict(value) if value else None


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
        if (not force_refresh) and cached and _sixdim_cache_entry_fresh(cached, use_llm):
            payload = dict(cached.get("payload") or {})
            # 大模型请求只在缓存本身就是模型结果时直接复用；
            # 规则结果（如模型调用失败后写入的降级结果）要等冷却期结束再重试，避免每次请求都卡满超时。
            is_llm_result = str(payload.get("engine") or "rule") == "llm"
            if (not use_llm) or is_llm_result or (now - float(cached.get("t", 0.0))) < SIXDIM_LLM_RETRY_COOLDOWN_SEC:
                return payload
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
    if not dims.get("options", {}).get("available") and isinstance(ctx.get("options_fallback"), dict):
        dims["options"] = dict(ctx["options_fallback"])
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
    result["spot"] = ctx.get("spot")
    result["spot_source"] = ctx.get("spot_source") or ""
    result["gex_error"] = str(raw.get("gex_error") or "")
    result["options_underlying"] = str(raw.get("options_underlying") or "")
    result["context_status"] = dict(ctx.get("context_status") or {})
    # 平值隐波百分位随评分结果一并带出，自选列表用它显示隐波分位（无需额外请求）
    if isinstance(ctx.get("vol_metrics"), dict):
        result["vol_metrics"] = dict(ctx["vol_metrics"])
    else:
        # 算分时 ctamap 还没拉到（如刚启动）时，回头用已到位的 ctamap 补齐，避免列表出现 "--"
        try:
            item = _ctamap_lookup_item(resolved)
        except Exception:
            item = None
        if isinstance(item, dict):
            result["vol_metrics"] = {
                "atmv_current": _safe_float(item.get("atmv_current")),
                "atmv_percentile": _safe_float(item.get("atmv_percentile")),
                "rv22": _safe_float(item.get("rv22")),
                "skew_current": _safe_float(item.get("skew_current")),
                "skew_percentile": _safe_float(item.get("skew_percentile")),
            }
    # 报告更新时间：本次评分实际算完的时刻，前端在副标题后展示
    result["updated_at"] = datetime.fromtimestamp(now).strftime("%Y-%m-%d %H:%M")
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
    # 手动/按需计算的评分也立即落盘，保证重启后仍能从磁盘恢复（否则重启即丢失）
    threading.Thread(target=_sixdim_cache_save, name="sixdim-cache-save", daemon=True).start()
    return result


def _sixdim_summary_only(result: Dict[str, object]) -> Dict[str, object]:
    """列表摘要。隐波百分位缺失时用已拉取的 ctamap 回退补一次（纯内存，不发请求）。"""
    summary = {
        "symbol": result.get("symbol"),
        "ok": bool(result.get("ok")),
        "error": result.get("error"),
        **sixdim_score.summarize(result),
    }
    if summary.get("atmv_percentile") is None:
        try:
            item = _ctamap_lookup_item(_sixdim_target_resolved(str(result.get("resolved_symbol") or result.get("symbol") or "")))
        except Exception:
            item = None
        if isinstance(item, dict):
            summary["atmv_percentile"] = _safe_float(item.get("atmv_percentile"))
    return summary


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
    if not dims.get("options", {}).get("available") and isinstance(ctx.get("options_fallback"), dict):
        dims["options"] = dict(ctx["options_fallback"])
    t_ms = list(series.get("t_ms") or [])
    result = sixdim_score.aggregate(sym, dims, last_bar_ms=(int(t_ms[-1]) if t_ms else None), now_ms=int(time.time() * 1000))
    result["ok"] = True
    result["engine"] = "rule"
    result["llm"] = {}
    result["resolved_symbol"] = resolved
    vol_metrics = ctx.get("vol_metrics")
    result["partial"] = True
    if isinstance(vol_metrics, dict):
        result["vol_metrics"] = dict(vol_metrics)
    else:
        try:
            item = _ctamap_lookup_item(resolved)
        except Exception:
            item = None
        if isinstance(item, dict):
            result["vol_metrics"] = {
                "atmv_current": _safe_float(item.get("atmv_current")),
                "atmv_percentile": _safe_float(item.get("atmv_percentile")),
                "rv22": _safe_float(item.get("rv22")),
                "skew_current": _safe_float(item.get("skew_current")),
                "skew_percentile": _safe_float(item.get("skew_percentile")),
            }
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
    exchange_id = str(resolved.split(".", 1)[0] if "." in resolved else "").strip().upper()

    # 期限结构 / 仓单 / 席位排名都是网络请求：席位查询首次较慢，
    # 放到独立线程并发执行，避免串行叠加导致单个品种要等 20 秒以上。
    bar_times = list(series.get("t_ms") or [])
    term_fut = _SIXDIM_CTX_POOL.submit(_sixdim_safe_call, _openvlab_term_structure, product)
    wh_fut = _SIXDIM_CTX_POOL.submit(_sixdim_safe_call, _openvlab_warehouse_for_product, product)
    seat_fut = _SIXDIM_CTX_POOL.submit(_sixdim_safe_call, _sixdim_seat_net, product, bar_times, resolved)
    # 东方财富兜底只作为「OpenVLab 缺数据」时的补充，不能和主链路抢线程池：
    # 它放在独立的小线程池里，取不到就直接跳过，绝不影响主评分。
    em_wh_fut = _SIXDIM_EM_POOL.submit(_sixdim_safe_call, _em_warehouse_for_product, product)
    # 平值隐波(ATMV)/偏度指标：来自 OpenVLab 波动率数据，用于「期权情绪」维度。
    # 与席位/期限结构并发执行，超时按缺失处理，不拖慢主评分。
    vol_fut = _SIXDIM_CTX_POOL.submit(_sixdim_safe_call, _match_openvlab_option_metrics, resolved)
    em_opt_fut = None
    if not isinstance(gex, dict) or not isinstance(gex.get("oi_pcr"), (dict, int, float)):
        em_opt_fut = _SIXDIM_EM_POOL.submit(_sixdim_safe_call, _em_options_dim_payload, product)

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
    elif product:
        # OpenVLab 拿不到仓单时改用东方财富仓单日报；最多等 2 秒，超时按缺失处理
        try:
            em_wh = em_wh_fut.result(timeout=2.0)
        except Exception:
            em_wh = None
        if isinstance(em_wh, dict):
            ctx["warehouse"] = em_wh
    # 现货优先取生意社现期表的真实现货报价；取不到时才用期限结构外推（仅作展示）
    spot_info = _sixdim_safe_call(_sixdim_spot_price, product, exchange_id, ctx.get("term_structure"))
    if isinstance(spot_info, dict) and spot_info.get("spot"):
        ctx["spot"] = float(spot_info["spot"])
        ctx["spot_source"] = str(spot_info.get("source") or "implied")
    elif ctx.get("spot") is not None:
        ctx["spot_source"] = ctx.get("spot_source") or "gex"
    try:
        seat = seat_fut.result(timeout=SIXDIM_CTX_WAIT_SEC)
    except Exception:
        seat = None
    if seat:
        ctx["seat_net"] = seat
    try:
        vol_metrics = vol_fut.result(timeout=SIXDIM_CTX_WAIT_SEC)
    except Exception:
        vol_metrics = None
    if isinstance(vol_metrics, dict) and vol_metrics.get("metrics"):
        vm = vol_metrics.get("metrics") or {}
        if any(vm.get(k) is not None for k in ("atmv_current", "atmv_percentile", "skew_current")):
            ctx["vol_metrics"] = {
                "atmv_current": vm.get("atmv_current"),
                "atmv_percentile": vm.get("atmv_percentile"),
                "rv22": vm.get("rv22"),
                "skew_current": vm.get("skew_current"),
                "skew_percentile": vm.get("skew_percentile"),
            }
    if not ctx.get("vol_metrics"):
        # 后台批量算分时 ctamap 可能还没拉到：用已到位的 ctamap 直接补，不占等待时间
        try:
            ctamap_item = _ctamap_lookup_item(resolved)
        except Exception:
            ctamap_item = None
        if isinstance(ctamap_item, dict):
            ctx["vol_metrics"] = {
                "atmv_current": _safe_float(ctamap_item.get("atmv_current")),
                "atmv_percentile": _safe_float(ctamap_item.get("atmv_percentile")),
                "rv22": _safe_float(ctamap_item.get("rv22")),
                "skew_current": _safe_float(ctamap_item.get("skew_current")),
                "skew_percentile": _safe_float(ctamap_item.get("skew_percentile")),
            }
    if em_opt_fut is not None:
        # GEX 期权链缺失时，用东方财富同品种期货持仓/成交作资金参与度兜底。
        # 该兜底只是辅助参考，最多等 2 秒，超时直接跳过，绝不拖慢主评分。
        try:
            em_opt = em_opt_fut.result(timeout=2.0)
        except Exception:
            em_opt = None
        if isinstance(em_opt, dict) and em_opt.get("available"):
            ctx["options_fallback"] = em_opt
    ctx["context_status"] = {
        "term_structure": bool(ctx.get("term_structure")),
        "seat_net": bool(ctx.get("seat_net")),
        "warehouse": bool(ctx.get("warehouse")),
        "options": bool(ctx.get("options_fallback")),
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
    # 单符号请求先看缓存：列表（llm=0）命中即秒回，避免列表轮询重复重算。
    # 详情（llm=1）只有命中大模型结果才直接复用，规则结果交给计算分支处理。
    if not force and len(symbols) == 1:
        cached = _sixdim_cache_get(symbols[0], exchange, contract_mode, use_llm)
        # 详情请求（llm=1）只有在缓存本身就是大模型结果时才直接复用；
        # 否则继续走计算分支补全基本面（模型失败后的冷却期内会快速返回上一次结果）。
        if cached is not None and (not use_llm or str(cached.get("engine") or "rule") == "llm"):
            item = cached if int(detail) != 0 else _sixdim_summary_only(cached)
            body = _sixdim_with_updated_at(item) if int(detail) != 0 else dict(item)
            body["items"] = [item]
            body["cached"] = True
            if not _sixdim_cache_fresh_for_daily(symbols[0]):
                # 今天还没算过：返回旧分数 + 入队补算，前端稍后再取一次
                _sixdim_auto_enqueue(symbols[0])
                body["stale_refreshing"] = True
            return JSONResponse(body)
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
    missing_iv: List[str] = []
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
        if not isinstance(result.get("vol_metrics"), dict):
            missing_iv.append(sym)
        items.append(result if int(detail) != 0 else _sixdim_summary_only(result))
    if missing_iv:
        # 一次性从 ctamap 补齐隐波分位（不发额外网络请求），并写回缓存供后续命���
        try:
            _sixdim_backfill_vol_metrics(missing_iv)
        except Exception as exc:
            logger.info("sixdim vol_metrics backfill failed: %s", exc)
    # 摘要里的 atmv_percentile 统一在返回前补一次：不依赖缓存里是否已有 vol_metrics，
    # 也不会拿“全字段 None”的空对象去覆盖真实值。
    for item in items:
        if use_detail or not isinstance(item, dict):
            continue
        if item.get("atmv_percentile") is not None:
            continue
        try:
            ctamap_item = _ctamap_lookup_item(_sixdim_target_resolved(str(item.get("symbol") or "")))
        except Exception:
            ctamap_item = None
        if isinstance(ctamap_item, dict):
            iv = _safe_float(ctamap_item.get("atmv_percentile"))
            if iv is not None:
                item["atmv_percentile"] = iv
    return JSONResponse({"ok": True, "items": items, "pending": pending})


# ===== 六维评分：启动后自动后台预计算（自选 + 主力池） =====
SIXDIM_AUTO_ON_START = str(os.environ.get("SIXDIM_AUTO_ON_START", "1")).strip().lower() not in ("0", "false", "off", "no")
SIXDIM_AUTO_LIMIT = max(1, int(os.environ.get("SIXDIM_AUTO_LIMIT", "80")))
SIXDIM_AUTO_USE_LLM = str(os.environ.get("SIXDIM_AUTO_USE_LLM", "1")).strip().lower() not in ("0", "false", "off", "no")
# 每日定时全量重算的时间点（本地时间 HH:MM），启动时另有一轮全量预热
SIXDIM_AUTO_DAILY_TIME = str(os.environ.get("SIXDIM_AUTO_DAILY_TIME", "07:30")).strip() or "07:30"
# 启动全量预热的起始延迟（秒），先让行情/期权链路连上再开始批量算
SIXDIM_AUTO_START_DELAY_SEC = max(0, int(os.environ.get("SIXDIM_AUTO_START_DELAY_SEC", "20")))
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
    列表要的是“打开就有分数”，后台补算完成前先展示已有结果。
    回退可能拿到规则结果，详情请求（llm=1）由调用方按 engine 判断是否复用。
    """
    base = f"{exchange}|{contract_mode}"
    norm = _normalize_pool_symbol(sym).lower()
    keys = [f"{base}|{'llm' if use_llm else 'rule'}|{norm}", f"{base}|{'rule' if use_llm else 'llm'}|{norm}"]
    found = None
    found_cached = None
    with _SIXDIM_CACHE_LOCK:
        for key in keys:
            cached = _SIXDIM_CACHE.get(key)
            if not cached:
                continue
            payload = cached.get("payload") or {}
            if not payload.get("ok"):
                continue
            if _sixdim_cache_entry_fresh(cached, use_llm):
                return _sixdim_with_updated_at(dict(payload), cached)
            if found is None:
                found = dict(payload)
                found_cached = dict(cached)
    return _sixdim_with_updated_at(found, found_cached) if found is not None else None


def _sixdim_with_updated_at(payload: Optional[Dict[str, object]], cached: Optional[Dict[str, object]] = None) -> Dict[str, object]:
    """补上报告更新时间。

    计算分支算完时已写入 updated_at（历史磁盘缓存没有该字段）；
    缓存分支按缓存条目的写入时间 t 补一份，避免前端显示为空白。
    """
    body = dict(payload or {})
    if body.get("updated_at"):
        return body
    ts = float((cached or {}).get("t", 0.0) or 0.0)
    if ts > 0:
        try:
            body["updated_at"] = datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M")
        except Exception:
            pass
    return body


def _sixdim_cache_update_payload(sym: str, vol_metrics: Dict[str, object]) -> bool:
    """把隐波指标补进已有评分缓存条目（不改变分数，只补展示字段）。返回是否有更新。

    自选里既有裸品种代码（ap）也有具体合约（CZCE.AP701），两者对应不同的缓存键，
    所以同时按「裸代码」和「解析后的合约」两种后缀去匹配。
    """
    if not isinstance(vol_metrics, dict) or not vol_metrics:
        return False
    vol_metrics = {v_k: v_v for v_k, v_v in vol_metrics.items() if v_v is not None}
    if not vol_metrics:
        return False
    raw = str(sym or "").strip()
    if not raw:
        return False
    suffixes = set()
    norm = _normalize_pool_symbol(raw)
    if norm:
        suffixes.add(norm.lower())
    normalized = _normalize_symbol(raw)
    if normalized:
        suffixes.add(normalized.lower())
    if not suffixes:
        return False
    changed = False
    with _SIXDIM_CACHE_LOCK:
        for key, cached in list(_SIXDIM_CACHE.items()):
            if not any(key.lower().endswith(f"|{sfx}") for sfx in suffixes):
                continue
            payload = cached.get("payload") if isinstance(cached, dict) else None
            if not isinstance(payload, dict) or not payload.get("ok"):
                continue
            if payload.get("vol_metrics") == vol_metrics:
                continue
            # 复制一份再替换：评分本体（分数/维度）不动，只补隐波字段
            # 注意必须重新赋值给 cached，entry 是中间可变对象，不能只替换 payload 变量
            cached["payload"] = {**payload, "vol_metrics": vol_metrics}
            changed = True
    return changed


def _sixdim_target_resolved(sym: str) -> str:
    """批量补隐波用：自选/主力池里常是具体合约（CZCE.AP701），直接用它匹配。"""
    raw = str(sym or "").strip()
    if not raw:
        return ""
    normalized = _normalize_symbol(raw)
    if "." in normalized:
        return normalized
    try:
        return _resolve_chart_symbol(_normalize_pool_symbol(raw) or raw, exchange="AUTO", contract_mode="main") or ""
    except Exception:
        return ""


def _sixdim_backfill_vol_metrics(symbols: List[str]) -> int:
    """批量补齐隐波百分位：一次 ctamap 内存匹配 + 回写缓存 + 落盘。

    旧缓存条目（在带 vol_metrics 之前算的）和启动预热时 ctamap 还没拉到的品种，
    都能在不触发重算、不额外请求接口的前提下补齐，列表打开即可看到隐波分位。
    返回补写成功的品种数。
    """
    global _SIXDIM_IV_BACKFILL_DAY
    if not symbols:
        return 0
    if IV_DAILY_ONLY:
        # 每天只补一次：同一天内多次调用（前端轮询、批量接口、定时任务）只做第一次，
        # 之后直接返回，避免反复遍历 + 反复落盘。跨天后自动放行。
        today = _today_str()
        with _SIXDIM_IV_BACKFILL_LOCK:
            if _SIXDIM_IV_BACKFILL_DAY == today:
                return 0
            _SIXDIM_IV_BACKFILL_DAY = today
    # 触发一次 ctamap（当天已有快照时命中缓存，不发请求）
    fetched = _fetch_openvlab_ctamap(force_refresh=False)
    if not fetched.get("ok"):
        return 0
    updated = 0
    for raw in symbols:
        sym = str(raw or "").strip()
        if not sym:
            continue
        resolved = _sixdim_target_resolved(sym)
        item = _ctamap_lookup_item(resolved or sym)
        if not item:
            continue
        vol_metrics = {
            "atmv_current": _safe_float(item.get("atmv_current")),
            "atmv_percentile": _safe_float(item.get("atmv_percentile")),
            "rv22": _safe_float(item.get("rv22")),
            "skew_current": _safe_float(item.get("skew_current")),
            "skew_percentile": _safe_float(item.get("skew_percentile")),
        }
        if _sixdim_cache_update_payload(sym, vol_metrics):
            updated += 1
    if updated:
        _sixdim_cache_save()
        logger.info("sixdim vol_metrics backfilled: %d symbols", updated)
    return updated


def _sixdim_auto_enqueue(sym: str) -> None:
    """把品种加入后台补算队列并唤醒线程（当天已算过的不重复入队）。"""
    s = _normalize_pool_symbol(sym)
    if not s or _sixdim_cache_fresh_for_daily(s):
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


def _sixdim_cache_entry_fresh(cached: Dict[str, object], use_llm: bool) -> bool:
    """判断单条缓存是否仍在有效期内。

    - 详情（use_llm=True）：当天内一直有效，不因 10 分钟 TTL 过期而重算；
    - 列表（use_llm=False）：仍按 SIXDIM_CACHE_TTL_SEC 短 TTL，便于盘中轮询刷新。
    跨天后（日期变化）详情也会失效，触发重新计算。
    """
    ts = float(cached.get("t", 0.0) or 0.0)
    if use_llm:
        try:
            return datetime.fromtimestamp(ts).date() == datetime.now().date()
        except Exception:
            return (time.time() - ts) <= SIXDIM_CACHE_TTL_SEC
    return (time.time() - ts) <= SIXDIM_CACHE_TTL_SEC


def _sixdim_cache_fresh_for_daily(sym: str) -> bool:
    """判断该品种是否已在今天算过（启动预热/定时任务/前端刷新都算）。

    后台线程用它决定“每天只全量算一遍”，避免每轮扫描都把所有品种重算一遍。
    """
    norm = _normalize_pool_symbol(sym).lower()
    today = datetime.now().date()
    with _SIXDIM_CACHE_LOCK:
        for mode in ("llm", "rule"):
            for key in (f"AUTO|main|{mode}|{norm}", f"{mode}|{norm}"):
                cached = _SIXDIM_CACHE.get(key)
                if not cached or not (cached.get("payload") or {}).get("ok"):
                    continue
                if datetime.fromtimestamp(float(cached.get("t") or 0.0)).date() == today:
                    return True
    return False


def _sixdim_daily_seconds_until_next_run(now: Optional[datetime] = None) -> int:
    """距下一个每日全量算分时间点的秒数（本地时间）。"""
    dt = (now or datetime.now()).replace(microsecond=0)
    target_min = _parse_hhmm_to_minutes(SIXDIM_AUTO_DAILY_TIME)
    if target_min is None:
        target_min = 7 * 60 + 30
    target = dt.replace(hour=0, minute=0, second=0) + timedelta(minutes=int(target_min))
    if target <= dt:
        target = target + timedelta(days=1)
    return max(1, int((target - dt).total_seconds()))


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


def _sixdim_warm_series(targets: List[str]) -> None:
    """预热日线订阅，让行情连接在算分前就绪；顺带预热 GEX 快照。"""
    ok = False
    for raw in targets:
        sym = _normalize_pool_symbol(raw) or raw
        try:
            resolved = _resolve_chart_symbol(sym, exchange="AUTO", contract_mode="main")
        except Exception:
            continue
        if not resolved:
            continue
        try:
            # 预热只用于让 GEX 算分前拿到标的价格，走独立的 scan 会话（独立 TqApi），
            # 不占用前端图表共享的 tq_service 行情队列，避免 1d 历史等待把用户切周期请求堵在后面。
            fetch_snapshot(underlying=resolved, net_mode="flow_weighted", remember_recent=False, use_scan_session=True, wait_seconds=6)
            ok = True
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


def _sixdim_auto_round(queue: List[str], prewarm: bool) -> None:
    """算一轮：queue 为待算品种（已排好优先级）。

    prewarm=True 时先并发预热 GEX 快照，再逐个算分；
    否则直接算（前端已触发的补算需要尽快出分）。
    """
    if prewarm:
        _sixdim_start_gex_prewarm(queue)
    for sym in queue:
        if _SIXDIM_AUTO_STOP.is_set():
            return
        try:
            res = compute_sixdim_score(
                sym,
                exchange="AUTO",
                contract_mode="main",
                force_refresh=False,
                use_llm=SIXDIM_AUTO_USE_LLM,
            )
            if res.get("ok"):
                # 只写列表用的规则缓存键：详情（llm=1）必须自己调用大模型，
                # 否则规则结果覆盖 llm 键会让基本面维度永远显示“未检索”。
                with _SIXDIM_CACHE_LOCK:
                    _SIXDIM_CACHE[f"AUTO|main|rule|{sym.lower()}"] = {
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


def _run_sixdim_auto_loop() -> None:
    """启动全量预热 + 每日定时全量重算 + 前端按需补算。

    全量轮次只算“今天还没算过”的品种，算完当天不再重复；
    前端查看某品种时如果缓存不新鲜，会入队补算，优先于全量轮次执行。
    """
    pending_startup = True
    startup_delay = SIXDIM_AUTO_START_DELAY_SEC
    while not _SIXDIM_AUTO_STOP.is_set():
        try:
            # 1) 前端触发的补算优先
            queued: List[str] = []
            with _SIXDIM_AUTO_QUEUE_LOCK:
                queued = list(_SIXDIM_AUTO_QUEUE)
                _SIXDIM_AUTO_QUEUE.clear()
            if queued:
                _sixdim_auto_round(queued, prewarm=False)
                continue
            # 2) 启动后的首轮全量预热；延迟期间有补算要立刻处理，所以分片等待
            if pending_startup and startup_delay > 0:
                step = min(startup_delay, 1.0)
                if _SIXDIM_AUTO_STOP.wait(timeout=step):
                    break
                startup_delay -= step
                continue
            if pending_startup:
                pending_startup = False
                todo = [s for s in _sixdim_auto_targets() if not _sixdim_cache_fresh_for_daily(s)]
                if todo:
                    logger.info("sixdim auto: startup prewarm %d symbols", len(todo))
                    _sixdim_auto_round(todo, prewarm=True)
                continue
            # 3) 每日定时全量重算
            wait_sec = _sixdim_daily_seconds_until_next_run()
            logger.info("sixdim auto: next daily round in %ds (%s)", wait_sec, SIXDIM_AUTO_DAILY_TIME)
            if _SIXDIM_AUTO_STOP.wait(timeout=wait_sec):
                break
            todo = [s for s in _sixdim_auto_targets() if not _sixdim_cache_fresh_for_daily(s)]
            if todo:
                logger.info("sixdim auto: daily round %d symbols", len(todo))
                _sixdim_auto_round(todo, prewarm=True)
            # 跨天后的第一次每日轮次：隐波分位也跟着刷新一次（当天内不再重复拉取）
            _sixdim_backfill_vol_metrics(_sixdim_auto_targets())
        except Exception as exc:
            logger.info("sixdim auto round error: %r", exc)
            _SIXDIM_AUTO_STOP.wait(timeout=60)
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
    interval: str = Query(default="1h"),
):
    change_seconds = _bar_seconds_of_interval(interval)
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
                _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True, change_seconds=change_seconds)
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
                    _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=True, change_seconds=change_seconds)
                    refresh_scheduled = True
            gex_payload = payload.get("data")
            return JSONResponse(
                {
                    "ok": bool(payload.get("ok")),
                    "symbol": resolved_symbol,
                    "gex": gex_payload,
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
        _schedule_gex_snapshot_warm(resolved_symbol, net_mode=net_mode, force_refresh=False, change_seconds=change_seconds)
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


# ---------------------------------------------------------------------------
# GEX 按钮分析：持仓分布 + 期权信息 -> 六维大模型判读（OpenAI 兼容）
# ---------------------------------------------------------------------------
# 结果落盘缓存：同一 (合约, 周期, 持仓分布摘要, 最新K线时间, 期权/隐波快照) 在一个周期内复用。
# 写磁盘而非内存：服务重启后结论仍在，不必重新调用模型；多进程部署也能共享同一份缓存。
GEX_REGIME_DISK_CACHE_DIR = DATA_DIR / "regime_analysis_cache"
_GEX_REGIME_ANALYSIS_TTL_SEC = 180.0  # 未知周期时的兜底
_GEX_REGIME_DISK_RETENTION_SEC = 8 * 86400.0  # 磁盘文件最长保留 8 天（覆盖 1w 周期）
_GEX_REGIME_DISK_MAX_FILES = 2000      # 文件数上限，防止长期盯盘无限堆积


def _gex_regime_ttl_sec(interval: str) -> float:
    """分析缓存有效期跟随图表周期：1d→1天、1h→1小时、15m→15分钟、1w→7天。
    新 K 线由前端在 cache_key 里带上 lastBarTime 自动换 key 重算，不受 TTL 阻挡。"""
    itv = str(interval or "").strip().lower()
    if itv == "1w":
        return 7 * 86400.0
    if itv == "2h":
        return 2 * 3600.0
    secs = INTERVAL_TO_BAR_SECONDS.get(itv)
    if not secs:
        return float(_GEX_REGIME_ANALYSIS_TTL_SEC)
    return float(max(60, int(secs)))


def _gex_regime_cache_path(cache_key: str) -> Path:
    """与项目其它落盘缓存同风格：可读前缀 + 完整 key 的 sha1 摘要，避免超长文件名与冲突。"""
    digest = hashlib.sha1(cache_key.encode("utf-8")).hexdigest()[:16]
    head = re.sub(r"[^A-Za-z0-9_.-]+", "_", cache_key[:40])
    return GEX_REGIME_DISK_CACHE_DIR / f"{head}__{digest}.json"


def _gex_regime_prune_disk() -> None:
    """按 mtime 清理超期文件并限制总数；写入路径的 tmp 后缀不会被 glob('*.json') 命中。"""
    try:
        if not GEX_REGIME_DISK_CACHE_DIR.exists():
            return
        expire_before = time.time() - _GEX_REGIME_DISK_RETENTION_SEC
        files = []
        for fp in GEX_REGIME_DISK_CACHE_DIR.glob("*.json"):
            try:
                mt = fp.stat().st_mtime
                if mt < expire_before:
                    fp.unlink(missing_ok=True)
                else:
                    files.append((mt, fp))
            except Exception:
                continue
        if len(files) > _GEX_REGIME_DISK_MAX_FILES:
            files.sort(key=lambda x: x[0])
            for _, fp in files[:len(files) - _GEX_REGIME_DISK_MAX_FILES]:
                try:
                    fp.unlink(missing_ok=True)
                except Exception:
                    pass
    except Exception:
        pass


def _gex_regime_bar_start_sec(cache_key: str) -> float:
    """从 cache_key（resolved|interval|gex_sig|lastBarTime）里取结论所属 K 线的起始秒。"""
    try:
        parts = str(cache_key).split("|")
        lb = float(parts[-1] if parts else "")
        return lb / 1000.0 if lb > 1e11 else lb
    except Exception:
        return 0.0


def _gex_regime_expire_at(cache_key: str, written_t: float, ttl: float) -> float:
    """兜底失效时刻：写入时刻 + 周期长度。

    正常情况下结论的有效性由 cache_key 里的 lastBarTime 决定（同一根 K 线永远命中，
    出新 K 线自动换 key 重算），这个时间兜底只在 key 里拿不到 K 线时间时才会用到，
    避免脏数据把一条结论永久留存。与前端 `regimeEntryExpireAt` 保持同一口径。
    """
    if _gex_regime_bar_start_sec(cache_key) > 0:
        return float("inf")
    return float(written_t or 0.0) + float(ttl)


def _gex_regime_cache_get(cache_key: str, ttl: float) -> Optional[Dict[str, object]]:
    """读取落盘结论；判定过期时顺手删除文件。

    有效性口径：按 K 线判活 —— cache_key 的第四段就是 lastBarTime，同一根 K 线内的
    结论一直可用（第 4 分钟算出的 5m 结论，第 5 分钟仍然命中；第 6 分钟因为出了新 K 线，
    key 变了，自然会重新计算）。不按分钟计时淘汰结论。
    """
    fp = _gex_regime_cache_path(cache_key)
    try:
        if not fp.exists():
            return None
        entry = json.loads(fp.read_text(encoding="utf-8") or "{}")
        t = float(entry.get("t") or 0.0)
        result = entry.get("result")
        if t <= 0 or not isinstance(result, dict):
            return None
        if time.time() >= _gex_regime_expire_at(cache_key, t, ttl):
            try:
                fp.unlink(missing_ok=True)
            except Exception:
                pass
            return None
        return dict(result)
    except Exception:
        return None


def _gex_regime_cache_put(cache_key: str, ttl: float, interval: str, symbol: str,
                          result: Dict[str, object]) -> None:
    """原子写入（tmp + replace），t 取实际完成时间，并顺带做一次磁盘清理。"""
    try:
        GEX_REGIME_DISK_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        fp = _gex_regime_cache_path(cache_key)
        tmp = fp.with_suffix(fp.suffix + ".tmp")
        tmp.write_text(json.dumps({
            "t": time.time(), "ttl": float(ttl), "interval": interval,
            "symbol": symbol, "result": result,
        }, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        tmp.replace(fp)
        _gex_regime_prune_disk()
    except Exception:
        pass


_GEX_REGIME_FLIGHT: Dict[str, threading.Event] = {}
_GEX_REGIME_FLIGHT_LOCK = threading.RLock()


def _gex_regime_prompt(payload: Dict[str, object], gex: Dict[str, object], sixdim: Optional[Dict[str, object]], interval: str = "1h") -> str:
    """把持仓分布摘要 + 期权 GEX + 六维基本面拼成一段给模型的分析指令。"""
    pos = payload.get("position") if isinstance(payload.get("position"), dict) else {}
    bars = payload.get("bars") if isinstance(payload.get("bars"), list) else []
    oi_change = payload.get("oiChange") if isinstance(payload.get("oiChange"), list) else []
    oi_change_summary = str(payload.get("oiChangeSummary") or "")
    vol = payload.get("volatility") if isinstance(payload.get("volatility"), dict) else {}
    vol_summary = str(payload.get("volatilitySummary") or "")

    def fnum(v, digits=1):
        try:
            return f"{float(v):.{digits}f}"
        except Exception:
            return "--"

    itv_label_map = {
        "1m": "1分钟", "2m": "2分钟", "5m": "5分钟", "15m": "15分钟", "30m": "30分钟",
        "1h": "1小时", "2h": "2小时", "4h": "4小时", "1d": "日线", "1w": "周线",
    }
    itv_label = itv_label_map.get(str(interval).strip().lower(), str(interval).strip() or "1小时")

    lines: List[str] = []
    lines.append("你是一位期货期权量化分析师。请基于下面五块数据，给出一段严谨、可执行的中文研判。")
    lines.append(f"【分析周期】当前图表为 {itv_label}（{interval}）。持仓分布、持仓均价线、逐根K线价仓、持仓变化柱均基于此周期；")
    lines.append("请严格按该周期口径解读——例如 15m 的「近日」应理解为「近几根15分钟K线」，不可当作日线级别的趋势；结论的时间尺度也要与该周期匹配。")
    lines.append("注意：期权 GEX、波动率/偏度、六维基本面都是基于标的现价/最新评级的快照，不随图表周期变化，不要把它们当成该周期的序列数据。")
    lines.append("要求：结论先行；明确区分「已经确认的事实」与「需要等待确认的推断」；给出关键价位；必须提示失效条件；不要杜撰数据。")
    lines.append("")
    lines.append("【一、持仓分布（来自图上多空持仓柱与均价线）】")
    lines.append(f"- 当前价：{fnum(pos.get('price'))}")
    lines.append(f"- 多头均价(绿线)：{fnum(pos.get('longAvg'))}；空头均价(红线)：{fnum(pos.get('shortAvg'))}")
    lines.append(f"- 持仓峰值价(黄线)：{fnum(pos.get('peak'))}；峰值相对现价：{pos.get('peakSide', '--')}")
    lines.append(f"- 价格相对均价位置：{pos.get('regime', '--')}")
    if pos.get("multiDay"):
        lines.append(f"- 近日价仓变化：{pos.get('multiDay')}")
    if bars:
        lines.append("- 近几根K线(日期/收盘/涨跌%/持仓/仓差)：")
        for b in bars[-6:]:
            if isinstance(b, dict):
                lines.append(
                    f"  {b.get('date', '--')} / {fnum(b.get('close'))} / {fnum(b.get('chg'), 2)}% / "
                    f"{fnum(b.get('oi'), 0)} / {fnum(b.get('dOI'), 0)} ({b.get('nature', '--')})"
                )
    if oi_change or oi_change_summary:
        lines.append("- K线下方总持仓变化柱（逐笔口径，蓝=多头主导、红=空头主导；向上增仓、向下减仓）：")
        if oi_change_summary:
            lines.append(f"  汇总：{oi_change_summary}")
        for h in oi_change[-6:]:
            if isinstance(h, dict):
                lines.append(f"  {h.get('date', '--')} / 净仓差 {fnum(h.get('dOI'), 0)} / {h.get('nature', '--')}")
        lines.append("  请据此识别：空头回补(空头减仓)、多头离场(多头减仓)、多空谁在主动增仓。")
    lines.append("")
    lines.append("【二、期权 GEX 信息】")
    if gex:
        lines.append(f"- 标的现价：{fnum(gex.get('spot_price'))}；报价时间：{gex.get('quote_time', '--')}")
        lines.append(f"- 净GEX：{fnum(gex.get('estimated_net_gex'), 0)}；方向：{gex.get('estimated_net_sign', '--')}；等级：{gex.get('net_level', '--')}/{gex.get('net_tag', '--')}")
        lines.append(f"- 总GEX：{fnum(gex.get('total_gex'), 0)}；净偏向：{gex.get('net_bias', '--')}；估算方式：{gex.get('net_mode_label', '--')}")
        gf = gex.get("gamma_flip") or {}
        ngf = gex.get("net_gamma_flip") or {}
        lines.append(f"- Gamma翻转位：{fnum(gf.get('strike'))}；净Gamma翻转位：{fnum(ngf.get('strike'))}")
        gl = gex.get("gamma_levels") or {}
        zg = (gl.get("zero_gamma") or {}) if isinstance(gl, dict) else {}
        if zg.get("strike") is not None:
            lines.append(f"- 零Gamma位：{fnum(zg.get('strike'))}（{zg.get('method', '--')}/{zg.get('tier', '--')}）；到期：{gl.get('expiry_date', '--')}")
        mp = gex.get("max_pain")
        if mp is not None:
            lines.append(f"- 最大痛点(Max Pain)：{fnum(mp)}")
        cw0 = gex.get("closest_wall") or {}
        if cw0.get("strike") is not None:
            lines.append(f"- 离现价最近的墙：{fnum(cw0.get('strike'))}（距现价 {fnum(cw0.get('distance_to_spot'), 0)}，GEX {fnum(cw0.get('gex'), 0)}）")
        pcr = gex.get("oi_pcr") or {}
        lines.append(f"- 持仓PCR：{fnum(pcr.get('value'), 2)}（Call {fnum(pcr.get('call_open_interest'), 0)} / Put {fnum(pcr.get('put_open_interest'), 0)}）")
        cw = gex.get("strongest_call_wall") or {}
        pw = gex.get("strongest_put_wall") or {}
        lines.append(f"- 最强Call墙：{fnum(cw.get('strike'))}（GEX {fnum(cw.get('gex'), 0)}）；最强Put墙：{fnum(pw.get('strike'))}（GEX {fnum(pw.get('gex'), 0)}）")
        topc = (gex.get("top_call_walls") or [])[:3]
        topp = (gex.get("top_put_walls") or [])[:3]
        lines.append("- 主要Call墙：" + ", ".join(f"{fnum(x.get('strike'))}" for x in topc if isinstance(x, dict)))
        lines.append("- 主要Put墙：" + ", ".join(f"{fnum(x.get('strike'))}" for x in topp if isinstance(x, dict)))
    else:
        lines.append("- 期权数据暂不可用，请只基于持仓分布分析，并注明缺少期权维度。")
    lines.append("")
    lines.append("【三、六维基本面（若提供，快照口径）】")
    if sixdim:
        dims = sixdim.get("dims") or {}
        if sixdim.get("total") is not None or sixdim.get("bias"):
            lines.append(f"- 综合评分：{fnum(sixdim.get('total'), 2)}；倾向：{sixdim.get('bias', '--')}")
        dim_labels = {
            "trend": "趋势", "term_structure": "期限结构", "position": "持仓",
            "inventory": "库存仓单", "options": "期权情绪", "fundamental": "基本面",
        }
        for key, label in dim_labels.items():
            d = (dims.get(key) or {}) if isinstance(dims, dict) else {}
            txt = d.get("desc") or d.get("evidence")
            if txt:
                sig = d.get("label") or d.get("signal_code") or "--"
                lines.append(f"- {label}({sig}, 分 {fnum(d.get('score'), 2)}): {txt}")
    else:
        lines.append("- 六维基本面暂不可用。")
    lines.append("")
    lines.append("【四、波动率与偏度（快照口径）】")
    if vol or vol_summary:
        if vol_summary:
            lines.append(f"- {vol_summary}")
        else:
            lines.append(f"- 平值隐波：{fnum(vol.get('atmv'), 2)}；隐波历史分位：{fnum(vol.get('atmvPct'), 1)}%；RV22：{fnum(vol.get('rv22'), 2)}")
            lines.append(f"- 偏度：{fnum(vol.get('skew'), 2)}；偏度历史分位：{fnum(vol.get('skewPct'), 1)}%")
        lines.append("  请据此判断：波动率是拥挤还是低迷、IV 相对 RV 是溢价还是折价、Gamma 对冲效应会被放大还是抑制、是否存在波动率挤压或卖方占优的环境；")
        lines.append("  波动率与偏度只描述「环境与幅度」，不要单独当作方向信号，须与 GEX 墙位和持仓变化柱结合使用。")
    else:
        lines.append("- 波动率/偏度数据暂不可用，请勿杜撰相关判断。")
    lines.append("")
    lines.append("请输出严格的 JSON（不要 markdown 代码块，不要多余文字），字段：")
    lines.append('{"tone":"long|short|range|neutral","title":"不超过14字的结论标题","sub":"80字以内的核心依据","detail":"分段分析：先给持仓分布解读，接着解读K线下方持仓变化柱(点明空头回补/多头离场/谁在主动增仓)，再给期权GEX解读(含最大痛点/最近墙/零Gamma位)，然后解读波动率与偏度环境及其对Gamma效应强弱的影响，最后给关键价位与失效条件，300-500字","keyLevels":"关键价位一句话","resistances":[上方阻力价位数字数组,最多3个,升序],"supports":[下方支撑价位数字数组,最多3个,降序]}')
    lines.append('resistances/supports 必须是纯数字数组（如 [5600, 5666.8]），只填确实可信的关键价位，不要填不确定的；没有就填空数组 []。这两个数组会被直接画到图表上，务必与 detail / keyLevels 中提到的价位一致。')
    return "\n".join(lines)


@app.post("/api/gex_regime_analysis")
async def api_gex_regime_analysis(payload: dict):
    """GX 按钮分析：持仓分布 + 期权 GEX + 六维基本面 -> 大模型研判。"""
    body = payload or {}
    symbol = str(body.get("symbol") or "").strip()
    exchange = str(body.get("exchange") or "AUTO").strip() or "AUTO"
    contract_mode = str(body.get("contract_mode") or "main").strip() or "main"
    interval = str(body.get("interval") or "1h").strip() or "1h"
    force = bool(body.get("force"))
    try:
        resolved = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
    except Exception as e:
        return JSONResponse({"ok": False, "error": f"合约解析失败: {e}"}, status_code=400)

    position = body.get("position") if isinstance(body.get("position"), dict) else {}
    bars = body.get("bars") if isinstance(body.get("bars"), list) else []

    # 期权 GEX：直接读缓存，不触发刷新（按钮分析是即时快照）。
    # 关键：缓存 payload 的字段是 {ok, data, error}，gex 本体在 data 里，
    # 与 /api/gex_snapshot 返回给前端的 "gex" 是同一份数据。
    # （此前误取 "gex" 字段，缓存里并不存在该字段，导致期权维度永远为空）
    gex_payload = {}
    try:
        cached = _get_gex_cache_entry(resolved, net_mode="flow_weighted")
        cp = (cached or {}).get("payload") or {}
        gex_payload = cp.get("data") or cp.get("gex") or {}
        if not isinstance(gex_payload, dict):
            gex_payload = {}
    except Exception:
        gex_payload = {}

    # 把 gex 指纹纳入缓存 key：gex 从无到有、或报价更新后，旧结论自动失效
    gex_sig = str((gex_payload or {}).get("quote_time") or ("has" if gex_payload else "none"))
    # 缓存 key 只锁定「合约 + 周期 + 最新K线 + 期权快照」：
    # 结论只对「所属那根 K 线」有效——当前 K 线没变就一直能用，
    # 出新 K 线（lastBarTime 变）即换 key 重新分析。不按分钟计时。
    # 持仓分布 / 逐笔仓差 / 隐波快照这些摘要盘中持续漂移，若纳入 key 会让同一根 K 线反复换 key、
    # 频繁重新调用模型（表现为切周期后长时间「分析中」），因此不再参与 key 计算，
    # 它们仍完整传给模型，只是不决定「是否复用已有结论」。
    oi_change = body.get("oiChange") if isinstance(body.get("oiChange"), list) else []
    vol_payload = body.get("volatility") if isinstance(body.get("volatility"), dict) else {}
    # 最新 K 线时间纳入 key：新出 K 线即换 key 重新解读
    last_bar_time = str(body.get("lastBarTime") or "")
    ttl = _gex_regime_ttl_sec(interval)
    cache_key = "|".join([str(resolved), interval, gex_sig, last_bar_time])

    if not force:
        # 同一根 K 线内的结论一直有效：TTL 传 0 表示不做时间淘汰，仅按 K 线（key）区分
        hit = _gex_regime_cache_get(cache_key, 0.0)
        if hit:
            out = dict(hit)
            out["cached"] = True
            out["cache_ttl"] = int(ttl)
            return JSONResponse(out)

    # 模型调用是同步阻塞的（sixdim_llm.chat 内部用 urllib），直接放在 async 端点里
    # 会卡死 uvicorn 事件循环，让同期的 K线/GEX/指标请求全部排队（表现为图表加载变慢）。
    # 因此：① 计算放进 asyncio 独立线程池（不占 Starlette 服务同步端点的 anyio 线程池，
    # 避免首页/K线等 def 端点跟着排队）；② 同一 cache_key 的并发请求合并，只让首个调模型。
    with _GEX_REGIME_FLIGHT_LOCK:
        flight = None if force else _GEX_REGIME_FLIGHT.get(cache_key)
        is_leader = flight is None
        if is_leader and not force:
            flight = threading.Event()
            _GEX_REGIME_FLIGHT[cache_key] = flight

    def _compute():
        # 六维基本面：复用评分缓存，避免重新联网检索
        sixdim_item = None
        try:
            sixdim_item = _sixdim_cache_get(symbol, exchange, contract_mode, True)
        except Exception:
            sixdim_item = None

        prompt = _gex_regime_prompt(body, gex_payload, sixdim_item, interval)
        raw = sixdim_llm.chat(
            [
                {"role": "system", "content": "你是严谨的期货期权量化分析师，只输出要求的 JSON，不输出思考过程。"},
                {"role": "user", "content": prompt},
            ],
            temperature=0.2,
            max_tokens=1400,
            timeout=90,
        )
        text = str(raw or "").strip()
        # 容错：去掉可能的代码块围栏
        if text.startswith("```"):
            text = re.sub(r"^```(?:json)?\s*", "", text)
            text = re.sub(r"\s*```$", "", text)
        m = re.search(r"\{.*\}", text, re.S)
        data = json.loads(m.group(0) if m else text)
        if not isinstance(data, dict):
            raise ValueError("模型输出不是 JSON 对象")
        tone = str(data.get("tone") or "neutral").strip()
        if tone not in ("long", "short", "range", "neutral"):
            tone = "neutral"

        def _clean_levels(v):
            """把模型给的关键位数组清洗为有限数字，最多3个，去重排序。"""
            if not isinstance(v, list):
                return []
            nums = []
            for x in v:
                try:
                    n = float(x)
                except (TypeError, ValueError):
                    continue
                if math.isfinite(n):
                    nums.append(n)
            nums = sorted(set(round(n, 2) for n in nums))
            return nums[:3]

        resistances = _clean_levels(data.get("resistances"))
        supports = _clean_levels(data.get("supports"))
        # 降序：支撑位从最接近现价的往下排
        supports = sorted(supports, reverse=True)
        result = {
            "ok": True,
            "tone": tone,
            "title": str(data.get("title") or "")[:40],
            "sub": str(data.get("sub") or "")[:160],
            "detail": str(data.get("detail") or ""),
            "keyLevels": str(data.get("keyLevels") or "")[:120],
            "resistances": resistances,
            "supports": supports,
            "engine": "llm",
            "symbol": resolved,
            "interval": interval,
            "quote_time": (gex_payload or {}).get("quote_time", ""),
            "cache_ttl": int(ttl),
        }
        _gex_regime_cache_put(cache_key, ttl, interval, resolved, result)
        return result

    try:
        if is_leader:
            try:
                await asyncio.to_thread(_compute)
            finally:
                if flight is not None:
                    flight.set()
                    with _GEX_REGIME_FLIGHT_LOCK:
                        _GEX_REGIME_FLIGHT.pop(cache_key, None)
        else:
            # 跟随者等待首个请求完成；wait 同样放在线程里，不阻塞事件循环
            await asyncio.to_thread(flight.wait, 100.0)
        # 与首次读取同一口径：按 K 线判活，不按分钟淘汰
        hit = _gex_regime_cache_get(cache_key, 0.0)
        if not hit:
            return JSONResponse({"ok": False, "error": "分析暂不可用", "engine": "llm"}, status_code=200)
        out = dict(hit)
        out["cached"] = not is_leader
        out["cache_ttl"] = int(ttl)
        return JSONResponse(out)
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e), "engine": "llm"}, status_code=200)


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


@app.get("/api/atm_metrics")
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


@app.get("/api/tick_profile")
def api_tick_profile(
    symbol: str = Query(default="au"),
    interval: str = Query(default="4h"),
    exchange: str = Query(default="AUTO"),
    contract_mode: str = Query(default="main"),
    max_bins: int = Query(default=400, ge=50, le=1200),
    window_hours: float = Query(default=24.0, ge=0.0, le=24.0),
    metric: str = Query(default="volume"),
    request: Request = None,
):
    """逐价位分布，metric 控制口径：
    - volume（默认）：long/short = 主动买/主动卖成交量
    - open：long/short = 主动买/主动卖开仓量（ΔOI>0，真持仓增量）
    支持 ETag 协商缓存：tick 无新增时返回 304，前端可直接复用本地结果。
    """
    try:
        resolved_symbol = _resolve_chart_symbol(symbol, exchange=exchange, contract_mode=contract_mode)
        # tick 统计固定挂在 1m 订阅上，任何图表周期共享同一份数据
        svc.ensure_tick_subscription(resolved_symbol)
        prof = svc.compute_tick_profile(
            resolved_symbol,
            max_bins=int(max_bins),
            window_sec=int(max(0.0, float(window_hours)) * 3600),
            metric=str(metric or "volume"),
        )
        # ETag 由品种 + 参数 + tick 最新时间 + 分桶数生成，只有数据真正变化时才变
        etag = '"%s-%s-%s-%s-%s-%s"' % (
            resolved_symbol,
            int(max_bins),
            int(float(window_hours) * 3600),
            int(prof.get("end_ms") or 0),
            int(prof.get("tick_count") or 0),
            str(metric or "volume"),
        )
        headers = {"ETag": etag, "Cache-Control": "no-cache"}
        if request is not None:
            inm = request.headers.get("if-none-match")
            if inm and inm.strip() == etag:
                return Response(status_code=304, headers=headers)
        return JSONResponse({
            "ok": True,
            "symbol": resolved_symbol,
            "window_hours": float(window_hours),
            "metric": str(metric or "volume"),
            "bins": prof.get("bins") or [],
            "oi_bars": prof.get("oi_bars") or {},
            "tick_count": int(prof.get("tick_count") or 0),
            "start_ms": int(prof.get("start_ms") or 0),
            "end_ms": int(prof.get("end_ms") or 0),
            "pending": bool(prof.get("pending")),
            "diag": prof.get("diag") or {},
        }, headers=headers)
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
