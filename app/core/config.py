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


ROOT = Path(__file__).resolve().parent.parent.parent
WEB_UI = ROOT / "web_ui"
DATA_DIR = ROOT / "data"
SEAT_NET_DISK_CACHE_DIR = DATA_DIR / "seat_net_cache"
FAV_PATH = DATA_DIR / "favorites.json"
MAIN_POOL_PATH = DATA_DIR / "main_pool.json"
RESOLVE_CACHE_PATH = DATA_DIR / "resolve_symbol_cache.json"
SEAT_NET_PREWARM_META_PATH = DATA_DIR / "seat_net_prewarm_meta.json"

_FAV_LOCK = threading.RLock()
_MAIN_POOL_LOCK = threading.RLock()


def _env(name: str) -> str:
    return str(os.environ.get(name, "") or "").strip()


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


configure_outbound_proxy()

logger = logging.getLogger("gex-terminal")

# 日志级别可通过环境变量 LOG_LEVEL 调整（如 WARNING/ERROR）；默认 INFO 保持原有行为。
_LOG_LEVEL_NAME = str(os.environ.get("LOG_LEVEL", "WARNING") or "WARNING").strip().upper()
_LOG_LEVEL = getattr(logging, _LOG_LEVEL_NAME, logging.INFO)
if not isinstance(_LOG_LEVEL, int):
    _LOG_LEVEL = logging.INFO

if not logging.getLogger().handlers:
    logging.basicConfig(level=_LOG_LEVEL, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
# uvicorn 的日志配置（dictConfig）会替换 root handlers，把第三方 INFO 日志（tq_service 等）静默掉；
# 给根 logger 兜底一个 stderr handler，让 ensure 排队/prune/shed 这类日志能落进服务日志。
_root_logger = logging.getLogger()
if not any(getattr(h, "_gex_root_fallback", False) for h in _root_logger.handlers):
    _fallback = logging.StreamHandler()
    _fallback.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    _fallback._gex_root_fallback = True  # type: ignore[attr-defined]
    _root_logger.addHandler(_fallback)


def apply_log_level_policy() -> None:
    """把全局及第三方 logger 统一到 LOG_LEVEL。

    天勤 SDK 的 TqApi.TqConnect 每帧收发都会打 DEBUG；子 logger 的记录冒泡到
    根 handler 时不经过根 logger 的级别过滤，handler.level 才是最后闸门。
    uvicorn 启动时会用 dictConfig 重配日志，故在 lifespan 里再调用一次兜底。
    """
    _level = _LOG_LEVEL
    root = logging.getLogger()
    root.setLevel(_level)
    for h in root.handlers:
        if getattr(h, "_gex_root_fallback", False):
            h.setLevel(_level)
    # 天勤 SDK 及底层 websocket 的 DEBUG 洪水，统一压到目标级别。
    # 遍历所有已注册 logger：子 logger（如 TqApi.TqConnect）可能被单独设成 DEBUG，
    # 只压顶层 TqApi 不够；后续新建的子 logger 未单独设级时会继承这里的父级设置。
    for _name in ("TqApi", "tqsdk", "websockets", "websocket"):
        logging.getLogger(_name).setLevel(_level)
    for _name, _obj in list(logging.Logger.manager.loggerDict.items()):
        if _name.startswith(("TqApi", "tqsdk", "websockets", "websocket")) and isinstance(_obj, logging.Logger):
            _obj.setLevel(_level)


apply_log_level_policy()

AUTH_COOKIE_MAX_AGE_SEC = 24 * 60 * 60


GEX_CORE_IMPORT_ERROR: Optional[str] = None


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


OPENVLAB_CTAMAP_URL = str(
    os.environ.get("OPENVLAB_CTAMAP_URL", "https://www.openvlab.cn/api/ctamap-all?add_overseas=true")
).strip() or "https://www.openvlab.cn/api/ctamap-all?add_overseas=true"


OPENVLAB_CTAMAP_TTL_SEC = max(10, int(os.environ.get("OPENVLAB_CTAMAP_TTL_SEC", "45")))


IV_DAILY_ONLY = str(os.environ.get("IV_DAILY_ONLY", "1")).strip().lower() not in ("0", "false", "off", "no")


OPENVLAB_CTAMAP_TIMEOUT_SEC = max(2.0, float(os.environ.get("OPENVLAB_CTAMAP_TIMEOUT_SEC", "6")))


OPENVLAB_CTAMAP_SNAPSHOT_FILE = DATA_DIR / "_openvlab_ctamap_snapshot.json"


OPENVLAB_HISTORY_ATMVOL_URL = str(
    os.environ.get("OPENVLAB_HISTORY_ATMVOL_URL", "https://www.openvlab.cn/api/history-atmvol")
).strip() or "https://www.openvlab.cn/api/history-atmvol"


OPENVLAB_HISTORY_ATMVOL_TTL_SEC = max(10, int(os.environ.get("OPENVLAB_HISTORY_ATMVOL_TTL_SEC", "60")))


OPENVLAB_HISTORY_ATMVOL_1M_TTL_SEC = max(0, int(os.environ.get("OPENVLAB_HISTORY_ATMVOL_1M_TTL_SEC", "5")))


OPENVLAB_HISTORY_SKEW_URL = str(
    os.environ.get("OPENVLAB_HISTORY_SKEW_URL", "https://www.openvlab.cn/api/history-skew")
).strip() or "https://www.openvlab.cn/api/history-skew"


OPENVLAB_HISTORY_SKEW_TTL_SEC = max(10, int(os.environ.get("OPENVLAB_HISTORY_SKEW_TTL_SEC", "60")))


OPENVLAB_HISTORY_SKEW_1M_TTL_SEC = max(0, int(os.environ.get("OPENVLAB_HISTORY_SKEW_1M_TTL_SEC", "5")))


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


FEISHU_WEBHOOK_URL = _env("FEISHU_WEBHOOK_URL") or "https://open.feishu.cn/open-apis/bot/v2/hook/03b2628c-2d2b-4921-b484-3338d3c9aee8"


FEISHU_GEX_HIT_ENABLED = str(os.environ.get("FEISHU_GEX_HIT_ENABLED", "1")).strip().lower() not in ("0", "false", "off", "no")


FEISHU_GEX_HIT_NOTIFY_ENABLED = str(os.environ.get("FEISHU_GEX_HIT_NOTIFY_ENABLED", "1")).strip().lower() not in ("0", "false", "off", "no")


GEX_HIT_MONITOR_INTERVAL_SEC = max(1.0, float(os.environ.get("GEX_HIT_MONITOR_INTERVAL_SEC", "2.0")))


GEX_HIT_COOLDOWN_SEC = max(30, int(os.environ.get("GEX_HIT_COOLDOWN_SEC", "900")))


GEX_HIT_TICK_MULT = max(0.1, float(os.environ.get("GEX_HIT_TICK_MULT", "1.5")))


GEX_HIT_RATIO_EPS = max(0.0, float(os.environ.get("GEX_HIT_RATIO_EPS", "0.00015")))


GEX_HIT_WALL_FIELD = str(os.environ.get("GEX_HIT_WALL_FIELD", "strongest_wall") or "strongest_wall").strip()


GEX_ENTRY_FILTER_ENABLED = str(os.environ.get("GEX_ENTRY_FILTER_ENABLED", "1")).strip().lower() not in ("0", "false", "off", "no")


GEX_ENTRY_MIN_SCORE = max(0, min(100, int(os.environ.get("GEX_ENTRY_MIN_SCORE", "60"))))


GEX_ENTRY_BAR_SECONDS = max(60, int(os.environ.get("GEX_ENTRY_BAR_SECONDS", "900")))


GEX_HISTORY_MAX_AGE_SEC = max(60, int(os.environ.get("GEX_HISTORY_MAX_AGE_SEC", "7200")))


GEX_WALL_HISTORY_PATH = DATA_DIR / "gex_wall_history.sqlite"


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


GEX_BACKGROUND_DAY_WINDOWS = _parse_trading_windows(
    os.environ.get("GEX_BACKGROUND_DAY_WINDOWS", "09:00-11:30,13:30-15:00"),
    [(9 * 60, 11 * 60 + 30), (13 * 60 + 30, 15 * 60)],
)


GEX_BACKGROUND_NIGHT_WINDOWS = _parse_trading_windows(
    os.environ.get("GEX_BACKGROUND_NIGHT_WINDOWS", "21:00-23:59,00:00-02:30"),
    [(21 * 60, 23 * 60 + 59), (0, 2 * 60 + 30)],
)


_OPENVLAB_SUPPORTED_RESOLUTIONS = (1, 5, 15, 30, 60)


OPENVLAB_CLIENT_TICKET_URL = str(
    os.environ.get("OPENVLAB_CLIENT_TICKET_URL", "https://www.openvlab.cn/api/security/client-ticket")
).strip() or "https://www.openvlab.cn/api/security/client-ticket"


_OPENVLAB_CLIENT_ID = "gex-chart-terminal-8012"


# 日线 K 线拉取根数上限：按「根数」拉取时日线跨度极大（600 根≈2.5 年，5000 根≈20 年），
# 不加封顶会把 MA 主连等品种一路回溯到 2017 年甚至更早。仅作用于 1d 周期，其它周期不受影响。
DAILY_SERIES_LIMIT_CAP = max(100, int(os.environ.get("DAILY_SERIES_LIMIT_CAP", "600")))


SERIES_CACHE_TTL_SEC = max(1.0, float(os.environ.get("SERIES_CACHE_TTL_SEC", "30") or 30))

# 按 K 线判活模式：同一根 K 线内 series 一直复用，出新 K 线才失效（无需按分钟淘汰）。
# 这是切换品种/周期后能秒开的关键；同时保留一个硬上限兜底，防止数据异常时长期不刷新。
SERIES_CACHE_BAR_TTL_SEC = max(
    SERIES_CACHE_TTL_SEC,
    float(os.environ.get("SERIES_CACHE_BAR_TTL_SEC", "1800") or 1800),
)


_SERIES_CACHE_MAX = 128


SIXDIM_CACHE_TTL_SEC = float(os.environ.get("SIXDIM_CACHE_TTL_SEC", "600") or 600)


SIXDIM_LLM_RETRY_COOLDOWN_SEC = max(0.0, float(os.environ.get("SIXDIM_LLM_RETRY_COOLDOWN_SEC", "60") or 60))


SIXDIM_CACHE_PATH = DATA_DIR / "sixdim_cache.json"


SIXDIM_OPENVLAB_BASE_URL = str(
    os.environ.get("SIXDIM_OPENVLAB_BASE_URL", "https://api.openvlab.cn/public-api/v1")
).strip() or "https://api.openvlab.cn/public-api/v1"


SIXDIM_OPENVLAB_TERM_URL = f"{SIXDIM_OPENVLAB_BASE_URL.rstrip('/')}/futures/term-structures"


SIXDIM_OPENVLAB_WAREHOUSE_URL = f"{SIXDIM_OPENVLAB_BASE_URL.rstrip('/')}/futures/warehouse/daily"


SIXDIM_OPENVLAB_WAREHOUSE_HISTORY_ALL_URL = f"{SIXDIM_OPENVLAB_BASE_URL.rstrip('/')}/futures/warehouse/history-all"


SIXDIM_EXT_TTL_SEC = max(60, int(os.environ.get("SIXDIM_EXT_TTL_SEC", "1800")))


SIXDIM_EXT_COOLDOWN_SEC = max(60, int(os.environ.get("SIXDIM_EXT_COOLDOWN_SEC", "1800")))


SIXDIM_EXT_TIMEOUT_SEC = max(3.0, float(os.environ.get("SIXDIM_EXT_TIMEOUT_SEC", "8")))


SIXDIM_EXT_RETRY_SEC = max(30, int(os.environ.get("SIXDIM_EXT_RETRY_SEC", "300")))


SIXDIM_CTX_WAIT_SEC = max(1.0, float(os.environ.get("SIXDIM_CTX_WAIT_SEC", "8")))


GEX_WARM_WAIT_SEC = max(5.0, float(os.environ.get("GEX_WARM_WAIT_SEC", "45")))


SIXDIM_GEX_WARMED_TTL_SEC = max(60, int(os.environ.get("SIXDIM_GEX_WARMED_TTL_SEC", "900")))


SIXDIM_GEX_WARM_BATCH = max(1, int(os.environ.get("SIXDIM_GEX_WARM_BATCH", "4")))


SIXDIM_SPOT_URL = str(os.environ.get("SIXDIM_SPOT_URL", "https://www.100ppi.com/sf/"))


SIXDIM_SPOT_TTL_SEC = max(300, int(os.environ.get("SIXDIM_SPOT_TTL_SEC", "86400")))


SIXDIM_SPOT_TIMEOUT_SEC = max(3.0, float(os.environ.get("SIXDIM_SPOT_TIMEOUT_SEC", "10")))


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


SIXDIM_SPOT_BASE_URL = str(os.environ.get("SIXDIM_SPOT_BASE_URL", "https://m1.100ppi.com/monitor"))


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


EM_DATACENTER_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"


EM_FUTSSE_URL = "https://futsseapi.eastmoney.com"


EM_TOKEN = str(os.environ.get("EM_FUTURES_TOKEN", "1101ffec61617c93d76e2a629e83fb8b")).strip()


EM_MARKET_SECTORS = (115, 113, 114, 8, 225, 142)


SIXDIM_AUTO_ON_START = str(os.environ.get("SIXDIM_AUTO_ON_START", "1")).strip().lower() not in ("0", "false", "off", "no")


SIXDIM_AUTO_LIMIT = max(1, int(os.environ.get("SIXDIM_AUTO_LIMIT", "80")))


SIXDIM_AUTO_USE_LLM = str(os.environ.get("SIXDIM_AUTO_USE_LLM", "1")).strip().lower() not in ("0", "false", "off", "no")


SIXDIM_AUTO_DAILY_TIME = str(os.environ.get("SIXDIM_AUTO_DAILY_TIME", "07:30")).strip() or "07:30"


SIXDIM_AUTO_START_DELAY_SEC = max(0, int(os.environ.get("SIXDIM_AUTO_START_DELAY_SEC", "20")))


SIXDIM_AUTO_GEX_POLL_SEC = max(2, int(os.environ.get("SIXDIM_AUTO_GEX_POLL_SEC", "5")))


SIXDIM_AUTO_SYMBOL_GAP_SEC = max(0.0, float(os.environ.get("SIXDIM_AUTO_SYMBOL_GAP_SEC", "3")))


# 前端打开图表时是否自动跑支撑压力研判并画线（默认开）。
# 由 /api/runtime_stats 下发给前端的 regime_auto_analysis 字段控制 __regimeAutoEnabled。
REGIME_AUTO_ANALYSIS_ENABLED = str(os.environ.get("REGIME_AUTO_ANALYSIS_ENABLED", "1")).strip().lower() not in ("0", "false", "off", "no")


GEX_REGIME_DISK_CACHE_DIR = DATA_DIR / "regime_analysis_cache"
# 持仓均价线/持仓结构规则评分缓存（支撑阻力研判框架分析逻辑依赖）
POS_AVG_CACHE_PATH = DATA_DIR / "pos_avg_cache.json"

# 每日精选：完全复用六维自动评分的结果（不额外拉 K 线、不开订阅），
# 只把当天六维结果聚合成一份轻量榜单落盘，供侧栏「精选」与 /api/daily_picks 读取。
DAILY_PICKS_CACHE_PATH = DATA_DIR / "daily_picks_cache.json"
DAILY_PICKS_ENABLED = str(os.environ.get("DAILY_PICKS_ENABLED", "1")).strip().lower() not in ("0", "false", "off", "no")


_GEX_REGIME_ANALYSIS_TTL_SEC = 180.0  # 未知周期时的兜底


_GEX_REGIME_DISK_RETENTION_SEC = 8 * 86400.0  # 磁盘文件最长保留 8 天（覆盖 1w 周期）


_GEX_REGIME_DISK_MAX_FILES = 2000      # 文件数上限，防止长期盯盘无限堆积

