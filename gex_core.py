import json
import math
import os
import re
import time
import threading
import atexit
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import Optional

from tq_proxy import TqApi, TqAuth


ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
GEX_CORE_CACHE_DIR = DATA_DIR / "gex_core_cache"
PREV_SNAPSHOT_CACHE_PATH = GEX_CORE_CACHE_DIR / "prev_snapshot.json"
OI_HISTORY_CACHE_PATH = GEX_CORE_CACHE_DIR / "oi_history.json"
MAIN_UNDERLYING_CACHE_PATH = GEX_CORE_CACHE_DIR / "main_underlying.json"
SCAN_UNIVERSE_CACHE_PATH = GEX_CORE_CACHE_DIR / "scan_universe.json"


DEFAULT_RISK_FREE_RATE = float(os.getenv("RISK_FREE_RATE", "0.02"))
DEFAULT_BAR_SECONDS = int(os.getenv("BAR_SECONDS", "60"))
DEFAULT_INCLUDE_S2 = os.getenv("INCLUDE_S2", "1") != "0"
DEFAULT_TOP_N = int(os.getenv("TOP_N_STRIKES", "24"))


NET_MODE_LABELS = {
    "flow_weighted": "智能估算（推荐）：先以“做市净卖期权”为先验，再用 OI/价格变化推断方向并加权修正（需要至少两次查询）",
    "dealer_short": "默认假设：市场净买期权，做市/对手方净卖期权",
    "dealer_long": "反向假设：做市/对手方净买期权",
    "unknown": "不估算净方向，只看总 GEX",
}

_PREV_LOCK = threading.Lock()
_PREV_SNAPSHOT = {}  # underlying -> {"t": epoch_sec, "options": {symbol: {"oi": float, "px": float}}}
_PREV_SNAPSHOT_DISK_LOADED = False

# 逐合约 OI 历史环形缓冲：underlying -> [{t, oi:{symbol:oi}}...]
# 用于按“当前 K 线周期”回溯最近一段时间的 OI，从而计算 GEX 敞口增减。
_OI_HISTORY_LOCK = threading.Lock()
_OI_HISTORY = {}
_OI_HISTORY_DISK_LOADED = False
_OI_HISTORY_MAX_AGE_SEC = max(60.0, float(os.getenv("GEX_CORE_OI_HISTORY_MAX_AGE_SEC", "604800")))  # 默认保留 7 天

# OI 历史落盘节流：缓冲达数 MB 后，每次记录都全量 json.dumps 会阻塞请求线程
# （实测 6.2MB 单次约 145ms，且需持 _OI_HISTORY_LOCK）。
# 改为记录时只置脏标记，由后台线程按间隔合并落盘一次。
_OI_HISTORY_DIRTY = False
_OI_HISTORY_SEQ = 0          # 每次写入记录自增，用于判断后台落盘期间是否有新数据
_OI_HISTORY_SAVED_SEQ = 0    # 最近一次成功落盘对应的 seq（仅用于观测/调试）
_OI_HISTORY_FLUSH_INTERVAL_SEC = max(5.0, float(os.getenv("GEX_CORE_OI_HISTORY_FLUSH_INTERVAL_SEC", "30")))
_OI_HISTORY_FLUSH_THREAD: Optional[threading.Thread] = None
_OI_HISTORY_FLUSH_STOP = threading.Event()
_OI_HISTORY_FLUSH_START_LOCK = threading.Lock()

_SUGGEST_LOCK = threading.Lock()
_SUGGEST_CACHE = {}  # (exchange_id, product_id_upper, expired_flag) -> {"t": epoch_sec, "symbols": [str]}

_MAIN_UNDERLYING_LOCK = threading.Lock()
_MAIN_UNDERLYING_CACHE = {}  # (exchange_id, product_id_upper) -> {"t": epoch_sec, "symbol": str}
_MAIN_UNDERLYING_DISK_LOADED = False

_API_LOCK = threading.RLock()
_API_SESSION = None
_API_SESSION_CREDS = None
_UNDERLYING_QUOTES = {}     # symbol -> Quote
_UNDERLYING_KLINES = {}     # symbol -> DataFrame
_OPTION_SYMBOLS_CACHE = {}  # underlying -> [option_symbol]
_OPTION_QUOTES_CACHE = {}   # underlying -> {option_symbol: Quote}
_UNDERLYING_LAST_USE = {}   # underlying -> last_use_epoch_sec
_OPTION_LAST_USE = {}       # underlying -> last_use_epoch_sec
_RECENT_UNDERLYINGS = []    # 最近查看的标的，服务端预热订阅用
_MAX_WARM_RECENTS = 5

_SCAN_API_LOCK = threading.RLock()
_SCAN_API_SESSION = None
_SCAN_API_SESSION_CREDS = None
_SCAN_UNDERLYING_QUOTES = {}     # symbol -> Quote
_SCAN_UNDERLYING_KLINES = {}     # symbol -> DataFrame
_SCAN_OPTION_SYMBOLS_CACHE = {}  # underlying -> [option_symbol]
_SCAN_OPTION_QUOTES_CACHE = {}   # underlying -> {option_symbol: Quote}

_SCAN_UNIVERSE_LOCK = threading.Lock()
_SCAN_UNIVERSE_CACHE = {}   # exchanges_tuple -> {"t": epoch_sec, "symbols": [underlying]}
_SCAN_UNIVERSE_DISK_LOADED = False

DEFAULT_SCAN_EXCHANGES = tuple(
    x.strip().upper()
    for x in os.getenv("GEX_SCAN_EXCHANGES", "CZCE,DCE,SHFE,CFFEX,INE,GFEX").split(",")
    if x.strip()
)
DEFAULT_SCAN_MAX_UNDERLYINGS = int(os.getenv("GEX_SCAN_MAX_UNDERLYINGS", "18"))
DEFAULT_SCAN_THRESHOLD_RATIO = float(os.getenv("GEX_SCAN_THRESHOLD_RATIO", "0.03"))
DEFAULT_SCAN_UNIVERSE_TTL = int(os.getenv("GEX_SCAN_UNIVERSE_TTL", "900"))
DEFAULT_SCAN_MAIN_ONLY = os.getenv("GEX_SCAN_MAIN_ONLY", "1") != "0"
DEFAULT_MAIN_UNDERLYING_TTL = int(os.getenv("GEX_MAIN_UNDERLYING_TTL", "120"))
NET_STABILITY_MIN_EVIDENCE_TO_FLIP = float(os.getenv("NET_STABILITY_MIN_EVIDENCE_TO_FLIP", "0.32"))
NET_STABILITY_ZERO_BAND_RATIO = float(os.getenv("NET_STABILITY_ZERO_BAND_RATIO", "0.08"))
NET_STABILITY_FLIP_BAND_RATIO = float(os.getenv("NET_STABILITY_FLIP_BAND_RATIO", "0.12"))
NET_STABILITY_MIN_EMA_ALPHA = float(os.getenv("NET_STABILITY_MIN_EMA_ALPHA", "0.18"))
NET_STABILITY_MAX_EMA_ALPHA = float(os.getenv("NET_STABILITY_MAX_EMA_ALPHA", "0.58"))
GEX_CORE_MAX_UNDERLYINGS = max(2, int(os.getenv("GEX_CORE_MAX_UNDERLYINGS", "14")))
GEX_CORE_MAX_OPTION_UNDERLYINGS = max(1, int(os.getenv("GEX_CORE_MAX_OPTION_UNDERLYINGS", "4")))
GEX_CORE_KLINE_LENGTH = max(16, int(os.getenv("GEX_CORE_KLINE_LENGTH", "64")))
GEX_CORE_PREV_SNAPSHOT_MAX = max(2, int(os.getenv("GEX_CORE_PREV_SNAPSHOT_MAX", "18")))
GEX_CORE_PREV_SNAPSHOT_TTL_SEC = max(60, int(os.getenv("GEX_CORE_PREV_SNAPSHOT_TTL_SEC", "7200")))


def _read_json_file(path: Path):
    try:
        if not path.exists():
            return None
        return json.loads(path.read_text(encoding="utf-8") or "null")
    except Exception:
        return None


def _write_json_file(path: Path, payload) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        tmp.replace(path)
    except Exception:
        pass


def _safe_float_or_none(value):
    try:
        x = float(value)
        return x if math.isfinite(x) else None
    except Exception:
        return None


def _normalize_prev_snapshot_entry(entry) -> dict | None:
    if not isinstance(entry, dict):
        return None
    t0 = _safe_float_or_none(entry.get("t"))
    if not t0 or t0 <= 0:
        return None
    options = {}
    for sym, item in ((entry.get("options") or {}).items() if isinstance(entry.get("options"), dict) else []):
        if not sym or not isinstance(item, dict):
            continue
        oi = _safe_float_or_none(item.get("oi"))
        px = _safe_float_or_none(item.get("px"))
        options[str(sym)] = {
            "oi": float(oi or 0.0),
            "px": (float(px) if px is not None else float("nan")),
        }
    net_state_raw = entry.get("net_state") or {}
    net_state = dict(net_state_raw) if isinstance(net_state_raw, dict) else {}
    return {
        "t": float(t0),
        "options": options,
        "net_state": {
            "raw_estimated": _safe_float_or_none(net_state.get("raw_estimated")),
            "final_estimated": _safe_float_or_none(net_state.get("final_estimated")),
            "smoothed_estimated": _safe_float_or_none(net_state.get("smoothed_estimated")),
            "sign": str(net_state.get("sign") or ""),
            "method": str(net_state.get("method") or ""),
            "evidence_strength": _safe_float_or_none(net_state.get("evidence_strength")),
        },
    }


def _load_prev_snapshot_from_disk_locked() -> None:
    global _PREV_SNAPSHOT_DISK_LOADED, _PREV_SNAPSHOT
    if _PREV_SNAPSHOT_DISK_LOADED:
        return
    raw = _read_json_file(PREV_SNAPSHOT_CACHE_PATH)
    loaded = {}
    if isinstance(raw, dict):
        for underlying, entry in raw.items():
            norm = _normalize_prev_snapshot_entry(entry)
            if underlying and norm:
                loaded[str(underlying)] = norm
    _PREV_SNAPSHOT = loaded
    _prune_prev_snapshot_locked(time.time())
    _PREV_SNAPSHOT_DISK_LOADED = True


def _flush_prev_snapshot_to_disk_locked() -> None:
    _prune_prev_snapshot_locked(time.time())
    payload = {}
    for underlying, entry in _PREV_SNAPSHOT.items():
        options = {
            str(sym): {
                "oi": float((item or {}).get("oi") or 0.0),
                "px": _safe_float_or_none((item or {}).get("px")),
            }
            for sym, item in ((entry.get("options") or {}).items() if isinstance(entry.get("options"), dict) else [])
            if sym
        }
        net_state = dict(entry.get("net_state") or {}) if isinstance(entry.get("net_state"), dict) else {}
        payload[str(underlying)] = {
            "t": float(entry.get("t") or 0.0),
            "options": options,
            "net_state": {
                "raw_estimated": _safe_float_or_none(net_state.get("raw_estimated")),
                "final_estimated": _safe_float_or_none(net_state.get("final_estimated")),
                "smoothed_estimated": _safe_float_or_none(net_state.get("smoothed_estimated")),
                "sign": str(net_state.get("sign") or ""),
                "method": str(net_state.get("method") or ""),
                "evidence_strength": _safe_float_or_none(net_state.get("evidence_strength")),
            },
        }
    _write_json_file(PREV_SNAPSHOT_CACHE_PATH, payload)


def _normalize_main_underlying_cache_entry(entry) -> dict | None:
    if not isinstance(entry, dict):
        return None
    t0 = _safe_float_or_none(entry.get("t"))
    symbol = str(entry.get("symbol") or "").strip()
    if not t0 or t0 <= 0 or not symbol:
        return None
    return {"t": float(t0), "symbol": symbol}


def _load_main_underlying_cache_locked() -> None:
    global _MAIN_UNDERLYING_DISK_LOADED, _MAIN_UNDERLYING_CACHE
    if _MAIN_UNDERLYING_DISK_LOADED:
        return
    raw = _read_json_file(MAIN_UNDERLYING_CACHE_PATH)
    loaded = {}
    if isinstance(raw, dict):
        for raw_key, entry in raw.items():
            parts = str(raw_key or "").split("|", 1)
            if len(parts) != 2:
                continue
            norm = _normalize_main_underlying_cache_entry(entry)
            if norm:
                loaded[(parts[0], parts[1])] = norm
    _MAIN_UNDERLYING_CACHE = loaded
    _MAIN_UNDERLYING_DISK_LOADED = True


def _flush_main_underlying_cache_locked() -> None:
    payload = {
        f"{str(key[0])}|{str(key[1])}": {
            "t": float((entry or {}).get("t") or 0.0),
            "symbol": str((entry or {}).get("symbol") or ""),
        }
        for key, entry in _MAIN_UNDERLYING_CACHE.items()
        if isinstance(key, tuple) and len(key) == 2
    }
    _write_json_file(MAIN_UNDERLYING_CACHE_PATH, payload)


def _normalize_scan_universe_cache_entry(entry) -> dict | None:
    if not isinstance(entry, dict):
        return None
    t0 = _safe_float_or_none(entry.get("t"))
    symbols = [str(x).strip() for x in (entry.get("symbols") or []) if str(x).strip()]
    if not t0 or t0 <= 0:
        return None
    return {"t": float(t0), "symbols": symbols}


def _load_scan_universe_cache_locked() -> None:
    global _SCAN_UNIVERSE_DISK_LOADED, _SCAN_UNIVERSE_CACHE
    if _SCAN_UNIVERSE_DISK_LOADED:
        return
    raw = _read_json_file(SCAN_UNIVERSE_CACHE_PATH)
    loaded = {}
    if isinstance(raw, dict):
        for raw_key, entry in raw.items():
            parts = str(raw_key or "").split("|")
            if len(parts) < 2:
                continue
            main_only_text = parts[-1]
            exchange_list = tuple([p for p in parts[:-1] if p])
            norm = _normalize_scan_universe_cache_entry(entry)
            if norm:
                loaded[(exchange_list, main_only_text == "1")] = norm
    _SCAN_UNIVERSE_CACHE = loaded
    _SCAN_UNIVERSE_DISK_LOADED = True


def _flush_scan_universe_cache_locked() -> None:
    payload = {}
    for key, entry in _SCAN_UNIVERSE_CACHE.items():
        if not (isinstance(key, tuple) and len(key) == 2):
            continue
        exchange_list, main_only = key
        raw_key = "|".join([*(str(x) for x in exchange_list), ("1" if bool(main_only) else "0")])
        payload[raw_key] = {
            "t": float((entry or {}).get("t") or 0.0),
            "symbols": [str(x).strip() for x in ((entry or {}).get("symbols") or []) if str(x).strip()],
        }
    _write_json_file(SCAN_UNIVERSE_CACHE_PATH, payload)


def _prune_subscription_caches_locked() -> None:
    """
    限制 gex_core 内部订阅缓存的常驻内存：
    - 标的行情/klines：最多保留最近使用的 N 个
    - 期权链缓存：最多保留最近使用的 M 个标的
    """
    # Underlyings (quotes + klines)
    try:
        if len(_UNDERLYING_QUOTES) > GEX_CORE_MAX_UNDERLYINGS:
            victims = sorted(_UNDERLYING_LAST_USE.items(), key=lambda kv: float(kv[1] or 0.0))[
                : max(0, len(_UNDERLYING_QUOTES) - GEX_CORE_MAX_UNDERLYINGS)
            ]
            for sym, _ in victims:
                _UNDERLYING_QUOTES.pop(sym, None)
                _UNDERLYING_KLINES.pop(sym, None)
                _UNDERLYING_LAST_USE.pop(sym, None)
    except Exception:
        pass

    # Option chains
    try:
        if len(_OPTION_QUOTES_CACHE) > GEX_CORE_MAX_OPTION_UNDERLYINGS:
            victims = sorted(_OPTION_LAST_USE.items(), key=lambda kv: float(kv[1] or 0.0))[
                : max(0, len(_OPTION_QUOTES_CACHE) - GEX_CORE_MAX_OPTION_UNDERLYINGS)
            ]
            for underlying, _ in victims:
                _OPTION_SYMBOLS_CACHE.pop(underlying, None)
                _OPTION_QUOTES_CACHE.pop(underlying, None)
                _OPTION_LAST_USE.pop(underlying, None)
    except Exception:
        pass


def _prune_prev_snapshot_locked(now: float) -> None:
    try:
        expire_before = float(now) - float(GEX_CORE_PREV_SNAPSHOT_TTL_SEC)
        # TTL 清理
        for u, v in list(_PREV_SNAPSHOT.items()):
            try:
                if float((v or {}).get("t") or 0.0) < expire_before:
                    _PREV_SNAPSHOT.pop(u, None)
            except Exception:
                continue
        # 数量上限清理
        overflow = len(_PREV_SNAPSHOT) - int(GEX_CORE_PREV_SNAPSHOT_MAX)
        if overflow > 0:
            victims = sorted(_PREV_SNAPSHOT.items(), key=lambda kv: float((kv[1] or {}).get("t") or 0.0))[:overflow]
            for u, _ in victims:
                _PREV_SNAPSHOT.pop(u, None)
    except Exception:
        pass


def _current_auth():
    user = os.getenv("TQ_USER", "").strip()
    pwd = os.getenv("TQ_PASS", "").strip()
    if not user or not pwd:
        raise RuntimeError("缺少环境变量 TQ_USER / TQ_PASS。")
    return user, pwd


def _reset_runtime_caches(for_scan: bool = False):
    global _UNDERLYING_QUOTES, _UNDERLYING_KLINES, _OPTION_SYMBOLS_CACHE, _OPTION_QUOTES_CACHE, _RECENT_UNDERLYINGS
    global _UNDERLYING_LAST_USE, _OPTION_LAST_USE
    global _SCAN_UNDERLYING_QUOTES, _SCAN_UNDERLYING_KLINES, _SCAN_OPTION_SYMBOLS_CACHE, _SCAN_OPTION_QUOTES_CACHE
    if for_scan:
        _SCAN_UNDERLYING_QUOTES = {}
        _SCAN_UNDERLYING_KLINES = {}
        _SCAN_OPTION_SYMBOLS_CACHE = {}
        _SCAN_OPTION_QUOTES_CACHE = {}
        return
    _UNDERLYING_QUOTES = {}
    _UNDERLYING_KLINES = {}
    _OPTION_SYMBOLS_CACHE = {}
    _OPTION_QUOTES_CACHE = {}
    _UNDERLYING_LAST_USE = {}
    _OPTION_LAST_USE = {}
    _RECENT_UNDERLYINGS = []


def _get_shared_api(debug: bool = False):
    global _API_SESSION, _API_SESSION_CREDS
    user, pwd = _current_auth()
    creds = (user, pwd)
    with _API_LOCK:
        if _API_SESSION is None or _API_SESSION_CREDS != creds:
            if _API_SESSION is not None:
                try:
                    _API_SESSION.close()
                except Exception:
                    pass
            _API_SESSION = TqApi(auth=TqAuth(user, pwd), debug=(True if debug else None), disable_print=True)
            _API_SESSION_CREDS = creds
            _reset_runtime_caches()
            # 天勤建连后需要跑几轮 wait_update 才能接收服务端数据（合约列表等），
            # 否则紧接着的 query_cont_quotes 会一直阻塞；先预热一下，让首次解析/切换更快
            try:
                for _ in range(5):
                    _API_SESSION.wait_update(deadline=time.time() + 0.3)
            except Exception:
                pass
        return _API_SESSION


def _get_scan_api(debug: bool = False):
    global _SCAN_API_SESSION, _SCAN_API_SESSION_CREDS
    user, pwd = _current_auth()
    creds = (user, pwd)
    with _SCAN_API_LOCK:
        if _SCAN_API_SESSION is None or _SCAN_API_SESSION_CREDS != creds:
            if _SCAN_API_SESSION is not None:
                try:
                    _SCAN_API_SESSION.close()
                except Exception:
                    pass
            _SCAN_API_SESSION = TqApi(auth=TqAuth(user, pwd), debug=(True if debug else None), disable_print=True)
            _SCAN_API_SESSION_CREDS = creds
            _reset_runtime_caches(for_scan=True)
        return _SCAN_API_SESSION


def _remember_recent_underlying(underlying: str):
    global _RECENT_UNDERLYINGS
    with _API_LOCK:
        _RECENT_UNDERLYINGS = [u for u in _RECENT_UNDERLYINGS if u != underlying]
        _RECENT_UNDERLYINGS.insert(0, underlying)
        _RECENT_UNDERLYINGS = _RECENT_UNDERLYINGS[:_MAX_WARM_RECENTS]


def _ensure_underlying_subscriptions(api, underlyings, bar_seconds: int, quote_cache: dict, kline_cache: dict):
    symbols = [u for u in underlyings if u]
    now = time.time()
    missing_quotes = [u for u in symbols if u not in quote_cache]
    if missing_quotes:
        # 批量订阅最近查看的标的行情，切换时更快
        quote_refs = api.get_quote_list(missing_quotes)
        for sym, q in zip(missing_quotes, quote_refs):
            quote_cache[sym] = q
    for sym in symbols:
        if sym not in kline_cache:
            # 这里只需要最近 close 来取 spot，压缩长度可显著降低 DataFrame 常驻内存
            try:
                kline_cache[sym] = api.get_kline_serial(sym, bar_seconds, data_length=int(GEX_CORE_KLINE_LENGTH))
            except TypeError:
                kline_cache[sym] = api.get_kline_serial(sym, bar_seconds)
        try:
            _UNDERLYING_LAST_USE[sym] = now
        except Exception:
            pass
    _prune_subscription_caches_locked()


def _ensure_option_subscriptions(api, underlying: str, option_symbols_cache: dict, option_quotes_cache: dict):
    now = time.time()
    if underlying not in option_symbols_cache:
        opt_symbols = api.query_options(underlying, expired=False)
        if not opt_symbols:
            raise RuntimeError(f"未查询到 {underlying} 对应的在市期权。")
        option_symbols_cache[underlying] = list(opt_symbols)
    if underlying not in option_quotes_cache:
        symbols = option_symbols_cache[underlying]
        try:
            quote_refs = api.get_quote_list(symbols)
            option_quotes_cache[underlying] = {sym: q for sym, q in zip(symbols, quote_refs)}
        except Exception:
            option_quotes_cache[underlying] = {sym: api.get_quote(sym) for sym in symbols}
    try:
        _OPTION_LAST_USE[underlying] = now
    except Exception:
        pass
    _prune_subscription_caches_locked()
    return option_symbols_cache[underlying], option_quotes_cache[underlying]


def _warm_recent_context(api, current_underlying: str, bar_seconds: int, remember_current: bool = True):
    if remember_current:
        _remember_recent_underlying(current_underlying)
    recent = [u for u in _RECENT_UNDERLYINGS if u != current_underlying]
    targets = [current_underlying] + recent
    _ensure_underlying_subscriptions(api, targets, bar_seconds, _UNDERLYING_QUOTES, _UNDERLYING_KLINES)
    # 最近查看的合约里，最多预热前 3 个对应的期权链；避免订阅过重
    for sym in targets[:3]:
        try:
            _ensure_option_subscriptions(api, sym, _OPTION_SYMBOLS_CACHE, _OPTION_QUOTES_CACHE)
        except Exception:
            continue


def _guess_product_id_from_raw(raw: str) -> str:
    raw = (raw or "").strip()
    if not raw:
        return ""
    if "." in raw:
        raw = raw.split(".", 1)[1]
    m = re.match(r"^([a-zA-Z]+)", raw)
    return (m.group(1) if m else "").strip()


def _underlying_tail(symbol: str) -> str:
    symbol = (symbol or "").strip()
    return symbol.split(".", 1)[1] if "." in symbol else symbol


def _underlying_contract_sort_key(symbol: str):
    tail = _underlying_tail(symbol)
    m = re.match(r"^([a-zA-Z]+)(\d+)", tail)
    if not m:
        return (tail.upper(), float("inf"), tail.upper())
    product = m.group(1).upper()
    try:
        contract_no = int(m.group(2))
    except ValueError:
        contract_no = 10 ** 9
    return (product, contract_no, tail.upper())


def resolve_main_underlying(
    *,
    exchange_id: str,
    raw: str,
    cache_ttl_sec: int = DEFAULT_MAIN_UNDERLYING_TTL,
    debug: bool = False,
):
    exchange_id = (exchange_id or "").strip().upper()
    raw = (raw or "").strip()
    if not exchange_id:
        raise RuntimeError("缺少 exchange_id")
    product = _guess_product_id_from_raw(raw)
    if not product:
        raise RuntimeError("主力模式下请输入品种代码，例如 ap / m / IF。")

    product_upper = product.upper()
    cache_key = (exchange_id, product_upper)
    now = time.time()
    with _MAIN_UNDERLYING_LOCK:
        _load_main_underlying_cache_locked()
        cached = _MAIN_UNDERLYING_CACHE.get(cache_key)
        if cached and now - cached.get("t", 0) <= cache_ttl_sec:
            symbol = (cached.get("symbol") or "").strip()
            if symbol:
                return symbol

    api = _get_shared_api(debug=debug)
    try_ids = [product_upper]
    if product_upper.lower() != product_upper:
        try_ids.append(product_upper.lower())

    def _query():
        found = ""
        with _API_LOCK:
            for pid in try_ids:
                try:
                    # exchange_id="AUTO" 时：不指定交易所，让天勤返回该品种的主力连续对应标的列表
                    if exchange_id == "AUTO":
                        symbols = api.query_cont_quotes(product_id=pid)
                    else:
                        symbols = api.query_cont_quotes(exchange_id=exchange_id, product_id=pid)
                except Exception:
                    continue
                if symbols:
                    for sym in symbols:
                        if isinstance(sym, str) and "." in sym:
                            found = sym
                            break
                if found:
                    break
        return found

    # 新合约在第一次查询时服务端列表可能还没推送齐，最多重试 3 轮
    found = ""
    for _attempt in range(3):
        found = _query()
        if found:
            break
        try:
            with _API_LOCK:
                api.wait_update(deadline=time.time() + 0.6)
        except Exception:
            time.sleep(0.3)

    if not found:
        raise RuntimeError(f"未找到 {exchange_id}.{product} 对应的主力合约。")

    with _MAIN_UNDERLYING_LOCK:
        _MAIN_UNDERLYING_CACHE[cache_key] = {"t": now, "symbol": found}
        _flush_main_underlying_cache_locked()
    return found


def resolve_underlying(
    *,
    exchange_id: str,
    raw: str,
    expired: bool = False,
    debug: bool = False,
):
    """
    将用户输入的“原始代码”解析为可用于查询的期货合约代码：
    - 如果用户输入了完整格式 EXCHANGE.xxx，直接返回
    - 如果 exchange_id=AUTO，则在多个交易所里尝试匹配
    - 否则只在指定交易所里匹配
    """
    exchange_id = (exchange_id or "").strip().upper()
    raw = (raw or "").strip()
    if not raw:
        raise RuntimeError("缺少 raw")

    # 已经是完整格式，直接回显
    if "." in raw and raw.split(".", 1)[0]:
        ex = raw.split(".", 1)[0].strip().upper()
        tail = raw.split(".", 1)[1].strip()
        return f"{ex}.{tail}"

    product = _guess_product_id_from_raw(raw)
    if not product:
        raise RuntimeError("无法从输入中解析品种代码。")

    product_upper = product.upper()
    prefix = raw.lower()

    if exchange_id and exchange_id != "AUTO":
        exchanges = [exchange_id]
    else:
        # 按常见交易所顺序尝试
        exchanges = list(DEFAULT_SCAN_EXCHANGES)

    user = os.getenv("TQ_USER", "").strip()
    pwd = os.getenv("TQ_PASS", "").strip()
    if not user or not pwd:
        raise RuntimeError("缺少环境变量 TQ_USER / TQ_PASS，无法自动匹配交易所。")

    with closing(TqApi(auth=TqAuth(user, pwd), debug=(True if debug else None), disable_print=True)) as api:
        for ex in exchanges:
            try_ids = [product_upper]
            if product_upper.lower() != product_upper:
                try_ids.append(product_upper.lower())

            symbols = []
            for pid in try_ids:
                try:
                    ls = api.query_quotes(ins_class="FUTURE", exchange_id=ex, product_id=pid, expired=expired)
                except Exception:
                    ls = []
                if ls:
                    symbols = list(ls)
                    break

            best = ""
            for sym in symbols:
                if not isinstance(sym, str) or "." not in sym:
                    continue
                tail = sym.split(".", 1)[1]
                if tail.lower().startswith(prefix):
                    best = sym
                    break
            if best:
                return best

    raise RuntimeError("未能自动匹配到可用合约，请手动指定交易所或输入完整合约代码。")


def _parse_contract_number(symbol: str):
    tail = _underlying_tail(symbol)
    m = re.match(r"^[a-zA-Z]+(\d+)", tail)
    if not m:
        return None
    try:
        return int(m.group(1))
    except ValueError:
        return None


def _list_option_pairs(api, exchange_id: str, product_upper: str):
    """列出同品种下所有期货合约及其对应期权链，返回 [(fut_symbol, opt_symbols)]。"""
    try_ids = [product_upper]
    if product_upper.lower() != product_upper:
        try_ids.append(product_upper.lower())
    futures = []
    for pid in try_ids:
        try:
            ls = api.query_quotes(ins_class="FUTURE", exchange_id=exchange_id, product_id=pid, expired=False)
        except Exception:
            ls = []
        if ls:
            futures = [s for s in ls if isinstance(s, str) and "." in s]
            break
    pairs = []
    for fut in futures:
        try:
            opt_symbols = api.query_options(fut, expired=False)
        except Exception:
            opt_symbols = []
        if opt_symbols:
            pairs.append((fut, list(opt_symbols)))
    return pairs


def resolve_option_underlying(
    underlying: str,
    *,
    debug: bool = False,
):
    """为某个期货合约找一条可用的期权链。

    天勤的期权链必须挂在具体期货合约上（如 DCE.ap2601）。当传入月度合约的期权已到期
    （query_options 返回空），按「同品种、到期月份最接近且期权仍在市」的合约回退，
    优先向近月找，其次远月。无任何可用期权时返回 None。
    返回的合约由调用方直接传给 fetch_snapshot 读取期权链。
    """
    sym = str(underlying or "").strip()
    if not sym or "." not in sym:
        return None
    exchange_id, tail = sym.split(".", 1)
    exchange_id = exchange_id.strip().upper()
    m = re.match(r"^([a-zA-Z]+)", tail)
    if not exchange_id or not m:
        return None
    product_upper = m.group(1).upper()

    api = _get_shared_api(debug=debug)
    with _API_LOCK:
        try:
            direct = api.query_options(sym, expired=False)
        except Exception:
            direct = []
        if direct:
            return sym
        pairs = _list_option_pairs(api, exchange_id, product_upper)

    if not pairs:
        return None
    current_no = _parse_contract_number(sym)
    if current_no is None:
        return sorted(pairs, key=lambda p: _underlying_contract_sort_key(p[0]))[0][0]

    def _dist(item):
        no = _parse_contract_number(item[0])
        if no is None:
            return (float("inf"), 0)
        delta = no - current_no
        # 优先近月（delta<=0），到期月份越接近越好；其次远月
        return (0 if delta <= 0 else 1, abs(delta))

    return sorted(pairs, key=_dist)[0][0]


def discover_option_underlyings(
    *,
    exchanges = DEFAULT_SCAN_EXCHANGES,
    cache_ttl_sec: int = DEFAULT_SCAN_UNIVERSE_TTL,
    main_only: bool = DEFAULT_SCAN_MAIN_ONLY,
    use_scan_session: bool = False,
    debug: bool = False,
):
    exchange_list = tuple(x.strip().upper() for x in (exchanges or DEFAULT_SCAN_EXCHANGES) if x and x.strip())
    if not exchange_list:
        raise RuntimeError("缺少扫描交易所配置。")

    now = time.time()
    cache_key = (exchange_list, bool(main_only))
    with _SCAN_UNIVERSE_LOCK:
        _load_scan_universe_cache_locked()
        cached = _SCAN_UNIVERSE_CACHE.get(cache_key)
        if cached and now - cached.get("t", 0) <= cache_ttl_sec:
            return list(cached.get("symbols", []))

    api = _get_scan_api(debug=debug) if use_scan_session else _get_shared_api(debug=debug)
    api_lock = _SCAN_API_LOCK if use_scan_session else _API_LOCK
    discovered = []
    with api_lock:
        if main_only:
            main_candidates = []
            for exchange_id in exchange_list:
                try:
                    symbols = api.query_cont_quotes(exchange_id=exchange_id)
                except Exception:
                    symbols = []
                for sym in symbols or []:
                    if isinstance(sym, str) and "." in sym:
                        main_candidates.append(sym)
            for sym in sorted(set(main_candidates), key=_underlying_contract_sort_key):
                try:
                    opt_symbols = api.query_options(sym, expired=False)
                except Exception:
                    continue
                if opt_symbols:
                    discovered.append(sym)

        if not discovered:
            grouped = {}
            for exchange_id in exchange_list:
                try:
                    symbols = api.query_quotes(ins_class="FUTURE", exchange_id=exchange_id, expired=False)
                except Exception:
                    continue
                for sym in symbols or []:
                    if not isinstance(sym, str) or "." not in sym:
                        continue
                    product = _guess_product_id_from_raw(_underlying_tail(sym)).upper()
                    if not product:
                        continue
                    grouped.setdefault((exchange_id, product), []).append(sym)

            for key in sorted(grouped.keys()):
                candidates = sorted(set(grouped[key]), key=_underlying_contract_sort_key)
                for sym in candidates:
                    try:
                        opt_symbols = api.query_options(sym, expired=False)
                    except Exception:
                        continue
                    if opt_symbols:
                        discovered.append(sym)
                        break

    with _SCAN_UNIVERSE_LOCK:
        _SCAN_UNIVERSE_CACHE[cache_key] = {
            "t": now,
            "symbols": list(discovered),
        }
        _flush_scan_universe_cache_locked()
    return discovered


def scan_market_near_strongest_wall(
    *,
    net_mode: str = "flow_weighted",
    exchanges = DEFAULT_SCAN_EXCHANGES,
    max_underlyings: int = DEFAULT_SCAN_MAX_UNDERLYINGS,
    threshold_ratio: float = DEFAULT_SCAN_THRESHOLD_RATIO,
    result_limit: int = 12,
    wait_seconds: int = 2,
    main_only: bool = DEFAULT_SCAN_MAIN_ONLY,
    progress_callback = None,
    debug: bool = False,
):
    threshold_ratio = max(float(threshold_ratio or DEFAULT_SCAN_THRESHOLD_RATIO), 0.0)
    max_underlyings = max(int(max_underlyings or DEFAULT_SCAN_MAX_UNDERLYINGS), 1)
    result_limit = max(int(result_limit or 12), 1)

    universe = discover_option_underlyings(
        exchanges=exchanges,
        main_only=main_only,
        use_scan_session=True,
        debug=debug,
    )
    scan_symbols = list(universe[:max_underlyings])
    items = []
    errors = []
    progress = progress_callback if callable(progress_callback) else None

    if progress:
        try:
            progress({
                "stage": "discovered",
                "completed": 0,
                "total": len(scan_symbols),
                "current_underlying": None,
                "universe_size": len(universe),
            })
        except Exception:
            pass

    for idx, underlying in enumerate(scan_symbols, start=1):
        try:
            snap = fetch_snapshot(
                underlying=underlying,
                net_mode=net_mode,
                wait_seconds=wait_seconds,
                debug=debug,
                remember_recent=False,
                use_scan_session=True,
            )
        except Exception as exc:
            errors.append({"underlying": underlying, "error": str(exc)})
        else:
            strongest_wall = snap.get("strongest_wall")
            spot_price = float(snap.get("spot_price", float("nan")))
            if strongest_wall and (spot_price > 0):
                distance_to_wall = float(strongest_wall.get("distance_to_spot", 0.0))
                distance_ratio = abs(distance_to_wall) / spot_price if spot_price else float("inf")
                if distance_ratio <= threshold_ratio:
                    items.append({
                        "underlying": underlying,
                        "spot_price": spot_price,
                        "strongest_wall": strongest_wall,
                        "distance_to_wall": distance_to_wall,
                        "abs_distance": abs(distance_to_wall),
                        "distance_ratio": distance_ratio,
                        "distance_pct": distance_ratio * 100.0,
                        "estimated_net_sign": snap.get("estimated_net_sign"),
                        "estimated_net_gex": snap.get("estimated_net_gex"),
                        "total_gex": snap.get("total_gex"),
                        "quote_time": snap.get("quote_time"),
                    })
        finally:
            if progress:
                try:
                    progress({
                        "stage": "scanning",
                        "completed": idx,
                        "total": len(scan_symbols),
                        "current_underlying": underlying,
                        "matched_count": len(items),
                        "error_count": len(errors),
                    })
                except Exception:
                    pass

    items.sort(key=lambda x: (x["distance_ratio"], x["abs_distance"], x["underlying"]))
    result = {
        "items": items[:result_limit],
        "meta": {
            "scan_count": len(scan_symbols),
            "matched_count": len(items),
            "result_limit": result_limit,
            "threshold_ratio": threshold_ratio,
            "threshold_pct": threshold_ratio * 100.0,
            "universe_size": len(universe),
            "main_only": bool(main_only),
        },
        "errors": errors[:10],
    }
    if progress:
        try:
            progress({
                "stage": "done",
                "completed": len(scan_symbols),
                "total": len(scan_symbols),
                "matched_count": len(items),
                "error_count": len(errors),
            })
        except Exception:
            pass
    # 扫描模式会订阅大量合约/期权链，扫描结束后清理 scan 缓存，避免常驻内存膨胀。
    try:
        _reset_runtime_caches(for_scan=True)
    except Exception:
        pass
    return result


def suggest_underlyings(
    *,
    exchange_id: str,
    raw: str,
    expired: bool = False,
    limit: int = 30,
    cache_ttl_sec: int = 300,
    debug: bool = False,
):
    """
    合约自动联想（期货标的）。

    依赖 TqSdk 的 `query_quotes()` 来查询合约列表，再按用户输入前缀筛选。 [$TRAE_REF](https://doc.shinnytech.com/tqsdk/latest/reference/tqsdk.api.html)
    """
    exchange_id = (exchange_id or "").strip().upper()
    raw = (raw or "").strip()
    if not exchange_id:
        raise RuntimeError("缺少 exchange_id")

    # 如果用户已经输入了完整格式，直接回显
    if "." in raw and raw.split(".", 1)[0]:
        sym = raw.split()[0]
        return [{"symbol": sym}]

    product = _guess_product_id_from_raw(raw)
    if not product:
        return []

    product_upper = product.upper()
    cache_key = (exchange_id, product_upper, bool(expired))

    now = time.time()
    with _SUGGEST_LOCK:
        cached = _SUGGEST_CACHE.get(cache_key)
        if cached and now - cached.get("t", 0) <= cache_ttl_sec:
            symbols = list(cached.get("symbols", []))
        else:
            symbols = None

    user = os.getenv("TQ_USER", "").strip()
    pwd = os.getenv("TQ_PASS", "").strip()
    if not user or not pwd:
        raise RuntimeError("缺少环境变量 TQ_USER / TQ_PASS，无法联想合约。")

    if symbols is None:
        with closing(TqApi(auth=TqAuth(user, pwd), debug=(True if debug else None), disable_print=True)) as api:
            # product_id 的大小写规范遵从交易所约定，这里做一个兼容：先按大写查，不行再按小写查
            try_ids = [product_upper]
            if product_upper.lower() != product_upper:
                try_ids.append(product_upper.lower())

            found = []
            if exchange_id == "AUTO":
                # 自动：遍历多个交易所，把同品种候选合约合并
                for ex in DEFAULT_SCAN_EXCHANGES:
                    for pid in try_ids:
                        try:
                            ls = api.query_quotes(ins_class="FUTURE", exchange_id=ex, product_id=pid, expired=expired)
                        except Exception:
                            ls = []
                        if ls:
                            found.extend([x for x in ls if isinstance(x, str)])
                            break
            else:
                for pid in try_ids:
                    try:
                        ls = api.query_quotes(ins_class="FUTURE", exchange_id=exchange_id, product_id=pid, expired=expired)
                        if ls:
                            found = ls
                            break
                    except Exception:
                        continue
            symbols = list(dict.fromkeys(found))  # 去重并保持顺序

        with _SUGGEST_LOCK:
            _SUGGEST_CACHE[cache_key] = {"t": now, "symbols": symbols}

    # 前缀过滤（raw 可能包含月份数字）
    prefix = raw.lower()
    out = []
    for sym in symbols:
        if not isinstance(sym, str):
            continue
        tail = sym.split(".", 1)[1] if "." in sym else sym
        if tail.lower().startswith(prefix):
            out.append({"symbol": sym})
        if len(out) >= limit:
            break
    return out

def safe_mid_price(q) -> float:
    bid = getattr(q, "bid_price1", float("nan"))
    ask = getattr(q, "ask_price1", float("nan"))
    if isinstance(bid, (int, float)) and isinstance(ask, (int, float)) and not math.isnan(bid) and not math.isnan(ask) and bid > 0 and ask > 0:
        return (bid + ask) / 2.0
    last = getattr(q, "last_price", float("nan"))
    return float(last) if isinstance(last, (int, float)) and not math.isnan(last) else float("nan")


def safe_option_price(q) -> float:
    """
    期权在部分品种/时段会出现 bid/ask=0 且 last_price=NaN 的情况（流动性差或盘后）。
    为了避免 priced_count=0 导致墙永远画不出来，这里增加“结算价/昨结/昨收”的兜底。
    """
    mid = safe_mid_price(q)
    if isinstance(mid, (int, float)) and not math.isnan(mid) and mid > 0:
        return float(mid)
    # 兜底字段：尽量取“更接近当前交易日”的值
    for attr in ("settlement", "pre_settlement", "pre_close"):
        v = getattr(q, attr, float("nan"))
        if isinstance(v, (int, float)) and not math.isnan(v) and v > 0:
            return float(v)
    return float("nan")


def resolve_underlying_price(k_u, q_u) -> float:
    try:
        if len(k_u) > 0:
            close_val = float(k_u.close.iloc[-1])
            if close_val > 0:
                return close_val
    except Exception:
        pass
    mid_or_last = safe_mid_price(q_u)
    if isinstance(mid_or_last, (int, float)) and not math.isnan(mid_or_last) and mid_or_last > 0:
        return float(mid_or_last)
    return float("nan")


def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def norm_pdf(x: float) -> float:
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def parse_tq_datetime(dt_str: str):
    if not dt_str:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(dt_str, fmt)
        except ValueError:
            pass
    return None


def time_to_expiry_years(q_opt, now_dt: datetime) -> float:
    exp_ts = getattr(q_opt, "last_exercise_datetime", float("nan"))
    if not isinstance(exp_ts, (int, float)) or math.isnan(exp_ts) or exp_ts <= 0:
        exp_ts = getattr(q_opt, "expire_datetime", float("nan"))
    if not isinstance(exp_ts, (int, float)) or math.isnan(exp_ts) or exp_ts <= 0:
        return float("nan")
    remain_seconds = max(exp_ts - now_dt.timestamp(), 60.0)
    return remain_seconds / (365.0 * 24.0 * 3600.0)


def _expiry_date_text(q_opt) -> str:
    exp_ts = getattr(q_opt, "last_exercise_datetime", float("nan"))
    if not isinstance(exp_ts, (int, float)) or math.isnan(exp_ts) or exp_ts <= 0:
        exp_ts = getattr(q_opt, "expire_datetime", float("nan"))
    if not isinstance(exp_ts, (int, float)) or math.isnan(exp_ts) or exp_ts <= 0:
        return ""
    try:
        return datetime.fromtimestamp(float(exp_ts)).strftime("%Y-%m-%d")
    except (OverflowError, OSError, ValueError):
        return ""


def black76_price(f_price: float, strike: float, r: float, sigma: float, years: float, option_class: str) -> float:
    if f_price <= 0 or strike <= 0 or sigma <= 0 or years <= 0:
        intrinsic = max(f_price - strike, 0.0) if option_class == "CALL" else max(strike - f_price, 0.0)
        return math.exp(-r * max(years, 0.0)) * intrinsic
    vsqrt = sigma * math.sqrt(years)
    d1 = (math.log(f_price / strike) + 0.5 * sigma * sigma * years) / vsqrt
    d2 = d1 - vsqrt
    disc = math.exp(-r * years)
    if option_class == "CALL":
        return disc * (f_price * norm_cdf(d1) - strike * norm_cdf(d2))
    return disc * (strike * norm_cdf(-d2) - f_price * norm_cdf(-d1))


def black76_gamma(f_price: float, strike: float, r: float, sigma: float, years: float) -> float:
    if f_price <= 0 or strike <= 0 or sigma <= 0 or years <= 0:
        return float("nan")
    vsqrt = sigma * math.sqrt(years)
    d1 = (math.log(f_price / strike) + 0.5 * sigma * sigma * years) / vsqrt
    return math.exp(-r * years) * norm_pdf(d1) / (f_price * sigma * math.sqrt(years))


def solve_iv_black76(f_price: float, strike: float, r: float, years: float, option_price: float, option_class: str) -> float:
    if f_price <= 0 or strike <= 0 or years <= 0 or option_price <= 0:
        return float("nan")

    low = 1e-4
    high = 3.0
    p_low = black76_price(f_price, strike, r, low, years, option_class)
    p_high = black76_price(f_price, strike, r, high, years, option_class)
    if option_price < p_low or option_price > p_high:
        return float("nan")

    for _ in range(60):
        mid = (low + high) / 2.0
        p_mid = black76_price(f_price, strike, r, mid, years, option_class)
        if abs(p_mid - option_price) < 1e-6:
            return mid
        if p_mid > option_price:
            high = mid
        else:
            low = mid
    return (low + high) / 2.0


def estimate_net_gex(total_gex: float, net_mode: str):
    # 兼容旧接口（仍然可用），更合理的 flow_weighted 在 fetch_snapshot 内部处理
    if net_mode == "dealer_short":
        return -total_gex
    if net_mode == "dealer_long":
        return total_gex
    return None


def sign_text(value):
    if value is None:
        return "unknown"
    if value > 0:
        return "positive"
    if value < 0:
        return "negative"
    return "zero"


def classify_net_gex_strength(estimated_net_gex, total_gex):
    if estimated_net_gex is None:
        return {
            "net_ratio": None,
            "net_level": "unknown",
            "net_bias": "UNK",
            "net_tag": "UNK-UNK",
        }
    total_abs = max(abs(float(total_gex or 0.0)), 1e-9)
    net_ratio = float(estimated_net_gex) / total_abs
    abs_ratio = abs(net_ratio)
    if abs_ratio < 0.12:
        level = "LOW"
    elif abs_ratio < 0.28:
        level = "MID"
    elif abs_ratio < 0.50:
        level = "HIGH"
    else:
        level = "EXT"
    if estimated_net_gex > 0:
        bias = "POS"
    elif estimated_net_gex < 0:
        bias = "NEG"
    else:
        bias = "NEU"
    return {
        "net_ratio": net_ratio,
        "net_level": level,
        "net_bias": bias,
        "net_tag": f"{bias}-{level}",
    }


def _clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def _stabilize_net_gex(
    *,
    underlying: str,
    raw_estimated: float,
    total_gex: float,
    evidence_strength: float,
    flow_used: int,
    method: str,
):
    abs_scale = max(abs(float(total_gex or 0.0)), 1e-9)
    evidence_strength = _clamp(float(evidence_strength or 0.0), 0.0, 1.0)
    zero_band = abs_scale * NET_STABILITY_ZERO_BAND_RATIO
    flip_band = abs_scale * NET_STABILITY_FLIP_BAND_RATIO

    with _PREV_LOCK:
        _load_prev_snapshot_from_disk_locked()
        prev_state = dict(_PREV_SNAPSHOT.get(underlying, {}).get("net_state", {}) or {})

    prev_final = prev_state.get("final_estimated")
    prev_smoothed = prev_state.get("smoothed_estimated", prev_final)
    prev_sign = sign_text(prev_final)
    raw_sign = sign_text(raw_estimated)

    target = float(raw_estimated)
    flip_blocked = False
    hold_reason = ""

    if isinstance(prev_final, (int, float)) and not math.isnan(prev_final):
        prev_final = float(prev_final)
        prev_smoothed = float(prev_smoothed) if isinstance(prev_smoothed, (int, float)) and not math.isnan(prev_smoothed) else prev_final

        if prev_sign in ("positive", "negative"):
            if abs(raw_estimated) < zero_band:
                target = prev_final * 0.82 + float(raw_estimated) * 0.18
                hold_reason = "near_zero_band"
            elif raw_sign != prev_sign:
                gap = abs(float(raw_estimated) - prev_final)
                if evidence_strength < NET_STABILITY_MIN_EVIDENCE_TO_FLIP:
                    target = prev_final * 0.78 + float(raw_estimated) * 0.22
                    flip_blocked = True
                    hold_reason = "low_evidence_flip_block"
                elif gap < flip_band:
                    target = prev_final * 0.68 + float(raw_estimated) * 0.32
                    flip_blocked = True
                    hold_reason = "small_gap_flip_block"

        ema_alpha = _clamp(
            NET_STABILITY_MIN_EMA_ALPHA + evidence_strength * (NET_STABILITY_MAX_EMA_ALPHA - NET_STABILITY_MIN_EMA_ALPHA),
            NET_STABILITY_MIN_EMA_ALPHA,
            NET_STABILITY_MAX_EMA_ALPHA,
        )
        smoothed = prev_smoothed * (1.0 - ema_alpha) + target * ema_alpha

        if prev_sign in ("positive", "negative") and sign_text(smoothed) != prev_sign and raw_sign != prev_sign:
            if evidence_strength < NET_STABILITY_MIN_EVIDENCE_TO_FLIP or abs(smoothed) < flip_band:
                smoothed = math.copysign(max(min(abs(prev_smoothed) * 0.45, flip_band * 0.85), zero_band * 0.55), prev_final)
                flip_blocked = True
                hold_reason = hold_reason or "smoothed_flip_block"
    else:
        ema_alpha = NET_STABILITY_MAX_EMA_ALPHA if flow_used > 0 else NET_STABILITY_MIN_EMA_ALPHA
        smoothed = float(raw_estimated)

    final_estimated = float(smoothed)
    return {
        "raw_estimated": float(raw_estimated),
        "final_estimated": final_estimated,
        "smoothed_estimated": float(smoothed),
        "raw_sign": raw_sign,
        "final_sign": sign_text(final_estimated),
        "prev_sign": prev_sign,
        "evidence_strength": evidence_strength,
        "flow_used": int(flow_used or 0),
        "zero_band": zero_band,
        "flip_band": flip_band,
        "ema_alpha": ema_alpha,
        "flip_blocked": flip_blocked,
        "hold_reason": hold_reason,
        "method": method,
    }


def _flow_weighted_net_gex(
    *,
    underlying: str,
    total_gex: float,
    spot_price: float,
    per_option: dict,
    prior_alpha: float = 0.45,
    min_price_change: float = 1e-9,
    flow_meta: dict | None = None,
):
    """
    更合理的“估算净 GEX”：
    - 先验：默认做市/对手方净卖期权（即净 GEX = -total_gex）
    - 观测：用“上一版快照”与“当前快照”的 OI/价格变化，推断新增仓位是买入还是卖出，然后对方向做加权修正

    推断规则（简化，可解释）：
    - 只看 OI 上升（认为有新增仓位）；OI 下降多为平仓，信号弱，忽略
    - 若期权价格上升且 OI 上升：更像新增买入（客户买，做市卖）→ 做市净卖 → sign = -1
    - 若期权价格下降且 OI 上升：更像新增卖出（客户卖，做市买）→ 做市净买 → sign = +1

    进一步增强灵敏度：
    - ATM/近平值合约权重更高
    - OI 下降（平仓）不再完全忽略，而是给弱权重
    - 先验权重根据“观测覆盖度”自适应下降，避免结果总是偏负
    """
    prior = -total_gex  # 做市净卖期权的先验
    if flow_meta is None:
        flow_meta = _compute_flow_weighted_signal_meta(
            underlying=underlying,
            spot_price=spot_price,
            per_option=per_option,
            min_price_change=min_price_change,
        )
    flow_sum_signed = float((flow_meta or {}).get("flow_sum_signed", 0.0))
    flow_sum_abs = float((flow_meta or {}).get("flow_sum_abs", 0.0))
    used = int((flow_meta or {}).get("used", 0))

    if used == 0 or flow_sum_abs <= 0:
        stability = _stabilize_net_gex(
            underlying=underlying,
            raw_estimated=prior,
            total_gex=total_gex,
            evidence_strength=0.0,
            flow_used=0,
            method="prior_only",
        )
        return {
            "estimated": stability["final_estimated"],
            "raw_estimated": prior,
            "method": "prior_only",
            "prior_value": prior,
            "flow_scaled": 0.0,
            "adaptive_prior_alpha": 1.0,
            "flow_used": 0,
            "stability": stability,
            "note": "没有可用的上一版快照或无有效 OI/价格变化，当前仅使用先验，并对净 Gamma 做了轻量防抖。",
        }

    # 将“新增部分的方向”缩放到与 total_gex 可比的量级：flow_scaled = (signed/abs) * total_gex
    flow_scaled = (flow_sum_signed / flow_sum_abs) * total_gex
    evidence_strength = _clamp(flow_sum_abs / max(abs(total_gex) * 0.35, 1e-9), 0.0, 1.0)
    adaptive_prior_alpha = max(0.18, prior_alpha * (1.0 - 0.55 * evidence_strength))
    raw_estimated = adaptive_prior_alpha * prior + (1.0 - adaptive_prior_alpha) * flow_scaled
    stability = _stabilize_net_gex(
        underlying=underlying,
        raw_estimated=raw_estimated,
        total_gex=total_gex,
        evidence_strength=evidence_strength,
        flow_used=used,
        method="prior_plus_flow",
    )
    return {
        "estimated": stability["final_estimated"],
        "raw_estimated": raw_estimated,
        "method": "prior_plus_flow",
        "prior_value": prior,
        "base_prior_alpha": prior_alpha,
        "adaptive_prior_alpha": adaptive_prior_alpha,
        "flow_used": used,
        "flow_ratio": (flow_sum_signed / flow_sum_abs),
        "flow_scaled": flow_scaled,
        "evidence_strength": evidence_strength,
        "stability": stability,
        "note": "先验为“做市净卖期权”，再用 OI/价格变化修正；ATM 附近权重更高，并加入了低证据不翻向、零轴缓冲与轻量平滑的防抖。",
    }


def _compute_flow_weighted_signal_meta(
    *,
    underlying: str,
    spot_price: float,
    per_option: dict,
    min_price_change: float = 1e-9,
):
    with _PREV_LOCK:
        _load_prev_snapshot_from_disk_locked()
        prev = _PREV_SNAPSHOT.get(underlying, {}).get("options", {})

    flow_sum_signed = 0.0
    flow_sum_abs = 0.0
    used = 0
    signal_map = {}

    for sym, cur in per_option.items():
        prev_item = prev.get(sym)
        if not prev_item:
            continue
        oi_prev = float(prev_item.get("oi", 0.0))
        px_prev = float(prev_item.get("px", float("nan")))
        oi_now = float(cur.get("oi", 0.0))
        px_now = float(cur.get("px", float("nan")))
        gex_i = float(cur.get("gex", 0.0))
        strike_i = float(cur.get("strike", float("nan")))

        if not (oi_now > 0 and oi_prev >= 0):
            continue
        if math.isnan(px_prev) or math.isnan(px_now) or math.isnan(strike_i):
            continue

        doi = oi_now - oi_prev
        dpx = px_now - px_prev
        if abs(dpx) < min_price_change:
            continue
        if doi == 0:
            continue

        dealer_sign = -1.0 if dpx > 0 else 1.0

        oi_weight = min(abs(doi) / max(oi_now, 1.0), 1.0)
        if doi < 0:
            oi_weight *= 0.35

        if spot_price > 0 and strike_i > 0:
            moneyness = abs(math.log(strike_i / spot_price))
            atm_weight = max(0.22, math.exp(-moneyness / 0.18))
        else:
            atm_weight = 1.0

        price_weight = _clamp(abs(dpx) / max(abs(px_prev), 1e-6), 0.15, 1.0)
        w = oi_weight * atm_weight * price_weight
        flow_sum_signed += dealer_sign * gex_i * w
        flow_sum_abs += abs(gex_i) * w
        used += 1
        signal_map[sym] = {
            "dealer_sign": dealer_sign,
            "weight": w,
            "doi": doi,
            "dpx": dpx,
        }

    return {
        "flow_sum_signed": flow_sum_signed,
        "flow_sum_abs": flow_sum_abs,
        "used": used,
        "signal_map": signal_map,
    }


def _compute_net_gamma_flip(
    *,
    spot_price: float,
    risk_free_rate: float,
    include_s2: bool,
    per_option: dict,
):
    strikes = sorted(
        set(
            float(item.get("strike"))
            for item in per_option.values()
            if isinstance(item, dict) and isinstance(item.get("strike"), (int, float)) and float(item.get("strike")) > 0
        )
    )
    # 仅用 strike 端点会很稀疏，容易漏掉夹在两个行权价之间的过零；
    # 同时 “无过零时 gamma 在两端趋近 0” 会让 fallback 落在最高/最低价位，看起来像 bug。
    candidate_prices = set(strikes)
    if isinstance(spot_price, (int, float)) and math.isfinite(spot_price) and spot_price > 0:
        candidate_prices.add(float(spot_price))
    # 在相邻行权价之间补点（中点 + 1/4 点），提高过零捕捉概率
    for i in range(1, len(strikes)):
        a = float(strikes[i - 1])
        b = float(strikes[i])
        if not (a > 0 and b > 0 and math.isfinite(a) and math.isfinite(b)):
            continue
        mid = (a + b) * 0.5
        q1 = a + (b - a) * 0.25
        q3 = a + (b - a) * 0.75
        candidate_prices.add(mid)
        candidate_prices.add(q1)
        candidate_prices.add(q3)
    candidate_prices = sorted(candidate_prices)
    points = []
    for price in candidate_prices:
        if not (isinstance(price, (int, float)) and math.isfinite(price) and price > 0):
            continue
        net_gamma = 0.0
        used = 0
        for sym, item in per_option.items():
            strike = float(item.get("strike", float("nan")))
            iv = float(item.get("iv", float("nan")))
            years = float(item.get("years", float("nan")))
            oi = float(item.get("oi", 0.0))
            multiplier = float(item.get("multiplier", 0.0))
            option_class = str(item.get("option_class", "") or "").upper()
            if math.isnan(strike) or strike <= 0 or math.isnan(iv) or iv <= 0 or math.isnan(years) or years <= 0:
                continue
            if oi <= 0 or multiplier <= 0:
                continue
            if option_class not in ("CALL", "PUT"):
                continue
            gamma = black76_gamma(float(price), strike, risk_free_rate, iv, years)
            if math.isnan(gamma) or gamma <= 0:
                continue
            signed_gamma = gamma if option_class == "CALL" else -gamma
            contribution = signed_gamma * oi * multiplier
            if include_s2:
                contribution *= float(price) * float(price)
            net_gamma += contribution
            used += 1
        if used > 0:
            points.append((float(price), float(net_gamma)))

    if not points:
        return None

    # 先扫一遍是否存在“符号翻转”。若不存在，就不要硬给一个“最近点”；
    # 因为 gamma 在价格极端处会趋近 0，最近点几乎总会落在最高/最低候选点，造成误导。
    has_crossing = False
    for i in range(1, len(points)):
        _, g1 = points[i - 1]
        _, g2 = points[i]
        if (g1 < 0 < g2) or (g2 < 0 < g1) or abs(g1) <= 1e-12 or abs(g2) <= 1e-12:
            has_crossing = True
            break

    for i in range(1, len(points)):
        p1, g1 = points[i - 1]
        p2, g2 = points[i]
        if abs(g1) <= 1e-12:
            return {
                "strike": round(p1, 6),
                "net_gamma": float(g1),
                "method": "exact_zero",
                "basis": "net_gamma_vs_spot",
                "point_count": len(points),
            }
        if (g1 < 0 < g2) or (g2 < 0 < g1):
            ratio = abs(g1) / (abs(g1) + abs(g2))
            flip_price = p1 + (p2 - p1) * ratio
            return {
                "strike": round(flip_price, 6),
                "left_price": round(p1, 6),
                "right_price": round(p2, 6),
                "left_net_gamma": float(g1),
                "right_net_gamma": float(g2),
                "method": "linear_interpolation",
                "basis": "net_gamma_vs_spot",
                "point_count": len(points),
            }

    if not has_crossing:
        nearest_price, nearest_value = min(points, key=lambda item: abs(item[1]))
        return {
            # 不返回 strike，让前端自然隐藏这条线；避免 “永远贴边” 的假 flip。
            "method": "no_crossing_in_range",
            "basis": "net_gamma_vs_spot",
            "point_count": len(points),
            "min_abs_price": round(nearest_price, 6),
            "min_abs_net_gamma": float(nearest_value),
            "left_price": round(points[0][0], 6),
            "right_price": round(points[-1][0], 6),
            "left_net_gamma": float(points[0][1]),
            "right_net_gamma": float(points[-1][1]),
        }

    # 理论上走不到这里（因为有 crossing 应该在上面的循环里 return），但留个兜底。
    nearest_price, nearest_value = min(points, key=lambda item: abs(item[1]))
    return {
        "strike": round(nearest_price, 6),
        "net_gamma": float(nearest_value),
        "method": "fallback_nearest_net_gamma",
        "basis": "net_gamma_vs_spot",
        "point_count": len(points),
    }


FRONT_EXPIRY_MAX_RATIO = float(os.getenv("FRONT_EXPIRY_MAX_RATIO", "1.6"))
GEX_ZERO_GRID_POINTS = int(os.getenv("GEX_ZERO_GRID_POINTS", "401"))
WALL_WINDOW_RATIO = float(os.getenv("WALL_WINDOW_RATIO", "0.05"))


def _pick_front_expiry(per_option: dict):
    """挑出“最近到期”的一组期权（同一到期日内的所有行权价）。

    净 Gamma 过零（零 Gamma / Gamma 翻转）只有按单一到期日口径才有一致含义；
    直接混算所有月份的行权价会把远月的墙也算进去，导致翻转点漂到不相关的位置。
    """
    by_expiry = {}
    for item in per_option.values():
        if not isinstance(item, dict):
            continue
        years = item.get("years")
        if not isinstance(years, (int, float)) or math.isnan(years) or years <= 0:
            continue
        by_expiry.setdefault(round(float(years), 8), []).append(item)
    if not by_expiry:
        return None, {}
    ordered = sorted(by_expiry.keys())
    front = ordered[0]
    # 容忍同一天的多个到期被拆成不同小数（例如不同交易所收盘时间），只取最靠前的一组。
    limit = front * FRONT_EXPIRY_MAX_RATIO
    group = {}
    for years in ordered:
        if years > limit:
            break
        for item in by_expiry[years]:
            group.setdefault(years, []).append(item)
    options = [item for items in group.values() for item in items]
    front_date = next((item.get("expiry_date") for item in options if item.get("expiry_date")), None)
    return front, {"years": front, "options": options, "expiry_date": front_date}


def _gamma_profile_points(per_option, spot_price: float, risk_free_rate: float, include_s2: bool):
    """在价格网格上计算净 Gamma 分解（call 墙 / put 墙 / 合计）。

    返回 (prices, profile)，profile 包含：
      - call: 各价格点的 call 侧 Gamma 贡献（正）
      - put:  各价格点的 put 侧 Gamma 贡献（负）
      - net:  call + put（含 s^2 权重时与 GEX 口径一致）
    """
    usable = []
    source = per_option.values() if isinstance(per_option, dict) else per_option
    for item in source:
        if not isinstance(item, dict):
            continue
        strike = float(item.get("strike", float("nan")))
        iv = float(item.get("iv", float("nan")))
        years = float(item.get("years", float("nan")))
        oi = float(item.get("oi", 0.0))
        multiplier = float(item.get("multiplier", 0.0))
        option_class = str(item.get("option_class", "") or "").upper()
        if math.isnan(strike) or strike <= 0 or math.isnan(iv) or iv <= 0 or math.isnan(years) or years <= 0:
            continue
        if oi <= 0 or multiplier <= 0 or option_class not in ("CALL", "PUT"):
            continue
        usable.append((strike, iv, years, oi, multiplier, option_class))
    if not usable:
        return [], {}

    spot = float(spot_price) if isinstance(spot_price, (int, float)) and math.isfinite(spot_price) and spot_price > 0 else 0.0
    strikes = sorted(set(item[0] for item in usable))
    # 价格网格覆盖最近行权价区间，并在现价附近加密（零 Gamma 与两侧墙都集中在现价附近）。
    inner_lo = min(strikes)
    inner_hi = max(strikes)
    if spot > 0:
        inner_lo = min(inner_lo, spot)
        inner_hi = max(inner_hi, spot)
    raw_span = inner_hi - inner_lo
    pad = raw_span * 0.5 if raw_span > 0 else max(abs(inner_hi) * 0.1, 1.0)
    near_lo = inner_lo - pad * 0.25
    near_hi = inner_hi + pad * 0.25
    if spot > 0:
        near_lo = min(near_lo, spot * (1.0 - WALL_WINDOW_RATIO * 2.0))
        near_hi = max(near_hi, spot * (1.0 + WALL_WINDOW_RATIO * 2.0))
    near_span = max(near_hi - near_lo, 1e-9)
    pts = max(41, GEX_ZERO_GRID_POINTS)
    step = near_span / (pts - 1) if pts > 1 else 0.0
    prices = [near_lo + step * i for i in range(pts)]

    call_vals = [0.0] * pts
    put_vals = [0.0] * pts
    for price_idx, price in enumerate(prices):
        call_sum = 0.0
        put_sum = 0.0
        for strike, iv, years, oi, multiplier, option_class in usable:
            gamma = black76_gamma(float(price), strike, risk_free_rate, iv, years)
            if math.isnan(gamma) or gamma <= 0:
                continue
            contribution = gamma * oi * multiplier
            if include_s2:
                contribution *= float(price) * float(price)
            if option_class == "CALL":
                call_sum += contribution
            else:
                put_sum += contribution
        call_vals[price_idx] = call_sum
        put_vals[price_idx] = -put_sum

    return prices, {
        "call": call_vals,
        "put": put_vals,
        "net": [c + p for c, p in zip(call_vals, put_vals)],
    }


def _crossing_price(prices, values):
    """在网格上找第一个符号翻转点（线性插值），返回 (price, left_price, right_price)。"""
    if not prices or not values or len(prices) != len(values):
        return None
    for i in range(1, len(values)):
        g1 = values[i - 1]
        g2 = values[i]
        p1 = prices[i - 1]
        p2 = prices[i]
        if abs(g1) <= 1e-12:
            return {"strike": round(p1, 6), "method": "exact_zero"}
        if (g1 < 0 < g2) or (g2 < 0 < g1):
            ratio = abs(g1) / (abs(g1) + abs(g2))
            return {
                "strike": round(p1 + (p2 - p1) * ratio, 6),
                "left_price": round(p1, 6),
                "right_price": round(p2, 6),
                "left_net_gamma": float(g1),
                "right_net_gamma": float(g2),
                "method": "linear_interpolation",
            }
    return None


def _zero_gamma_level(prices, net_vals, spot_price: float, tolerance_ratio: float = 0.002):
    """零 Gamma（Gamma 翻转）：净 Gamma 由正转负的水平。

    优先取“现价附近”的过零点；区间内没有过零时退化为净 Gamma 最接近 0 的价格，
    并标记 tier，让前端可以弱化展示。
    """
    zero = 1e-12
    if not net_vals:
        return None
    spot = float(spot_price) if isinstance(spot_price, (int, float)) and math.isfinite(spot_price) and spot_price > 0 else 0.0
    tol = max(abs(spot) * tolerance_ratio, zero)
    candidates = []
    for i in range(1, len(net_vals)):
        g1 = net_vals[i - 1]
        g2 = net_vals[i]
        p1 = prices[i - 1]
        p2 = prices[i]
        if abs(g1) <= zero or (g1 < 0 < g2):
            candidates.append((p1, g1, g2))
        elif (g2 < 0 < g1):
            ratio = abs(g1) / (abs(g1) + abs(g2))
            candidates.append((p1 + (p2 - p1) * ratio, g1, g2))
    if candidates:
        pick = None
        if spot > 0:
            pick = min(candidates, key=lambda c: abs(c[0] - spot))
        else:
            pick = candidates[0]
        return {
            "strike": round(pick[0], 6),
            "method": "net_gamma_cross",
            "tier": "primary",
            "near_spot": bool(spot > 0 and abs(pick[0] - spot) <= tol),
        }
    nearest_idx = min(range(len(net_vals)), key=lambda i: abs(net_vals[i]))
    return {
        "strike": round(prices[nearest_idx], 6),
        "net_gamma": float(net_vals[nearest_idx]),
        "method": "nearest_net_gamma",
        "tier": "weak",
        "near_spot": False,
    }


def _max_pain_strike(options):
    """最大痛点：使期权买方（call + put）到期总内在价值最小、即卖方赔付最少的价格。

    只统计同一到期日的 call/put 持仓量（oi），对每个候选行权价计算
      sum(oi_call * max(K - strike, 0)) + sum(oi_put * max(strike - K, 0))
    取总赔付最小的 K 作为最大痛点。数据不足时返回 None。
    """
    by_strike = {}
    for item in options or []:
        if not isinstance(item, dict):
            continue
        strike = float(item.get("strike", float("nan")))
        oi = float(item.get("oi", 0.0) or 0.0)
        option_class = str(item.get("option_class", "") or "").upper()
        if strike <= 0 or oi <= 0 or option_class not in ("CALL", "PUT"):
            continue
        bucket = by_strike.setdefault(strike, {"call": 0.0, "put": 0.0})
        if option_class == "CALL":
            bucket["call"] += oi
        else:
            bucket["put"] += oi
    if len(by_strike) < 2:
        return None
    candidates = sorted(by_strike.keys())
    best_strike = None
    best_value = None
    for settle in candidates:
        total = 0.0
        for k, bucket in by_strike.items():
            total += bucket["call"] * max(settle - k, 0.0)
            total += bucket["put"] * max(k - settle, 0.0)
        if best_value is None or total < best_value:
            best_value = total
            best_strike = settle
    if best_strike is None:
        return None
    bucket = by_strike[best_strike]
    return {
        "strike": round(best_strike, 6),
        "call_oi": float(bucket["call"]),
        "put_oi": float(bucket["put"]),
    }


def _wall_near_spot(prices, values, spot_price: float, side: str):
    """Put 墙 / Call 墙（对齐主流口径）：
       - Call 墙 = 现价之上(含) call 侧 GEX 最正的价格点，读作阻力；
       - Put 墙  = 现价之下(含) put 侧 GEX 最负的价格点，读作支撑。
    只在现价对应的一侧取极值，不再双向取最大值，否则两墙可能落在同一侧而失去上/下沿语义。
    取值仍在现价 ±WALL_WINDOW_RATIO 窗口内，保证墙不会漂到无关远端。"""
    if not prices or not values or not spot_price or spot_price <= 0:
        return None
    lo = spot_price * (1.0 - WALL_WINDOW_RATIO)
    hi = spot_price * (1.0 + WALL_WINDOW_RATIO)
    best = None
    for price, value in zip(prices, values):
        if price < lo or price > hi:
            continue
        # 方向约束：call 墙只在现价上方(含)，put 墙只在现价下方(含)
        if side == "call" and price < spot_price:
            continue
        if side == "put" and price > spot_price:
            continue
        mag = abs(value)
        if best is None or mag > best[1]:
            best = (price, mag, value)
    if best is None:
        return None
    return {"strike": round(best[0], 6), "gex": float(best[2]), "side": side}


def _normalize_oi_history_entry(entry):
    """校验磁盘读回的一条 OI 记录：{"t": float, "oi": {sym: float}}。"""
    if not isinstance(entry, dict):
        return None
    t0 = _safe_float_or_none(entry.get("t"))
    if not t0 or t0 <= 0:
        return None
    oi_raw = entry.get("oi")
    if not isinstance(oi_raw, dict):
        return None
    oi = {}
    for sym, val in oi_raw.items():
        if not sym:
            continue
        v = _safe_float_or_none(val)
        if v is not None and v >= 0:
            oi[str(sym)] = float(v)
    if not oi:
        return None
    return {"t": float(t0), "oi": oi}


def _load_oi_history_from_disk() -> None:
    """启动时从磁盘恢复 OI 历史缓冲，按保留时长裁剪（线程安全）。"""
    global _OI_HISTORY_DISK_LOADED
    with _OI_HISTORY_LOCK:
        if _OI_HISTORY_DISK_LOADED:
            return
        raw = _read_json_file(OI_HISTORY_CACHE_PATH)
        if isinstance(raw, dict):
            now = time.time()
            expire_before = now - _OI_HISTORY_MAX_AGE_SEC
            for underlying, buf in raw.items():
                if not underlying or not isinstance(buf, list):
                    continue
                recs = []
                for entry in buf:
                    norm = _normalize_oi_history_entry(entry)
                    if norm and norm["t"] >= expire_before:
                        recs.append(norm)
                if recs:
                    recs.sort(key=lambda x: x["t"])
                    _OI_HISTORY[str(underlying)] = recs
        _OI_HISTORY_DISK_LOADED = True


def _start_oi_history_flush_thread_locked() -> None:
    """惰性启动后台合并落盘线程（调用方需持有 _OI_HISTORY_FLUSH_START_LOCK）。"""
    global _OI_HISTORY_FLUSH_THREAD
    if _OI_HISTORY_FLUSH_THREAD is not None and _OI_HISTORY_FLUSH_THREAD.is_alive():
        return
    _OI_HISTORY_FLUSH_STOP.clear()

    def _runner() -> None:
        global _OI_HISTORY_DIRTY, _OI_HISTORY_SAVED_SEQ
        while not _OI_HISTORY_FLUSH_STOP.wait(_OI_HISTORY_FLUSH_INTERVAL_SEC):
            try:
                with _OI_HISTORY_LOCK:
                    if not _OI_HISTORY_DIRTY:
                        continue
                    payload = dict(_OI_HISTORY)
                    seq = _OI_HISTORY_SEQ
                # 锁外序列化 + 写盘，避免阻塞 GEX 请求线程
                _write_json_file(OI_HISTORY_CACHE_PATH, payload)
                with _OI_HISTORY_LOCK:
                    _OI_HISTORY_SAVED_SEQ = seq
                    # 快照之后若又有新记录写入（seq 变化），保留脏标记等下一轮
                    if _OI_HISTORY_SEQ == seq:
                        _OI_HISTORY_DIRTY = False
            except Exception:
                continue

    _OI_HISTORY_FLUSH_THREAD = threading.Thread(
        target=_runner, name="oi-history-flush", daemon=True
    )
    _OI_HISTORY_FLUSH_THREAD.start()


def _flush_oi_history_on_exit() -> None:
    """进程退出/服务停机时，把尚未落盘的 OI 历史补写一次。"""
    global _OI_HISTORY_DIRTY, _OI_HISTORY_SAVED_SEQ
    try:
        with _OI_HISTORY_LOCK:
            if not _OI_HISTORY_DIRTY:
                return
            payload = dict(_OI_HISTORY)
            seq = _OI_HISTORY_SEQ
        _write_json_file(OI_HISTORY_CACHE_PATH, payload)
        _OI_HISTORY_SAVED_SEQ = seq
        _OI_HISTORY_DIRTY = False
    except Exception:
        pass


atexit.register(_flush_oi_history_on_exit)


def _record_oi_history_locked(underlying: str, per_option: dict, now_ts: float) -> None:
    """记录一次当前逐合约 OI 到环形缓冲（调用方需持有 _OI_HISTORY_LOCK）。"""
    global _OI_HISTORY_DIRTY, _OI_HISTORY_SEQ
    if not underlying or not isinstance(per_option, dict):
        return
    snap = {}
    for sym, item in per_option.items():
        if not sym or not isinstance(item, dict):
            continue
        try:
            oi = float(item.get("oi", 0.0))
        except Exception:
            continue
        if oi >= 0:
            snap[str(sym)] = oi
    if not snap:
        return
    buf = _OI_HISTORY.setdefault(str(underlying), [])
    buf.append({"t": float(now_ts), "oi": snap})
    expire_before = float(now_ts) - _OI_HISTORY_MAX_AGE_SEC
    # 按时间清理过期记录，并限制长度避免无限增长
    buf[:] = [x for x in buf if float(x.get("t") or 0.0) >= expire_before]
    max_len = int(_OI_HISTORY_MAX_AGE_SEC // 30) + 16
    if len(buf) > max_len:
        del buf[: len(buf) - max_len]
    # 只置脏标记，由后台线程合并落盘（原先每次同步全量写盘 ~6MB / 145ms）
    _OI_HISTORY_DIRTY = True
    _OI_HISTORY_SEQ += 1
    # 首次记录时惰性启动后台落盘线程
    with _OI_HISTORY_FLUSH_START_LOCK:
        _start_oi_history_flush_thread_locked()


def _oi_snapshot_at_or_before(underlying: str, target_ts: float):
    """取 target_ts 时点（或稍早）最近的一条 OI 记录；没有则返回 None。"""
    _load_oi_history_from_disk()
    with _OI_HISTORY_LOCK:
        buf = _OI_HISTORY.get(str(underlying)) or []
        best = None
        for rec in buf:
            t = float(rec.get("t") or 0.0)
            if t <= target_ts + 1e-6:
                if best is None or t > float(best.get("t") or 0.0):
                    best = rec
        return dict(best.get("oi") or {}) if best else None


def _strike_ladder(per_option, spot_price: float, risk_free_rate: float, include_s2: bool, prev_options=None):
    """按真实行权价逐档汇总净 Gamma，供前端画阶梯柱状能量条。

    与价格网格不同，这里每个行权价只有一根柱子（范围取到相邻行权价的中点），
    因此档位是真正离散的，画出来是台阶而不是连续弧线。

    prev_options: 上一版快照的 {"symbol": {"oi": float, "px": float}}。
    若提供，会给每档额外汇总“持仓变化口径的 GEX 敞口增减”：
      - oi_now / oi_prev: 该行权价上当前 / 上一版的总持仓
      - doi: 该行权价持仓增减（oi_now - oi_prev）
      - gex_delta: 该行权价 GEX 敞口的增减量（call 侧为正、put 侧为负，与 net 同号口径）
    """
    by_strike = {}
    source_items = per_option.items() if isinstance(per_option, dict) else enumerate(per_option)
    spot = float(spot_price) if isinstance(spot_price, (int, float)) and math.isfinite(spot_price) and spot_price > 0 else 0.0
    prev_map = prev_options if isinstance(prev_options, dict) else {}
    for key, item in source_items:
        if not isinstance(item, dict):
            continue
        strike = float(item.get("strike", float("nan")))
        iv = float(item.get("iv", float("nan")))
        years = float(item.get("years", float("nan")))
        oi = float(item.get("oi", 0.0))
        multiplier = float(item.get("multiplier", 0.0))
        option_class = str(item.get("option_class", "") or "").upper()
        if math.isnan(strike) or strike <= 0 or math.isnan(iv) or iv <= 0 or math.isnan(years) or years <= 0:
            continue
        if oi <= 0 or multiplier <= 0 or option_class not in ("CALL", "PUT"):
            continue
        # 每个行权价上的 Gamma 用现价评估，这就是“该档在当前价位下的瞬时 Greek 敞口”
        ref_price = spot if spot > 0 else strike
        gamma = black76_gamma(ref_price, strike, risk_free_rate, iv, years)
        if math.isnan(gamma) or gamma <= 0:
            continue
        contribution = gamma * oi * multiplier
        if include_s2:
            contribution *= ref_price * ref_price
        bucket = by_strike.setdefault(strike, {
            "call": 0.0,
            "put": 0.0,
            "oi_now": 0.0,
            "oi_prev": 0.0,
            "gex_delta": 0.0,
        })
        bucket["oi_now"] += oi
        sign = 1.0 if option_class == "CALL" else -1.0
        # 上一版同合约的 OI：支持 {"oi":float} 或直接 float 两种形式。
        # 用同一 Gamma 口径还原它当时的曝光敞口，与当前敞口相减即为“敞口增减”。
        prev_item = prev_map.get(key) if isinstance(prev_map, dict) else None
        if isinstance(prev_item, dict):
            oi_prev = float(prev_item.get("oi", 0.0))
        elif isinstance(prev_item, (int, float)):
            oi_prev = float(prev_item)
        else:
            oi_prev = 0.0
        if oi_prev < 0:
            oi_prev = 0.0
        bucket["oi_prev"] += oi_prev
        # oi_prev 缺失（0）时视为没有对比基准，增减记 0，避免把整笔存量误当成“新增”。
        if oi_prev > 0:
            prev_contrib = contribution * (oi_prev / oi) if oi > 0 else 0.0
            bucket["gex_delta"] += sign * (contribution - prev_contrib)
        if sign > 0:
            bucket["call"] += contribution
        else:
            bucket["put"] += contribution
    if not by_strike:
        return None
    strikes = sorted(by_strike.keys())
    rows = []
    for strike in strikes:
        bucket = by_strike[strike]
        rows.append({
            "strike": strike,
            "call": bucket["call"],
            "put": -bucket["put"],
            "net": bucket["call"] - bucket["put"],
            "oi_now": bucket["oi_now"],
            "oi_prev": bucket["oi_prev"],
            "doi": bucket["oi_now"] - bucket["oi_prev"],
            "gex_delta": bucket["gex_delta"],
        })
    return {
        "rows": rows,
        "min": strikes[0],
        "max": strikes[-1],
        "count": len(strikes),
        "units": "gex_s2" if include_s2 else "gamma_oi_mult",
    }


def _compute_gamma_levels(per_option: dict, spot_price: float, risk_free_rate: float, include_s2: bool, prev_options=None):
    """一次性给出零 Gamma 翻转、Put 墙、Call 墙（同一网格、同一到期日口径）。"""
    front_years, front = _pick_front_expiry(per_option)
    if not front:
        return None
    prices, profile = _gamma_profile_points(front["options"], spot_price, risk_free_rate, include_s2)
    if not profile:
        return None
    zero_gamma = _zero_gamma_level(prices, profile["net"], spot_price)
    put_wall = _wall_near_spot(prices, profile["put"], spot_price, "put")
    call_wall = _wall_near_spot(prices, profile["call"], spot_price, "call")
    max_pain = _max_pain_strike(front["options"])

    # 现价处的瞬时净 gamma（单位与 GEX 一致，含 s^2 权重时可直接画成金额）
    spot_call = 0.0
    spot_put = 0.0
    spot_net = 0.0
    if spot_price and spot_price > 0:
        idx = min(range(len(prices)), key=lambda i: abs(prices[i] - spot_price))
        spot_call = float(profile["call"][idx])
        spot_put = float(profile["put"][idx])
        spot_net = float(profile["net"][idx])

    return {
        "expiry_years": round(float(front_years), 8) if front_years else None,
        "expiry_date": front.get("expiry_date"),
        "strike_count": len(set(float(item.get("strike")) for item in front["options"] if item.get("strike"))),
        "zero_gamma": zero_gamma,
        "put_wall": put_wall,
        "call_wall": call_wall,
        "max_pain": max_pain,
        "spot_gamma": {
            "call": spot_call,
            "put": spot_put,
            "net": spot_net,
            "spot": spot_price,
        },
        "grid": {
            "min": prices[0],
            "max": prices[-1],
            "count": len(prices),
            "step": prices[1] - prices[0] if len(prices) > 1 else 0.0,
        },
        "profile": {
            "call": profile["call"],
            "put": profile["put"],
            "net": profile["net"],
        },
        "ladder": _strike_ladder(front["options"], spot_price, risk_free_rate, include_s2, prev_options),
        "units": "gex_s2" if include_s2 else "gamma_oi_mult",
    }


def _serialize_wall_list(items, limit):
    return [
        {
            "strike": round(k, 6),
            "gex": v,
            "abs_gex": abs(v),
        }
        for k, v in sorted(items.items(), key=lambda kv: abs(kv[1]), reverse=True)[:limit]
    ]


def _compute_oi_pcr(option_quotes):
    call_open_interest = 0.0
    put_open_interest = 0.0
    contract_count = 0
    quotes = option_quotes.values() if isinstance(option_quotes, dict) else option_quotes
    for quote in quotes or []:
        option_class = getattr(quote, "option_class", "")
        open_interest = _safe_float_or_none(getattr(quote, "open_interest", None))
        if option_class not in ("CALL", "PUT") or open_interest is None or open_interest < 0:
            continue
        if option_class == "CALL":
            call_open_interest += open_interest
        else:
            put_open_interest += open_interest
        contract_count += 1
    return {
        "value": (put_open_interest / call_open_interest) if call_open_interest > 0 else None,
        "put_open_interest": put_open_interest,
        "call_open_interest": call_open_interest,
        "contract_count": contract_count,
    }


def fetch_snapshot(
    underlying: str,
    net_mode: str = "dealer_short",
    risk_free_rate: float = DEFAULT_RISK_FREE_RATE,
    include_s2: bool = DEFAULT_INCLUDE_S2,
    bar_seconds: int = DEFAULT_BAR_SECONDS,
    top_n: int = DEFAULT_TOP_N,
    wait_seconds: int = 12,
    debug: bool = False,
    remember_recent: bool = True,
    use_scan_session: bool = False,
    change_seconds: int = 0,
):
    if not underlying:
        raise RuntimeError("缺少合约代码。")
    if net_mode not in NET_MODE_LABELS:
        raise RuntimeError(f"不支持的 net_mode: {net_mode}")
    api = _get_scan_api(debug=debug) if use_scan_session else _get_shared_api(debug=debug)
    api_lock = _SCAN_API_LOCK if use_scan_session else _API_LOCK
    quote_cache = _SCAN_UNDERLYING_QUOTES if use_scan_session else _UNDERLYING_QUOTES
    kline_cache = _SCAN_UNDERLYING_KLINES if use_scan_session else _UNDERLYING_KLINES
    option_symbols_cache = _SCAN_OPTION_SYMBOLS_CACHE if use_scan_session else _OPTION_SYMBOLS_CACHE
    option_quotes_cache = _SCAN_OPTION_QUOTES_CACHE if use_scan_session else _OPTION_QUOTES_CACHE
    with api_lock:
        if use_scan_session:
            _ensure_underlying_subscriptions(api, [underlying], bar_seconds, quote_cache, kline_cache)
        else:
            _warm_recent_context(api, underlying, bar_seconds, remember_current=remember_recent)
        q_u = quote_cache.get(underlying)
        k_u = kline_cache.get(underlying)
        opt_symbols, opt_quotes = _ensure_option_subscriptions(api, underlying, option_symbols_cache, option_quotes_cache)

        deadline = time.time() + wait_seconds
        while time.time() < deadline:
            api.wait_update(deadline=deadline)
            spot = resolve_underlying_price(k_u, q_u)
            if spot > 0:
                break

        spot = resolve_underlying_price(k_u, q_u)
        if not (spot > 0):
            raise RuntimeError("等待超时：没有拿到可用标的价格。")

        now_dt = parse_tq_datetime(getattr(q_u, "datetime", "")) or datetime.now()

        total_gex = 0.0
        priced_count = 0
        bad_count = 0
        strike_map = {}
        call_map = {}
        put_map = {}
        oi_pcr = _compute_oi_pcr(opt_quotes)
        per_option_snapshot = {}  # symbol -> {"oi":..., "px":..., "gex":...}

        for sym, q_opt in opt_quotes.items():
            option_px = safe_option_price(q_opt)
            strike = getattr(q_opt, "strike_price", float("nan"))
            option_class = getattr(q_opt, "option_class", "")
            oi = getattr(q_opt, "open_interest", 0)
            multiplier = getattr(q_opt, "volume_multiple", 0.0)
            years = time_to_expiry_years(q_opt, now_dt)

            if not isinstance(strike, (int, float)) or math.isnan(strike) or strike <= 0:
                bad_count += 1
                continue
            if option_class not in ("CALL", "PUT"):
                bad_count += 1
                continue
            if not isinstance(option_px, (int, float)) or math.isnan(option_px) or option_px <= 0:
                continue
            if (oi is None) or (multiplier is None) or (not isinstance(multiplier, (int, float))):
                bad_count += 1
                continue

            oi = float(oi)
            multiplier = float(multiplier)
            if oi <= 0 or multiplier <= 0 or math.isnan(years) or years <= 0:
                continue

            iv = solve_iv_black76(spot, float(strike), risk_free_rate, years, float(option_px), option_class)
            if math.isnan(iv) or iv <= 0:
                bad_count += 1
                continue

            gamma = black76_gamma(spot, float(strike), risk_free_rate, iv, years)
            if math.isnan(gamma) or gamma <= 0:
                bad_count += 1
                continue

            gex = gamma * oi * multiplier
            if include_s2:
                gex *= (spot * spot)

            priced_count += 1
            total_gex += gex
            strike = float(strike)
            strike_map[strike] = strike_map.get(strike, 0.0) + gex
            if option_class == "CALL":
                call_map[strike] = call_map.get(strike, 0.0) + gex
            else:
                put_map[strike] = put_map.get(strike, 0.0) + gex

            per_option_snapshot[sym] = {
                "oi": oi,
                "px": float(option_px),
                "gex": float(gex),
                "strike": strike,
                "iv": float(iv),
                "years": float(years),
                "multiplier": float(multiplier),
                "option_class": option_class,
                "expiry_date": _expiry_date_text(q_opt),
            }

        # 对某些冷门品种：可能能查到期权列表，但拿不到任何可用报价，导致墙为空且前端看起来像“永远在加载”。
        if len(opt_symbols) > 0 and priced_count <= 0:
            raise RuntimeError("期权报价不足：未拿到可用期权价格（可能流动性较差或当前时段无报价）。")

        # 估算净值：flow_weighted 需要上一版快照做对比
        net_estimation = None
        estimated_net_gex = None
        flow_meta = None
        if net_mode == "flow_weighted":
            flow_meta = _compute_flow_weighted_signal_meta(
                underlying=underlying,
                spot_price=spot,
                per_option=per_option_snapshot,
            )
            net_estimation = _flow_weighted_net_gex(
                underlying=underlying,
                total_gex=total_gex,
                spot_price=spot,
                per_option=per_option_snapshot,
                flow_meta=flow_meta,
            )
            estimated_net_gex = net_estimation.get("estimated")
        else:
            estimated_net_gex = estimate_net_gex(total_gex, net_mode)
            net_estimation = {
                "estimated": estimated_net_gex,
                "raw_estimated": estimated_net_gex,
                "method": "fixed_assumption",
                "prior_value": estimated_net_gex,
                "flow_scaled": 0.0,
                "adaptive_prior_alpha": 1.0,
                "stability": {
                    "raw_estimated": estimated_net_gex,
                    "final_estimated": estimated_net_gex,
                    "smoothed_estimated": estimated_net_gex,
                    "raw_sign": sign_text(estimated_net_gex),
                    "final_sign": sign_text(estimated_net_gex),
                    "prev_sign": "unknown",
                    "evidence_strength": 1.0,
                    "flow_used": 0,
                    "zero_band": 0.0,
                    "flip_band": 0.0,
                    "ema_alpha": 1.0,
                    "flip_blocked": False,
                    "hold_reason": "",
                    "method": "fixed_assumption",
                },
                "note": "固定假设口径：不使用 OI/价格变化修正。",
            }

        # 更新“上一版快照”（给下一次查询做方向推断）
        with _PREV_LOCK:
            _load_prev_snapshot_from_disk_locked()
            _PREV_SNAPSHOT[underlying] = {
                "t": time.time(),
                "options": {
                    sym: {"oi": float(v.get("oi", 0.0)), "px": float(v.get("px", float("nan")))}
                    for sym, v in per_option_snapshot.items()
                    if sym
                },
                "net_state": {
                    "raw_estimated": net_estimation.get("raw_estimated", estimated_net_gex),
                    "final_estimated": estimated_net_gex,
                    "smoothed_estimated": (net_estimation.get("stability") or {}).get("smoothed_estimated", estimated_net_gex),
                    "sign": sign_text(estimated_net_gex),
                    "method": net_estimation.get("method"),
                    "evidence_strength": (net_estimation.get("stability") or {}).get("evidence_strength", net_estimation.get("evidence_strength", 1.0)),
                },
            }
            _prune_prev_snapshot_locked(time.time())
            _flush_prev_snapshot_to_disk_locked()
        combined_walls = _serialize_wall_list(strike_map, top_n)
        call_walls = _serialize_wall_list(call_map, top_n)
        put_walls = _serialize_wall_list(put_map, top_n)
        signed_balance_map = {
            strike: float(call_map.get(strike, 0.0)) - float(put_map.get(strike, 0.0))
            for strike in sorted(set(call_map.keys()) | set(put_map.keys()))
        }
        signed_walls_sorted = sorted(signed_balance_map.items(), key=lambda kv: kv[0])

        closest_wall = None
        if strike_map:
            nearest_strike = min(strike_map.keys(), key=lambda x: abs(x - spot))
            closest_wall = {
                "strike": round(nearest_strike, 6),
                "gex": strike_map[nearest_strike],
                "distance_to_spot": nearest_strike - spot,
            }

        strongest_wall = None
        if strike_map:
            strongest_strike = max(strike_map.keys(), key=lambda x: abs(strike_map[x]))
            strongest_wall = {
                "strike": round(strongest_strike, 6),
                "gex": strike_map[strongest_strike],
                "distance_to_spot": strongest_strike - spot,
            }

        # 墙口径对齐主流：Call 墙取现价之上(含) call 侧 GEX 最正的档，Put 墙取现价之下(含) put 侧 GEX 最负的档。
        # 只在现价对应的一侧取极值，不再双向取绝对值最大（否则两墙可能落在同一侧）。
        strongest_call_wall = None
        call_candidates = {k: v for k, v in call_map.items() if k >= spot}
        if call_candidates:
            strongest_call_strike = max(call_candidates.keys(), key=lambda x: abs(call_candidates[x]))
            strongest_call_wall = {
                "strike": round(strongest_call_strike, 6),
                "gex": call_map[strongest_call_strike],
                "distance_to_spot": strongest_call_strike - spot,
            }

        strongest_put_wall = None
        put_candidates = {k: v for k, v in put_map.items() if k <= spot}
        if put_candidates:
            strongest_put_strike = max(put_candidates.keys(), key=lambda x: abs(put_candidates[x]))
            strongest_put_wall = {
                "strike": round(strongest_put_strike, 6),
                "gex": put_map[strongest_put_strike],
                "distance_to_spot": strongest_put_strike - spot,
            }

        gamma_flip = None
        for i in range(1, len(signed_walls_sorted)):
            k1, g1 = signed_walls_sorted[i - 1]
            k2, g2 = signed_walls_sorted[i]
            if g1 == 0:
                gamma_flip = {"strike": round(k1, 6), "method": "exact_zero", "basis": "call_put_balance"}
                break
            if (g1 < 0 < g2) or (g2 < 0 < g1):
                ratio = abs(g1) / (abs(g1) + abs(g2))
                flip_strike = k1 + (k2 - k1) * ratio
                gamma_flip = {
                    "strike": round(flip_strike, 6),
                    "left_strike": round(k1, 6),
                    "right_strike": round(k2, 6),
                    "method": "linear_interpolation",
                    "basis": "call_put_balance",
                }
                break
        if gamma_flip is None and signed_balance_map:
            nearest_balance_strike = min(signed_balance_map.keys(), key=lambda x: abs(signed_balance_map[x]))
            gamma_flip = {
                "strike": round(nearest_balance_strike, 6),
                "gex_balance": float(signed_balance_map.get(nearest_balance_strike, 0.0)),
                "method": "nearest_balance",
                "basis": "call_put_balance",
            }

        net_gamma_flip = _compute_net_gamma_flip(
            spot_price=spot,
            risk_free_rate=risk_free_rate,
            include_s2=include_s2,
            per_option=per_option_snapshot,
        )

        # 逐合约 OI 历史：先记录当前快照，并按“当前 K 线周期”回溯取基准做 GEX 敞口增减。
        now_ts = time.time()
        # 首次记录前先从磁盘恢复历史，避免重启后丢失既有缓冲（须在持锁前加载）。
        _load_oi_history_from_disk()
        with _OI_HISTORY_LOCK:
            _record_oi_history_locked(underlying, per_option_snapshot, now_ts)
        prev_options_for_ladder = None
        change_window_seconds = 0
        try:
            change_window_seconds = max(0, int(change_seconds or 0))
        except Exception:
            change_window_seconds = 0
        if change_window_seconds > 0:
            # 按周期回溯：基准 = 约 change_window_seconds 之前记录的那一版 OI
            prev_options_for_ladder = _oi_snapshot_at_or_before(underlying, now_ts - change_window_seconds)
        if not prev_options_for_ladder:
            # 周期未指定或历史不足时，退回“上一版快照”（与上一刷新周期同比）
            with _PREV_LOCK:
                _load_prev_snapshot_from_disk_locked()
                prev_options_for_ladder = dict(_PREV_SNAPSHOT.get(underlying, {}).get("options", {}))

        gamma_levels = _compute_gamma_levels(
            per_option_snapshot,
            spot_price=spot,
            risk_free_rate=risk_free_rate,
            include_s2=include_s2,
            prev_options=prev_options_for_ladder,
        )
        if gamma_levels is not None:
            gamma_levels["change_window_seconds"] = change_window_seconds

        net_strength = classify_net_gex_strength(estimated_net_gex, total_gex)
        return {
            "underlying": underlying,
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "quote_time": getattr(q_u, "datetime", ""),
            "spot_price": spot,
            "total_gex": total_gex,
            "estimated_net_gex": estimated_net_gex,
            "estimated_net_sign": sign_text(estimated_net_gex),
            "net_ratio": net_strength["net_ratio"],
            "net_level": net_strength["net_level"],
            "net_bias": net_strength["net_bias"],
            "net_tag": net_strength["net_tag"],
            "net_mode": net_mode,
            "net_mode_label": NET_MODE_LABELS[net_mode],
            "net_estimation": net_estimation,
            "closest_wall": closest_wall,
            "strongest_wall": strongest_wall,
            "strongest_call_wall": strongest_call_wall,
            "strongest_put_wall": strongest_put_wall,
            "gamma_flip": gamma_flip,
            "net_gamma_flip": net_gamma_flip,
            "gamma_levels": gamma_levels,
            "top_walls": combined_walls,
            "top_call_walls": call_walls,
            "top_put_walls": put_walls,
            "oi_pcr": oi_pcr,
            "stats": {
                "option_count": len(opt_symbols),
                "priced_count": priced_count,
                "bad_count": bad_count,
                "risk_free_rate": risk_free_rate,
                "include_s2": include_s2,
                "bar_seconds": bar_seconds,
                "warm_recent_count": len(_RECENT_UNDERLYINGS),
            },
        }


def warm_snapshot_context(
    underlying: str,
    bar_seconds: int = DEFAULT_BAR_SECONDS,
    remember_recent: bool = True,
    debug: bool = False,
):
    if not underlying:
        return
    api = _get_shared_api(debug=debug)
    with _API_LOCK:
        _warm_recent_context(api, underlying, int(bar_seconds or DEFAULT_BAR_SECONDS), remember_current=remember_recent)
