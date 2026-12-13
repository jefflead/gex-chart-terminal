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


from app.core.config import GEX_BACKGROUND_DAY_WINDOWS, GEX_BACKGROUND_NIGHT_WINDOWS, GEX_BACKGROUND_SCAN_INTERVAL_SEC, INTERVAL_TO_BAR_SECONDS, SIXDIM_AUTO_DAILY_TIME, SIXDIM_CACHE_TTL_SEC, _parse_hhmm_to_minutes

def _is_bitstamp(exchange: str, symbol: str) -> bool:
    return str(exchange or "").strip().upper() == "BITSTAMP" or str(symbol or "").strip().upper().startswith("BITSTAMP.")


def _bitstamp_pair(symbol: str) -> str:
    raw = str(symbol or "BTCUSD").strip().upper()
    if "." in raw:
        raw = raw.split(".", 1)[1]
    raw = raw.replace("/", "").replace("-", "")
    return raw.lower() if raw in ("BTCUSD", "BTCEUR", "BTCGBP", "ETHUSD", "ETHEUR") else "btcusd"


def _today_str() -> str:
    """本地日期字符串（YYYY-MM-DD），用于「每日一次」判定。"""
    return datetime.now().strftime("%Y-%m-%d")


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


def _error_has_no_options(err: str) -> bool:
    txt = str(err or "").strip()
    if not txt:
        return False
    return ("未查询到" in txt and "在市期权" in txt) or ("no option" in txt.lower())


def _looks_like_contract_code(raw: str) -> bool:
    text = str(raw or "").strip()
    if not text:
        return False
    if "." in text:
        return True
    return bool(re.match(r"^[A-Za-z]{1,4}\d{2,4}$", text))


def _resolve_disk_cache_key(exchange: str, mode: str, raw: str) -> str:
    return f"{str(exchange or '').strip().upper()}|{str(mode or '').strip().lower()}|{str(raw or '').strip().lower()}"


def _safe_float(v) -> Optional[float]:
    try:
        x = float(v)
        if math.isfinite(x):
            return x
    except Exception:
        return None
    return None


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


def _median_finite(values) -> Optional[float]:
    xs = sorted(float(x) for x in (values or []) if math.isfinite(_coerce_float(x)))
    if not xs:
        return None
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2.0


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


@lru_cache(maxsize=1)
def _sixdim_warehouse_latest_day() -> str:
    """仓单数据的实际最新日期（该接口不带日期字段，用最新交易日近似）。"""
    today = datetime.now()
    for back in range(0, 8):
        day = today - timedelta(days=back)
        if day.weekday() < 5:
            return day.strftime("%Y-%m-%d")
    return today.strftime("%Y-%m-%d")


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


def _num_or_zero(value: object) -> float:
    try:
        num = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0.0
    return num if math.isfinite(num) else 0.0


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

