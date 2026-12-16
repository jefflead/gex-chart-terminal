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


from app.core.config import EM_DATACENTER_URL, EM_FUTSSE_URL, EM_MARKET_SECTORS, EM_TOKEN, GEX_SNAPSHOT_STALE_TTL_SEC, INTERVAL_TO_BAR_SECONDS, IV_DAILY_ONLY, SIXDIM_AUTO_DAILY_TIME, SIXDIM_AUTO_LIMIT, SIXDIM_AUTO_ON_START, SIXDIM_AUTO_START_DELAY_SEC, SIXDIM_AUTO_SYMBOL_GAP_SEC, SIXDIM_AUTO_USE_LLM, SIXDIM_CACHE_PATH, SIXDIM_CTX_WAIT_SEC, SIXDIM_EXT_COOLDOWN_SEC, SIXDIM_EXT_RETRY_SEC, SIXDIM_EXT_TIMEOUT_SEC, SIXDIM_EXT_TTL_SEC, SIXDIM_GEX_WARM_BATCH, SIXDIM_LLM_RETRY_COOLDOWN_SEC, SIXDIM_OPENVLAB_TERM_URL, SIXDIM_OPENVLAB_WAREHOUSE_HISTORY_ALL_URL, SIXDIM_OPENVLAB_WAREHOUSE_URL, SIXDIM_SPOT_BASE_NAMES, SIXDIM_SPOT_BASE_URL, SIXDIM_SPOT_NAMES, SIXDIM_SPOT_TIMEOUT_SEC, SIXDIM_SPOT_TTL_SEC, SIXDIM_SPOT_URL, _env, logger
from app.core.state import _EM_SEGMENTS, _EM_STOCK_CACHE, _EM_STOCK_LOCK, _SIXDIM_AUTO_QUEUE, _SIXDIM_AUTO_QUEUE_LOCK, _SIXDIM_AUTO_STOP, _SIXDIM_AUTO_THREAD, _SIXDIM_AUTO_WAKE, _SIXDIM_CACHE, _SIXDIM_CACHE_LOCK, _SIXDIM_CACHE_SAVE_LOCK, _SIXDIM_CTX_POOL, _SIXDIM_EM_POOL, _SIXDIM_EXT_COOLDOWN, _SIXDIM_GEX_POOL, _SIXDIM_IV_BACKFILL_DAY, _SIXDIM_IV_BACKFILL_LOCK, _SPOT_BASE_CACHE, _SPOT_PRICE_CACHE, _SPOT_PRICE_LOCK, _TERM_STRUCTURE_CACHE, _TERM_STRUCTURE_LOCK, _WAREHOUSE_CACHE, _WAREHOUSE_LOCK
from app.services.favorites import _load_favorites, _load_main_pool
from app.services.gex import _get_gex_cache_entry, _sixdim_warm_gex
from app.services.market import compute_series
from app.services.options import _ctamap_lookup_item, _fetch_openvlab_ctamap, _match_openvlab_option_metrics
from app.services.seat import _seat_net_series
from app.services.stream import svc
from app.services.symbols import _resolve_chart_symbol
from app.services.utils import _bar_date_key, _normalize_pool_symbol, _normalize_symbol, _num_or_zero, _safe_float, _sixdim_cache_entry_fresh, _sixdim_daily_seconds_until_next_run, _sixdim_implied_spot, _sixdim_product, _sixdim_safe_call, _sixdim_trend_summary, _sixdim_warehouse_latest_day, _sixdim_with_updated_at, _today_str

# 每日精选用的日线缓存：键为解析后的合约代码（大写），值为六维算分时已拉取的 1d 日线
# 最小子集（t_ms/open/high/low/close/volume/open_interest + bar_ms + updated_ms）。
# 六维算分时在这里存一份，picks 做自动支撑阻力分析时直接读这里，不额外发任何行情请求；
# 仅保留当天，并随 sixdim_cache.json 条目内的 `daily` 字段一起落盘/恢复
# （重启后当天已算过的品种仍能恢复日线做结构分析，不用重新拉行情）。
_SIXDIM_DAILY_SERIES: Dict[str, Dict[str, object]] = {}
_SIXDIM_DAILY_LOCK = threading.Lock()
_SIXDIM_DAILY_MAX = 512


def _sixdim_daily_remember(resolved: str, series: Dict[str, object], bar_ms: object = None) -> Optional[Dict[str, object]]:
    """记住某合约六维算分时拉到的 1d 日线（供 picks 复用做支撑阻力分析，零额外请求）。

    返回存入的条目（含 series/bar_ms/day/t），无有效日线时返回 None。
    """
    try:
        key = str(resolved or "").strip().upper()
        if not key or not isinstance(series, dict):
            return None
        cols = {}
        for name in ("t_ms", "open", "high", "low", "close", "volume", "open_interest"):
            arr = series.get(name)
            if isinstance(arr, (list, tuple)) and arr:
                cols[name] = list(arr)
        if len(cols.get("close") or []) < 2:
            return None
        now = time.time()
        entry = {
            "t": now,
            "day": datetime.now().strftime("%Y-%m-%d"),
            "bar_ms": int(bar_ms or 0),
            "series": cols,
        }
        with _SIXDIM_DAILY_LOCK:
            _SIXDIM_DAILY_SERIES[key] = entry
            if len(_SIXDIM_DAILY_SERIES) > _SIXDIM_DAILY_MAX:
                # 清掉跨天条目，仍超限则按最旧淘汰
                today = datetime.now().strftime("%Y-%m-%d")
                for k in [k for k, v in _SIXDIM_DAILY_SERIES.items() if str(v.get("day") or "") != today]:
                    _SIXDIM_DAILY_SERIES.pop(k, None)
                if len(_SIXDIM_DAILY_SERIES) > _SIXDIM_DAILY_MAX:
                    for k in sorted(_SIXDIM_DAILY_SERIES, key=lambda x: float(_SIXDIM_DAILY_SERIES[x].get("t", 0.0)))[: max(1, len(_SIXDIM_DAILY_SERIES) - _SIXDIM_DAILY_MAX)]:
                        _SIXDIM_DAILY_SERIES.pop(k, None)
        return entry
    except Exception:
        return None


def _sixdim_daily_get(resolved: str) -> Optional[Dict[str, object]]:
    """取当天缓存的日线（无则 None）。只读内存，不拉行情。"""
    key = str(resolved or "").strip().upper()
    if not key:
        return None
    with _SIXDIM_DAILY_LOCK:
        item = _SIXDIM_DAILY_SERIES.get(key)
        if not isinstance(item, dict):
            return None
        if str(item.get("day") or "") != datetime.now().strftime("%Y-%m-%d"):
            return None
        return dict(item)


def _sixdim_daily_restore(resolved: str, daily: object) -> None:
    """启动恢复 sixdim_cache.json 时把条目里的当天日线摘要放回内存表。"""
    try:
        key = str(resolved or "").strip().upper()
        if not key or not isinstance(daily, dict):
            return
        if str(daily.get("day") or "") != datetime.now().strftime("%Y-%m-%d"):
            return
        series = daily.get("series")
        if not isinstance(series, dict) or len(series.get("close") or []) < 2:
            return
        with _SIXDIM_DAILY_LOCK:
            _SIXDIM_DAILY_SERIES[key] = {
                "t": float(daily.get("t") or 0.0),
                "day": str(daily.get("day") or ""),
                "bar_ms": int(daily.get("bar_ms") or 0),
                "series": series,
            }
    except Exception:
        pass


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
                entry = {"t": float(item.get("t") or 0.0), "payload": payload}
                if isinstance(item.get("daily"), dict):
                    entry["daily"] = item["daily"]
                _SIXDIM_CACHE[str(key)] = entry
                # 当天日线随缓存恢复：重启后当天已算过的品种也能直接做支撑阻力分析
                resolved = str(payload.get("resolved_symbol") or "").strip()
                if resolved:
                    _sixdim_daily_restore(resolved, item.get("daily"))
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
    background: bool = False,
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
                # 旧版缓存的当天条目没有随条目保存日线（daily）：每日精选的自动支撑阻力分析
                # 没有日线数据可用。这里只在「缺 daily」时不予命中，往下重算一次补齐
                # （升级后当日首次；重算后 daily 随缓存落盘，之后正常命中）。
                if _sixdim_entry_has_daily(cached, payload):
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
            background=bool(background),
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
    # 记住这次六维实际拉到的 1d 日线，供每日精选做自动支撑阻力分析（不再二次请求）
    _daily_entry = _sixdim_daily_remember(resolved, series, last_bar_ms)
    result = sixdim_score.aggregate(sym, dims, last_bar_ms=last_bar_ms, now_ms=int(now * 1000))
    # 日线最新收盘价：做支撑阻力分析时作为现价基准（真实市场价，而非现货/估算价）
    close = list(series.get("close") or [])
    for v in reversed(close):
        try:
            cv = float(v)
        except (TypeError, ValueError):
            continue
        if math.isfinite(cv) and cv > 0:
            result["lastClose"] = cv
            break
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
        entry = {"t": now, "payload": result}
        if isinstance(_daily_entry, dict):
            # 日线摘要随条目落盘：重启后当天已算过的品种仍能直接做支撑阻力分析（零额外请求）
            entry["daily"] = _daily_entry
        _SIXDIM_CACHE[cache_key] = entry
        if resolved_key != cache_key:
            _SIXDIM_CACHE[resolved_key] = entry
        if len(_SIXDIM_CACHE) > 512:
            for k in sorted(_SIXDIM_CACHE, key=lambda x: float(_SIXDIM_CACHE[x].get("t", 0.0)))[:256]:
                _SIXDIM_CACHE.pop(k, None)
    # 手动/按需计算的评分也立即落盘，保证重启后仍能从磁盘恢复（否则重启即丢失）
    threading.Thread(target=_sixdim_cache_save, name="sixdim-cache-save", daemon=True).start()
    # 每日精选：任何一次真实重算（手动强制刷新 / 详情补算 / 自动轮次）都顺手用刚拉到的
    # 1d 日线更新该品种的精选行（纯 CPU，只写内存+精选缓存，不订阅、不再请求行情）
    try:
        from app.services.picks import on_sixdim_scored

        on_sixdim_scored(result, sym)
    except Exception as exc:
        logger.debug("sixdim: picks hook failed %s: %s", sym, exc)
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


def _sixdim_entry_has_daily(cached: object, payload: object) -> bool:
    """缓存条目是否带有「今天」可用于每日精选支撑阻力分析的 1d 日线。

    旧版缓存当天条目没有 daily 字段（也没有 lastClose），直接命中会跳过重算，
    导致 picks 拿不到日线、精选全变成无结构行。这里要求：
    - entry 内的 daily 是今天且 close 至少 2 根；或
    - payload.resolved_symbol 在内存日线表里可取到今天的条目（刚被别的键算过）。
    否则视为「缺日线」，缓存不予命中，让调用方往下走一次真实重算补齐。
    """
    today = datetime.now().strftime("%Y-%m-%d")
    if isinstance(cached, dict):
        daily = cached.get("daily")
        if isinstance(daily, dict) and str(daily.get("day") or "") == today:
            series = daily.get("series")
            if isinstance(series, dict) and len(series.get("close") or []) >= 2:
                return True
    if isinstance(payload, dict):
        resolved = str(payload.get("resolved_symbol") or "").strip()
        if resolved:
            try:
                if _sixdim_daily_get(resolved) is not None:
                    return True
            except Exception:
                pass
    return False


def _sixdim_daily_ready(sym: str) -> bool:
    """该品种今天的六维缓存是否已带「当日日线」可用于每日精选的支撑阻力分析。

    升级到「精选用六维拉到的日线做结构分析」后，旧缓存的当天条目没有日线
    （daily 字段），若直接当作新鲜就会让当天精选全是无结构行。这里要求
    今天的 ok 条目带 daily（或该 resolved 已在内存日线表），否则判定未就绪，
    启动/每日轮次会重新算一次（与原本每日 07:30 全量同代价，只发生一次）。
    """
    today = datetime.now().strftime("%Y-%m-%d")
    norm = _normalize_pool_symbol(sym).lower()
    with _SIXDIM_CACHE_LOCK:
        for mode in ("llm", "rule"):
            for key in (f"AUTO|main|{mode}|{norm}", f"{mode}|{norm}"):
                cached = _SIXDIM_CACHE.get(key)
                if not cached or not (cached.get("payload") or {}).get("ok"):
                    continue
                if str(cached.get("daily", {}).get("day") if isinstance(cached.get("daily"), dict) else "") == today:
                    return True
                payload = cached.get("payload") or {}
                resolved = str(payload.get("resolved_symbol") or "").strip()
                if resolved:
                    try:
                        if _sixdim_daily_get(resolved) is not None:
                            return True
                    except Exception:
                        pass
    return False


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
                background=bool(prewarm),
            )
            if res.get("ok"):
                # 只写列表用的规则缓存键：详情（llm=1）必须自己调用大模型，
                # 否则规则结果覆盖 llm 键会让基本面维度永远显示“未检索”。
                auto_key = f"AUTO|main|rule|{sym.lower()}"
                resolved_r = str(res.get("resolved_symbol") or sym or "").strip().upper()
                daily_r = None
                if resolved_r:
                    try:
                        daily_r = _sixdim_daily_get(resolved_r)
                    except Exception:
                        daily_r = None
                with _SIXDIM_CACHE_LOCK:
                    auto_entry = {"t": time.time(), "payload": res}
                    if isinstance(daily_r, dict):
                        auto_entry["daily"] = daily_r
                    _SIXDIM_CACHE[auto_key] = auto_entry
                logger.info(
                    "sixdim auto: %s score=%s bias=%s engine=%s",
                    sym,
                    res.get("score"),
                    res.get("bias"),
                    res.get("engine"),
                )
                # 每日精选：把刚算完的这份六维结果顺带压成精选行（纯内存，不订阅、不拉 K 线）
                try:
                    from app.services.picks import on_sixdim_scored

                    on_sixdim_scored(res, sym)
                except Exception as exc:
                    logger.debug("sixdim auto: picks hook failed %s: %s", sym, exc)
            else:
                logger.info("sixdim auto: %s failed: %s", sym, res.get("error"))
        except Exception as exc:
            logger.info("sixdim auto: %s error: %s", sym, exc)
        _sixdim_cache_save()
        _SIXDIM_AUTO_STOP.wait(timeout=SIXDIM_AUTO_SYMBOL_GAP_SEC)


def _sixdim_after_round_picks() -> None:
    """六维自动线程一轮结束：池子变化/跨天时按六维缓存重聚合每日精选（纯内存 + 落盘，零订阅）。"""
    try:
        from app.services.picks import after_sixdim_round

        after_sixdim_round()
    except Exception as exc:
        logger.debug("sixdim after-round picks failed: %s", exc)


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
                _sixdim_after_round_picks()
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
                todo = [s for s in _sixdim_auto_targets() if not _sixdim_cache_fresh_for_daily(s) or not _sixdim_daily_ready(s)]
                if todo:
                    logger.info("sixdim auto: startup prewarm %d symbols", len(todo))
                    _sixdim_auto_round(todo, prewarm=True)
                _sixdim_after_round_picks()
                continue
            # 3) 每日定时全量重算
            wait_sec = _sixdim_daily_seconds_until_next_run()
            logger.info("sixdim auto: next daily round in %ds (%s)", wait_sec, SIXDIM_AUTO_DAILY_TIME)
            if _SIXDIM_AUTO_STOP.wait(timeout=wait_sec):
                break
            todo = [s for s in _sixdim_auto_targets() if not _sixdim_cache_fresh_for_daily(s) or not _sixdim_daily_ready(s)]
            if todo:
                logger.info("sixdim auto: daily round %d symbols", len(todo))
                _sixdim_auto_round(todo, prewarm=True)
            _sixdim_after_round_picks()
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

