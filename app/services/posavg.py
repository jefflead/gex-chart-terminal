"""服务端持仓均价线（多头均价/空头均价）计算。

口径与前端 web_ui/index.html 的 collectPerBar + buildPosAvgFromPerBar 一致：
- anchor = (high + low + close) / 3（每根 K 线的价格锚点）
- ΔOI = 本根持仓 - 上根持仓；换月(跳变>50%)或跨缺口(>max(2根,4h))视为 0
- conf：|ΔOI|/成交量 的置信度（>1 记 0，<1% 线性衰减，否则 1）
- 价涨记多、价跌记空：signed = ±|ΔOI| * conf
- 多头均价 = Σ(anchor*signed>0) / Σ(signed>0)；空头均价 = Σ(anchor*|signed<0|) / Σ(|signed<0|)

前端只在浏览器里算这两条线、不落盘，故服务端精选扫描需按同一口径重算。
结果按 (合约, 最新K线时间) 做进程内缓存，同一根 K 线内重复扫描直接复用。
"""
import json
import math
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from app.core.config import POS_AVG_CACHE_PATH, logger
from app.services.utils import _series_from_klines

# 换月/跳仓判定：持仓相对上根跳变超过该比例则丢弃该根 ΔOI（与前端 POS_AVG_ANCHOR_RESET_RATIO 一致）
_RESET_RATIO = 0.5
# 拉取的 1h K 线根数：够覆盖成本重心即可，过多只增加订阅/传输开销
_SERIES_LIMIT = 400

_CACHE_LOCK = threading.Lock()
_CACHE: Dict[Tuple[str, int], Dict[str, object]] = {}
_CACHE_MAX = 256
# 磁盘缓存：{resolved: {t, last_bar_ms, price, longAvg, shortAvg, atr, atr_pct, bars}}
_DISK_LOCK = threading.Lock()
_DISK: Optional[Dict[str, Dict[str, object]]] = None
_DISK_MAX_AGE_SEC = 6 * 3600.0  # 超过 6 小时视为过期，强制重算
_DISK_KEYS = ("price", "longAvg", "shortAvg", "atr", "atr_pct", "bars")


def _disk_load() -> Dict[str, Dict[str, object]]:
    global _DISK
    with _DISK_LOCK:
        if _DISK is not None:
            return _DISK
        data: Dict[str, Dict[str, object]] = {}
        try:
            if POS_AVG_CACHE_PATH.exists():
                raw = json.loads(POS_AVG_CACHE_PATH.read_text(encoding="utf-8") or "{}")
                if isinstance(raw, dict):
                    data = {str(k): v for k, v in raw.items() if isinstance(v, dict)}
        except Exception:
            data = {}
        _DISK = data
        return data


def _disk_put(resolved: str, out: Dict[str, object]) -> None:
    data = _disk_load()
    with _DISK_LOCK:
        data[str(resolved or "").lower()] = {
            "t": time.time(),
            "last_bar_ms": int(out.get("last_bar_ms") or 0),
            **{k: out.get(k) for k in _DISK_KEYS},
        }
        try:
            POS_AVG_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
            tmp = POS_AVG_CACHE_PATH.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
            tmp.replace(POS_AVG_CACHE_PATH)
        except Exception as exc:
            logger.debug("posavg disk cache write failed: %s", exc)


def _disk_get(resolved: str) -> Optional[Dict[str, object]]:
    entry = _disk_load().get(str(resolved or "").lower())
    if not isinstance(entry, dict):
        return None
    try:
        if time.time() - float(entry.get("t") or 0) > _DISK_MAX_AGE_SEC:
            return None
    except Exception:
        return None
    if any(entry.get(k) is None for k in ("price", "longAvg", "shortAvg")):
        return None
    out = {k: entry.get(k) for k in _DISK_KEYS}
    out["resolved_symbol"] = resolved
    out["last_bar_ms"] = int(entry.get("last_bar_ms") or 0)
    out["from_disk_cache"] = True
    return out


def _bar_seconds(interval: str) -> int:
    try:
        from app.core.config import INTERVAL_TO_BAR_SECONDS
        return int(INTERVAL_TO_BAR_SECONDS.get(str(interval).strip().lower(), 3600))
    except Exception:
        return 3600


# 研判提示词里最多展开多少桶（与前端 REGIME_PROFILE_BUCKETS 一致，控制 token）
PROFILE_BUCKETS = 16


def compute_position_profile(
    series: Dict[str, List[float]], bar_sec: int, price: float, buckets: int = PROFILE_BUCKETS
) -> Optional[Dict[str, object]]:
    """按前端 accumulateOiBuckets / positionProfileDigest 同口径，算分布摘要供服务端预热研判使用。

    前端有左侧分布图可复用（含 tick 新开仓），服务端只有 K 线，因此 recent 恒为 0，
    source 标为 "bars"，提示词会据此说明「无逐笔新开仓明细」。

    返回字段与前端 positionProfileDigest 一致：px/gross/net/recent/zones/汇总。
    """
    if not isinstance(series, dict):
        return None
    t = list(series.get("t_ms") or [])
    o = list(series.get("open") or [])
    h = list(series.get("high") or [])
    l = list(series.get("low") or [])
    c = list(series.get("close") or [])
    v = list(series.get("volume") or [])
    oi = list(series.get("open_interest") or [])
    n = min(len(o), len(h), len(l), len(c), len(v), len(oi))
    B = max(2, int(buckets or PROFILE_BUCKETS))
    if n < 2:
        return None
    try:
        spot = float(price)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(spot) or spot <= 0:
        return None

    lows = [float(l[i]) for i in range(n) if math.isfinite(float(l[i]))]
    highs = [float(h[i]) for i in range(n) if math.isfinite(float(h[i]))]
    if not lows or not highs:
        return None
    lo, hi = min(lows), max(highs)
    if not (math.isfinite(lo) and math.isfinite(hi) and hi > lo):
        return None
    step = (hi - lo) / B
    gross = [0.0] * B
    net = [0.0] * B
    max_gap_ms = max(2 * int(bar_sec) * 1000, 4 * 3600 * 1000)
    prev_oi: Optional[float] = None
    for i in range(n):
        try:
            oo, hh, ll, cc = float(o[i]), float(h[i]), float(l[i]), float(c[i])
            cur_oi, vol = float(oi[i]), float(v[i])
        except (TypeError, ValueError):
            continue
        if not all(math.isfinite(x) for x in (oo, hh, ll, cc, cur_oi)):
            continue
        anchor = (hh + ll + cc) / 3.0
        if anchor < lo or anchor > hi:
            continue
        switched = False
        if prev_oi is not None and prev_oi > 0:
            if i < len(t) and i - 1 < len(t):
                try:
                    gap_ms = float(t[i]) - float(t[i - 1])
                except (TypeError, ValueError):
                    gap_ms = 0.0
                if gap_ms > max_gap_ms:
                    switched = True
            if abs(cur_oi - prev_oi) / prev_oi > _RESET_RATIO:
                switched = True
        d_oi = 0.0 if (switched or prev_oi is None) else (cur_oi - prev_oi)
        prev_oi = cur_oi
        if d_oi == 0:
            continue
        conf = 1.0
        if math.isfinite(vol) and vol > 0:
            ratio = abs(d_oi) / vol
            if ratio > 1:
                conf = 0.0
            elif ratio < 0.01:
                conf = ratio / 0.01
        if conf <= 0:
            continue
        signed = (abs(d_oi) if cc >= oo else -abs(d_oi)) * conf
        idx = int((anchor - lo) / step)
        idx = 0 if idx < 0 else (B - 1 if idx >= B else idx)
        gross[idx] += abs(signed)
        net[idx] += signed

    if sum(gross) <= 0:
        return None
    # 与 buildPositionProfile 一致：净额做 3 点平滑，避免小周期噪声进入提示词
    sm = list(net)
    for i in range(B):
        a = net[i - 1] if i > 0 else net[i]
        d = net[i + 1] if i < B - 1 else net[i]
        sm[i] = a * 0.25 + net[i] * 0.5 + d * 0.25
    net = sm

    dec = 1 if step >= 1 else (2 if step >= 0.1 else (3 if step >= 0.01 else 4))
    rr = lambda x: round(float(x), dec)
    px = [rr(lo + step * (i + 0.5)) for i in range(B)]
    gross_out = [int(round(x)) for x in gross]
    # 平滑后的净额可能在无量桶上残留数字，喂给模型时归零，避免误读成有资金活动
    net_out = [int(round(net[i])) if gross[i] > 0 else 0 for i in range(B)]
    recent_out = [0] * B
    total_gross = sum(gross)
    gross_above = sum(g for i, g in enumerate(gross) if px[i] > spot)
    gross_below = total_gross - gross_above

    # 密集带：相邻 gross >= 峰值一半 的桶合并，按总量排序取前 3
    half = max(gross) * 0.5
    zones: List[List[float]] = []
    cur: Optional[Dict[str, float]] = None
    for i in range(B):
        if gross[i] >= half and gross[i] > 0:
            if cur is None:
                cur = {"w": 0.0, "ps": 0.0, "n": 0.0}
            cur["w"] += gross[i]
            cur["ps"] += px[i] * gross[i]
            cur["n"] += net_out[i]
        elif cur is not None:
            zones.append([cur["ps"] / cur["w"], cur["w"], cur["n"]])
            cur = None
    if cur is not None and cur["w"] > 0:
        zones.append([cur["ps"] / cur["w"], cur["w"], cur["n"]])
    zones.sort(key=lambda z: z[1], reverse=True)
    top3 = sum(sorted(gross, reverse=True)[:3])
    return {
        "source": "bars",
        "price": rr(spot),
        "range": [rr(lo), rr(hi)],
        "px": px,
        "gross": gross_out,
        "net": net_out,
        "recent": recent_out,
        "totalGross": int(round(total_gross)),
        "netTotal": int(sum(net_out)),
        "recentNet": 0,
        "grossAbove": int(round(gross_above)),
        "grossBelow": int(round(gross_below)),
        "zones": [[rr(z[0]), int(round(z[1])), int(round(z[2]))] for z in zones[:3]],
        "top3Share": int(round(top3 / total_gross * 100)),
    }


def compute_pos_avg(series: Dict[str, List[float]], bar_sec: int) -> Optional[Dict[str, object]]:
    """按前端同口径，从 OHLCV+OI 列表算多头/空头均价。

    series 需含 open/high/low/close/volume/open_interest/t_ms（_series_from_klines 的返回格式）。
    """
    if not isinstance(series, dict):
        return None
    t = list(series.get("t_ms") or [])
    o = list(series.get("open") or [])
    h = list(series.get("high") or [])
    l = list(series.get("low") or [])
    c = list(series.get("close") or [])
    v = list(series.get("volume") or [])
    oi = list(series.get("open_interest") or [])
    n = min(len(o), len(h), len(l), len(c), len(v), len(oi))
    if n < 2:
        return None

    long_sum = 0.0
    long_w = 0.0
    short_sum = 0.0
    short_w = 0.0
    used = 0
    # ATR(14)：以同一份 1h K 线算真实波幅，用于把「现价距均价线」归一化成 ATR 倍数
    atr_period = 14
    trs: List[float] = []
    max_gap_ms = max(2 * int(bar_sec) * 1000, 4 * 3600 * 1000)
    for i in range(1, n):
        try:
            oo, hh, ll, cc = float(o[i]), float(h[i]), float(l[i]), float(c[i])
            cur_oi, prev_oi = float(oi[i]), float(oi[i - 1])
            vol = float(v[i])
            prev_close = float(c[i - 1])
        except (TypeError, ValueError):
            continue
        if not all(math.isfinite(x) for x in (oo, hh, ll, cc, cur_oi, prev_oi, prev_close)):
            continue
        if math.isfinite(prev_close):
            trs.append(max(hh - ll, abs(hh - prev_close), abs(ll - prev_close)))
        anchor = (hh + ll + cc) / 3.0
        switched = False
        if prev_oi > 0:
            if i < len(t) and i - 1 < len(t):
                try:
                    gap_ms = float(t[i]) - float(t[i - 1])
                except (TypeError, ValueError):
                    gap_ms = 0.0
                if gap_ms > max_gap_ms:
                    switched = True
            if abs(cur_oi - prev_oi) / prev_oi > _RESET_RATIO:
                switched = True
        d_oi = 0.0 if switched else (cur_oi - prev_oi)
        conf = 1.0
        if d_oi != 0 and math.isfinite(vol) and vol > 0:
            ratio = abs(d_oi) / vol
            if ratio > 1:
                conf = 0.0
            elif ratio < 0.01:
                conf = ratio / 0.01
        if conf <= 0:
            continue
        signed = (abs(d_oi) if cc >= oo else -abs(d_oi)) * conf
        if signed > 0:
            long_sum += anchor * signed
            long_w += signed
        elif signed < 0:
            short_sum += anchor * (-signed)
            short_w += -signed
        used += 1

    try:
        price = float(c[-1])
    except (TypeError, ValueError):
        return None
    if not math.isfinite(price) or price <= 0 or long_w <= 0 or short_w <= 0:
        return None
    long_avg = long_sum / long_w
    short_avg = short_sum / short_w
    if not (math.isfinite(long_avg) and math.isfinite(short_avg)):
        return None
    # Wilder ATR(14)：首值取前 14 根 TR 均值，之后平滑；样本不足退化为简单均值
    atr = None
    if len(trs) >= atr_period:
        atr_val = sum(trs[:atr_period]) / atr_period
        for tr in trs[atr_period:]:
            atr_val = (atr_val * (atr_period - 1) + tr) / atr_period
        if math.isfinite(atr_val) and atr_val > 0:
            atr = atr_val
    elif trs:
        candidate = sum(trs) / len(trs)
        if math.isfinite(candidate) and candidate > 0:
            atr = candidate
    return {
        "price": round(price, 4),
        "longAvg": round(long_avg, 4),
        "shortAvg": round(short_avg, 4),
        "atr": round(atr, 4) if atr is not None else None,
        "atr_pct": round(atr / price * 100, 4) if atr is not None else None,
        "bars": used,
        "interval": "1h",
    }


_SERIES_LOCK = threading.Lock()
_SERIES_CACHE: Dict[Tuple[str, str, int], Dict[str, List[float]]] = {}
_SERIES_CACHE_MAX = 512


def series_atr(series: Dict[str, List[float]], period: int = 14) -> Optional[float]:
    """从 OHLC series 算 Wilder ATR(14)，样本不足退化为简单均值。"""
    if not isinstance(series, dict):
        return None
    h = list(series.get("high") or [])
    l = list(series.get("low") or [])
    c = list(series.get("close") or [])
    n = min(len(h), len(l), len(c))
    trs: List[float] = []
    for i in range(1, n):
        try:
            hh, ll, pc = float(h[i]), float(l[i]), float(c[i - 1])
        except (TypeError, ValueError):
            continue
        if all(math.isfinite(x) for x in (hh, ll, pc)):
            trs.append(max(hh - ll, abs(hh - pc), abs(ll - pc)))
    if not trs:
        return None
    p = max(2, int(period))
    if len(trs) >= p:
        val = sum(trs[:p]) / p
        for tr in trs[p:]:
            val = (val * (p - 1) + tr) / p
    else:
        val = sum(trs) / len(trs)
    return val if (math.isfinite(val) and val > 0) else None


def position_series(resolved: str, symbol: str, interval: str) -> Optional[Dict[str, List[float]]]:
    """取某合约指定周期的 OHLCV+OI 序列，按 (合约,周期,最新bar) 做进程内缓存。

    优先复用已订阅 K 线（cached_klines），缺失才按需 subscribe 一次（随后被行情服务缓存）。
    interval 支持 1h / 4h 等 config.INTERVAL_TO_BAR_SECONDS 里的键。
    """
    resolved = str(resolved or symbol or "").strip()
    if not resolved:
        return None
    sec = _bar_seconds(interval)
    key_last = 0

    try:
        from app.services.stream import svc
        pair = svc.cached_klines(resolved, sec)
        klines = pair[0] if pair else None
        if klines is not None:
            t_ms, o, h, l, c, v, oi = _series_from_klines(klines, _SERIES_LIMIT)
            series = {
                "t_ms": t_ms, "open": o, "high": h, "low": l,
                "close": c, "volume": v, "open_interest": oi,
            }
            if series.get("close"):
                key_last = int(t_ms[-1]) if t_ms else 0
                ck = (resolved.lower(), str(interval).lower(), key_last)
                with _SERIES_LOCK:
                    hit = _SERIES_CACHE.get(ck)
                if hit is not None:
                    return hit
                with _SERIES_LOCK:
                    if len(_SERIES_CACHE) >= _SERIES_CACHE_MAX:
                        _SERIES_CACHE.clear()
                    _SERIES_CACHE[ck] = series
                return series
    except Exception as exc:
        logger.debug("position_series cached_klines failed %s/%s: %s", resolved, interval, exc)

    # 未订阅或缓存为空：按需拉一次（含 GEX 关闭以省开销）
    try:
        from app.services.stream import svc
        from app.services.market import compute_series
        raw = compute_series(svc, symbol, sec, limit=_SERIES_LIMIT, include_gex=False)
        if not isinstance(raw, dict) or not raw.get("ok"):
            return None
        p = (raw.get("params") or {}).get("symbol")
        if p:
            resolved = str(p)
        s = raw.get("series") or {}
        series = {
            "t_ms": list(s.get("t_ms") or []), "open": list(s.get("open") or []),
            "high": list(s.get("high") or []), "low": list(s.get("low") or []),
            "close": list(s.get("close") or []), "volume": list(s.get("volume") or []),
            "open_interest": list(s.get("open_interest") or []),
        }
        if not series.get("close"):
            return None
        key_last = int(series["t_ms"][-1]) if series.get("t_ms") else 0
        ck = (resolved.lower(), str(interval).lower(), key_last)
        with _SERIES_LOCK:
            hit = _SERIES_CACHE.get(ck)
            if hit is not None:
                return hit
            if len(_SERIES_CACHE) >= _SERIES_CACHE_MAX:
                _SERIES_CACHE.clear()
            _SERIES_CACHE[ck] = series
        return series
    except Exception as exc:
        logger.debug("position_series fetch failed %s/%s: %s", resolved, interval, exc)
        return None


def pos_avg_1h(resolved: str, symbol: str) -> Optional[Dict[str, object]]:
    """取某合约的 1h 持仓均价线；先读进程缓存，未命中则从已订阅/按需订阅的 K 线计算。

    只读/复用行情服务：compute_series 内部先 cached_klines 命中即返回，
    缺失才 ensure 订阅一次（随后被缓存，后续扫描开销很低）。
    """
    resolved = str(resolved or symbol or "").strip()
    if not resolved:
        return None
    sec = _bar_seconds("1h")
    # 磁盘缓存兜底：当日扫描跨重启/首次冷启动时不必为全池重新订阅 K 线
    disk_hit = _disk_get(resolved)
    try:
        from app.services.stream import svc
        pair = svc.cached_klines(resolved, sec)
        klines = pair[0] if pair else None
        if klines is not None:
            t_ms, o, h, l, c, v, oi = _series_from_klines(klines, _SERIES_LIMIT)
            series = {
                "t_ms": t_ms, "open": o, "high": h, "low": l,
                "close": c, "volume": v, "open_interest": oi,
            }
            last_ms = int(t_ms[-1]) if t_ms else 0
        else:
            series, last_ms = None, 0
    except Exception:
        series, last_ms = None, 0

    if series is not None and series.get("close"):
        cache_key = (resolved.lower(), last_ms)
        with _CACHE_LOCK:
            hit = _CACHE.get(cache_key)
            if hit is not None:
                return dict(hit)
        # 已订阅：若磁盘缓存是同一根 K 线则复用，避免重复算
        if disk_hit is not None and int(disk_hit.get("last_bar_ms") or 0) == last_ms:
            return disk_hit
    else:
        cache_key = (resolved.lower(), 0)
        # 未订阅：有新鲜磁盘缓存就直接用，省掉一次订阅（最多 45 个合约，避免挤爆行情队列）
        if disk_hit is not None:
            return disk_hit

    # 未订阅或数据为空：按需拉一次 1h 序列（含 GEX 关闭以省开销）
    if series is None or not series.get("close"):
        try:
            from app.services.market import compute_series
            raw = compute_series(svc, symbol, sec, limit=_SERIES_LIMIT, include_gex=False)
            if not isinstance(raw, dict) or not raw.get("ok"):
                return None
            p = (raw.get("params") or {}).get("symbol")
            if p:
                resolved = str(p)
                cache_key = (resolved.lower(), 0)
            s = raw.get("series") or {}
            series = {
                "t_ms": list(s.get("t_ms") or []), "open": list(s.get("open") or []),
                "high": list(s.get("high") or []), "low": list(s.get("low") or []),
                "close": list(s.get("close") or []), "volume": list(s.get("volume") or []),
                "open_interest": list(s.get("open_interest") or []),
            }
            if series.get("t_ms"):
                last_ms = int(series["t_ms"][-1])
                cache_key = (resolved.lower(), last_ms)
        except Exception as exc:
            logger.debug("posavg series fetch failed %s: %s", resolved, exc)
            return None

    with _CACHE_LOCK:
        hit = _CACHE.get(cache_key)
        if hit is not None:
            return dict(hit)

    out = compute_pos_avg(series, sec)
    if out is None:
        return None
    out["resolved_symbol"] = resolved
    out["last_bar_ms"] = last_ms
    with _CACHE_LOCK:
        if len(_CACHE) >= _CACHE_MAX:
            _CACHE.clear()
        _CACHE[cache_key] = dict(out)
    _disk_put(resolved, out)
    return out
