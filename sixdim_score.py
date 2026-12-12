"""六维评分：与 opvlab `futures-analysis` skill 保持一致的打分口径。

维度与权重（build_report.py `_DIM_WEIGHTS`）
--------------------------------------------
trend 趋势 0.25 / term_structure 期限结构 0.15 / position 持仓 0.15 /
inventory 库存仓单 0.15 / options 期权情绪 0.10 / fundamental 基本面 0.20

单维阈值 `_DIM_THRESHOLD` = 0.3：|score| >= 0.3 才给出方向，否则 neutral。
信号四态：bull(+1) / bear(-1) / neutral(0) / missing(缺失不参与加权)。

总分 = Σ(权重 × 信号) / Σ(有效权重)，缺失维度按剩余维度归一化。
|总分| < NEUTRAL_THRESHOLD 时判为中性。

大模型层
--------
各维度先由本地规则给出「预填值 + evidence」，再交给大模型（sixdim_llm）判读并修订。
大模型不可用时按规则结果降级，不会伪造数据。
"""
from __future__ import annotations

import math
from typing import Any, Dict, List, Mapping, Optional, Sequence

DIM_ORDER = ("trend", "term_structure", "position", "inventory", "options", "fundamental")

DIM_LABELS = {
    "trend": "趋势",
    "term_structure": "期限结构",
    "position": "持仓",
    "inventory": "库存仓单",
    "options": "期权情绪",
    "fundamental": "基本面",
}

DIM_WEIGHTS = {
    "trend": 0.25,
    "term_structure": 0.15,
    "position": 0.15,
    "inventory": 0.15,
    "options": 0.10,
    "fundamental": 0.20,
}

# 与 opvlab 一致：|score| >= 0.3 才给出方向
DIM_THRESHOLD = 0.3
# 总分绝对值低于该阈值视为中性
NEUTRAL_THRESHOLD = 0.15

# 数据过期判定：最新一根 K 线距今天数超过该值则认为维度过期
STALE_DAYS = 5

SIGNAL_BULL = 1
SIGNAL_NEUTRAL = 0
SIGNAL_BEAR = -1
SIGNAL_MISSING = None

_SIGNAL_TEXT = {1: "看多", 0: "中性", -1: "看空", None: "缺失"}
_SIGNAL_TO_CODE = {None: "missing", -1: "bear", 0: "neutral", 1: "bull"}


def _num(value: Any) -> Optional[float]:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(out):
        return None
    return out


def _clean(values: Any) -> List[float]:
    out: List[float] = []
    for v in values or []:
        n = _num(v)
        if n is None or n <= 0:
            continue
        out.append(n)
    return out


def _ma(values: Sequence[float], window: int) -> Optional[float]:
    if window <= 0 or len(values) < window:
        return None
    tail = values[-window:]
    return sum(tail) / float(window)


def _atr(highs: Sequence[float], lows: Sequence[float], closes: Sequence[float], window: int = 14) -> Optional[float]:
    n = min(len(highs), len(lows), len(closes))
    if n < 2:
        return None
    trs: List[float] = []
    for i in range(1, n):
        trs.append(max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1])))
    if not trs:
        return None
    use = trs[-window:]
    return sum(use) / float(len(use))


def signal_from_score(score: Optional[float]) -> Optional[int]:
    """按 opvlab `_DIM_THRESHOLD` 把维度分数映射为信号。"""
    val = _num(score)
    if val is None:
        return SIGNAL_MISSING
    if val >= DIM_THRESHOLD:
        return SIGNAL_BULL
    if val <= -DIM_THRESHOLD:
        return SIGNAL_BEAR
    return SIGNAL_NEUTRAL


def _dim(
    score: Optional[float],
    evidence: str,
    source: str = "rule",
    available: bool = True,
    stale: bool = False,
    signal: Optional[int] = None,
) -> Dict[str, Any]:
    val = _num(score) if available else None
    sig = signal if signal is not None else signal_from_score(val)
    return {
        "signal": sig if sig is not None else 0,
        "signal_code": _SIGNAL_TO_CODE.get(sig, "neutral"),
        "label": _SIGNAL_TEXT.get(sig, "中性"),
        "score": round(float(val), 4) if val is not None else 0.0,
        "evidence": evidence,
        "desc": evidence,
        "source": source,
        "available": bool(available) and sig is not None,
        "stale": bool(stale),
    }


def _missing(evidence: str) -> Dict[str, Any]:
    return {
        "signal": 0,
        "signal_code": "missing",
        "label": "缺失",
        "score": 0.0,
        "evidence": evidence,
        "desc": evidence,
        "source": "rule",
        "available": False,
        "stale": False,
    }


# ---------------- 各维度规则预填 ----------------

def _trend_dim(closes: Sequence[float], highs: Sequence[float], lows: Sequence[float]) -> Dict[str, Any]:
    px = closes[-1] if closes else None
    ma20 = _ma(closes, 20)
    ma60 = _ma(closes, 60)
    if px is None or ma20 is None:
        return _missing("均线数据不足")
    score = 0.0
    parts: List[str] = [f"收盘 {px:.2f}"]
    if ma60 is not None:
        if px > ma20 > ma60:
            score += 0.5
            parts.append("价 > MA20 > MA60（多头排列）")
        elif px < ma20 < ma60:
            score -= 0.5
            parts.append("价 < MA20 < MA60（空头排列）")
        else:
            parts.append("均线交错")
    else:
        if px > ma20:
            score += 0.3
            parts.append("站上 MA20")
        else:
            score -= 0.3
            parts.append("跌破 MA20")
    atr = _atr(highs, lows, closes)
    if atr and ma20:
        dist = (px - ma20) / atr
        if dist > 0.5:
            score += 0.3
            parts.append("偏离 MA20 超 0.5 ATR")
        elif dist < -0.5:
            score -= 0.3
            parts.append("下破 MA20 超 0.5 ATR")
    score = max(-1.0, min(1.0, score))
    return _dim(score, "；".join(parts))


def _term_month_label(code: Any) -> str:
    """合约代码一般形如 202612 / 2612，转成可读的“26-12”；无法解析时退回原始值。"""
    text = str(code or "").strip()
    if len(text) == 6 and text.isdigit():
        return f"{text[2:4]}-{text[4:6]}"
    if len(text) == 4 and text.isdigit():
        return f"{text[:2]}-{text[2:]}"
    return text or "--"


# 临近交割月（散户无法参与、流动性枯竭）不再参与曲线拟合
_TERM_NEAR_EXPIRY_DAYS = 20
# 单月持仓低于全曲线中位数该比例，视为流动性不足
_TERM_MIN_OI_RATIO = 0.05


def _term_structure_dim(term: Optional[Mapping[str, Any]], spot: Optional[float]) -> Dict[str, Any]:
    """期限结构：分析整条远期曲线（不止相邻两个月）。

    先剔除失效月份——临近交割（剩余天数很少、散户无法参与）或持仓极低的月份，
    其报价买卖价差大、不具参考意义，强行排序会扭曲曲线形态。
    再用三段价差刻画曲线：
      - 近端：主力 vs 次月
      - 中段：主力 vs 曲线上更远的一个月份
      - 整体：近月 vs 最远月（曲线总斜率）
    三段按 0.5 / 0.3 / 0.2 加权，任一缺失时按剩余权重归一化。
    """
    if not isinstance(term, Mapping):
        return _missing("无期限结构数据")
    exps = term.get("exps")
    if not isinstance(exps, Mapping) or not exps:
        return _missing("期限结构无有效月份")

    raw: List[Dict[str, Any]] = []
    for code, info in exps.items():
        if not isinstance(info, Mapping):
            continue
        px = _num(info.get("future_tday")) or _num(info.get("future_yday"))
        if px is None or px <= 0:
            continue
        days = _num(info.get("days_to_expiry"))
        if days is None:
            # maturity 在此接口中是“到期年数”，乘以 365 换算成天
            mat_years = _num(info.get("maturity"))
            days = mat_years * 365 if mat_years is not None else None
        raw.append({
            "code": code,
            "px": px,
            "days": days,
            "oi": _num(info.get("oi_tday")) or 0.0,
            "bid": _num(info.get("bid")),
            "ask": _num(info.get("ask")),
        })
    if len(raw) < 2:
        return _missing("期限结构可比较月份不足")

    # 按剩余天数排序（缺失天数的排最后，但仍保留）
    raw.sort(key=lambda r: (r["days"] is None, r["days"] if r["days"] is not None else 1e9))

    oi_sorted = sorted(r["oi"] for r in raw if r["oi"] > 0)
    median_oi = oi_sorted[len(oi_sorted) // 2] if oi_sorted else 0.0
    min_oi = median_oi * _TERM_MIN_OI_RATIO

    rows: List[Dict[str, Any]] = []
    dropped: List[str] = []
    for r in raw:
        if r["days"] is not None and r["days"] <= _TERM_NEAR_EXPIRY_DAYS:
            dropped.append(f"{_term_month_label(r['code'])}（剩余{int(r['days'])}天，已进交割月）")
            continue
        if median_oi > 0 and r["oi"] < min_oi:
            dropped.append(f"{_term_month_label(r['code'])}（仅{int(r['oi'])}手，流动性差）")
            continue
        rows.append(r)
    if len(rows) < 2:
        return _missing("剔除近月与低流动性月份后可比较月份不足")

    near, far = rows[0], rows[-1]
    total_oi = sum(r["oi"] for r in rows) or 0.0
    # 以主力（持仓最大）月份为基准更稳健
    main = max(rows, key=lambda r: r["oi"]) if total_oi > 0 else near
    main_idx = rows.index(main)

    def _pct(base_px: float, other_px: float) -> float:
        return (other_px - base_px) / base_px

    def _tag(r: Dict[str, Any]) -> str:
        return f"{_term_month_label(r['code'])} {r['px']:.2f}"

    legs: List[tuple] = []  # (权重, slope, 描述)
    # 近端：主力 vs 次月
    if main_idx + 1 < len(rows):
        nxt = rows[main_idx + 1]
        legs.append((0.5, _pct(main["px"], nxt["px"]), f"主力 {_tag(main)} vs 次月 {_tag(nxt)}"))
    # 中段：主力 vs 曲线上更远的月份
    mid_leg = None
    if len(rows) - main_idx >= 4:
        mid_leg = rows[main_idx + (len(rows) - main_idx) // 2]
    elif main_idx + 2 < len(rows):
        mid_leg = rows[main_idx + 2]
    if mid_leg is not None:
        legs.append((0.3, _pct(main["px"], mid_leg["px"]), f"主力 vs 远月 {_tag(mid_leg)}"))
    # 整体：近月 vs 最远月
    if far is not near:
        legs.append((0.2, _pct(near["px"], far["px"]), f"近月 {_tag(near)} vs 远月 {_tag(far)}"))
    if not legs:
        return _missing("期限结构可比较月份不足")
    weight_sum = sum(w for w, _, _ in legs) or 1.0
    slope = sum(w * s for w, s, _ in legs) / weight_sum
    # slope > 0（远月更贵）= contango；slope < 0（远月更便宜）= backwardation
    score = max(-1.0, min(1.0, -slope / 0.05))
    parts = ["；".join(desc for _, _, desc in legs), f"综合价差 {slope * 100:+.2f}%"]
    # 曲线形态：用近端与整体斜率判断单调还是背离
    if len(legs) >= 2:
        near_slope = legs[0][1]
        far_slope = legs[-1][1]
        if near_slope * far_slope > 0:
            parts.append("曲线单边倾斜" if abs(near_slope - far_slope) < 0.01 else "曲线斜率递变")
        else:
            parts.append("曲线近远段方向背离（局部陡峭）")
    if slope > 0.002:
        parts.append("远月升水（contango，偏空）")
    elif slope < -0.002:
        parts.append("远月贴水（backwardation，偏多）")
    else:
        parts.append("曲线走平")
    if dropped:
        parts.append("已剔除 " + "、".join(dropped[:4]))
    spot_px = _num(spot)
    if spot_px and near["px"] > 0:
        basis = (spot_px - near["px"]) / near["px"] * 100
        parts.append(f"近月基差 {basis:+.2f}%")
    return _dim(score, "；".join(parts))


def _position_dim(seat: Optional[Mapping[str, Any]], oi_series: Sequence[float], closes: Sequence[float]) -> Dict[str, Any]:
    """持仓：优先用席位净持仓变化（机构/散户分组），否则用总持仓与价格组合。"""
    parts: List[str] = []
    score = 0.0
    used = False
    if isinstance(seat, Mapping):
        inst = _num(seat.get("institution_net"))
        retail = _num(seat.get("retail_net"))
        inst_chg = _num(seat.get("institution_net_change"))
        if inst is not None:
            used = True
            if inst_chg is not None:
                norm = max(abs(inst_chg), 1.0)
                score += max(-0.6, min(0.6, inst_chg / norm * 0.6))
                parts.append(f"机构净持仓 {inst:+.0f}（变化 {inst_chg:+.0f}）")
            elif inst != 0:
                score += 0.3 if inst > 0 else -0.3
                parts.append(f"机构净持仓 {inst:+.0f}")
            if retail is not None:
                parts.append(f"散户净持仓 {retail:+.0f}")
    px = _clean(closes)
    oi = _clean(oi_series)
    if len(px) >= 6 and len(oi) >= 6:
        chg = px[-1] / px[-6] - 1.0
        oi_chg = oi[-1] / oi[-6] - 1.0
        parts.append(f"5 日价格 {chg * 100:+.1f}% / 持仓 {oi_chg * 100:+.1f}%")
        if not used:
            used = True
            if chg > 0 and oi_chg > 0:
                score += 0.5
                parts.append("增仓上行")
            elif chg < 0 and oi_chg > 0:
                score -= 0.5
                parts.append("增仓下行")
            elif chg > 0 and oi_chg < 0:
                score += 0.2
                parts.append("减仓上行（空头回补）")
            elif chg < 0 and oi_chg < 0:
                score -= 0.2
                parts.append("减仓下行（多头离场）")
    if not used:
        return _missing("无席位与持仓变化数据")
    score = max(-1.0, min(1.0, score))
    return _dim(score, "；".join(parts))


def _inventory_dim_from_change(inc: float, warehouse: Mapping[str, Any]) -> Dict[str, Any]:
    """仓单存量缺失（如苹果常年 0 张）时，用单日仓单变化量定性判断累库/去库。"""
    score = max(-1.0, min(1.0, -inc / 1000.0))
    day = str(warehouse.get("asof") or warehouse.get("trading_day") or warehouse.get("day") or "").strip()
    parts = [f"仓单单日变化 {inc:+.0f}"]
    parts.append("累库（偏空）" if inc > 0 else "去库（偏多）" if inc < 0 else "库存持平")
    if day:
        parts.append(f"截至 {day}")
    return _dim(score, "；".join(parts))


def _inventory_dim(warehouse: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """库存：仓单增加偏空（供给压力），减少偏多。

    优先用最近一周的仓单变化（opvlab 的「周变化」口径），缺失时退回单日变化比例。
    当前仓单为 0（如苹果）时退化为单日变化量，按 ±1000 张折算方向。
    """
    if not isinstance(warehouse, Mapping):
        return _missing("无仓单库存数据")
    latest = _num(warehouse.get("latest"))
    week_change = _num(warehouse.get("week_change"))
    week_ratio = _num(warehouse.get("weekRatio"))
    ratio = week_ratio if week_ratio is not None else _num(warehouse.get("increaseRatio"))
    if ratio is None and latest and week_change is not None:
        ratio = week_change / latest
    if ratio is None:
        inc = _num(warehouse.get("increaseNumber"))
        if inc is None:
            return _missing("仓单变化比例缺失")
        return _inventory_dim_from_change(inc, warehouse)
    score = max(-1.0, min(1.0, -ratio * 25))
    day = str(warehouse.get("asof") or warehouse.get("trading_day") or warehouse.get("day") or "").strip()
    parts = [f"仓单变化 {ratio * 100:+.2f}%"]
    if latest is not None and week_change is not None:
        parts.append(f"最新 {latest:.0f}")
    inc = week_change if week_change is not None else _num(warehouse.get("increaseNumber"))
    if inc is not None:
        parts.append(f"数量 {inc:+.0f}")
    parts.append("累库（偏空）" if ratio > 0 else "去库（偏多）" if ratio < 0 else "库存持平")
    if day:
        parts.append(f"截至 {day}")
    return _dim(score, "；".join(parts))


def _options_dim(gex: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    if not isinstance(gex, Mapping):
        return _missing("无 GEX 快照")
    pcr_obj = gex.get("oi_pcr")
    pcr = _num(pcr_obj.get("value")) if isinstance(pcr_obj, Mapping) else _num(pcr_obj)
    if pcr is None or pcr <= 0:
        return _missing("无 OI PCR 数据")
    score = max(-0.8, min(0.8, (0.9 - pcr) * 0.8))
    parts = [f"OI PCR {pcr:.2f}"]
    if pcr > 1.1:
        parts.append("看跌持仓偏重（偏空）")
    elif pcr < 0.8:
        parts.append("看涨持仓偏重（偏多）")
    else:
        parts.append("多空持仓均衡")
    net_ratio = _num(gex.get("net_ratio"))
    if net_ratio is not None:
        parts.append(f"净 Gamma 偏向 {net_ratio:+.2f}")
        score += max(-0.2, min(0.2, net_ratio * 0.2))
    score = max(-1.0, min(1.0, score))
    return _dim(score, "；".join(parts))


def _fundamental_dim(fundamental: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """基本面：由大模型联网检索产出；本地无数据时判为缺失。"""
    if not isinstance(fundamental, Mapping):
        return _missing("基本面未检索")
    score = _num(fundamental.get("score"))
    if score is None:
        return _missing("基本面判读缺失")
    evidence = str(fundamental.get("evidence") or fundamental.get("summary") or "").strip() or "大模型基本面判读"
    return _dim(score, evidence, source="llm")


def _is_stale(last_bar_ms: Optional[int], now_ms: Optional[int]) -> bool:
    if not last_bar_ms or not now_ms:
        return False
    return (int(now_ms) - int(last_bar_ms)) / 86400000.0 > STALE_DAYS


def rule_dimensions(
    series: Mapping[str, Any],
    gex: Optional[Mapping[str, Any]] = None,
    term_structure: Optional[Mapping[str, Any]] = None,
    seat_net: Optional[Mapping[str, Any]] = None,
    warehouse: Optional[Mapping[str, Any]] = None,
    fundamental: Optional[Mapping[str, Any]] = None,
    spot: Optional[float] = None,
) -> Dict[str, Dict[str, Any]]:
    """本地规则对各维度做预填（大模型可在此基础上修订）。"""
    closes = list(series.get("close") or [])
    highs = list(series.get("high") or [])
    lows = list(series.get("low") or [])
    volumes = list(series.get("volume") or [])
    oi_series = list(series.get("open_interest") or [])
    return {
        "trend": _trend_dim(closes, highs, lows),
        "term_structure": _term_structure_dim(term_structure, spot),
        "position": _position_dim(seat_net, oi_series, closes),
        "inventory": _inventory_dim(warehouse),
        "options": _options_dim(gex),
        "fundamental": _fundamental_dim(fundamental),
    }


def aggregate(
    symbol: str,
    dims: Mapping[str, Mapping[str, Any]],
    last_bar_ms: Optional[int] = None,
    now_ms: Optional[int] = None,
) -> Dict[str, Any]:
    """按权重聚合六维信号，缺失/过期维度按剩余权重归一化。"""
    stale = _is_stale(last_bar_ms, now_ms)
    normalized: Dict[str, Dict[str, Any]] = {}
    for key in DIM_ORDER:
        item = dict(dims.get(key) or _missing("未提供"))
        if stale and item.get("available"):
            item["stale"] = True
        normalized[key] = item

    available_weight = 0.0
    weighted = 0.0
    for key in DIM_ORDER:
        item = normalized[key]
        if not item.get("available") or item.get("stale"):
            continue
        w = float(DIM_WEIGHTS.get(key, 0.0))
        available_weight += w
        weighted += w * float(item.get("signal") or 0)

    total = (weighted / available_weight) if available_weight > 0 else 0.0
    if total > NEUTRAL_THRESHOLD:
        bias = "多"
    elif total < -NEUTRAL_THRESHOLD:
        bias = "空"
    else:
        bias = "中性"

    return {
        "symbol": str(symbol or ""),
        "score": int(round(total * 100)),
        "total": round(total, 4),
        "bias": bias,
        "bias_code": _SIGNAL_TO_CODE.get(signal_from_score(total), "neutral"),
        "dims": normalized,
        "weights": dict(DIM_WEIGHTS),
        "available_weight": round(available_weight, 4),
        "stale_dimensions": [k for k in DIM_ORDER if normalized[k].get("stale")],
        "missing_dimensions": [k for k in DIM_ORDER if not normalized[k].get("available")],
        "last_bar_ms": last_bar_ms,
    }


def score_symbol(
    symbol: str,
    series: Mapping[str, Any],
    gex: Optional[Mapping[str, Any]] = None,
    term_structure: Optional[Mapping[str, Any]] = None,
    seat_net: Optional[Mapping[str, Any]] = None,
    warehouse: Optional[Mapping[str, Any]] = None,
    fundamental: Optional[Mapping[str, Any]] = None,
    spot: Optional[float] = None,
    now_ms: Optional[int] = None,
) -> Dict[str, Any]:
    """纯规则评分（不调用大模型）。"""
    dims = rule_dimensions(
        series,
        gex=gex,
        term_structure=term_structure,
        seat_net=seat_net,
        warehouse=warehouse,
        fundamental=fundamental,
        spot=spot,
    )
    t_ms = list(series.get("t_ms") or [])
    last_bar_ms = int(t_ms[-1]) if t_ms else None
    out = aggregate(symbol, dims, last_bar_ms=last_bar_ms, now_ms=now_ms)
    out["engine"] = "rule"
    return out


def summarize(result: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """列表用的精简结构。"""
    if not isinstance(result, Mapping):
        return {"ok": False, "score": None, "bias": "", "label": "--"}
    score = result.get("score")
    bias = str(result.get("bias") or "")
    label = f"{score:+d}" if isinstance(score, int) else "--"
    # 隐波百分位：取自期权情绪维度用到的 OpenVLab 波动率指标，供自选行在评分后展示
    atmv_pct = None
    vol_metrics = result.get("vol_metrics")
    if isinstance(vol_metrics, Mapping):
        atmv_pct = _num(vol_metrics.get("atmv_percentile"))
    return {
        "ok": True,
        "score": score,
        "bias": bias,
        "label": label,
        "engine": str(result.get("engine") or "rule"),
        "spot": result.get("spot"),
        "spot_source": str(result.get("spot_source") or ""),
        "atmv_percentile": atmv_pct,
    }
