"""每日精选：六维结果 × 日线结构 × 席位持仓变动，三维共振分级榜单。

用户口径：
  - 「结合六维分析结果，再用六维拉取到的日线 K 线进行自动支撑阻力分析，得出精选结果」
  - 「跟随每日六维分析一起出，不额外增加系统开销，就用六维分析时拉取的日线」
  - 席位持仓变动接入后，精选从二维（六维 × 日线结构）升级为三维：
    机构/非机构对手盘、当日与近 5 日净持仓动能、席位成本、集中度都作为确认因子。

数据流（全部只读，不新建订阅、不再请求行情/K线/期权链）：
  1) 六维自动线程算完某主力品种时，compute_sixdim_score 已拉到 1d 日线（limit=260）。
     sixdim.py 通过 _sixdim_daily_remember(resolved, series, last_bar_ms) 把该日线最小子集
     记入内存（仅当天有效，不落盘）；同时 res 里带 lastClose（日线最新收盘，作为结构分析现价）。
  2) 六维自动线程立刻调用 on_sixdim_scored(res, sym) → build_pick_row：
     - 日线结构：pos_structure.analyze_single（静态分布 → 动态持仓变化 → 交叉验证 → 关键价位）
     - 席位信号：picks_seat.compute_seat_signal（只读 data/seat_daily 缓存，零行情请求）
     两者与六维结果合并成精选行；三维方向一致=共振加分，冲突=降权标注。
  3) 行合并进当天缓存 data/daily_picks_cache.json（按解析合约去重替换）；六维整轮结束后
     after_sixdim_round 只在池子变化/跨天时按内存六维缓存 + 内存日线重聚合一次。
  4) /api/daily_picks 只读缓存组装，不计算、不订阅、不拉 K 线。
"""
import json
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import sixdim_score
from app.core.config import DAILY_PICKS_CACHE_PATH, DAILY_PICKS_ENABLED, logger
from app.services.utils import _safe_float

_DAILY_PICKS_VERSION = 4
_DAILY_PICKS_LOCK = threading.RLock()
_DAILY_PICKS_SCAN_STATE: Dict[str, object] = {"day": "", "pool_sig": ""}

# 六维维度里方向一致时给精选行附带的理由（按绝对分值取前 3）
_DIM_REASON_LIMIT = 3
# 支撑阻力分析用的日线周期（与六维拉取周期一致）
_PICK_INTERVAL = "1d"
# 精选排序分权重：结构确定性 + 六维绝对分 + 席位强度（共振另加/减）
_PICK_WEIGHT_STRUCTURE = 0.45
_PICK_WEIGHT_SIXDIM = 0.30
_PICK_WEIGHT_SEAT = 0.25
# 共振/冲突对排序分的修正
_RESONANCE_BONUS = {"triple_aligned": 12.0, "aligned": 6.0, "conflict": -18.0}
_RESONANCE_LABEL = {
    "triple_aligned": "三维共振",
    "aligned": "双维共振",
    "conflict": "方向冲突",
    "single": "单一信号",
    "none": "无明确方向",
}
# 分级门槛：结构确定性 / 席位强度 / 六维绝对分，达到才算该维「强信号」
_GRADE_FLOOR_STRUCTURE = 50
_GRADE_FLOOR_SEAT = 50
_GRADE_FLOOR_SIXDIM = 55
_GRADE_RANK = {"S": 4, "A": 3, "B": 2, "C": 1}


def picks_enabled() -> bool:
    return bool(DAILY_PICKS_ENABLED)


def _cache_path() -> Path:
    return Path(DAILY_PICKS_CACHE_PATH)


def _daily_picks_cache_load() -> Dict[str, object]:
    """读取当天精选缓存；跨天、版本不符或格式异常返回空。"""
    try:
        path = _cache_path()
        if not path.exists():
            return {}
        data = json.loads(path.read_text(encoding="utf-8") or "{}")
        if not isinstance(data, dict) or str(data.get("date") or "") != datetime.now().strftime("%Y-%m-%d"):
            return {}
        if int(data.get("v") or 0) != _DAILY_PICKS_VERSION:
            return {}
        return data
    except Exception:
        return {}


def _daily_picks_cache_save(payload: Dict[str, object]) -> None:
    """写入当天缓存（只落「all」一份，favorites/pool 视图读时过滤）。"""
    try:
        entries = {"all": payload}
        with _DAILY_PICKS_LOCK:
            path = _cache_path()
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(
                    {
                        "date": datetime.now().strftime("%Y-%m-%d"),
                        "v": _DAILY_PICKS_VERSION,
                        "entries": entries,
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
                encoding="utf-8",
            )
            tmp.replace(path)
    except Exception as exc:
        logger.debug("daily picks cache save failed: %s", exc)


def _picks_rows_from_cache() -> Tuple[List[Dict[str, object]], int, str]:
    cached = _daily_picks_cache_load()
    entries = cached.get("entries") if isinstance(cached.get("entries"), dict) else {}
    hit = entries.get("all") if isinstance(entries, dict) else None
    if not isinstance(hit, dict):
        return [], 0, ""
    rows = [r for r in (hit.get("rows") or []) if isinstance(r, dict)]
    return rows, int(hit.get("scanned") or 0), str(hit.get("updated_at") or "")


def _dir_of_text(bias: object) -> int:
    """六维 bias / 方向文本 → 1 多 / -1 空 / 0 中性。"""
    text = str(bias or "").strip().lower()
    if not text:
        return 0
    if "多" in text or text in ("long", "bull", "bullish", "up"):
        return 1
    if "空" in text or text in ("short", "bear", "bearish", "down"):
        return -1
    return 0


def _dir_label(v: int) -> str:
    return "多" if v == 1 else ("空" if v == -1 else "")


def _exchange_of(resolved: str) -> str:
    """从 CZCE.MA705 之类的解析合约取交易所，缺省 AUTO。"""
    text = str(resolved or "").strip()
    return text.split(".", 1)[0].upper() if "." in text else "AUTO"


def _resonance_of(structure_dir: int, seat_dir: int, six_dir: int) -> str:
    """三维方向共振判定：全部一致=triple_aligned，两维一致=aligned，冲突=conflict。"""
    avail = [d for d in (structure_dir, seat_dir, six_dir) if d != 0]
    if not avail:
        return "none"
    if len(avail) == 1:
        return "single"
    if len(set(avail)) == 1:
        return "triple_aligned" if len(avail) == 3 else "aligned"
    return "conflict"


def _grade_of(
    structure_dir: int,
    structure_cert: int,
    seat_dir: int,
    seat_strength: int,
    six_dir: int,
    abs_six: float,
    resonance: str,
) -> str:
    """S/A/B/C 分级：S=三维强共振，A=双维强共振，B=单一强信号，C=冲突或信号不足。"""
    if resonance == "conflict":
        return "C"
    strong: List[int] = []
    if structure_dir and structure_cert >= _GRADE_FLOOR_STRUCTURE:
        strong.append(structure_dir)
    if seat_dir and seat_strength >= _GRADE_FLOOR_SEAT:
        strong.append(seat_dir)
    if six_dir and abs_six >= _GRADE_FLOOR_SIXDIM:
        strong.append(six_dir)
    if not strong or len(set(strong)) > 1:
        return "C"
    if len(strong) >= 3:
        return "S"
    if len(strong) == 2:
        return "A"
    return "B"


def _seat_column(sig: Optional[Dict[str, object]]) -> Dict[str, object]:
    """精选行里的席位子对象：只带展示需要的字段，不把整份席位面板塞进榜单。"""
    if not isinstance(sig, dict):
        return {"available": False}
    return {
        "available": True,
        "date": sig.get("date"),
        "dir_value": sig.get("dir_value"),
        "direction": _dir_label(int(sig.get("dir_value") or 0)),
        "strength": sig.get("strength"),
        "inst_net": sig.get("inst_net"),
        "counter_net": sig.get("counter_net"),
        "net_sum": sig.get("net_sum"),
        "opposed": sig.get("opposed"),
        "inst_ratio": sig.get("inst_ratio"),
        "concentration": sig.get("concentration"),
        "chg": sig.get("chg"),
        "chg5": list(sig.get("chg5") or []),
        "dates": list(sig.get("dates") or []),
        "streak": sig.get("streak"),
        "consistent": sig.get("consistent"),
        "long_cost": sig.get("long_cost"),
        "short_cost": sig.get("short_cost"),
        "gap_pct": sig.get("gap_pct"),
        "cost_favor": sig.get("cost_favor"),
        "near_cost": sig.get("near_cost"),
        "evidence": list(sig.get("evidence") or [])[:4],
        "top_members": list(sig.get("top_members") or [])[:3],
    }


def _freshness(res: Dict[str, object]) -> str:
    """判断六维结果是否「今天的」：规则分/模型分都算，仅影响列表里的新鲜度提示。"""
    text = str(res.get("updated_at") or "")
    today = datetime.now().strftime("%Y-%m-%d")
    return "today" if text.startswith(today) else "stale"


def _daily_series_for(res: Dict[str, object], resolved: str, series: Optional[Dict[str, object]] = None) -> Optional[Dict[str, object]]:
    """取六维算分时拉到的日线：优先显式传入，其次读 sixdim 的内存日线表。

    只读内存，不联网、不订阅；没有就返回 None（该品种不做支撑阻力分析，退回六维结论）。
    """
    if isinstance(series, dict) and series.get("close"):
        return series
    try:
        from app.services.sixdim import _sixdim_daily_get

        item = _sixdim_daily_get(resolved)
    except Exception:
        item = None
    if isinstance(item, dict) and isinstance(item.get("series"), dict):
        return item["series"]
    return None


def _analyze_daily_structure(series: Optional[Dict[str, object]], spot: float) -> Optional[Dict[str, object]]:
    """用六维拉到的日线做「位置性质研判框架」自动支撑阻力分析（纯 CPU，只吃 series）。

    直接走 pos_structure.analyze_single：静态分布 → 动态持仓变化 → 交叉验证 → 关键价位。
    日线没有逐笔( tick )开平分解，tick_bins 传 None，按 K 线口径判定，与 regime 规则完全同源。
    """
    if not isinstance(series, dict) or not series.get("close"):
        return None
    try:
        from app.services.pos_structure import analyze_single
        from app.services.posavg import series_atr

        price = float(spot)
        if not (price > 0):
            return None
        try:
            atr = series_atr(series)  # type: ignore[arg-type]
        except Exception:
            atr = None
        return analyze_single(series, price, atr=atr, interval=_PICK_INTERVAL, tick_bins=None)  # type: ignore[arg-type]
    except Exception as exc:
        logger.debug("daily structure analysis failed: %s", exc)
        return None


def build_pick_row(
    res: Dict[str, object],
    symbol: str,
    role: str = "主力",
    series: Optional[Dict[str, object]] = None,
    seat: Optional[Dict[str, object]] = None,
) -> Optional[Dict[str, object]]:
    """把一个主力品种的六维结果 + 日线结构 + 席位变动，压成一条精选行。

    纯 CPU / 只读缓存：不联网、不订阅、不拉 K 线；结构分析只用 sixdim 已拉到的 1d 日线，
    席位信号只读 data/seat_daily 缓存（见 picks_seat.compute_seat_signal）。
    方向优先级：结构 > 席位 > 六维。三维共振判定见 _resonance_of；
    S/A/B/C 分级见 _grade_of；排序分按结构/六维/席位加权后再做共振修正。
    """
    if not isinstance(res, dict) or not res.get("ok"):
        return None
    score_raw = res.get("score")
    try:
        score = int(round(float(score_raw)))
    except (TypeError, ValueError):
        return None
    bias = str(res.get("bias") or "").strip()
    six_dir = _dir_of_text(bias)
    dims = res.get("dims") if isinstance(res.get("dims"), dict) else {}
    resolved = str(res.get("resolved_symbol") or symbol or "").strip()
    if not resolved:
        return None
    vol = res.get("vol_metrics") if isinstance(res.get("vol_metrics"), dict) else {}

    spot = _safe_float(res.get("spot"))
    if not (spot and spot > 0):
        spot = _safe_float(res.get("lastClose")) or 0.0

    # —— 自动支撑阻力分析（日线，位置性质研判框架） ——
    daily = _daily_series_for(res, resolved, series)
    structure = _analyze_daily_structure(daily, spot)
    s_dir = int(structure.get("direction") or 0) if isinstance(structure, dict) else 0
    s_cert = int(structure.get("certainty") or 0) if isinstance(structure, dict) else 0
    s_tier = str(structure.get("tier") or "") if isinstance(structure, dict) else ""
    s_key_levels = (structure.get("keyLevels") or {}) if isinstance(structure, dict) else {}
    s_supports = [x for x in (s_key_levels.get("supports") or []) if isinstance(x, (int, float))][:3]
    s_resistances = [x for x in (s_key_levels.get("resistances") or []) if isinstance(x, (int, float))][:3]

    # —— 席位持仓变动信号（只读 data/seat_daily 缓存，零行情请求） ——
    if seat is None:
        try:
            from app.services.picks_seat import compute_seat_signal

            seat = compute_seat_signal(resolved, spot, _exchange_of(resolved))
        except Exception as exc:
            logger.debug("picks seat signal failed %s: %s", resolved, exc)
            seat = None
    seat_dir = int(seat.get("dir_value") or 0) if isinstance(seat, dict) else 0
    seat_strength = int(seat.get("strength") or 0) if isinstance(seat, dict) else 0

    # —— 方向合并：结构 > 席位 > 六维；三维方向做共振判定 ——
    dir_v = s_dir or seat_dir or six_dir
    resonance = _resonance_of(s_dir, seat_dir, six_dir)

    # —— 精选排序分（0~100）：结构确定性 + 六维绝对分 + 席位强度，共振加/减 ——
    # 权重按「实际有数据的维度」归一，避免无结构/无席位时把分压得过低。
    abs_six = abs(float(score or 0))
    weight = _PICK_WEIGHT_SIXDIM
    raw = abs_six * _PICK_WEIGHT_SIXDIM
    if isinstance(structure, dict):
        weight += _PICK_WEIGHT_STRUCTURE
        raw += s_cert * _PICK_WEIGHT_STRUCTURE
    if isinstance(seat, dict):
        weight += _PICK_WEIGHT_SEAT
        raw += seat_strength * _PICK_WEIGHT_SEAT
    raw = raw / weight if weight > 0 else 0.0
    raw += float(_RESONANCE_BONUS.get(resonance, 0.0))
    pick_score = int(round(max(0.0, min(100.0, raw))))

    # 分级：S=三维强共振，A=双维强共振，B=单一强信号，C=冲突或证据不足
    grade = _grade_of(s_dir, s_cert, seat_dir, seat_strength, six_dir, abs_six, resonance)
    # 入选：至少 B 级（有明确且不受冲突削弱的信号），且结构/席位至少一维有数据。
    eligible = grade in ("S", "A", "B") and (isinstance(structure, dict) or isinstance(seat, dict))

    reasons: List[Dict[str, object]] = []
    if dir_v != 0:
        for key in sixdim_score.DIM_ORDER:
            dim = dims.get(key)
            if not isinstance(dim, dict) or not dim.get("available") or dim.get("stale"):
                continue
            try:
                sig = int(dim.get("signal") or 0)
            except (TypeError, ValueError):
                sig = 0
            if sig != dir_v:
                continue
            reasons.append(
                {
                    "key": key,
                    "label": sixdim_score.DIM_LABELS.get(key, key),
                    "score": dim.get("score"),
                    "desc": str(dim.get("desc") or dim.get("evidence") or "")[:120],
                }
            )
        reasons.sort(key=lambda x: abs(float(x.get("score") or 0)), reverse=True)
    today = _freshness(res)

    row: Dict[str, object] = {
        "symbol": str(symbol or resolved),
        "resolved_symbol": resolved,
        "contract_role": role,
        # —— 六维结果 ——
        "score": score,
        "bias": bias,
        "engine": str(res.get("engine") or "rule"),
        "updated_at": str(res.get("updated_at") or ""),
        "freshness": today,
        "spot": _safe_float(res.get("spot")),
        "last_close": _safe_float(res.get("lastClose")),
        "atmv_percentile": _safe_float(vol.get("atmv_percentile")),
        "available_weight": res.get("available_weight"),
        "partial": bool(res.get("partial")),
        "six_dir_value": six_dir,
        "reasons": reasons[:_DIM_REASON_LIMIT],
        # —— 自动支撑阻力分析（日线）合并结果 ——
        "dir_value": dir_v,
        "direction": _dir_label(dir_v),
        "pick_score": pick_score,
        "resonance": resonance,
        "resonance_label": _RESONANCE_LABEL.get(resonance, ""),
        "grade": grade,
        "vote": {"six": six_dir, "structure": s_dir, "seat": seat_dir},
        "eligible": eligible,
        "certified": bool(structure is not None),
        "seat": _seat_column(seat),
        "seat_dir_value": seat_dir,
        "seat_strength": seat_strength,
        "structure": {
            "available": structure is not None,
            "interval": _PICK_INTERVAL,
            "direction": _dir_label(s_dir),
            "dir_value": s_dir,
            "certainty": s_cert,
            "tier": s_tier,
            "grade": str(structure.get("grade") or "") if isinstance(structure, dict) else "",
            "positionType": str(structure.get("positionType") or "") if isinstance(structure, dict) else "",
            "positionLabel": str(structure.get("positionLabel") or "") if isinstance(structure, dict) else "",
            "action": str(structure.get("action") or "") if isinstance(structure, dict) else "",
            "actionLabel": str(structure.get("actionLabel") or "") if isinstance(structure, dict) else "",
            "mainZone": structure.get("mainZone") if isinstance(structure, dict) else None,
            "run": int(structure.get("run") or 0) if isinstance(structure, dict) else 0,
            "evidence": list(structure.get("evidence") or [])[:4] if isinstance(structure, dict) else [],
            "supports": s_supports,
            "resistances": s_resistances,
        },
        "supports": s_supports,
        "resistances": s_resistances,
        "certainty": s_cert,
        "six_pick": True,
    }
    return row


def _row_has_structure(row: object) -> bool:
    st = row.get("structure") if isinstance(row, dict) else None
    return bool(isinstance(st, dict) and st.get("available"))


def _merge_row_into_cache(row: Dict[str, object]) -> None:
    """按解析合约替换同合约旧行，其余行原样保留，并写入当天缓存。

    不用「无结构」的新行覆盖「已有结构」的旧行：六维命中旧缓存（内存无日线）时
    会给出结构缺失的行，若让它覆盖带结构的行，精选会被降级。
    带结构的新行则始终可以替换（新鲜度/评分更新）。
    """
    key = str(row.get("resolved_symbol") or row.get("symbol") or "").strip().upper()
    if not key:
        return
    with _DAILY_PICKS_LOCK:
        old_rows, scanned, _ = _picks_rows_from_cache()
        merged: List[Dict[str, object]] = []
        replaced = False
        for r in old_rows:
            rk = str(r.get("resolved_symbol") or r.get("symbol") or "").strip().upper()
            if rk == key:
                if _row_has_structure(r) and not _row_has_structure(row):
                    merged.append(r)  # 保留已有结构的旧行
                else:
                    merged.append(row)
                replaced = True
            else:
                merged.append(r)
        if not replaced:
            merged.append(row)
        _daily_picks_cache_save(
            {
                "rows": merged,
                "scanned": max(int(scanned or 0), len(merged)),
                "pending": 0,
                "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
            }
        )


def _column(row: Dict[str, object]) -> Dict[str, object]:
    structure = row.get("structure") if isinstance(row.get("structure"), dict) else {}
    return {
        "symbol": row.get("symbol"),
        "resolved_symbol": row.get("resolved_symbol"),
        "score": row.get("score"),
        "bias": row.get("bias"),
        "direction": row.get("direction"),
        "dir_value": row.get("dir_value"),
        "pick_score": row.get("pick_score"),
        "certified": row.get("certified"),
        "resonance": row.get("resonance"),
        "resonance_label": row.get("resonance_label"),
        "grade": row.get("grade"),
        "vote": dict(row.get("vote") or {}),
        "seat": dict(row.get("seat") or {}),
        "seat_dir_value": row.get("seat_dir_value"),
        "seat_strength": row.get("seat_strength"),
        "eligible": row.get("eligible"),
        "structure": structure,
        "supports": list(row.get("supports") or []),
        "resistances": list(row.get("resistances") or []),
        "certainty": row.get("certainty"),
        "engine": row.get("engine"),
        "updated_at": row.get("updated_at"),
        "freshness": row.get("freshness"),
        "spot": row.get("spot"),
        "last_close": row.get("last_close"),
        "atmv_percentile": row.get("atmv_percentile"),
        "contract_role": row.get("contract_role"),
        "reasons": list(row.get("reasons") or []),
        "trend": dict(row.get("trend") or {}),
        "available_weight": row.get("available_weight"),
        "partial": row.get("partial"),
    }


def _select_columns(
    rows: List[Dict[str, object]],
    floor: int,
    limit: int,
    grade: str = "auto",
) -> Dict[str, object]:
    """按「等级 → 综合分 → 结构确定性 → 席位强度」排序，分多/空两组返回。

    入选口径：至少有一维证据（日线结构或席位），且 max(结构确定性, 席位强度) 达到 floor。
    floor 不再只看结构——席位强信号同样能进精选，这是接入席位数据后的主要变化。

    不收录纯六维旧缓存行（结构/席位都缺），前端仍可在六维列表看到它们。
    """
    def _row_floor(r: Dict[str, object]) -> float:
        st = r.get("structure") if isinstance(r.get("structure"), dict) else None
        seat = r.get("seat") if isinstance(r.get("seat"), dict) else None
        cert = float(st.get("certainty") or 0) if isinstance(st, dict) and st.get("available") else -1.0
        strength = float(seat.get("strength") or 0) if isinstance(seat, dict) and seat.get("available") else -1.0
        if cert < 0 and strength < 0:
            return -1.0
        return max(cert, strength)

    def _key(r: Dict[str, object]):
        st = r.get("structure") if isinstance(r.get("structure"), dict) else {}
        seat = r.get("seat") if isinstance(r.get("seat"), dict) else {}
        ps = _safe_float(r.get("pick_score")) or 0.0
        cert = _safe_float(st.get("certainty")) or 0.0
        ss = _safe_float(seat.get("strength")) or 0.0
        sp = abs(_safe_float(r.get("score")) or 0.0)
        fr = 1 if str(r.get("freshness") or "") == "today" else 0
        g = _GRADE_RANK.get(str(r.get("grade") or ""), 0)
        return (g, ps, cert, ss, sp, fr)

    want_grade = str(grade or "auto").strip().upper()
    if want_grade not in ("S", "A", "B", "C"):
        want_grade = ""

    longs: List[Dict[str, object]] = []
    shorts: List[Dict[str, object]] = []
    all_rows: List[Dict[str, object]] = []
    for r in rows:
        if _row_floor(r) < float(floor):
            continue
        if want_grade and str(r.get("grade") or "") != want_grade:
            continue
        all_rows.append(r)
        dv = int(r.get("dir_value") or 0)
        if dv > 0:
            longs.append(r)
        elif dv < 0:
            shorts.append(r)
    all_rows.sort(key=_key, reverse=True)
    longs.sort(key=_key, reverse=True)
    shorts.sort(key=_key, reverse=True)
    return {
        "picks": [_column(r) for r in all_rows[:limit]],
        "longs": [_column(r) for r in longs[:limit]],
        "shorts": [_column(r) for r in shorts[:limit]],
        "pick_count": len(all_rows),
        "long_count": len(longs),
        "short_count": len(shorts),
    }


def build_picks_response(
    universe: str = "all",
    top: int = 3,
    min_score: int = 50,
    grade: str = "auto",
) -> Dict[str, object]:
    """只读缓存组装 /api/daily_picks 响应：不计算、不订阅、不拉 K 线。"""
    floor = max(0, min(100, int(min_score)))
    limit = max(1, min(10, int(top)))
    rows, scanned, updated_at = _picks_rows_from_cache()
    if not rows:
        return {
            "ok": True,
            "rows_ready": False,
            "updated_at": updated_at or "--",
            "cached": False,
            "scanned": int(scanned or 0),
            "scored": 0,
            "pending": 0,
            "pending_symbols": [],
            "min_score": floor,
            "grade": str(grade or "auto"),
            "picks": [],
            "longs": [],
            "shorts": [],
            "pick_count": 0,
            "long_count": 0,
            "short_count": 0,
            "universe": str(universe or "all").lower(),
            "source": "sixdim_structure_seat",
        }
    u = str(universe or "all").lower()
    if u in ("fav", "favorites", "pool"):
        try:
            from app.services.favorites import _load_favorites, _load_main_pool

            base = _load_main_pool() if u == "pool" else _load_favorites()
            allow = {str(s or "").strip().upper() for s in base}
            filtered = []
            for r in rows:
                rs = str(r.get("resolved_symbol") or r.get("symbol") or "").upper()
                sym = str(r.get("symbol") or "").upper()
                root = (rs.split(".")[-1] or "").upper()
                if rs in allow or sym in allow or root in allow:
                    filtered.append(r)
            rows = filtered
            u = "favorites" if u == "fav" else u
        except Exception:
            pass
    out = _select_columns(rows, floor, limit, grade)
    out.update(
        {
            "ok": True,
            "rows_ready": True,
            "updated_at": updated_at or "--",
            "cached": True,
            "scanned": int(scanned or len(rows)),
            "scored": len(rows),
            "pending": 0,
            "pending_symbols": [],
            "min_score": floor,
            "grade": str(grade or "auto"),
            "universe": u,
            "source": "sixdim_structure_seat",
        }
    )
    return out


# ---------------------------------------------------------------------------
# 六维自动评分线程的钩子：算完一个品种 → 合并进缓存；整轮结束 → 池子变化时全池聚合
# ---------------------------------------------------------------------------

def on_sixdim_scored(res: Dict[str, object], sym: str) -> Optional[Dict[str, object]]:
    """六维自动线程每算完一个主力品种调用：用刚算完的 res + 它拉到的日线结构更新精选行。

    只做内存计算 + 落盘缓存文件，不订阅、不拉 K 线、不调模型。
    """
    if not picks_enabled():
        return None
    row = build_pick_row(res, sym, "主力")
    if row is None:
        return None
    try:
        _merge_row_into_cache(row)
    except Exception as exc:
        logger.debug("picks merge failed %s: %s", sym, exc)
    return row


def rebuild_from_sixdim_cache() -> int:
    """把当前六维缓存（今天算过的全部品种）+ 内存日线结构重新聚合成当天精选榜单。

    六维自动线程整轮结束、或池子新增品种时调用，只读内存里的六维缓存与内存日线，
    不触发任何行情计算。日线已不在内存（如跨进程/跨天）的品种结构分析为空，退回六维方向。
    """
    try:
        from app.core.state import _SIXDIM_CACHE, _SIXDIM_CACHE_LOCK
    except Exception:
        return 0
    rows: Dict[str, Dict[str, object]] = {}
    with _SIXDIM_CACHE_LOCK:
        items = list(_SIXDIM_CACHE.items())
    for key, entry in items:
        if not isinstance(entry, dict):
            continue
        payload = entry.get("payload")
        if not isinstance(payload, dict) or not payload.get("ok"):
            continue
        parts = str(key or "").split("|")
        if len(parts) < 4 or parts[0] != "AUTO" or parts[1] != "main":
            continue
        mode = parts[2]
        sym = parts[3]
        if mode not in ("rule", "llm"):
            continue
        resolved = str(payload.get("resolved_symbol") or sym or "").strip().upper()
        if resolved not in rows:
            rows[resolved] = {"payload": payload, "sym": sym}
    out_rows: List[Dict[str, object]] = []
    for resolved, item in rows.items():
        row = build_pick_row(item["payload"], str(item["sym"]), "主力")
        if row is not None:
            out_rows.append(row)
    if out_rows:
        # 重建用内存六维缓存 + 日线；若某品种日线已不在内存（跨进程/冷缓存），
        # build_pick_row 给无结构行，此时保留缓存里已有的带结构行，避免降级。
        try:
            existing_rows, _, _ = _picks_rows_from_cache()
            by_key = {
                str(r.get("resolved_symbol") or r.get("symbol") or "").strip().upper(): r
                for r in existing_rows
                if isinstance(r, dict)
            }
            kept: List[Dict[str, object]] = []
            for row in out_rows:
                k = str(row.get("resolved_symbol") or row.get("symbol") or "").strip().upper()
                old = by_key.get(k)
                if _row_has_structure(old) and not _row_has_structure(row):
                    kept.append(old)
                else:
                    kept.append(row)
            out_rows = kept
        except Exception:
            pass
        with _DAILY_PICKS_LOCK:
            _daily_picks_cache_save(
                {
                    "rows": out_rows,
                    "scanned": len(out_rows),
                    "pending": 0,
                    "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
                }
            )
    return len(out_rows)


def after_sixdim_round() -> None:
    """六维自动线程一轮结束后调用：池子没变（常态）什么都不做；池子变了/跨天则重聚合一次。"""
    if not picks_enabled():
        return
    try:
        from app.services.sixdim import _sixdim_auto_targets

        targets = _sixdim_auto_targets()
    except Exception:
        targets = []
    sig = "|".join(sorted(str(s).upper() for s in targets))
    today = datetime.now().strftime("%Y-%m-%d")
    with _DAILY_PICKS_LOCK:
        state = dict(_DAILY_PICKS_SCAN_STATE)
    if state.get("day") == today and state.get("pool_sig") == sig:
        return
    try:
        n = rebuild_from_sixdim_cache()
        logger.info("picks rebuilt from sixdim cache: %d rows", n)
    except Exception as exc:
        logger.info("picks rebuild failed: %s", exc)
    with _DAILY_PICKS_LOCK:
        _DAILY_PICKS_SCAN_STATE["day"] = today
        _DAILY_PICKS_SCAN_STATE["pool_sig"] = sig
