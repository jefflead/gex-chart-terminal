"""每日精选的席位信号层：把 1d-seat 会员持仓变动转成精选可直接消费的结构化信号。

设计原则（与 picks.py 的「零额外行情开销」保持一致）：
  - 只读 data/seat_daily 缓存（经 app.services.seat.seat_profile），不建订阅、不拉 K 线；
  - 结果按「解析合约 + 交易所」在进程内缓存 10 分钟（席位数据本身是日频），
    避免六维自动线程每轮为同一品种重复做 20 日成本估算；
  - 现价相关的派生量（成本偏离）每次调用实时算，不进缓存。

输出信号覆盖四个口径：
  1) 机构 vs 散户对手盘：group=institution / family 分组净持仓，反向视为对手盘信号；
  2) 当日 + 近 5 日净持仓变动动能：net_chg / net5_chg 的方向一致性与连续天数；
  3) 席位成本与现价关系：加权 long_cost / short_cost 相对现价的偏离与浮盈方向；
  4) 集中度：前 5 会员净持仓占比，衡量信号是否由少数席位主导。
"""
from __future__ import annotations

import math
import threading
import time
from typing import Dict, List, Optional, Tuple

from app.core.config import logger

# 席位数据为日频，进程内缓存 10 分钟足够；跨日缓存会因 TTL 自然失效。
_SEAT_SIGNAL_TTL_SEC = 600.0
_CACHE: Dict[str, Tuple[float, Dict[str, object]]] = {}
_LOCK = threading.RLock()


def _num(v: object) -> float:
    try:
        x = float(v)
        return x if math.isfinite(x) else 0.0
    except (TypeError, ValueError):
        return 0.0


def _dir(v: float) -> int:
    return 1 if v > 0 else (-1 if v < 0 else 0)


def _weighted_cost(members: List[Dict[str, object]], key: str) -> Optional[float]:
    """按净持仓绝对值加权求成本，净持仓为 0 时用 1 作最小权重。"""
    num = 0.0
    den = 0.0
    for m in members:
        v = _num(m.get(key))
        if v <= 0:
            continue
        w = abs(_num(m.get("net"))) or 1.0
        num += v * w
        den += w
    return round(num / den, 4) if den > 0 else None


def _momentum(
    members: List[Dict[str, object]],
    dates: List[str],
    direction: int,
) -> Tuple[float, List[float], int, int]:
    """返回 (当日净变, 近5日逐日净变, 最新连续同向天数, 近5日同向天数)。

    优先用 institution 分组会员；没有机构分组时退回全部会员，避免信号永远为空。
    """
    chg = sum(_num(m.get("net_chg")) for m in members)
    seq: List[float] = []
    for i in range(len(dates)):
        total = 0.0
        for m in members:
            arr = m.get("net5_chg")
            if isinstance(arr, list) and i < len(arr) and arr[i] is not None:
                total += _num(arr[i])
        seq.append(round(total, 1))
    streak = 0
    for v in reversed(seq):
        if v == 0 or direction == 0:
            break
        if _dir(v) != direction:
            break
        streak += 1
    consistent = sum(1 for v in seq if v != 0 and direction != 0 and _dir(v) == direction)
    return round(chg, 1), seq, streak, consistent


def _derive_base(data: Dict[str, object]) -> Dict[str, object]:
    """从 seat_profile 原始响应派生与现价无关的静态信号。"""
    members = [m for m in (data.get("members") or []) if isinstance(m, dict)]
    if not members:
        return {}
    inst = [m for m in members if m.get("group") == "institution"]
    family = [m for m in members if m.get("group") == "family"]
    other = [m for m in members if m.get("group") not in ("institution", "family")]
    flow_members = inst or members

    inst_net = round(sum(_num(m.get("net")) for m in inst), 1)
    family_net = round(sum(_num(m.get("net")) for m in family), 1)
    other_net = round(sum(_num(m.get("net")) for m in other), 1)
    # 对手盘 = 全部非机构席位（明确标记的 family + 未分组会员）。
    # 配置里只把 3 家期货公司标成 family，若只用它们，对手盘信号几乎永远为空。
    counter_net = round(family_net + other_net, 1)
    net_sum = round(inst_net + counter_net, 1)
    total_abs = sum(abs(_num(m.get("net"))) for m in members)
    top5_abs = sum(sorted((abs(_num(m.get("net"))) for m in members), reverse=True)[:5])
    concentration = round(top5_abs / total_abs * 100.0, 1) if total_abs > 0 else 0.0
    inst_ratio = round(inst_net / total_abs * 100.0, 1) if total_abs > 0 else 0.0
    net_ratio = round(net_sum / total_abs * 100.0, 1) if total_abs > 0 else 0.0

    # 方向：机构净持仓优先；机构分组为空时用全体会员净持仓。
    primary = inst_net if abs(inst_net) >= 1 else net_sum
    direction = _dir(primary)
    opposed = bool(inst_net and counter_net and _dir(inst_net) != _dir(counter_net))

    dates = [str(d) for d in (data.get("net5_dates") or [])]
    chg, chg5, streak, consistent = _momentum(flow_members, dates, direction)

    cost_members = inst or members
    long_cost = _weighted_cost(cost_members, "long_cost")
    short_cost = _weighted_cost(cost_members, "short_cost")

    # 会员明细精简版（供精选卡片展示 Top 席位，不把整份席位面板塞进精选行）。
    top = sorted(members, key=lambda m: abs(_num(m.get("net"))), reverse=True)[:3]
    top_members = [
        {
            "member": str(m.get("member") or "").replace("期货", ""),
            "group": m.get("group"),
            "net": round(_num(m.get("net")), 1),
            "net_chg": round(_num(m.get("net_chg")), 1),
        }
        for m in top
    ]

    return {
        "available": True,
        "date": str(data.get("date") or ""),
        "main_contract": str(data.get("main_contract") or ""),
        "dir_value": direction,
        "inst_net": inst_net,
        "family_net": family_net,
        "other_net": other_net,
        "counter_net": counter_net,
        "net_sum": net_sum,
        "inst_ratio": inst_ratio,
        "net_ratio": net_ratio,
        "opposed": opposed,
        "concentration": concentration,
        "chg": chg,
        "chg5": chg5,
        "dates": dates,
        "streak": streak,
        "consistent": consistent,
        "inst_count": len(inst),
        "family_count": len(family),
        "long_cost": long_cost,
        "short_cost": short_cost,
        "top_members": top_members,
    }


def _strength(sig: Dict[str, object]) -> int:
    """席位信号强度 0~100：方向幅度 + 对手盘 + 动能 + 成本 + 集中度。"""
    direction = int(sig.get("dir_value") or 0)
    if direction == 0:
        return 0
    s = 0.0
    s += min(30.0, abs(float(sig.get("inst_ratio") or 0)) * 1.2)
    if sig.get("opposed"):
        s += 18.0
    elif sig.get("counter_net") and sig.get("inst_net"):
        s += 8.0  # 机构与非机构同向，共识信号但缺少对手盘溢价
    s += min(20.0, abs(float(sig.get("chg") or 0)) / max(1.0, abs(float(sig.get("net_sum") or 0)) + 1.0) * 100.0 * 0.6)
    s += min(12.0, int(sig.get("streak") or 0) * 3.0)
    if sig.get("cost_favor"):
        s += 10.0
    if sig.get("near_cost"):
        s += 5.0
    s += min(10.0, float(sig.get("concentration") or 0) / 10.0)
    return int(round(max(0.0, min(100.0, s))))


def _evidence(sig: Dict[str, object]) -> List[str]:
    out: List[str] = []
    direction = int(sig.get("dir_value") or 0)
    side = "净多" if direction > 0 else ("净空" if direction < 0 else "中性")
    out.append(f"机构{side} {_fmt(sig.get('inst_net'))}（{int(sig.get('inst_count') or 0)} 家上榜）")
    if sig.get("opposed"):
        out.append(f"非机构席位反向 {_fmt(sig.get('counter_net'))}，形成对手盘")
    chg = float(sig.get("chg") or 0)
    if chg:
        out.append(f"当日机构净变 {_fmt(chg)}，近 5 日同向 {int(sig.get('streak') or 0)} 天")
    gap = sig.get("gap_pct")
    if gap is not None:
        out.append(f"现价偏离机构{'多' if direction > 0 else '空'}单成本 {float(gap):+.1f}%")
    out.append(f"前 5 席位净持仓占比 {float(sig.get('concentration') or 0):.0f}%")
    return out


def _fmt(v: object) -> str:
    n = float(v or 0)
    if abs(n) >= 10000:
        return f"{n / 10000:+.2f}万"
    return f"{n:+.0f}"


def compute_seat_signal(
    resolved: str,
    spot: float = 0.0,
    exchange: str = "AUTO",
) -> Optional[Dict[str, object]]:
    """计算某合约的精选席位信号；失败/无数据返回 None（精选降级为二维）。"""
    sym = str(resolved or "").strip().upper()
    if not sym:
        return None
    key = f"{sym}|{str(exchange or 'AUTO').upper()}"
    now = time.time()
    with _LOCK:
        hit = _CACHE.get(key)
        base = dict(hit[1]) if hit and (now - float(hit[0])) < _SEAT_SIGNAL_TTL_SEC else None
    if base is None:
        try:
            from app.services.seat import seat_profile

            data = seat_profile(sym, date_key="", exchange=exchange or "AUTO")
        except Exception as exc:
            logger.debug("picks seat signal failed %s: %s", sym, exc)
            return None
        if not isinstance(data, dict) or not data.get("ok"):
            return None
        base = _derive_base(data)
        if not base:
            return None
        with _LOCK:
            _CACHE[key] = (now, dict(base))

    sig = dict(base)
    direction = int(sig.get("dir_value") or 0)
    price = float(spot or 0)
    gap: Optional[float] = None
    near_cost = False
    if price > 0 and direction != 0:
        cost = sig.get("long_cost") if direction > 0 else sig.get("short_cost")
        c = float(cost) if cost is not None else 0.0
        if c > 0:
            gap = round((price - c) / c * 100.0, 2)
            # 多头：现价高于成本=机构浮盈；空头：现价低于成本=机构浮盈。
            sig["cost_favor"] = bool((direction > 0 and gap > 0) or (direction < 0 and gap < 0))
            near_cost = abs(gap) <= 2.0
    else:
        sig["cost_favor"] = False
    sig["gap_pct"] = gap
    sig["near_cost"] = near_cost
    sig["strength"] = _strength(sig)
    sig["evidence"] = _evidence(sig)
    return sig
