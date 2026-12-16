"""持仓结构确定性评分（纯规则，无大模型）。

把 app/services/regime.py 里给大模型的「位置性质研判框架」用规则落地：
  第一步·静态分布定位置：16 桶 gross/net 分布 + 现价相对密集带的位置；
  第二步·持仓变化验动态：近 16 根 ΔOI 的持续性（建仓/解放/兑现/撤离）；
  第三步·交叉验证出结论：静态位置 × 动态行为 → 确定性方向与分数；
  第四步·落关键价位：密集带经动态验证后才作为支撑/阻力候选。

双周期：1h 与 4h 各算一套，一致则加成、矛盾则淘汰，供每日精选做核心入选判断。

口径提醒：多头堆积/套牢/阵地均由「价涨记多」的 ΔOI 分桶推断，不是逐笔确认的
持仓成本，因此这里只做方向性确定性判断，不宣称某价位确有多少套牢盘。
"""
import math
import time
from typing import Dict, List, Optional, Tuple

from app.services.posavg import compute_position_profile

# 持仓变化窗口（与 regime 的 16 根口径一致）
FLOW_WINDOW = 16
# 判定「连续性」至少需要的同向根数
MIN_RUN = 3

# 位置性质标签（第一步）
PT_OVERHEAD = "overhead_supply"   # 上方厚重套牢盘
PT_BASE = "building_base"         # 多头在当前价位建阵地
PT_BREAKOUT = "breakout_all"      # 已突破全部/绝大多数多单
PT_NEUTRAL = "neutral"           # 分布形态不明确
PT_LABEL = {
    PT_OVERHEAD: "上方套牢盘",
    PT_BASE: "多头建阵地",
    PT_BREAKOUT: "突破全部多单",
    PT_NEUTRAL: "分布不明确",
}

# 动态行为标签（第二步）——自带方向语义，避免同一 action 多空复用造成歧义
AC_BUILD = "build"            # 价涨增仓：多头加仓建阵地（偏多）
AC_SHORT_BUILD = "short_build"  # 价跌增仓：空头加仓下压（偏空）
AC_LIBERATE = "liberate"      # 价涨减仓：套牢盘被解放/空头回补（偏多）
AC_TAKE_PROFIT = "take_profit"  # 突破后价涨减仓：获利兑现（偏空警示）
AC_EXIT = "exit"              # 价跌减仓：多头离场/止损（偏空）
AC_NO_NEW = "no_follow"       # 突破后无增仓跟进（中性偏空）
AC_WEAK = "weak"              # 动态证据不足
AC_LABEL = {
    AC_BUILD: "多头增仓建仓",
    AC_SHORT_BUILD: "空头增仓下压",
    AC_LIBERATE: "套牢盘解放/回补",
    AC_TAKE_PROFIT: "获利兑现",
    AC_EXIT: "多头离场",
    AC_NO_NEW: "无增仓跟进",
    AC_WEAK: "动态不明确",
}

# 交叉验证结果分级 -> 基础分（第三步）
_TIER_BASE = {"strong": 60, "medium": 45, "weak": 25}


def _finite(x: object) -> bool:
    try:
        return math.isfinite(float(x))
    except (TypeError, ValueError):
        return False


def _sign(x: float) -> int:
    return 1 if x > 0 else (-1 if x < 0 else 0)


def _bar_seconds(interval: str) -> int:
    try:
        from app.core.config import INTERVAL_TO_BAR_SECONDS
        return int(INTERVAL_TO_BAR_SECONDS.get(str(interval).strip().lower(), 3600))
    except Exception:
        return 3600


def compute_flow(series: Dict[str, List[float]], bar_sec: int) -> Optional[Dict[str, object]]:
    """从 K 线算近 FLOW_WINDOW 根的持仓变化流，判断「此刻正在发生什么」。

    返回：
      signed_total  价涨记多/价跌记空的净额（与分布 net 同口径，用 |ΔOI|）
      oi_delta      原始持仓净增减（正=总持仓增加）
      up_add        价涨且增仓（新多建仓）
      up_reduce     价涨且减仓（套牢解放/空头回补/获利兑现）
      down_add      价跌且增仓（空头建仓）
      down_reduce   价跌且减仓（多头离场/止损）
      pos_run / neg_run 正/负向（价涨记多口径）连续同向的最大根数
      active_bars   有效根数
    """
    if not isinstance(series, dict):
        return None
    t = list(series.get("t_ms") or [])
    o = list(series.get("open") or [])
    c = list(series.get("close") or [])
    v = list(series.get("volume") or [])
    oi = list(series.get("open_interest") or [])
    n = min(len(o), len(c), len(v), len(oi))
    if n < 2:
        return None
    start = max(1, n - FLOW_WINDOW)
    max_gap_ms = max(2 * int(bar_sec) * 1000, 4 * 3600 * 1000)
    reset_ratio = 0.5

    signed_total = 0.0
    oi_delta = 0.0
    up_add = up_reduce = down_add = down_reduce = 0.0
    active = 0
    prev_sign = 0
    pos_run = neg_run = 0
    tmp_run = 0
    prev_oi: Optional[float] = None

    for i in range(start, n):
        # 差分基准要用 i-1 根（含窗口外一根），保证首根窗口内也有差分
        try:
            oo, cc = float(o[i]), float(c[i])
            cur_oi, vol = float(oi[i]), float(v[i])
        except (TypeError, ValueError):
            continue
        if not all(_finite(x) for x in (oo, cc, cur_oi)):
            continue
        base_oi = prev_oi
        if base_oi is None:
            if i - 1 >= 0 and _finite(oi[i - 1]):
                base_oi = float(oi[i - 1])
        if base_oi is not None and base_oi > 0:
            if i - 1 >= 0 and i - 1 < len(t) and i < len(t):
                try:
                    gap = float(t[i]) - float(t[i - 1])
                except (TypeError, ValueError):
                    gap = 0.0
                if gap > max_gap_ms:
                    base_oi = None
            if base_oi is not None and abs(cur_oi - base_oi) / base_oi > reset_ratio:
                base_oi = None
        d_oi = 0.0 if base_oi is None else (cur_oi - base_oi)
        prev_oi = cur_oi

        conf = 1.0
        if d_oi != 0 and _finite(vol) and vol > 0:
            ratio = abs(d_oi) / vol
            if ratio > 1:
                conf = 0.0
            elif ratio < 0.01:
                conf = ratio / 0.01
        if conf <= 0:
            continue

        up = cc >= oo  # 价涨记多（K 线开收口径，与分布一致）
        w = abs(d_oi) * conf
        signed_total += (w if up else -w)
        oi_delta += d_oi
        # 四象限：价格方向 × 持仓增减
        if up:
            if d_oi > 0:
                up_add += w        # 价涨增仓 = 新多建仓
            elif d_oi < 0:
                up_reduce += w     # 价涨减仓 = 套牢解放/回补/兑现
        else:
            if d_oi > 0:
                down_add += w      # 价跌增仓 = 空头建仓
            elif d_oi < 0:
                down_reduce += w   # 价跌减仓 = 多头离场
        active += 1

        s = 1 if up else -1
        if s == prev_sign:
            tmp_run += 1
        else:
            tmp_run = 1
            prev_sign = s
        if s > 0:
            pos_run = max(pos_run, tmp_run)
        else:
            neg_run = max(neg_run, tmp_run)

    if active < 2:
        return None
    return {
        "signed_total": round(signed_total, 2),
        "oi_delta": round(oi_delta, 2),
        "up_add": round(up_add, 2),
        "up_reduce": round(up_reduce, 2),
        "down_add": round(down_add, 2),
        "down_reduce": round(down_reduce, 2),
        "pos_run": pos_run,
        "neg_run": neg_run,
        "active_bars": active,
    }


# —— tick 开平分解：判定「谁在什么价位、什么状态下平仓/开仓」——
# 数据源：/api/tick_profile?metric=split（tq_service.compute_tick_profile）
#   openLong/openShort = ΔOI>0 的主动买开多 / 主动卖开空
#   closeBuy/closeSell = ΔOI<0 的主动买平空 / 主动卖平多
# 这四路能把 K 线口径里混成一团的「价涨减仓」拆成空头回补 / 回本解套 / 获利兑现，
# 正是「反向机制」（谁在被迫平仓、谁的进攻被吸收）能落地的前提。
MECH_SHORT_SURRENDER = "short_surrender"       # 空头认输回补（逼空，强偏多）
MECH_SHORT_PROFIT_COVER = "short_profit_cover"  # 空头获利回补（偏多）
MECH_BREAKEVEN_EXIT = "breakeven_exit"         # 回本解套抛压（偏空）
MECH_TAKE_PROFIT = "take_profit"               # 多头获利兑现（偏空警示）
MECH_STOP_CLEAR = "stop_clear"                 # 多头止损出清（抛压出尽，后续偏多）
MECH_LONG_BUILD = "long_build"                 # 多头主动建仓（偏多）
MECH_SHORT_BUILD = "short_build"               # 空头主动增仓下压（偏空）
MECH_ABSORBED = "absorbed"                     # 空头增仓被吸收（进攻失败，强偏多）
MECH_LONG_SURRENDER = "long_surrender"         # 多头认输出清（多杀多，强偏空）
MECH_LONG_ABSORBED = "long_absorbed"           # 多头进攻被吸收（上攻失败，强偏空）
MECH_LABEL = {
    MECH_SHORT_SURRENDER: "空头认输回补（逼空）",
    MECH_SHORT_PROFIT_COVER: "空头获利回补",
    MECH_BREAKEVEN_EXIT: "回本解套抛压",
    MECH_TAKE_PROFIT: "获利兑现",
    MECH_STOP_CLEAR: "止损出清（抛压释放）",
    MECH_LONG_BUILD: "多头主动建仓",
    MECH_SHORT_BUILD: "空头主动增仓",
    MECH_ABSORBED: "空头增仓被吸收（进攻失败）",
    MECH_LONG_SURRENDER: "多头认输出清（多杀多）",
    MECH_LONG_ABSORBED: "多头进攻被吸收（上攻失败）",
}
# 机制 → 方向 / 强度（direction: 1 偏多 / -1 偏空）
_MECH_DIR = {
    MECH_SHORT_SURRENDER: (1, "strong"), MECH_SHORT_PROFIT_COVER: (1, "medium"),
    MECH_BREAKEVEN_EXIT: (-1, "medium"), MECH_TAKE_PROFIT: (-1, "medium"),
    MECH_STOP_CLEAR: (1, "medium"), MECH_LONG_BUILD: (1, "medium"),
    MECH_SHORT_BUILD: (-1, "medium"), MECH_ABSORBED: (1, "strong"),
    MECH_LONG_SURRENDER: (-1, "strong"), MECH_LONG_ABSORBED: (-1, "strong"),
}
# 机制 → 现有 action 标签（复用 UI 已有枚举，不改变前端字典）
_MECH_ACTION = {
    MECH_SHORT_SURRENDER: AC_LIBERATE, MECH_SHORT_PROFIT_COVER: AC_LIBERATE,
    MECH_BREAKEVEN_EXIT: AC_TAKE_PROFIT, MECH_TAKE_PROFIT: AC_TAKE_PROFIT,
    MECH_STOP_CLEAR: AC_EXIT, MECH_LONG_BUILD: AC_BUILD,
    MECH_SHORT_BUILD: AC_SHORT_BUILD, MECH_ABSORBED: AC_LIBERATE,
    MECH_LONG_SURRENDER: AC_EXIT, MECH_LONG_ABSORBED: AC_EXIT,
}
# 现价刚跌破多头带（带下 1.5% 内）时卖平多主导＝多头认输/多杀多（强偏空）；
# 已远离该带则视为止损盘释放充分＝抛压出尽（偏多）。区分认输与出清的临界尺度。
_SURRENDER_NEAR_RATIO = 0.015
# tick 新鲜度：tick 最新时间距今超过此时长视为陈旧（隔夜/非交易时段），不参与强机制判定
_TICK_FRESH_MAX_SEC = 4 * 3600


def tick_is_fresh(end_ms: object, now_ms: Optional[float] = None) -> bool:
    """判断逐笔数据是否新鲜，陈旧 tick 不能作为确定性信号。

    end_ms 为 tick profile 的最新时间（毫秒时间戳）。缺失、非法、距今超过
    _TICK_FRESH_MAX_SEC 都视为不新鲜。now_ms 仅用于测试注入。
    """
    try:
        em = float(end_ms)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(em) or em <= 0:
        return False
    now = float(now_ms) if now_ms is not None else time.time() * 1000.0
    age_sec = (now - em) / 1000.0
    return -300 <= age_sec <= _TICK_FRESH_MAX_SEC  # 容忍 5 分钟时钟偏差
# 支阻候选允许的现价偏离（现价附近 ±1% 内才认作该价位仍有效）
_LEVEL_NEAR_RATIO = 0.01
# tick 归入密集带的价格带宽：max(现价 0.8%, ATR 0.6)
_TICK_BAND_RATIO = 0.008
_TICK_BAND_ATR_MULT = 0.6
# 主导动作的最低占比，低于此视为「多空混杂」不出机制
_TICK_DOM_MIN_SHARE = 0.4


def compute_tick_flow(
    tick_bins: List[Dict[str, object]],
    zones: List[List[float]],
    price: float,
    atr: Optional[float] = None,
) -> Optional[Dict[str, object]]:
    """把 tick 开平分解聚合到各密集带，判定每个带此刻的持仓者状态与反向机制。

    tick_bins: /api/tick_profile?metric=split 的 bins（含 openLong/openShort/closeBuy/closeSell）。
    zones: profile["zones"] = [[中心价, 总量, 净额], ...]。
    返回 {available, bands:[{price, net_side, holder, dominant, mechanism, direction,
          strength, evidence, agg}], primary}；无 tick 或无法落入任何带时返回 None。
    """
    if not isinstance(tick_bins, list) or not tick_bins:
        return None
    if not isinstance(zones, list) or not zones or not _finite(price) or float(price) <= 0:
        return None
    px = float(price)
    band = max(
        px * _TICK_BAND_RATIO,
        (float(atr) if (atr is not None and _finite(atr) and atr > 0) else 0.0) * _TICK_BAND_ATR_MULT,
    )
    keys = ("openLong", "openShort", "closeBuy", "closeSell")
    bands: List[Dict[str, object]] = []
    for z in zones:
        if not isinstance(z, (list, tuple)) or len(z) < 1:
            continue
        try:
            zpx = float(z[0])
            znet = float(z[2]) if len(z) > 2 else 0.0
        except (TypeError, ValueError):
            continue
        if not _finite(zpx) or zpx <= 0:
            continue
        agg = {k: 0.0 for k in keys}
        hit = 0
        for b in tick_bins:
            if not isinstance(b, dict):
                continue
            try:
                bp = float(b.get("price"))
            except (TypeError, ValueError):
                continue
            if not _finite(bp) or abs(bp - zpx) > band:
                continue
            hit += 1
            for k in keys:
                try:
                    agg[k] += float(b.get(k) or 0.0)
                except (TypeError, ValueError):
                    pass
        total = sum(agg.values())
        if total <= 0:
            continue
        dom = max(keys, key=lambda k: agg[k])
        dom_share = agg[dom] / total
        net_side = "long" if znet > 0 else ("short" if znet < 0 else "neutral")
        # 现价相对带的位置 → 该带持仓者盈亏状态
        if net_side == "long":
            holder = "浮盈" if px > zpx * 1.005 else ("套牢" if px < zpx * 0.995 else "成本区")
        elif net_side == "short":
            holder = "套牢" if px > zpx * 1.005 else ("浮盈" if px < zpx * 0.995 else "成本区")
        else:
            holder = "不明"

        mechanism, direction, strength = "", 0, "weak"
        if dom_share >= _TICK_DOM_MIN_SHARE:
            if dom == "closeBuy":
                # 空头主动买平 = 空头在认输/回补 → 偏多
                if net_side == "short" and holder == "套牢":
                    mechanism = MECH_SHORT_SURRENDER
                elif net_side == "short" and holder == "浮盈":
                    mechanism = MECH_SHORT_PROFIT_COVER
                else:
                    mechanism = MECH_SHORT_PROFIT_COVER
            elif dom == "closeSell":
                # 多头主动卖平 = 多头在解套/兑现/认输出清 → 偏空
                if net_side == "long" and px < zpx:
                    # 镜像空头认输：刚跌破多头带就卖平多主导＝多头认输/多杀多（强偏空）；
                    # 已远离该带则卖平是止损盘释放＝抛压出尽（偏多）。
                    if px >= zpx * (1 - _SURRENDER_NEAR_RATIO):
                        mechanism = MECH_LONG_SURRENDER
                    else:
                        mechanism = MECH_STOP_CLEAR
                elif net_side == "long" and holder == "浮盈":
                    mechanism = MECH_TAKE_PROFIT
                elif net_side == "long" and holder == "成本区":
                    mechanism = MECH_BREAKEVEN_EXIT
                else:
                    mechanism = MECH_TAKE_PROFIT
            elif dom == "openLong":
                # 多头增仓：若现价已在该带下方且卖平多同步放大 → 上攻被吸收（进攻失败）
                if px < zpx and agg["closeSell"] >= agg["openLong"] * 0.6:
                    mechanism = MECH_LONG_ABSORBED
                else:
                    mechanism = MECH_LONG_BUILD
            elif dom == "openShort":
                # 空头增仓：若现价已在该带上方且回补量同步放大 → 进攻被吸收
                if px > zpx and agg["closeBuy"] >= agg["openShort"] * 0.6:
                    mechanism = MECH_ABSORBED
                else:
                    mechanism = MECH_SHORT_BUILD
        if mechanism:
            direction, strength = _MECH_DIR[mechanism]

        evidence = (
            f"{zpx:.4f} 带（{'多头带' if net_side == 'long' else '空头带' if net_side == 'short' else '混合'}·持仓{holder}）："
            f"买平空 {int(agg['closeBuy'])}/卖平多 {int(agg['closeSell'])}/"
            f"开多 {int(agg['openLong'])}/开空 {int(agg['openShort'])}，"
            f"{dom} 占 {round(dom_share * 100)}% → {MECH_LABEL.get(mechanism, '多空混杂')}"
        )
        bands.append({
            "price": round(zpx, 4), "net_side": net_side, "holder": holder,
            "dominant": dom, "mechanism": mechanism, "direction": direction,
            "strength": strength, "evidence": evidence,
            "agg": {k: int(round(agg[k])) for k in keys},
        })
    if not bands:
        return None
    # primary：取强度最高、tick 覆盖最全的带
    order = {"strong": 3, "medium": 2, "weak": 1}
    primary = max(bands, key=lambda b: (order.get(b["strength"], 0), sum(b["agg"].values())))
    return {"available": True, "bands": bands[:3], "primary": primary}


def _classify_action_from_tick(tick: Dict[str, object], run: int) -> Tuple[str, int, int]:
    """tick 证据充分时，用真实平仓方判定 action（替代靠 ptype 硬猜 release 分支）。"""
    primary = tick.get("primary") or {}
    mech = str(primary.get("mechanism") or "")
    strength = str(primary.get("strength") or "weak")
    if mech not in _MECH_ACTION or strength == "weak":
        return AC_WEAK, 0, run
    action = _MECH_ACTION[mech]
    direction = int(_MECH_DIR[mech][0])
    return action, direction, run


def _classify_position(profile: Dict[str, object], price: float, atr: Optional[float]) -> Tuple[str, float, float]:
    """第一步：用分布形态判定现价的位置性质。

    返回 (position_type, main_zone_price, above_share)。
    """
    zones = profile.get("zones") or []
    px = list(profile.get("px") or [])
    gross = list(profile.get("gross") or [])
    total = float(profile.get("totalGross") or 0)
    above = float(profile.get("grossAbove") or 0)
    above_share = above / total if total > 0 else 0.5
    if not zones or not px or total <= 0 or not _finite(price):
        return PT_NEUTRAL, 0.0, above_share

    main_zone = float(zones[0][0])
    zone_prices = [float(z[0]) for z in zones]
    highest = max(zone_prices)
    # ATR 缺省用价格的 1% 作为尺度，避免除零
    unit = float(atr) if atr is not None and _finite(atr) and atr > 0 else price * 0.01
    d_main = (price - main_zone) / unit

    if price > highest + 0.5 * unit and above_share < 0.25:
        return PT_BREAKOUT, main_zone, above_share
    if abs(d_main) <= 1.2:
        return PT_BASE, main_zone, above_share
    if d_main < -1.2 and above_share >= 0.4:
        return PT_OVERHEAD, main_zone, above_share
    return PT_NEUTRAL, main_zone, above_share


def _classify_action(ptype: str, flow: Dict[str, object]) -> Tuple[str, int, int]:
    """第二步：用持仓变化验证「此刻正在发生什么」。

    返回 (action, direction, run)，direction: 1 偏多 / -1 偏空 / 0 中性。
    """
    bull_add = float(flow.get("up_add") or 0)       # 价涨增仓 = 多头建仓
    bear_add = float(flow.get("down_add") or 0)     # 价跌增仓 = 空头建仓
    release = float(flow.get("up_reduce") or 0)     # 价涨减仓 = 解放/回补/兑现
    exit_long = float(flow.get("down_reduce") or 0)  # 价跌减仓 = 多头离场
    oi_delta = float(flow.get("oi_delta") or 0)
    active = int(flow.get("active_bars") or 0)
    if active < MIN_RUN:
        return AC_WEAK, 0, max(int(flow.get("pos_run") or 0), int(flow.get("neg_run") or 0))

    quads = {"build": bull_add, "short": bear_add, "release": release, "exit": exit_long}
    dom_name = max(quads, key=quads.get)
    dom_val = quads[dom_name]
    total_w = sum(quads.values())
    dominant_share = dom_val / total_w if total_w > 0 else 0
    run = max(int(flow.get("pos_run") or 0), int(flow.get("neg_run") or 0))
    if dom_val <= 0 or dominant_share < 0.5 or run < MIN_RUN:
        return AC_WEAK, 0, run

    if dom_name == "build":
        return AC_BUILD, 1, run                   # 价涨增仓：多头主动建仓
    if dom_name == "short":
        return AC_SHORT_BUILD, -1, run            # 价跌增仓：空头下压
    if dom_name == "exit":
        return AC_EXIT, -1, run                   # 价跌减仓：多头离场
    # dom_name == release：价涨减仓，按位置性质区分解放 vs 兑现
    if ptype == PT_BREAKOUT:
        return AC_TAKE_PROFIT, -1, run            # 突破后获利兑现
    return AC_LIBERATE, 1, run                    # 套牢盘被解放/空头回补


def _cross_validate(ptype: str, action: str, flow_dir: int) -> Tuple[int, str, str]:
    """第三步：静态位置 × 动态行为交叉验证。返回 (direction, tier, 说明)。

    direction: 1 偏多 / -1 偏空 / 0 中性（背离或不明确）。
    """
    key = (ptype, action)
    table: Dict[Tuple[str, str], Tuple[int, str, str]] = {
        # 强共振：静态位置被动态证实
        (PT_BASE, AC_BUILD): (1, "strong", "多头在当前价位连续增仓，阵地被动态证实"),
        (PT_BREAKOUT, AC_BUILD): (1, "strong", "已突破多数多单且仍有增仓跟进，突破延续"),
        # 中等：单一方向证据充分
        (PT_OVERHEAD, AC_LIBERATE): (1, "medium", "上方套牢盘正被解放，抛压释放（靠回补，非新增多）"),
        (PT_BASE, AC_LIBERATE): (1, "medium", "价位附近空头回补/解套盘离场，偏多但非新增多"),
        (PT_OVERHEAD, AC_SHORT_BUILD): (-1, "medium", "上方套牢盘未解且空头持续增仓，压力被证实"),
        (PT_BASE, AC_SHORT_BUILD): (-1, "medium", "价位附近空头增仓下压，阵地失守风险"),
        (PT_BREAKOUT, AC_SHORT_BUILD): (-1, "medium", "突破后空头增仓，警惕假突破"),
        (PT_BASE, AC_TAKE_PROFIT): (-1, "medium", "阵地未站稳、解套盘涌出，多头减仓"),
        (PT_BREAKOUT, AC_TAKE_PROFIT): (-1, "medium", "突破后多头获利兑现，不可读作强势延续"),
        (PT_OVERHEAD, AC_EXIT): (-1, "medium", "上方套牢盘叠加多头离场，下行压力"),
        (PT_BASE, AC_EXIT): (-1, "medium", "跌破阵地且多头持续离场，支撑失效"),
        (PT_BREAKOUT, AC_EXIT): (-1, "medium", "突破后多头离场，上攻乏力"),
        (PT_NEUTRAL, AC_BUILD): (1, "weak", "分布形态不明确，仅动态偏多"),
        (PT_NEUTRAL, AC_LIBERATE): (1, "weak", "分布形态不明确，仅动态偏多（回补）"),
        (PT_NEUTRAL, AC_SHORT_BUILD): (-1, "weak", "分布形态不明确，仅动态偏空"),
        (PT_NEUTRAL, AC_EXIT): (-1, "weak", "分布形态不明确，仅动态偏空（离场）"),
        # 背离/证据不足
        (PT_OVERHEAD, AC_BUILD): (0, "weak", "上方有堆但多头仍在增仓，静态与动态背离，观察"),
        (PT_BREAKOUT, AC_NO_NEW): (0, "weak", "已突破但无增仓跟进，静态与资金背离"),
        (PT_OVERHEAD, AC_WEAK): (0, "weak", "上方有堆但持仓变化不足以定性，背离观察"),
        (PT_BASE, AC_WEAK): (0, "weak", "价位附近有堆但动态证据不足"),
        (PT_BREAKOUT, AC_WEAK): (0, "weak", "已突破但动态证据不足"),
        (PT_NEUTRAL, AC_WEAK): (0, "weak", "静态与动态均不明确"),
    }
    if key in table:
        direction, tier, note = table[key]
        return direction, tier, note
    # 兜底：按动态方向给弱结论
    if flow_dir > 0:
        return 0, "weak", "静态位置与动态方向未能交叉印证，偏多但证据弱"
    if flow_dir < 0:
        return 0, "weak", "静态位置与动态方向未能交叉印证，偏空但证据弱"
    return 0, "weak", "静态与动态均无有效信号"


def _key_levels(
    profile: Dict[str, object],
    ptype: str,
    action: str,
    direction: int,
    price: float,
    tick: Optional[Dict[str, object]] = None,
) -> Dict[str, List[float]]:
    """第四步：密集带经动态验证后才作为支撑/阻力候选。

    有 tick 开平分解时，用"真实平仓方 + 持仓者状态"逐带判定：
      - 空头认输回补/获利回补（closeBuy 主导）→ 上方压力被消化，不列阻力；已上穿的转支撑候选；
      - 回本解套/获利兑现（closeSell 主导）→ 上方抛压被证实，列阻力；
      - 空头增仓被吸收 → 下方买盘托底，列支撑；
      - 止损出清 → 抛压释放，若已跌破则不列阻力、转下方支撑候选。
    无 tick 时退回原 K 线口径规则。
    """
    zones = profile.get("zones") or []
    supports: List[float] = []
    resistances: List[float] = []
    tick_by_px: Dict[float, Dict[str, object]] = {}
    if isinstance(tick, dict) and tick.get("available"):
        for b in tick.get("bands") or []:
            try:
                tick_by_px[round(float(b.get("price")), 4)] = b
            except (TypeError, ValueError):
                pass
    for z in zones:
        if not isinstance(z, (list, tuple)) or len(z) < 1:
            continue
        try:
            lvl = float(z[0])
        except (TypeError, ValueError):
            continue
        if not _finite(lvl) or lvl <= 0:
            continue

        tb = tick_by_px.get(round(lvl, 4))
        if tb and str(tb.get("mechanism") or ""):
            mech = str(tb["mechanism"])
            tdir = int(tb.get("direction") or 0)
            above = lvl > price
            near = abs(lvl - price) <= price * _LEVEL_NEAR_RATIO
            # 上方带：抛压被证实的列阻力；被回补/解放的不列
            if above:
                if mech in (MECH_SHORT_SURRENDER, MECH_SHORT_PROFIT_COVER, MECH_ABSORBED):
                    continue  # 空头在回补/进攻失败，压力正在消化
                if mech == MECH_STOP_CLEAR:
                    continue  # 跌破后止损出清，原带不再是上方阻力
                if mech in (MECH_LONG_SURRENDER, MECH_LONG_ABSORBED):
                    resistances.append(round(lvl, 4))  # 多头认输/上攻被吸收，上方抛压被证实
                    continue
                if tdir < 0 or near:  # 多头在解套/兑现，抛压成立
                    resistances.append(round(lvl, 4))
            else:
                # 下方带：买盘/抛压释放被证实的列支撑；持续减仓证伪的不列
                if mech in (MECH_LONG_SURRENDER, MECH_LONG_ABSORBED):
                    continue  # 多头已认输/进攻失败，下方不再是有效支撑
                if mech in (MECH_ABSORBED, MECH_LONG_BUILD, MECH_SHORT_PROFIT_COVER, MECH_STOP_CLEAR):
                    supports.append(round(lvl, 4))
                elif tdir > 0:
                    supports.append(round(lvl, 4))
            continue

        # 无 tick 证据：退回原 K 线口径
        above = lvl > price
        liberating = action in (AC_LIBERATE, AC_TAKE_PROFIT)
        if above:
            if direction < 0 or (liberating and direction >= 0):
                continue  # 已被证实削弱的压力不列
            resistances.append(round(lvl, 4))
        else:
            if direction > 0 or action in (AC_BUILD, AC_WEAK):
                supports.append(round(lvl, 4))
    return {"supports": supports[:3], "resistances": resistances[:3]}


def analyze_single(
    series: Dict[str, List[float]],
    price: float,
    atr: Optional[float] = None,
    interval: str = "1h",
    tick_bins: Optional[List[Dict[str, object]]] = None,
) -> Optional[Dict[str, object]]:
    """对一个周期做完整四步研判。返回单周期确定性结果，数据不足返回 None。

    tick_bins 为 /api/tick_profile?metric=split 的 bins（可选）：
    有值时用真实开平分解判定持仓者状态与反向机制，无值时退回 K 线口径。
    """
    if not isinstance(series, dict) or not _finite(price) or float(price) <= 0:
        return None
    sec = _bar_seconds(interval)
    profile = compute_position_profile(series, sec, float(price))
    if profile is None:
        return None
    flow = compute_flow(series, sec)
    if flow is None:
        return None

    ptype, main_zone, above_share = _classify_position(profile, float(price), atr)
    action, flow_dir, run = _classify_action(ptype, flow)
    # tick 证据：真实平仓方 + 持仓者状态，优先于 K 线口径的 release 硬猜
    tick = compute_tick_flow(tick_bins, profile.get("zones") or [], float(price), atr=atr)
    tick_override = False
    if isinstance(tick, dict) and tick.get("available"):
        ta, td, tr = _classify_action_from_tick(tick, run)
        if ta != AC_WEAK:
            action, flow_dir = ta, td
            tick_override = True
    direction, tier, note = _cross_validate(ptype, action, flow_dir)

    # 强反向机制直达：tick primary 为 strong 时，不再受 K 线口径 action 查表降级
    # （AC_LIBERATE/AC_EXIT 在表里只有 medium），而是把 tier 提到 strong，
    # 方向直接采用机制方向，确定性信号独立输出。这是「用反向区域捕捉确定性」
    # 的核心：强证据不再被埋进 Q 线推断的查表结果里。
    signal_mech = ""
    signal_label = ""
    if isinstance(tick, dict) and tick.get("available"):
        primary = tick.get("primary") or {}
        mech = str(primary.get("mechanism") or "")
        if str(primary.get("strength") or "") == "strong" and mech in _MECH_DIR:
            md, _ = _MECH_DIR[mech]
            if md != 0:
                direction = md
                flow_dir = md
            tier = "strong"
            signal_mech = mech
            signal_label = MECH_LABEL[mech]
            note = f"tick 强反向机制 {MECH_LABEL[mech]} 直达：{primary.get('evidence') or ''}"

    # 确定性分数：基础分 + 集中度 + 持续性；强机制已通过 tier=strong 上修基础分，不再额外 +5
    concentration = float(profile.get("top3Share") or 0) / 100.0
    run_factor = min(1.0, run / (MIN_RUN + 3))
    bonus = round(12 * concentration + 13 * run_factor, 1)
    certainty = int(round(_TIER_BASE[tier] + bonus))
    certainty = max(0, min(100, certainty))
    grade = "A" if certainty >= 75 else "B" if certainty >= 60 else "C" if certainty >= 45 else "D"

    evidence = [
        f"静态：{PT_LABEL[ptype]}（上方持仓占比 {round(above_share * 100)}%）",
        f"动态：{AC_LABEL[action]}（连续 {run} 根，净仓 {int(flow['oi_delta']):+d}）",
        f"交叉：{note}",
    ]
    if isinstance(tick, dict) and tick.get("available"):
        primary = tick.get("primary") or {}
        evidence.append("tick：" + str(primary.get("evidence") or ""))
        if tick_override:
            evidence.append("tick 校正：以真实开平方向替代 K 线口径推断")
        if signal_mech:
            evidence.append(f"确定性信号：{signal_label}（direction={direction:+d}，tier=strong）")
    return {
        "interval": interval,
        "direction": direction,
        "certainty": certainty,
        "grade": grade,
        "tier": tier,
        "positionType": ptype,
        "positionLabel": PT_LABEL[ptype],
        "action": action,
        "actionLabel": AC_LABEL[action],
        "mainZone": round(main_zone, 4),
        "run": run,
        "evidence": evidence,
        "signalMechanism": signal_mech,
        "signalLabel": signal_label,
        "keyLevels": _key_levels(profile, ptype, action, direction, float(price), tick=tick),
        "tick": tick,
        "profile": profile,
        "flow": flow,
    }


def analyze_symbol(
    resolved: str,
    symbol: str,
    price: float,
    tick_bins: Optional[List[Dict[str, object]]] = None,
) -> Optional[Dict[str, object]]:
    """给一个合约算 1h + 4h 持仓结构确定性，供每日精选核心入选判断。

    resolved/symbol 用于取 K 线；price 为现价（来自六维/GEX 快照）。
    tick_bins 为 /api/tick_profile?metric=split 的 bins（可选），有值时启用真实开平分解。
    两个周期都算，任一周期数据不足时降级为单周期（combine_dual 会轻折扣）。
    """
    if not _finite(price) or float(price) <= 0:
        price = 0.0  # 价缺失时尝试从 K 线取最新收盘
    try:
        from app.services.posavg import position_series, series_atr
    except Exception:
        return None

    one = four = None
    try:
        s1 = position_series(resolved, symbol, "1h")
        if s1 is not None:
            px = float(price) if price > 0 else float(s1["close"][-1])
            one = analyze_single(s1, px, atr=series_atr(s1), interval="1h", tick_bins=tick_bins)
    except Exception:
        one = None
    try:
        s4 = position_series(resolved, symbol, "4h")
        if s4 is not None:
            px = float(price) if price > 0 else float(s4["close"][-1])
            four = analyze_single(s4, px, atr=series_atr(s4), interval="4h", tick_bins=tick_bins)
    except Exception:
        four = None
    return combine_dual(one, four)


def combine_dual(one: Optional[Dict[str, object]], four: Optional[Dict[str, object]]) -> Optional[Dict[str, object]]:
    """1h + 4h 双周期交叉验证，产出精选行可直接用的持仓结构结论。"""
    if one is None and four is None:
        return None
    results = [r for r in (one, four) if r is not None]
    primary = four or one  # 4h 主结构优先展示
    d1 = int(one.get("direction") or 0) if one else 0
    d4 = int(four.get("direction") or 0) if four else 0
    c1 = int(one.get("certainty") or 0) if one else 0
    c4 = int(four.get("certainty") or 0) if four else 0

    # 一致性：两周期都有明确方向且同向
    both = one is not None and four is not None
    consistent = bool(both and d1 != 0 and d4 != 0 and d1 == d4)
    conflict = bool(both and d1 != 0 and d4 != 0 and d1 != d4)

    if consistent:
        direction = d1
        certainty = min(100, int(round(max(c1, c4) * 0.5 + min(c1, c4) * 0.5 + 8)))
    elif conflict:
        direction = 0
        certainty = int(round(min(c1, c4) * 0.65))
    else:
        # 只有一个周期有明确方向，或另一个中性：取较强的，轻折扣
        cand = max(results, key=lambda r: (abs(int(r.get("direction") or 0)) > 0, int(r.get("certainty") or 0)))
        direction = int(cand.get("direction") or 0)
        certainty = int(round(int(cand.get("certainty") or 0) * 0.9))

    certainty = max(0, min(100, certainty))
    grade = "A" if certainty >= 75 else "B" if certainty >= 60 else "C" if certainty >= 45 else "D"
    # 入选门槛：方向明确 + 分数达标 + 双周期不冲突
    eligible = bool(direction != 0 and certainty >= 50 and not conflict)

    # 确定性信号字段：取主周期（4h 优先）的 strong 机制；双周期若都有强机制且方向相反，
    # 视为信号内部冲突，清空信号（conflict 时方向已被打回 0，不应再展示单个强机制）。
    sig_mech = str(primary.get("signalMechanism") or "")
    sig_label = str(primary.get("signalLabel") or "")
    if conflict:
        sig_mech, sig_label = "", ""
    elif sig_mech:
        one_mech = str((one or {}).get("signalMechanism") or "")
        four_mech = str((four or {}).get("signalMechanism") or "")
        if one_mech and four_mech and one_mech != four_mech:
            d_one = int((one or {}).get("direction") or 0)
            d_four = int((four or {}).get("direction") or 0)
            if d_one != d_four:
                sig_mech, sig_label = "", ""

    evidence = []
    if one:
        evidence.append("1h：" + "；".join(one.get("evidence") or []))
    if four:
        evidence.append("4h：" + "；".join(four.get("evidence") or []))
    if consistent:
        evidence.append("双周期共振：方向一致，确定性上修")
    elif conflict:
        evidence.append("双周期背离：1h 与 4h 方向相反，确定性下修并淘汰")

    return {
        "eligible": eligible,
        "direction": "多" if direction == 1 else ("空" if direction == -1 else ""),
        "dirValue": direction,
        "certainty": certainty,
        "grade": grade,
        "consistent": consistent,
        "conflict": conflict,
        "positionType": primary.get("positionType"),
        "positionLabel": primary.get("positionLabel"),
        "action": primary.get("action"),
        "actionLabel": primary.get("actionLabel"),
        "signalMechanism": sig_mech,
        "signalLabel": sig_label,
        "keyLevels": primary.get("keyLevels"),
        "tone": "long" if direction == 1 else ("short" if direction == -1 else "neutral"),
        "tick": primary.get("tick"),
        "one": {k: v for k, v in one.items() if k not in ("profile", "flow")} if one else None,
        "four": {k: v for k, v in four.items() if k not in ("profile", "flow")} if four else None,
        "evidence": evidence,
    }
