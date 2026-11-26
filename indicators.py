import math
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple


@dataclass(frozen=True)
class Candle:
    open_time_ms: int
    close_time_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float


def ema_series(values: Sequence[float], period: int) -> List[float]:
    xs = [float(x) for x in (values or [])]
    n = len(xs)
    if n <= 0:
        return []
    p = max(1, int(period))
    k = 2.0 / float(p + 1)
    out: List[float] = []
    ema = xs[0]
    out.append(float(ema))
    for i in range(1, n):
        ema = float(ema) + float(k) * (float(xs[i]) - float(ema))
        out.append(float(ema))
    return out


def cvd_delta_series(candles: Sequence[Candle]) -> List[float]:
    out: List[float] = []
    for c in candles or []:
        rng = float(c.high) - float(c.low)
        if not math.isfinite(rng) or abs(rng) <= 0:
            out.append(0.0)
            continue
        v = float(c.volume) if math.isfinite(float(c.volume)) else 0.0
        delta = v * (float(c.close) - float(c.open)) / rng
        if not math.isfinite(delta):
            delta = 0.0
        out.append(float(delta))
    return out


def cvd_oscillator(
    candles: Sequence[Candle],
    fast: int = 34,
    slow: int = 200,
) -> Tuple[List[float], List[float], List[float]]:
    delta = cvd_delta_series(candles)
    ema_fast = ema_series(delta, fast)
    ema_slow = ema_series(delta, slow)
    n = min(len(delta), len(ema_fast), len(ema_slow))
    osc = [float(ema_fast[i]) - float(ema_slow[i]) for i in range(n)]
    return delta[:n], ema_fast[:n], osc


def candles_from_ohlcv(
    t_ms: Sequence[int],
    o: Sequence[float],
    h: Sequence[float],
    l: Sequence[float],
    c: Sequence[float],
    v: Sequence[float],
    bar_seconds: int,
) -> List[Candle]:
    n = min(len(t_ms or []), len(o or []), len(h or []), len(l or []), len(c or []), len(v or []))
    out: List[Candle] = []
    bs = max(1, int(bar_seconds))
    for i in range(n):
        try:
            tm = int(t_ms[i])
            oo = float(o[i])
            hh = float(h[i])
            ll = float(l[i])
            cc = float(c[i])
            vv = float(v[i])
        except Exception:
            continue
        if tm <= 0:
            continue
        if not (math.isfinite(oo) and math.isfinite(hh) and math.isfinite(ll) and math.isfinite(cc) and math.isfinite(vv)):
            continue
        out.append(Candle(open_time_ms=tm, close_time_ms=tm + bs * 1000, open=oo, high=hh, low=ll, close=cc, volume=vv))
    return out


def _round_to_step(px: float, step: float) -> float:
    x = float(px)
    s = float(step)
    if (not math.isfinite(x)) or (not math.isfinite(s)) or s <= 0:
        return float("nan")
    return round(x / s) * s


def compute_volume_profile_range(
    candles: Sequence[Candle],
    start_ms: int,
    end_ms: int,
    bin_size: float,
    max_bins: int = 600,
    value_area_pct: float = 0.68,
) -> Optional[Dict[str, Any]]:
    cs = [c for c in (candles or []) if int(c.close_time_ms) >= int(start_ms) and int(c.close_time_ms) <= int(end_ms)]
    if not cs:
        return None
    step = float(bin_size)
    if step <= 0 or (not math.isfinite(step)):
        return None
    mb = max(50, int(max_bins))

    buy_by_px: Dict[float, float] = {}
    sell_by_px: Dict[float, float] = {}
    for c in cs:
        lo = float(c.low)
        hi = float(c.high)
        v = float(c.volume)
        o = float(c.open)
        cl = float(c.close)
        if not (math.isfinite(lo) and math.isfinite(hi) and math.isfinite(v)):
            continue
        if v <= 0:
            continue
        if hi < lo:
            lo, hi = hi, lo
        if hi <= 0:
            continue
        a = _round_to_step(lo, step)
        b = _round_to_step(hi, step)
        if b < a:
            a, b = b, a
        n_bins = int(max(1, min(mb, math.floor((b - a) / step) + 1)))
        buy_ratio = 0.5
        if math.isfinite(o) and math.isfinite(cl):
            if cl > o:
                buy_ratio = 1.0
            elif cl < o:
                buy_ratio = 0.0
        v_buy = float(v) * float(buy_ratio)
        v_sell = float(v) - float(v_buy)
        add_buy = float(v_buy) / float(n_bins)
        add_sell = float(v_sell) / float(n_bins)
        p = float(a)
        for _ in range(n_bins):
            buy_by_px[p] = float(buy_by_px.get(p) or 0.0) + add_buy
            sell_by_px[p] = float(sell_by_px.get(p) or 0.0) + add_sell
            p += step

    if not buy_by_px and not sell_by_px:
        return None
    pxs = set(buy_by_px.keys()) | set(sell_by_px.keys())
    items = []
    for px in pxs:
        bv = float(buy_by_px.get(px) or 0.0)
        sv = float(sell_by_px.get(px) or 0.0)
        tv = bv + sv
        items.append((float(px), float(bv), float(sv), float(tv)))
    items.sort(key=lambda x: x[0])
    poc_px, poc_buy, poc_sell, poc_total = max(items, key=lambda x: (x[3], -abs(x[0])))
    bins = [{"price": float(px), "buy": float(bv), "sell": float(sv), "total": float(tv)} for px, bv, sv, tv in items]
    total_buy = float(sum(bv for _, bv, _, _ in items))
    total_sell = float(sum(sv for _, _, sv, _ in items))
    total = float(total_buy + total_sell)

    va = float(value_area_pct)
    if (not math.isfinite(va)) or va <= 0:
        va = 0.68
    va = min(0.95, max(0.1, va))
    vah = float("nan")
    val = float("nan")
    if total > 0 and bins:
        by_vol = sorted(items, key=lambda x: (-float(x[3]), -abs(float(x[0]))))
        need = float(total) * float(va)
        acc = 0.0
        picked: List[float] = []
        for px, _, _, tv in by_vol:
            tv0 = float(tv)
            if (not math.isfinite(tv0)) or tv0 <= 0:
                continue
            acc += tv0
            picked.append(float(px))
            if acc >= need:
                break
        if picked:
            vah = float(max(picked))
            val = float(min(picked))
    return {
        "start_ms": int(start_ms),
        "end_ms": int(end_ms),
        "bin_size": float(step),
        "bins": bins,
        "poc": float(poc_px),
        "poc_total": float(poc_total),
        "vah": float(vah),
        "val": float(val),
        "value_area_pct": float(va),
        "total_buy": float(total_buy),
        "total_sell": float(total_sell),
        "total_volume": float(total),
    }


def sma_series(values: Sequence[float], period: int) -> List[float]:
    xs = [float(x) for x in (values or [])]
    n = len(xs)
    if n <= 0:
        return []
    p = max(1, int(period))
    out: List[float] = [float("nan")] * n
    q: List[float] = []
    s = 0.0
    bad = 0
    for i in range(n):
        x = float(xs[i])
        if math.isfinite(x):
            q.append(x)
            s += x
        else:
            q.append(float("nan"))
            bad += 1
        if len(q) > p:
            y = q.pop(0)
            if math.isfinite(y):
                s -= float(y)
            else:
                bad -= 1
        if len(q) == p and bad == 0:
            out[i] = float(s) / float(p)
    return out


def _pivot_avg_series(source: Sequence[float], left: int = 5, right: int = 5, size_limit: int = 20) -> Tuple[List[float], List[float]]:
    xs = [float(x) for x in (source or [])]
    n = len(xs)
    if n <= 0:
        return [], []
    l = max(1, int(left))
    r = max(1, int(right))
    lim = max(1, int(size_limit))
    highs: List[float] = []
    lows: List[float] = []
    avg_h: List[float] = [float("nan")] * n
    avg_l: List[float] = [float("nan")] * n
    for i in range(n):
        if i >= r:
            center = i - r
            if center >= l and (center + r) < n:
                v = float(xs[center])
                if math.isfinite(v):
                    w = xs[(center - l) : (center + r + 1)]
                    if len(w) == (l + r + 1) and all(math.isfinite(z) for z in w):
                        if v > 0 and v == max(w):
                            highs.append(v)
                            if len(highs) > lim:
                                highs.pop(0)
                        if v < 0 and v == min(w):
                            lows.append(v)
                            if len(lows) > lim:
                                lows.pop(0)
        if highs:
            avg_h[i] = float(sum(highs)) / float(len(highs))
        if lows:
            avg_l[i] = float(sum(lows)) / float(len(lows))
    return avg_h, avg_l


def open_interest_flow(
    close: Sequence[float],
    open_interest: Sequence[float],
    basis_length: int = 10,
    sensitivity: int = 3,
) -> Tuple[List[float], List[float], List[int], List[bool], List[bool]]:
    c = [float(x) for x in (close or [])]
    oi = [float(x) for x in (open_interest or [])]
    n = min(len(c), len(oi))
    if n <= 0:
        return [], [], [], [], []
    c = c[:n]
    oi = oi[:n]
    bl = max(2, int(basis_length))
    s_c = sma_series(c, bl)
    s_oi = sma_series(oi, bl)
    price_spread: List[float] = [float("nan")] * n
    oi_spread: List[float] = [float("nan")] * n
    for i in range(n):
        sc = float(s_c[i])
        so = float(s_oi[i])
        if math.isfinite(c[i]) and math.isfinite(sc) and sc != 0:
            price_spread[i] = ((float(c[i]) / float(sc)) - 1.0) * 100.0
        if math.isfinite(oi[i]) and math.isfinite(so) and so != 0:
            oi_spread[i] = ((float(oi[i]) / float(so)) - 1.0) * 100.0
    ph_p, pl_p = _pivot_avg_series(price_spread, left=5, right=5, size_limit=20)
    ph_oi, pl_oi = _pivot_avg_series(oi_spread, left=5, right=5, size_limit=20)

    rel_price: List[float] = [float("nan")] * n
    rel_oi: List[float] = [float("nan")] * n
    for i in range(n):
        sp = float(price_spread[i])
        so = float(oi_spread[i])
        aph = float(ph_p[i])
        apl = float(pl_p[i])
        aoh = float(ph_oi[i])
        aol = float(pl_oi[i])
        if math.isfinite(sp) and sp > 0 and math.isfinite(aph) and aph != 0:
            rel_price[i] = sp / aph
        elif math.isfinite(sp) and sp < 0 and math.isfinite(apl) and apl != 0:
            rel_price[i] = 0.0 - (sp / apl)
        elif math.isfinite(sp) and sp == 0:
            rel_price[i] = 0.0
        if math.isfinite(so) and so > 0 and math.isfinite(aoh) and aoh != 0:
            rel_oi[i] = so / aoh
        elif math.isfinite(so) and so < 0 and math.isfinite(aol) and aol != 0:
            rel_oi[i] = 0.0 - (so / aol)
        elif math.isfinite(so) and so == 0:
            rel_oi[i] = 0.0

    sens = max(1, min(5, int(sensitivity)))
    gain = 1.5 if sens >= 5 else (1.4 if sens == 4 else (1.3 if sens == 3 else (1.2 if sens == 2 else 1.1)))
    pos = 1.2 if sens >= 5 else (1.1 if sens == 4 else (1.0 if sens == 3 else (0.9 if sens == 2 else 0.8)))

    burst_up: List[bool] = [False] * n
    burst_down: List[bool] = [False] * n
    state: List[int] = [0] * n
    for i in range(n):
        rp = float(rel_price[i])
        ro = float(rel_oi[i])
        if math.isfinite(rp) and math.isfinite(ro):
            if rp > 0 and ro < 0:
                state[i] = 0
            elif rp > 0 and ro > 0:
                state[i] = 1
            elif rp < 0 and ro < 0:
                state[i] = 2
            else:
                state[i] = 3
        else:
            state[i] = 0
        if i >= 1 and math.isfinite(ro) and math.isfinite(rel_oi[i - 1]):
            prev = float(rel_oi[i - 1])
            if math.isfinite(prev) and ro > (prev * gain) and ro > pos:
                burst_up[i] = True
            if math.isfinite(prev) and ro < (prev * gain) and ro < (0.0 - pos):
                burst_down[i] = True
    return rel_oi, rel_price, state, burst_up, burst_down
