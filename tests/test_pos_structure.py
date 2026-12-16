"""持仓结构确定性评分（纯规则，1h+4h 双周期）单测。

覆盖：分布定位置、持仓变化四象限、交叉验证、双周期共振/背离、精选入选排序。
"""
import unittest

from app.services.pos_structure import (
    AC_BUILD, AC_EXIT, AC_LIBERATE, AC_SHORT_BUILD,
    PT_BREAKOUT, PT_OVERHEAD,
    MECH_ABSORBED, MECH_BREAKEVEN_EXIT, MECH_SHORT_PROFIT_COVER,
    MECH_SHORT_SURRENDER, MECH_STOP_CLEAR, MECH_LONG_SURRENDER, MECH_LONG_ABSORBED,
    _key_levels, analyze_single, combine_dual, compute_flow, compute_tick_flow,
)
from app.services.posavg import compute_position_profile, series_atr


def make_series(kind, n=60, base=8000, oi0=100000):
    """造 1h K 线：前 n-16 根窄幅震荡+增仓（堆积密集带），最近 16 根做指定动作。"""
    t, o, h, l, c, v, oi = [], [], [], [], [], [], []
    oi_v = oi0
    for i in range(n):
        if i < n - 16:
            px = base + ((i % 7) - 3) * 3
            nxt = base + (((i + 1) % 7) - 3) * 3
            doi = 300
        else:
            k = i - (n - 16)
            if kind == "build":
                px = base + k * 8; nxt = px + 8; doi = 600
            elif kind == "liberate":
                px = base + k * 8; nxt = px + 8; doi = -400
            elif kind == "shortbuild":
                px = base - k * 8; nxt = px - 8; doi = 600
            elif kind == "exitlong":
                px = base - k * 8; nxt = px - 8; doi = -400
            else:
                px = base; doi = 0; nxt = px
        o.append(px); c.append(nxt)
        h.append(max(px, nxt) + 2); l.append(min(px, nxt) - 2)
        v.append(2000); oi_v += doi; oi.append(oi_v)
        t.append(1600000000000 + i * 3600 * 1000)
    return {"t_ms": t, "open": o, "high": h, "low": l, "close": c, "volume": v, "open_interest": oi}


class FlowTests(unittest.TestCase):
    def test_four_quadrants(self):
        f = compute_flow(make_series("build"), 3600)
        self.assertGreater(f["up_add"], 0)
        self.assertEqual(f["up_reduce"], 0)
        self.assertEqual(f["down_add"], 0)
        self.assertEqual(f["down_reduce"], 0)

        f = compute_flow(make_series("shortbuild"), 3600)
        self.assertGreater(f["down_add"], 0)
        self.assertEqual(f["up_add"], 0)

        f = compute_flow(make_series("liberate"), 3600)
        self.assertGreater(f["up_reduce"], 0)
        self.assertEqual(f["up_add"], 0)

        f = compute_flow(make_series("exitlong"), 3600)
        self.assertGreater(f["down_reduce"], 0)
        self.assertEqual(f["down_add"], 0)

    def test_series_atr(self):
        self.assertGreater(series_atr(make_series("build")), 0)


class AnalysisTests(unittest.TestCase):
    def test_build_is_bullish(self):
        s = make_series("build")
        r = analyze_single(s, s["close"][-1], atr=series_atr(s), interval="1h")
        self.assertIsNotNone(r)
        self.assertEqual(r["direction"], 1)
        self.assertEqual(r["action"], AC_BUILD)
        self.assertGreaterEqual(r["certainty"], 60)

    def test_shortbuild_is_bearish(self):
        s = make_series("shortbuild")
        r = analyze_single(s, s["close"][-1], atr=series_atr(s), interval="1h")
        self.assertIsNotNone(r)
        self.assertEqual(r["direction"], -1)
        self.assertEqual(r["action"], AC_SHORT_BUILD)

    def test_exitlong_is_bearish_not_liberate(self):
        """价跌减仓是多头离场（偏空），不能被误判为套牢盘解放（偏多）。"""
        s = make_series("exitlong")
        r = analyze_single(s, s["close"][-1], atr=series_atr(s), interval="1h")
        self.assertIsNotNone(r)
        self.assertEqual(r["action"], AC_EXIT)
        self.assertEqual(r["direction"], -1)

    def test_profile_shape(self):
        s = make_series("build")
        p = compute_position_profile(s, 3600, s["close"][-1])
        self.assertIsNotNone(p)
        self.assertEqual(len(p["px"]), 16)
        self.assertEqual(p["source"], "bars")


class DualTests(unittest.TestCase):
    def test_consistent_boosts_and_eligible(self):
        s = make_series("build")
        a = analyze_single(s, s["close"][-1], atr=40, interval="1h")
        b = analyze_single(s, s["close"][-1], atr=40, interval="4h")
        d = combine_dual(a, b)
        self.assertTrue(d["consistent"])
        self.assertEqual(d["direction"], "多")
        self.assertTrue(d["eligible"])
        self.assertEqual(d["dirValue"], 1)

    def test_conflict_rejects(self):
        up = make_series("build")
        down = make_series("shortbuild")
        a = analyze_single(up, up["close"][-1], atr=40, interval="1h")
        b = analyze_single(down, down["close"][-1], atr=40, interval="4h")
        d = combine_dual(a, b)
        self.assertTrue(d["conflict"])
        self.assertEqual(d["dirValue"], 0)
        self.assertFalse(d["eligible"])


class TickFlowTests(unittest.TestCase):
    """逐笔开平分解：用真实主动方向识别「谁在什么状态平仓」的反向机制。"""

    def _bins(self, rows):
        return [
            {"price": p, "closeBuy": cb, "closeSell": cs, "openLong": ol, "openShort": os}
            for (p, cb, cs, ol, os) in rows
        ]

    def test_short_surrender_when_price_above_short_band(self):
        # 空头带 95、现价 96 在其上方 → 空头套牢，买平空主导＝认输回补（强偏多）
        r = compute_tick_flow(self._bins([(95.0, 800, 50, 50, 50)]), [[95.0, 800.0, -300.0]], 96.0)
        self.assertTrue(r["available"])
        b = r["bands"][0]
        self.assertEqual(b["mechanism"], MECH_SHORT_SURRENDER)
        self.assertEqual(b["direction"], 1)
        self.assertEqual(b["strength"], "strong")

    def test_short_profit_cover_when_price_below_short_band(self):
        # 同一空头带、现价 94 在其下方 → 空头浮盈，买平空主导＝获利回补
        r = compute_tick_flow(self._bins([(95.0, 800, 50, 50, 50)]), [[95.0, 800.0, -300.0]], 94.0)
        self.assertEqual(r["primary"]["mechanism"], MECH_SHORT_PROFIT_COVER)
        self.assertEqual(r["primary"]["direction"], 1)

    def test_absorbed_when_open_short_with_cover(self):
        # 空头增仓占优但买平空同步放大（≥60%）且价在带上方 → 进攻被吸收
        r = compute_tick_flow(self._bins([(95.0, 500, 100, 50, 700)]), [[95.0, 800.0, -300.0]], 96.0)
        self.assertEqual(r["primary"]["mechanism"], MECH_ABSORBED)
        self.assertEqual(r["primary"]["strength"], "strong")
        self.assertEqual(r["primary"]["direction"], 1)

    def test_stop_clear_when_price_below_long_band(self):
        # 多头带 105、现价 100 已跌破 → 卖平多主导＝止损出清，抛压释放（偏多）
        r = compute_tick_flow(self._bins([(105.0, 50, 900, 50, 50)]), [[105.0, 900.0, 400.0]], 100.0)
        self.assertEqual(r["primary"]["mechanism"], MECH_STOP_CLEAR)
        self.assertEqual(r["primary"]["direction"], 1)

    def test_breakeven_exit_when_price_near_long_band(self):
        # 多头带 105、现价 105 在成本区 → 卖平多主导＝回本解套抛压（偏空）
        r = compute_tick_flow(self._bins([(105.0, 50, 900, 50, 50)]), [[105.0, 900.0, 400.0]], 105.0)
        self.assertEqual(r["primary"]["mechanism"], MECH_BREAKEVEN_EXIT)
        self.assertEqual(r["primary"]["direction"], -1)

    def test_long_surrender_when_just_below_long_band(self):
        # 多头带 105、现价 104（刚跌破 1% 内）→ 卖平多主导＝多头认输/多杀多（强偏空）
        r = compute_tick_flow(self._bins([(105.0, 50, 900, 50, 50)]), [[105.0, 900.0, 400.0]], 104.0)
        self.assertEqual(r["primary"]["mechanism"], MECH_LONG_SURRENDER)
        self.assertEqual(r["primary"]["direction"], -1)
        self.assertEqual(r["primary"]["strength"], "strong")

    def test_long_absorbed_when_open_long_with_cover(self):
        # 多头带 105、现价 100 在带下方：开多主导但卖平多同步放大（≥60%）＝多头进攻被吸收（强偏空）
        r = compute_tick_flow(self._bins([(105.0, 50, 500, 700, 50)]), [[105.0, 900.0, 400.0]], 100.0)
        self.assertEqual(r["primary"]["mechanism"], MECH_LONG_ABSORBED)
        self.assertEqual(r["primary"]["direction"], -1)
        self.assertEqual(r["primary"]["strength"], "strong")

    def test_no_tick_or_no_zones_returns_none(self):
        self.assertIsNone(compute_tick_flow([], [[95.0, 800.0, -300.0]], 96.0))
        self.assertIsNone(compute_tick_flow(self._bins([(95.0, 800, 0, 0, 0)]), [], 96.0))

    def test_key_levels_tick_overrides_classification(self):
        profile = {"zones": [[100.0, 500.0, -300.0], [95.0, 400.0, -200.0]]}
        # 上方空头带买平空主导 → 压力正在消化，不列阻力
        kl = _key_levels(profile, PT_OVERHEAD, AC_EXIT, -1, 98.0, {"available": True, "bands": [
            {"price": 100.0, "mechanism": MECH_SHORT_PROFIT_COVER, "direction": 1},
        ]})
        self.assertNotIn(100.0, kl["resistances"])
        # 上方带卖平多主导 → 抛压被证实，列阻力
        kl = _key_levels(profile, PT_OVERHEAD, AC_EXIT, 1, 98.0, {"available": True, "bands": [
            {"price": 100.0, "mechanism": MECH_BREAKEVEN_EXIT, "direction": -1},
        ]})
        self.assertIn(100.0, kl["resistances"])
        # 下方带进攻被吸收 → 列支撑
        kl = _key_levels(profile, PT_BREAKOUT, AC_LIBERATE, 1, 98.0, {"available": True, "bands": [
            {"price": 95.0, "mechanism": MECH_ABSORBED, "direction": 1},
        ]})
        self.assertIn(95.0, kl["supports"])

    def test_key_levels_long_mirror_forces_resistance(self):
        profile = {"zones": [[105.0, 900.0, 400.0]]}
        for mech in (MECH_LONG_SURRENDER, MECH_LONG_ABSORBED):
            with self.subTest(mechanism=mech):
                kl = _key_levels(profile, PT_OVERHEAD, AC_EXIT, -1, 100.0,
                                 {"available": True, "bands": [{"price": 105.0, "mechanism": mech, "direction": -1}]})
                self.assertIn(105.0, kl["resistances"])
                self.assertNotIn(105.0, kl["supports"])


class DeterministicSignalTests(unittest.TestCase):
    """持仓结构确定性信号：strong 机制直达、信号字段、tick 新鲜度闸门。"""

    def test_tick_is_fresh(self):
        from app.services.pos_structure import tick_is_fresh

        now = 1_700_000_000_000.0
        self.assertTrue(tick_is_fresh(now - 3600_000, now_ms=now))      # 1 小时内新鲜
        self.assertFalse(tick_is_fresh(now - 5 * 3600_000, now_ms=now))  # 5 小时前陈旧
        self.assertTrue(tick_is_fresh(now + 4 * 60_000, now_ms=now))     # 未来 4 分钟容忍
        self.assertFalse(tick_is_fresh(now + 10 * 60_000, now_ms=now))   # 未来 10 分钟拒绝
        for bad in (None, 0, -1, "abc", float("nan")):
            self.assertFalse(tick_is_fresh(bad, now_ms=now))

    def test_strong_mech_directs_tier_and_raises_certainty(self):
        """tick strong 机制覆盖 K 线口径的弱/中结论，直达 strong 并输出信号字段。"""
        from unittest import mock
        from app.services.pos_structure import MECH_LABEL

        s = make_series("shortbuild")  # K 线口径偏空（medium）
        base = analyze_single(s, s["close"][-1], atr=40, interval="1h")
        fake = {
            "available": True,
            "bands": [],
            "primary": {
                "mechanism": MECH_SHORT_SURRENDER,
                "strength": "strong",
                "direction": 1,
                "evidence": "空头认输回补",
            },
        }
        with mock.patch("app.services.pos_structure.compute_tick_flow", return_value=fake):
            r = analyze_single(s, s["close"][-1], atr=40, interval="1h")

        self.assertEqual(r["direction"], 1)          # 覆盖 K 线的 -1
        self.assertEqual(r["tier"], "strong")
        self.assertEqual(r["signalMechanism"], MECH_SHORT_SURRENDER)
        self.assertEqual(r["signalLabel"], MECH_LABEL[MECH_SHORT_SURRENDER])
        self.assertGreaterEqual(r["certainty"], 60)
        self.assertGreater(r["certainty"], base["certainty"])
        self.assertTrue(any("确定性信号" in e for e in r["evidence"]))

    def test_non_strong_mech_keeps_no_signal(self):
        from unittest import mock

        s = make_series("build")
        fake = {"available": True, "bands": [], "primary": {
            "mechanism": MECH_STOP_CLEAR, "strength": "medium", "direction": 1,
        }}
        with mock.patch("app.services.pos_structure.compute_tick_flow", return_value=fake):
            r = analyze_single(s, s["close"][-1], atr=40, interval="1h")
        self.assertEqual(r["signalMechanism"], "")
        self.assertEqual(r["signalLabel"], "")
        self.assertNotEqual(r["tier"], "strong")

    def test_combine_dual_propagates_and_clears_signal(self):
        from unittest import mock

        s = make_series("shortbuild")

        def strong_result(mech, direction):
            fake = {"available": True, "bands": [], "primary": {
                "mechanism": mech, "strength": "strong", "direction": direction,
            }}
            with mock.patch("app.services.pos_structure.compute_tick_flow", return_value=fake):
                return analyze_single(s, s["close"][-1], atr=40, interval="1h")

        # 双周期同一强机制：信号透传
        a = strong_result(MECH_SHORT_SURRENDER, 1)
        b = strong_result(MECH_SHORT_SURRENDER, 1)
        d = combine_dual(a, b)
        self.assertEqual(d["signalMechanism"], MECH_SHORT_SURRENDER)

        # 双周期强机制方向相反 → conflict → 信号清空
        x = strong_result(MECH_SHORT_SURRENDER, 1)
        y = strong_result(MECH_LONG_SURRENDER, -1)
        d = combine_dual(x, y)
        self.assertTrue(d["conflict"])
        self.assertEqual(d["signalMechanism"], "")
        self.assertEqual(d["signalLabel"], "")

if __name__ == "__main__":
    unittest.main()
