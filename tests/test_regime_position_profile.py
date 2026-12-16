import sys as _sys
from pathlib import Path as _Path

_PROJECT_ROOT = _Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in _sys.path:
    _sys.path.insert(0, str(_PROJECT_ROOT))

import unittest

from app.services.posavg import compute_position_profile
from app.services.regime import _gex_regime_prompt


def _synthetic_series():
    """16 根 K：价格 100~104 循环，ΔOI 集中在 102 附近，成交量足够大。"""
    t, o, h, l, c, v, oi = [], [], [], [], [], [], []
    cur_oi = 10000.0
    for i in range(16):
        close = 100.0 + (i % 5)
        t.append(i * 3600 * 1000)
        o.append(close - 0.2)
        h.append(close + 0.5)
        l.append(close - 0.5)
        c.append(close)
        v.append(1000.0)
        cur_oi += 100.0 if close == 102 else 10.0
        oi.append(cur_oi)
    return {
        "t_ms": t, "open": o, "high": h, "low": l,
        "close": c, "volume": v, "open_interest": oi,
    }


class PositionProfileTests(unittest.TestCase):
    def test_digest_shape_and_dense_zone(self):
        prof = compute_position_profile(_synthetic_series(), 3600, 102.0)
        self.assertIsNotNone(prof)
        self.assertEqual(prof["source"], "bars")
        self.assertEqual(len(prof["px"]), 16)
        self.assertEqual(len(prof["gross"]), 16)
        self.assertEqual(len(prof["net"]), 16)
        self.assertEqual(len(prof["recent"]), 16)
        self.assertGreater(prof["totalGross"], 0)
        self.assertEqual(prof["grossAbove"] + prof["grossBelow"], prof["totalGross"])
        self.assertTrue(0 <= prof["top3Share"] <= 100)
        self.assertTrue(prof["zones"])
        # 最厚桶/密集带应落在 ΔOI 集中加入的 102 附近
        self.assertLess(abs(prof["zones"][0][0] - 102.0), 1.0)

    def test_prompt_renders_distribution(self):
        prof = compute_position_profile(_synthetic_series(), 3600, 102.0)
        payload = {
            "position": {"price": 102.0, "longAvg": 101.5, "shortAvg": 101.0, "peak": 102.0},
            "positionProfile": prof,
        }
        text = _gex_regime_prompt(payload, {}, None, "1h", brief=True)
        self.assertIn("分布明细", text)
        self.assertIn("总量gross", text)
        self.assertIn("净额net", text)
        self.assertIn("密集带", text)
        self.assertIn("不是成交量POC", text)
        self.assertIn("resistances", text)  # brief schema 未被破坏

    def test_prompt_renders_tick_split_evidence(self):
        prof = compute_position_profile(_synthetic_series(), 3600, 102.0)
        zpx = prof["zones"][0][0]
        payload = {
            "position": {"price": zpx - 1.0, "longAvg": 101.5, "shortAvg": 101.0, "peak": zpx},
            "positionProfile": prof,
            "tickSplit": [
                {"price": zpx, "openLong": 10, "openShort": 10, "closeBuy": 800, "closeSell": 20},
            ],
        }
        text = _gex_regime_prompt(payload, {}, None, "1h", brief=True)
        self.assertIn("逐笔开平分解", text)
        self.assertIn("买平空", text)
        self.assertIn("卖平多", text)
        self.assertIn("主证据带", text)
        self.assertIn("机制=", text)
        # 框架正文已加入 tick 优先规则
        self.assertIn("【tick 证据优先】", text)
        self.assertIn("【有 tick 机制时按此取舍", text)
        self.assertIn("反向区域判定顺序", text)
        # 多头镜像强反向机制同样进入提示词
        self.assertIn("多头认输", text)
        self.assertIn("多头进攻被吸收", text)
        self.assertIn("强偏空", text)

    def test_prompt_without_tick_split_unchanged(self):
        payload = {"position": {"price": 102.0}}
        text = _gex_regime_prompt(payload, {}, None, "1h", brief=True)
        self.assertNotIn("逐笔开平分解（tick 口径", text)

    def test_gex_with_tick_split_respects_incoming(self):
        from app.api.gex import _with_tick_split
        payload = {"tickSplit": [{"price": 1.0}]}
        self.assertIs(_with_tick_split(payload, "X"), payload)

    def test_prompt_without_profile_unchanged(self):
        payload = {"position": {"price": 102.0, "peak": 102.0}}
        text = _gex_regime_prompt(payload, {}, None, "1h", brief=True)
        self.assertNotIn("分布明细", text)

    def test_prompt_keeps_16_bars_and_16_oi_change_rows(self):
        bars = [{"date": f"12-{i:02d}", "close": 100 + i, "chg": 1.0,
                 "oi": 1000 + i, "dOI": i, "nature": "价涨仓增(多头加仓)"} for i in range(20)]
        oi_change = [{"date": f"12-{i:02d}", "dOI": i, "nature": "多头增仓"} for i in range(20)]
        text = _gex_regime_prompt(
            {"position": {"price": 120.0}, "bars": bars, "oiChange": oi_change},
            {}, None, "1h", brief=True,
        )
        # 20 根输入只保留最后 16 根：12-04..12-19
        self.assertIn("近 16 根K线", text)
        self.assertIn("12-04", text)
        self.assertNotIn("12-03 /", text)
        # 16 行数据各含一次「净仓差」，末尾解释句另含一次 → 共 17 次
        self.assertEqual(text.count(" / 净仓差 "), 16)
        self.assertEqual(text.count("净仓差"), 17)
        self.assertIn("位置性质研判框架", text)
        self.assertIn("套牢抛压区", text)
        self.assertIn("多头建阵地", text)
        self.assertIn("已突破全部多单", text)

    def test_brief_does_not_ask_for_detail_explanation(self):
        text = _gex_regime_prompt({"position": {"price": 100.0}}, {}, None, "1h", brief=True)
        self.assertNotIn("在 detail 说明理由", text)
        self.assertIn("在 sub 或 keyLevels 中简要说明取舍", text)

    def test_framework_filters_supports_resistances(self):
        text = _gex_regime_prompt({"position": {"price": 100.0}}, {}, None, "1h", brief=True)
        self.assertIn("第四步·把框架结论落到关键价位", text)
        self.assertIn("不要把所有密集带机械地按", text)
        self.assertIn("阻力已削弱，不要列入", text)
        self.assertIn("支撑已失效，不要列入", text)
        self.assertIn("经框架判定为有效阻力的价位", text)
        self.assertIn("经框架判定为有效支撑的价位", text)
        self.assertIn("只填经框架第四步判定为「有效」的价位", text)

    def test_detail_schema_uses_framework(self):
        text = _gex_regime_prompt({"position": {"price": 100.0}}, {}, None, "1h", brief=False)
        self.assertIn("按位置性质研判框架分三段", text)
        self.assertIn("在 detail 中逐个说明取舍理由", text)
        self.assertNotIn("在 sub 或 keyLevels 中简要说明", text)


if __name__ == "__main__":
    unittest.main()
