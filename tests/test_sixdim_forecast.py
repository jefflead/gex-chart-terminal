"""研报预测区间提取（三维分析基本面维度）的单元测试。"""
import unittest

import sixdim_llm


class CleanRangeTests(unittest.TestCase):
    def test_list_and_dict_and_string(self):
        self.assertEqual(sixdim_llm._clean_range([2900, 3100]), [2900.0, 3100.0])
        self.assertEqual(sixdim_llm._clean_range({"low": 2950, "high": 3150}), [2950.0, 3150.0])
        self.assertEqual(sixdim_llm._clean_range("2900-3100"), [2900.0, 3100.0])
        self.assertEqual(sixdim_llm._clean_range("2900~3100"), [2900.0, 3100.0])
        self.assertEqual(sixdim_llm._clean_range("2950至3150"), [2950.0, 3150.0])

    def test_reversed_is_normalized(self):
        self.assertEqual(sixdim_llm._clean_range([3100, 2900]), [2900.0, 3100.0])

    def test_invalid_returns_none(self):
        for bad in (None, "偏弱震荡", [0, 100], [100, 100], [100, 10000], "2900"):
            self.assertIsNone(sixdim_llm._clean_range(bad), f"expected None for {bad!r}")


class SourceAndForecastTests(unittest.TestCase):
    def test_sources_keep_range_only_when_valid(self):
        srcs = sixdim_llm._clean_sources([
            {"firm": "南华期货", "title": "运行区间2900-3100", "date": "2026-12-17", "range": [2900, 3100]},
            {"firm": "兴业期货", "title": "偏空", "date": "2026-12-17"},
            {"firm": "光大期货", "title": "区间", "range": "3100-3200"},
            {"firm": "模型瞎编", "title": "x", "range": [0, 0]},
        ])
        self.assertEqual(len(srcs), 4)
        self.assertEqual(srcs[0]["range"], [2900.0, 3100.0])
        self.assertNotIn("range", srcs[1])
        self.assertEqual(srcs[2]["range"], [3100.0, 3200.0])
        self.assertNotIn("range", srcs[3])

    def test_forecast_aggregates_firms_or_none(self):
        fc = sixdim_llm._clean_forecast([
            {"firm": "南华期货", "range": [2900, 3100]},
            {"firm": "光大期货", "range": [3100, 3200]},
        ])
        self.assertEqual(fc["low"], 2900.0)
        self.assertEqual(fc["high"], 3200.0)
        self.assertEqual(fc["firms"], ["南华期货", "光大期货"])
        self.assertIsNone(sixdim_llm._clean_forecast([{"firm": "兴业期货", "title": "偏空"}]))

    def test_merge_dims_carries_forecast(self):
        rule = {
            "fundamental": {"score": 0.0, "available": True, "label": "中性"},
            "inventory": {"score": 0.0, "available": True},
            "term_structure": {"score": 0.0, "available": True},
        }
        llm = {
            "dims": {
                "fundamental": {
                    "score": 0.5,
                    "evidence": "研报偏多",
                    "sources": [{"firm": "南华期货", "title": "区间", "range": [2900, 3100]}],
                    "price_forecast": {"low": 2900, "high": 3100, "basis": "南华期货"},
                }
            },
            "summary": "ok",
        }
        merged = sixdim_llm.merge_dims(rule, llm)
        fund = merged["fundamental"]
        self.assertEqual(fund["score"], 0.5)
        self.assertEqual(fund["price_forecast"], {"low": 2900.0, "high": 3100.0, "firms": ["南华期货"]})


if __name__ == "__main__":
    unittest.main()
