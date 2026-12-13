import sys as _sys
from pathlib import Path as _Path
_PROJECT_ROOT = _Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in _sys.path:
    _sys.path.insert(0, str(_PROJECT_ROOT))

import unittest

import main


class EntrySignalScoreTests(unittest.TestCase):
    def test_confirmed_breakout_is_high_quality(self):
        result = main._score_wall_entry(
            "上穿",
            {"atmv_percentile": 82, "skew_percentile": 88},
            {"volume_ratio": 2.1, "momentum_pct": 1.2, "oi_change_pct": 0.8},
        )
        self.assertEqual(result["score"], 100)
        self.assertEqual(result["grade"], "强")
        self.assertEqual(result["side"], "做多")

    def test_direction_conflict_is_filtered(self):
        result = main._score_wall_entry(
            "上穿",
            {"atmv_percentile": 30, "skew_percentile": 50},
            {"volume_ratio": 0.5, "momentum_pct": -0.6, "oi_change_pct": 0.4},
        )
        self.assertLess(result["score"], main.GEX_ENTRY_MIN_SCORE)
        self.assertEqual(result["side"], "观望")

    def test_missing_optional_data_does_not_raise(self):
        result = main._score_wall_entry("触碰", {}, {})
        self.assertEqual(result["score"], 20)
        self.assertEqual(result["grade"], "弱")


if __name__ == "__main__":
    unittest.main()
