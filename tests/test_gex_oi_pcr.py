import sys as _sys
from pathlib import Path as _Path
_PROJECT_ROOT = _Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in _sys.path:
    _sys.path.insert(0, str(_PROJECT_ROOT))

import math
import unittest
from types import SimpleNamespace

from gex_core import _compute_oi_pcr


class OiPcrTests(unittest.TestCase):
    def test_sums_all_valid_call_and_put_open_interest(self):
        quotes = {
            "call-1": SimpleNamespace(option_class="CALL", open_interest=100),
            "call-2": SimpleNamespace(option_class="CALL", open_interest=50),
            "put-1": SimpleNamespace(option_class="PUT", open_interest=225),
            "invalid-nan": SimpleNamespace(option_class="PUT", open_interest=math.nan),
            "invalid-side": SimpleNamespace(option_class="FUTURE", open_interest=999),
        }

        result = _compute_oi_pcr(quotes)

        self.assertEqual(result["call_open_interest"], 150.0)
        self.assertEqual(result["put_open_interest"], 225.0)
        self.assertEqual(result["contract_count"], 3)
        self.assertEqual(result["value"], 1.5)

    def test_returns_none_when_call_open_interest_is_zero(self):
        quotes = [
            SimpleNamespace(option_class="CALL", open_interest=0),
            SimpleNamespace(option_class="PUT", open_interest=20),
        ]

        result = _compute_oi_pcr(quotes)

        self.assertIsNone(result["value"])
        self.assertEqual(result["contract_count"], 2)

    def test_ignores_missing_and_negative_open_interest(self):
        quotes = [
            SimpleNamespace(option_class="CALL", open_interest=10),
            SimpleNamespace(option_class="PUT", open_interest=-1),
            SimpleNamespace(option_class="PUT"),
        ]

        result = _compute_oi_pcr(quotes)

        self.assertEqual(result["call_open_interest"], 10.0)
        self.assertEqual(result["put_open_interest"], 0.0)
        self.assertEqual(result["contract_count"], 1)
        self.assertEqual(result["value"], 0.0)


if __name__ == "__main__":
    unittest.main()
