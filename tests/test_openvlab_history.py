import sys as _sys
from pathlib import Path as _Path
_PROJECT_ROOT = _Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in _sys.path:
    _sys.path.insert(0, str(_PROJECT_ROOT))

import unittest

import main


class OpenVLabHistoryResolutionTests(unittest.TestCase):
    def test_daily_resolution_uses_openvlab_daily_token(self):
        self.assertEqual(main._openvlab_source_resolution_param("1d"), "1D")
        self.assertEqual(main._openvlab_source_resolution_param("1D"), "1D")

    def test_intraday_resolution_remains_minutes(self):
        self.assertEqual(main._openvlab_source_resolution_param("60m"), "60")
        self.assertEqual(main._openvlab_source_resolution_param("4h"), "60")

    def test_daily_date_is_parsed_in_china_timezone(self):
        timestamp = main._parse_openvlab_time_to_epoch_sec("2026-08-10")
        self.assertEqual(timestamp, 1786291200)

    def test_intraday_datetime_still_parses(self):
        timestamp = main._parse_openvlab_time_to_epoch_sec("2026-08-10 09:30:00")
        self.assertEqual(timestamp, 1786325400)


if __name__ == "__main__":
    unittest.main()