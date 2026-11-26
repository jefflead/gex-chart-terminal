import math
import unittest

import main


class SeatStrengthTests(unittest.TestCase):
    def test_strength_is_normalized_by_group_gross_position(self):
        self.assertEqual(main._seat_group_strength({"long": 120, "short": 80}), 20.0)
        self.assertEqual(main._seat_group_strength({"long": 25, "short": 75}), -50.0)

    def test_empty_group_has_no_signal(self):
        self.assertTrue(math.isnan(main._seat_group_strength({"long": 0, "short": 0})))

    def test_retail_and_institution_brokers_are_classified(self):
        retail = main._normalize_ranking_broker("\u4e0a\u6d77\u4e1c\u65b9\u8d22\u5bcc\u671f\u8d27\u6709\u9650\u516c\u53f8")
        institution = main._normalize_ranking_broker("\u4e2d\u4fe1\u5efa\u6295\u671f\u8d27\u6709\u9650\u516c\u53f8")
        mixed = main._normalize_ranking_broker("\u65b0\u6e56\u671f\u8d27\u80a1\u4efd\u6709\u9650\u516c\u53f8")
        self.assertEqual(main._SEAT_GROUP_BY_BROKER[retail], "family")
        self.assertEqual(main._SEAT_GROUP_BY_BROKER[institution], "institution")
        self.assertNotIn(mixed, main._SEAT_GROUP_BY_BROKER)


if __name__ == "__main__":
    unittest.main()