"""free_lanes 2.7: a Yahoo alias marked "accum" keeps each day's value (Yahoo gives only today's for many index codes)."""
import time
from datetime import timedelta
import unittest
from unittest.mock import patch

import free_lanes
from test_free_lanes_fred import FakeS3


class Accum(unittest.TestCase):
    def setUp(self):
        free_lanes._AM.update({"t": time.time(), "map": {
            "FTSE:F4GEM": {"kind": "yahoo", "symbol": "F4GEM.FGI", "accum": True, "name": "FTSE4Good Emerging Index"},
            "FTSE:PLAIN": {"kind": "yahoo", "symbol": "PLAIN.FGI", "name": "plain"}}})

    def test_grows_day_by_day(self):
        s3 = FakeS3()
        with patch.object(free_lanes, "_alias_fetch", return_value=[["2026-12-18", 1, 1, 1, 100.0, 0]]):
            out = free_lanes.alias_lane(s3, "b", "FTSE:F4GEM")
        self.assertEqual(len(out["ohlc"]), 1)
        self.assertIn("kept day by day since 2026-12-18", str(out))
        key = free_lanes.ROOT + "alias/FTSE__F4GEM.json.gz"
        raw, mod = s3.store[key]
        s3.store[key] = (raw, mod - timedelta(hours=7))
        with patch.object(free_lanes, "_alias_fetch", return_value=[["2026-12-19", 1, 1, 1, 101.0, 0]]):
            out = free_lanes.alias_lane(s3, "b", "FTSE:F4GEM")
        self.assertEqual([r[0] for r in out["ohlc"]], ["2026-12-18", "2026-12-19"])

    def test_plain_needs_eight(self):
        s3 = FakeS3()
        with patch.object(free_lanes, "_alias_fetch", return_value=[["2026-12-18", 1, 1, 1, 100.0, 0]]):
            self.assertIsNone(free_lanes.alias_lane(s3, "b", "FTSE:PLAIN"))


if __name__ == "__main__":
    unittest.main()
