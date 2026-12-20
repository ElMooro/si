"""free_lanes 2.10: TradingView's other spellings of the exchange counts (NSH*/QSH*/NVL*, USI:ADV ...), volume ratios,
up minus down volume and the Arms index from four counts."""
import json
import time
import unittest
from datetime import datetime, timezone

import free_lanes
from test_free_lanes_fred import FakeS3

DAYS = ["2026-03-%02d" % i for i in range(1, 26)]
VALS = {"USI:ADVN.NY": 1500.0, "USI:DECL.NY": 1000.0, "USI:UPVOL.NY": 600.0, "USI:DNVOL.NY": 300.0,
        "USI:UPVOL.US": 5000.0, "USI:DNVOL.US": 2000.0}


class BreadthSynonyms(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        for tid, v in VALS.items():
            self.s3.store[free_lanes._ib_key(tid)] = (json.dumps({"ohlc": [[d, v, v, v, v, 0] for d in DAYS], "name": tid}).encode(),
                                                      datetime.now(timezone.utc))
        free_lanes._IBS.update({"t": time.time(), "ids": set(VALS)})

    def test_single_synonyms(self):
        for tid, want in (("INDEX:NSHU", 1500.0), ("INDEX:NSHD", 1000.0), ("INDEX:NVLU", 600.0), ("USI:ADV", 1500.0)):
            self.assertTrue(free_lanes.handles(tid), tid)
            self.assertEqual(free_lanes.bars(self.s3, "b", tid)["ohlc"][-1][4], want, tid)
        self.assertFalse(free_lanes.handles("INDEX:QSHU"))          # Nasdaq file not written: not claimed

    def test_ratios(self):
        self.assertAlmostEqual(free_lanes.bars(self.s3, "b", "INDEX:NSHR")["ohlc"][-1][4], 1.5)
        d = free_lanes.bars(self.s3, "b", "INDEX:AVRN")
        self.assertAlmostEqual(d["ohlc"][-1][4], 2.0)
        self.assertIn("up volume over down volume", d["name"])

    def test_difference_and_trin(self):
        self.assertTrue(free_lanes.handles("USI:ADVDECV.US"))
        d = free_lanes.bars(self.s3, "b", "USI:ADVDECV.US")
        self.assertAlmostEqual(d["ohlc"][-1][4], 3000.0)
        self.assertEqual(d["unit"], "shares")
        d = free_lanes.bars(self.s3, "b", "USI:TRIN.NY")
        self.assertAlmostEqual(d["ohlc"][-1][4], 0.75)
        self.assertIn("Arms", d["name"])


if __name__ == "__main__":
    unittest.main()
