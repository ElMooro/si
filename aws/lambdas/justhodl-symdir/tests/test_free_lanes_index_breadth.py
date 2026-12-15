"""free_lanes 1.5: INDEX:<code><window> from justhodl-index-breadth's files, and MMTH's lagged copies MNTH/MOTH/MPTH."""
import json
import time
import unittest
from datetime import date, datetime, timedelta, timezone

import free_lanes


class FakeS3:
    def __init__(self):
        self.store = {}

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError(Key)
        raw, mod = self.store[Key]

        class B:
            def read(self_inner):
                return raw
        return {"Body": B(), "LastModified": mod}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = (Body, datetime.now(timezone.utc))

    def put(self, key, doc):
        self.store[key] = (json.dumps(doc).encode(), datetime.now(timezone.utc))


def sessions(n):
    out, d = [], date(2026, 9, 1)
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


class IndexBreadthLane(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        self.days = sessions(40)
        rows = [[d, 50.0 + i, 50.0 + i, 50.0 + i, 50.0 + i, 0] for i, d in enumerate(self.days)]
        self.s3.put("data/warm/free-lanes/index-breadth/INDEX__S5TH.json",
                    {"tv_symbol": "INDEX:S5TH", "name": "S&P 500 stocks above their 200-day average (JustHodl count)",
                     "members": 503, "source": "JustHodl count", "reason": "today's members applied back in time", "ohlc": rows})
        free_lanes._IBS.update({"t": time.time(), "ids": {"INDEX:S5TH"}})

    def tearDown(self):
        free_lanes._IBS.update({"t": 0.0, "ids": None})

    def test_written_id_served_with_label(self):
        self.assertTrue(free_lanes.handles("INDEX:S5TH"))
        out = free_lanes.bars(self.s3, "b", "index:s5th")
        self.assertEqual(out["ohlc"][-1], [self.days[-1], 89.0, 89.0, 89.0, 89.0, 0])
        self.assertEqual(out["members"], 503)
        self.assertIn("today's members", out["reason"])
        self.assertEqual(out["lane"], "free-lanes.v1.5")

    def test_unwritten_or_odd_ids_not_claimed(self):
        self.assertFalse(free_lanes.handles("INDEX:S5XX"))
        self.assertFalse(free_lanes.handles("INDEX:NDTH"))          # engine never wrote it
        self.assertIsNone(free_lanes.bars(self.s3, "b", "INDEX:NDTH"))
        self.assertIsNone(free_lanes._ib_key("INDEX:../TH"))

    def test_mmth_lags(self):
        self.s3.put(free_lanes.INTERNALS, {"series": {"PCT_ABOVE_200DMA": {d: float(i) for i, d in enumerate(self.days)}}})
        self.assertTrue(free_lanes.handles("INDEX:MOTH"))
        one = free_lanes.bars(self.s3, "b", "INDEX:MNTH")
        week = free_lanes.bars(self.s3, "b", "INDEX:MOTH")
        month = free_lanes.bars(self.s3, "b", "INDEX:MPTH")
        self.assertEqual(one["ohlc"][-1][:2], [self.days[-1], 38.0])
        self.assertEqual(week["ohlc"][-1][:2], [self.days[-1], 34.0])
        self.assertEqual(month["ohlc"][0][:2], [self.days[21], 0.0])
        self.assertIn("one month earlier", month["name"])


if __name__ == "__main__":
    unittest.main()
