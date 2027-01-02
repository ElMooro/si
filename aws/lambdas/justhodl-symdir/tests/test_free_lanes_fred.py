"""free_lanes 1.1 fred lane: only ids on the map; single series, FRED transforms, H.10 crosses."""
import gzip
import json
import time
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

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


def api(series):
    def fake(url, timeout=40):
        sid = url.split("series_id=")[1].split("&")[0]
        units = url.split("units=")[1].split("&")[0]
        obs = [{"date": d, "value": str(v)} for d, v in series[(sid, units)]] + [{"date": "2026-12-31", "value": "."}]
        return 200, json.dumps({"observations": obs}).encode()
    return fake


class FredLane(unittest.TestCase):
    def setUp(self):
        free_lanes._FN.update({"t": time.time(), "map": {
            "NASDAQ:BANK": {"terms": [["NASDAQBANK", 1, "lin"]], "name": "Nasdaq Bank"},
            "FX_IDC:CNYJPY": {"terms": [["DEXJPUS", 1, "lin"], ["DEXCHUS", -1, "lin"]], "name": "CNY in JPY"},
            "ECONOMICS:USNFP": {"terms": [["PAYEMS", 1, "chg"]]}}})

    def test_only_mapped_ids(self):
        self.assertTrue(free_lanes.handles("NASDAQ:BANK"))
        self.assertFalse(free_lanes.handles("NASDAQ:AAPL"))
        self.assertIsNone(free_lanes.bars(FakeS3(), "b", "NASDAQ:AAPL"))

    def test_csv_single_series_banked(self):
        csv = "observation_date,NASDAQBANK\n" + "\n".join("2026-12-%02d,%d.5" % (d, 100 + d) for d in range(1, 13)) + "\n2026-12-13,.\n"
        s3 = FakeS3()
        env = {}
        with patch.object(free_lanes.os, "environ", env), \
             patch.object(free_lanes, "_http", return_value=(200, csv.encode())) as h:
            out = free_lanes.bars(s3, "b", "NASDAQ:BANK")
            self.assertEqual(len(out["ohlc"]), 12)
            self.assertEqual(out["ohlc"][-1], ["2026-12-12", 112.5, 112.5, 112.5, 112.5, 0])
            self.assertEqual(out["provider"], "FRED")
            self.assertIn("fredgraph.csv?id=NASDAQBANK", h.call_args[0][0])
            free_lanes.bars(s3, "b", "NASDAQ:BANK")
            self.assertEqual(h.call_count, 1)
        json.loads(gzip.decompress(s3.store[free_lanes.ROOT + "fred/NASDAQBANK__lin.json.gz"][0]))

    def test_cross_and_transform(self):
        days = ["2026-11-%02d" % d for d in range(2, 14)]
        series = {("DEXJPUS", "lin"): [(d, 150.0) for d in days], ("DEXCHUS", "lin"): [(d, 7.5) for d in days[1:]],
                  ("PAYEMS", "chg"): [(d, 120.0) for d in days]}
        with patch.object(free_lanes.os, "environ", {"FRED_API_KEY": "k"}), \
             patch.object(free_lanes, "_http", side_effect=api(series)):
            out = free_lanes.bars(FakeS3(), "b", "FX_IDC:CNYJPY")
            self.assertEqual(len(out["ohlc"]), 11)
            self.assertAlmostEqual(out["ohlc"][0][4], 20.0)
            nfp = free_lanes.bars(FakeS3(), "b", "ECONOMICS:USNFP")
            self.assertIn("(chg)", nfp["source"])
            self.assertEqual(nfp["ohlc"][-1][4], 120.0)


if __name__ == "__main__":
    unittest.main()
