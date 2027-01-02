"""free_lanes 2.12: ECONOMICS rows served from justhodl-surprise-index's econ-calendar files (no network)."""
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import free_lanes as FL  # noqa: E402


class Body:
    def __init__(self, b):
        self.b = b

    def read(self):
        return self.b


class S3:
    def __init__(self, docs):
        self.docs = docs

    def get_object(self, Bucket, Key):
        if Key not in self.docs:
            raise KeyError(Key)
        return {"Body": Body(json.dumps(self.docs[Key]).encode()), "ETag": "x"}


class T(unittest.TestCase):
    def setUp(self):
        FL._ECS.update({"t": 1e18, "ids": {"ECONOMICS:TWBOT"}})

    def test_known_and_served(self):
        doc = {"id": "ECONOMICS:TWBOT", "name": "Taiwan Balance of Trade", "source": "FMP banked", "event": "TW: Balance of Trade",
               "why": "latest release equals TradingView's figure", "obs": [["2026-0%d-09" % m, 1e10 + m] for m in range(1, 7)]}
        s3 = S3({FL.EC_ROOT + "ECONOMICS__TWBOT.json": doc})
        self.assertTrue(FL._ec_known("economics:twbot"))
        self.assertFalse(FL._ec_known("ECONOMICS:XXOTHER"))
        out = FL.econ_calendar(s3, "b", "ECONOMICS:TWBOT")
        self.assertEqual(len(out["ohlc"]), 6)
        self.assertEqual(out["ohlc"][-1][4], 1e10 + 6)
        self.assertEqual(out["name"], "Taiwan Balance of Trade")
        self.assertEqual(out["provider"], "FMP")

    def test_too_short_or_missing(self):
        s3 = S3({FL.EC_ROOT + "ECONOMICS__TWBOT.json": {"obs": [["2026-01-01", 1]]}})
        self.assertIsNone(FL.econ_calendar(s3, "b", "ECONOMICS:TWBOT"))
        self.assertIsNone(FL.econ_calendar(S3({}), "b", "ECONOMICS:TWBOT"))
        self.assertIsNone(FL.econ_calendar(S3({}), "b", "INDEX:SPX"))


if __name__ == "__main__":
    unittest.main()
