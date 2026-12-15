"""justhodl-sharadar-bank: the private bank stays private, point-in-time reads have no look-ahead, and a key that
does not open this month's prices banks nothing."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
sys.path.insert(0, str(HERE.parents[3] / "aws" / "shared"))
import sharadar_bank as B  # noqa: E402
import sharadar_pit as PIT  # noqa: E402
import lambda_function as E  # noqa: E402


class Body:
    def __init__(self, b):
        self.b = b

    def read(self):
        return self.b


class FakeS3:
    def __init__(self):
        self.o = {}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        return {"Body": Body(self.o[Key])}

    def doc(self, k):
        raw = self.o[k]
        return json.loads(gzip.decompress(raw) if k.endswith(".gz") else raw)


NOW = datetime(2026, 12, 16, 11, 40, tzinfo=timezone.utc)


def fake_query(table, params, per_page=10000, max_pages=200):
    if table == "TICKERS":
        return iter([{"table": "SEP", "ticker": "AAPL", "isdelisted": "N", "lastpricedate": "2026-12-15"},
                     {"table": "SEP", "ticker": "GONE", "isdelisted": "Y", "lastpricedate": "2026-11-20"},
                     {"table": "SFP", "ticker": "SPY", "isdelisted": "N"}])
    if table == "SP500":
        return iter([{"date": "2026-12-15", "action": "current", "ticker": "AAPL"},
                     {"date": "2026-12-15", "action": "current", "ticker": "NEWCO"},
                     {"date": "2026-11-01", "action": "added", "ticker": "NEWCO", "name": "New Co"},
                     {"date": "2026-11-01", "action": "removed", "ticker": "GONE", "name": "Gone Inc"}])
    if table == "ACTIONS":
        return iter([{"date": "2026-11-20", "action": "delisted", "ticker": "GONE", "name": "Gone Inc"}])
    if table in ("SEP", "SFP") and "ticker" in params:
        return iter([{"date": "2026-11-19", "ticker": "GONE", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 5,
                      "closeadj": 1}, {"date": "2026-11-20", "ticker": "GONE", "open": 1, "high": 1, "low": 0.5,
                                       "close": 0.6, "volume": 9, "closeadj": 0.6}])
    if table in ("SEP", "SFP"):
        t = "AAPL" if table == "SEP" else "SPY"
        return iter([{"date": "2026-12-%02d" % d, "ticker": t, "open": 1, "high": 2, "low": 0.5, "close": 1.5,
                      "volume": 100, "closeadj": 1.5, "closeunadj": 1.5} for d in (14, 15)])
    if table == "DAILY":
        return iter([{"date": "2026-12-15", "ticker": "AAPL", "marketcap": 4000000, "pe": 35.2}])
    if table == "SF1":
        if params.get("dimension") == "ARQ":
            return iter([{"dimension": "ARQ", "ticker": "AAPL", "calendardate": "2026-09-30", "datekey": "2026-10-30",
                          "revenue": "100"},
                         {"dimension": "ARQ", "ticker": "AAPL", "calendardate": "2026-06-30", "datekey": "2026-07-31",
                          "revenue": "90"}])
        return iter([])
    return iter([])


class Bank(unittest.TestCase):
    def test_private_prefix_enforced(self):
        with self.assertRaises(AssertionError):
            B.put_json(FakeS3(), "data/leak.json", {"x": 1})
        B.put_json(FakeS3(), "data/sharadar.json", {"x": 1}, public=True)

    def test_not_paid_banks_nothing(self):
        s3 = FakeS3()
        with patch.object(B, "access", return_value="sample"), patch.object(B, "query") as q:
            out = E.run(NOW, s3)
        q.assert_not_called()
        self.assertEqual(out["access"], "sample")
        self.assertEqual(sorted(s3.o), ["data/sharadar.json"])
        self.assertEqual(s3.doc("data/sharadar.json")["access"], "sample")

    def test_paid_run(self):
        s3 = FakeS3()
        with patch.object(B, "access", return_value="paid"), patch.object(B, "query", side_effect=fake_query):
            out = E.run(NOW, s3)
        for k in s3.o:
            self.assertTrue(k.startswith("sharadar-bank/") or k == "data/sharadar.json", k)
        pub = json.dumps(s3.doc("data/sharadar.json"))
        self.assertNotIn("4000000", pub)
        self.assertNotIn("1.5", pub)
        self.assertEqual(s3.doc("sharadar-bank/sep/d/2026/2026-12-15.json.gz")["AAPL"][3], 1.5)
        self.assertEqual(s3.doc("sharadar-bank/daily/d/2026/2026-12-15.json.gz")["AAPL"][0], 4000000)
        self.assertEqual(len(s3.doc("sharadar-bank/dead/GONE.json.gz")["bars"]), 2)
        self.assertEqual(out["steps"]["sep"]["last_day"], "2026-12-15")
        self.assertEqual(s3.doc("sharadar-bank/_state.json")["sep_last_day"], "2026-12-15")

        # point in time
        self.assertEqual(PIT.members_on("2026-12-15", s3), ["AAPL", "NEWCO"])
        PIT._CACHE.clear()
        self.assertEqual(PIT.members_on("2026-10-15", s3), ["AAPL", "GONE"])
        self.assertEqual(PIT.prices_on("2026-12-14", "sep", s3)["AAPL"]["close"], 1.5)
        self.assertEqual(PIT.financials_known("AAPL", "2026-10-29", s3)["calendardate"], "2026-06-30")
        self.assertEqual(PIT.financials_known("AAPL", "2026-10-30", s3)["revenue"], 100)
        self.assertIsNone(PIT.financials_known("AAPL", "2026-07-01", s3))
        self.assertEqual(PIT.dead_bars("GONE", s3)[-1][4], 0.6)

        # a second run merges, it does not re-bank dead names
        with patch.object(B, "access", return_value="paid"), patch.object(B, "query", side_effect=fake_query):
            out2 = E.run(NOW, s3)
        self.assertEqual(out2["steps"]["dead"]["banked_now"], 0)
        self.assertEqual(s3.doc("sharadar-bank/actions.json.gz")["rows"][0][2], "GONE")


if __name__ == "__main__":
    unittest.main(verbosity=1)
