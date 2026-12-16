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

B._KEY["v"] = ""          # tests never reach Parameter Store or Nasdaq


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


def fake_export(table, params, wait_s=900):
    if table == "ACTIONS":
        return iter([{"date": "2001-03-01", "action": "split", "ticker": "AAPL", "value": "2"}])
    if table == "SF1":
        y = params["calendardate.gte"][:4]
        return iter([{"dimension": params["dimension"], "ticker": t, "calendardate": "%s-12-31" % y,
                      "datekey": "%s-02-01" % (int(y) + 1), "revenue": "7"} for t in ("MSFT", "GONE")])
    day = params["date.gte"]
    t = {"SEP": "GONE", "SFP": "SPY", "DAILY": "AAPL"}[table]
    return iter([{"date": day, "ticker": t, "open": 1, "high": 2, "low": 0.5, "close": 1.25, "volume": 3,
                  "closeadj": 1.25, "closeunadj": 1.25, "marketcap": 9}])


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
        self.assertEqual(sorted(s3.o), ["data/sharadar.json", "sharadar-bank/_state.json"])
        self.assertEqual(s3.doc("data/sharadar.json")["access"], "sample")

    def test_paid_run(self):
        s3 = FakeS3()
        with patch.object(B, "access", return_value="paid"), patch.object(B, "query", side_effect=fake_query), \
                patch.object(B, "export_rows", side_effect=fake_export):
            out = E.run(NOW, s3)
        for k in s3.o:
            self.assertTrue(k.startswith("sharadar-bank/") or k == "data/sharadar.json", k)
        pub = json.dumps(s3.doc("data/sharadar.json"))
        self.assertNotIn("4000000", pub)
        self.assertNotIn("1.5", pub)
        self.assertEqual(s3.doc("sharadar-bank/sep/d/2026/2026-12-15.json.gz")["AAPL"][3], 1.5)
        self.assertEqual(s3.doc("sharadar-bank/daily/d/2026/2026-12-15.json.gz")["AAPL"][0], 4000000)
        self.assertEqual(len(s3.doc("sharadar-bank/dead/GONE.json.gz")["bars"]), 29 * 4 + 2)   # daily step 2 + history 116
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
        with patch.object(B, "access", return_value="paid"), patch.object(B, "query", side_effect=fake_query), \
                patch.object(B, "export_rows", side_effect=fake_export) as ex:
            out2 = E.run(NOW, s3)
        ex.assert_not_called()                                   # history already loaded: no more bulk exports
        self.assertEqual(out2["steps"]["backfill"], {"done_at": s3.doc("sharadar-bank/_state.json")["backfill"]["done_at"]})
        self.assertEqual(out2["steps"]["dead"]["banked_now"], 0)
        self.assertEqual([x[2] for x in s3.doc("sharadar-bank/actions.json.gz")["rows"]], ["AAPL", "GONE"])   # history merged in, recent kept


    def test_key_check_status_only(self):
        for res, want, locked in (((200, b'{"datatable":{"data":[["2026-12-15","AAPL",0.1,2]]}}'), "open", False),
                                  ((429, b'{"quandl_error":{"message":"...account has temporarily been disabled"}}'),
                                   "account locked", True),
                                  ((403, b"{}"), "not in the subscription", False)):
            st = {}
            with patch.object(B, "key", return_value="k"), patch.object(B, "_get", return_value=res):
                kc = E.key_check(st, "paid" if want == "open" else "none", NOW)
            self.assertEqual((kc["retail_tracker"], kc["account_locked"]), (want, locked))
            self.assertNotIn("AAPL", json.dumps(st))             # status only, never a figure
            self.assertEqual("retail_tracker" in st["key_first_open"], want == "open")
            self.assertEqual("sharadar" in st["key_first_open"], want == "open")

    def test_history_loads_by_itself(self):
        s3 = FakeS3()
        with patch.object(B, "access", return_value="paid"), patch.object(B, "query", side_effect=fake_query), \
                patch.object(B, "export_rows", side_effect=fake_export):
            out = E.run(NOW, s3)
        bf = s3.doc("sharadar-bank/_state.json")["backfill"]
        self.assertEqual(out["steps"]["backfill"]["pieces_left"], 0)
        self.assertTrue(bf["done_at"])
        self.assertEqual(bf["sep_years"], list(range(1998, 2027)))           # same marks ops 8002 reads
        self.assertTrue(bf["sf1_arq"] and bf["sf1_ary"])
        self.assertEqual(bf["sep_quarters"], {})
        self.assertEqual(s3.doc("sharadar-bank/sep/d/1998/1998-07-01.json.gz")["GONE"][3], 1.25)
        self.assertEqual(s3.doc("sharadar-bank/daily/d/2005/2005-10-01.json.gz")["AAPL"][0], 9)
        self.assertEqual(len(s3.doc("sharadar-bank/dead/GONE.json.gz")["bars"]), 29 * 4 + 2)
        self.assertEqual(sorted(s3.doc("sharadar-bank/sf1/t/MSFT.json.gz")["years"])[0], "1998-12-31")
        pub = s3.doc("data/sharadar.json")
        self.assertNotIn("1.25", json.dumps(pub))
        self.assertTrue(pub["backfill"]["done_at"])
        for k in s3.o:
            self.assertTrue(k.startswith("sharadar-bank/") or k == "data/sharadar.json", k)

    def test_history_piece_at_a_time(self):
        s3 = FakeS3()
        clock = [1000.0]

        def tick():
            clock[0] += 25.0                                      # every look at the clock costs 25 s
            return clock[0]
        with patch.object(B, "access", return_value="paid"), patch.object(B, "query", side_effect=fake_query), \
                patch.object(B, "export_rows", side_effect=fake_export), patch.object(E.time, "time", side_effect=tick):
            out = E.run(NOW, s3)
        bk = out["steps"]["backfill"]
        self.assertGreater(bk["pieces_now"], 0)
        self.assertGreater(bk["pieces_left"], 300)
        bf = s3.doc("sharadar-bank/_state.json")["backfill"]
        self.assertTrue(bf["reference"])
        self.assertNotIn("done_at", bf)
        # newest year first, and a fresh run picks up where this one stopped
        self.assertIn(2026, bf.get("sf1_arq_years") or [])
        self.assertNotIn(1998, bf.get("sf1_arq_years") or [])
        with patch.object(B, "access", return_value="paid"), patch.object(B, "query", side_effect=fake_query), \
                patch.object(B, "export_rows", side_effect=fake_export):
            out2 = E.run(NOW, s3)
        self.assertEqual(out2["steps"]["backfill"]["pieces_left"], 0)
        self.assertEqual(out2["steps"]["backfill"]["pieces_now"], bk["pieces_left"])

    def test_export_not_ready_keeps_progress(self):
        s3 = FakeS3()
        calls = []

        def flaky(table, params, wait_s=900):
            calls.append(table)
            if len(calls) > 3:
                raise RuntimeError("SEP export not ready after 300s")
            return fake_export(table, params, wait_s)
        with patch.object(B, "access", return_value="paid"), patch.object(B, "query", side_effect=fake_query), \
                patch.object(B, "export_rows", side_effect=flaky):
            out = E.run(NOW, s3)
        self.assertIn("not ready", out["steps"]["backfill"]["error"])
        bf = s3.doc("sharadar-bank/_state.json")["backfill"]
        self.assertTrue(bf["reference"])
        self.assertEqual(bf["sf1_arq_years"], [2026])                    # finished pieces are kept
        self.assertNotIn("done_at", bf)
        self.assertIn("not ready", s3.doc("data/sharadar.json")["errors"]["backfill"])


if __name__ == "__main__":
    unittest.main(verbosity=1)
