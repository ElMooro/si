"""justhodl-sharadar-bank: the private bank stays private, point-in-time reads have no look-ahead, and a key that
does not open this month's prices banks nothing."""
from datetime import date, datetime, timezone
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

import sharadar_api as SA  # noqa: E402

SA._KEY["v"] = ""         # tests never reach Parameter Store or Sharadar
sys.path.insert(0, str(HERE.parents[3] / "scripts"))
import sharadar_history as H  # noqa: E402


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

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k} for k in sorted(self.o) if k.startswith(Prefix)], "IsTruncated": False}

    def doc(self, k):
        raw = self.o[k]
        return json.loads(gzip.decompress(raw) if k.endswith(".gz") else raw)


NOW = datetime(2026, 12, 16, 11, 40, tzinfo=timezone.utc)


CROWD = ["Z%03d" % i for i in range(490)]


def fake_query(table, params, per_page=10000, max_pages=200):
    if table == "TICKERS":
        return iter([{"table": "SEP", "ticker": "AAPL", "isdelisted": "N", "lastpricedate": "2026-12-15"},
                     {"table": "SEP", "ticker": "GONE", "isdelisted": "Y", "lastpricedate": "2026-11-20"},
                     {"table": "SFP", "ticker": "SPY", "isdelisted": "N"}])
    if table == "SP500":
        return iter([{"date": "2026-12-15", "action": "current", "ticker": t} for t in ["AAPL", "NEWCO"] + CROWD] + [
                     {"date": "2026-12-14", "action": "current", "ticker": "STALE"},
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
    if table == "EVENTS":
        return iter([{"date": "2026-12-15", "ticker": "AAPL", "eventcodes": "22|91"}])
    if table == "SF2":
        return iter([{"ticker": "AAPL", "filingdate": "2026-12-15", "formtype": "4", "ownername": "DOE JANE", "rownum": "1",
                      "transactioncode": "P", "transactionshares": 100, "transactionvalue": 27777}])
    if table == "SF1":
        if params.get("dimension") == "ARQ":
            return iter([{"dimension": "ARQ", "ticker": "AAPL", "calendardate": "2026-09-30", "datekey": "2026-10-30",
                          "revenue": "100"},
                         {"dimension": "ARQ", "ticker": "AAPL", "calendardate": "2026-06-30", "datekey": "2026-07-31",
                          "revenue": "90"}])
        return iter([])
    return iter([])


def fake_bulk(table, years="full"):
    if table == "TICKERS":
        return fake_query("TICKERS", {})
    assert table in ("SF3A", "SF3B") and years == "5"
    return iter([{"calendardate": d, "ticker": "AAPL", "investorid": "7", "shrholders": 5555, "shrvalue": 3131313}
                 for d in ("2025-12-31", "2026-09-30")])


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

    def paid(self, s3, now=NOW):
        with patch.object(B, "access", return_value="paid"), patch.object(B, "query", side_effect=fake_query), \
                patch.object(B, "bulk", side_effect=fake_bulk):
            return E.run(now, s3)

    def test_paid_run(self):
        s3 = FakeS3()
        out = self.paid(s3)
        self.assertEqual({k: v for k, v in out["steps"].items() if "error" in v}, {})
        for k in s3.o:
            self.assertTrue(k.startswith("sharadar-bank/") or k in ("data/sharadar.json", "data/sp500-breadth.json"), k)
        pub = json.dumps(s3.doc("data/sharadar.json"))
        for secret in ("4000000", "1.5", "5555", "3131313", "27777", "DOE JANE"):
            self.assertNotIn(secret, pub)
        self.assertEqual(s3.doc("sharadar-bank/sep/d/2026/2026-12-15.json.gz")["AAPL"][3], 1.5)
        self.assertEqual(s3.doc("sharadar-bank/daily/d/2026/2026-12-15.json.gz")["AAPL"][0], 4000000)
        self.assertEqual(len(s3.doc("sharadar-bank/dead/GONE.json.gz")["bars"]), 2)
        self.assertEqual(out["steps"]["sep"]["last_day"], "2026-12-15")
        self.assertEqual(s3.doc("sharadar-bank/_state.json")["sep_last_day"], "2026-12-15")
        self.assertEqual(len(s3.doc("sharadar-bank/sf2/m/2026-12.json.gz")["rows"]), 1)
        q = s3.doc("sharadar-bank/sf3a/2026-09-30.json.gz")
        self.assertEqual(q["rows"][0][q["columns"].index("shrholders")], 5555)
        self.assertEqual(out["steps"]["sf3b"]["last_quarter"], "2026-09-30")

        # point in time
        self.assertEqual(PIT.members_on("2026-12-15", s3), ["AAPL", "NEWCO"] + CROWD)
        PIT._CACHE.clear()
        self.assertEqual(PIT.members_on("2026-10-15", s3), ["AAPL", "GONE"] + CROWD)
        self.assertEqual(PIT.prices_on("2026-12-14", "sep", s3)["AAPL"]["close"], 1.5)
        self.assertEqual(PIT.financials_known("AAPL", "2026-10-29", s3)["calendardate"], "2026-06-30")
        self.assertEqual(PIT.financials_known("AAPL", "2026-10-30", s3)["revenue"], 100)
        self.assertIsNone(PIT.financials_known("AAPL", "2026-07-01", s3))
        self.assertEqual(PIT.dead_bars("GONE", s3)[-1][4], 0.6)

        # a second run merges: no row twice, no dead name banked again
        out2 = self.paid(s3)
        self.assertEqual(out2["steps"]["dead"]["banked_now"], 0)
        self.assertEqual(len(s3.doc("sharadar-bank/sf2/m/2026-12.json.gz")["rows"]), 1)
        self.assertEqual(len(s3.doc("sharadar-bank/actions.json.gz")["rows"]), 1)

    def test_a_short_window_never_shortens_the_history(self):
        s3 = FakeS3()
        B.bank_sp500(s3, [{"date": "1957-03-04", "action": "added", "ticker": "OLD"}, {"date": "2026-11-01", "action": "added", "ticker": "NEWCO", "name": "New Co"}])
        B.bank_actions(s3, [{"date": "2001-01-01", "action": "relation", "ticker": "A", "contraticker": c, "value": "2.0"} for c in "BC"])
        self.paid(s3)
        ch = s3.doc("sharadar-bank/sp500.json")["changes"]
        self.assertEqual((ch[0][2], len(ch)), ("OLD", 3))
        self.assertEqual(len(s3.doc("sharadar-bank/actions.json.gz")["rows"]), 3)         # two of one kind on one day both stay
        self.paid(s3)
        self.assertEqual(len(s3.doc("sharadar-bank/actions.json.gz")["rows"]), 3)
        with self.assertRaises(RuntimeError):
            B.bank_sp500(s3, [{"date": "2026-12-16", "action": "current", "ticker": "AAPL"}], merge=True)

    def test_one_failing_table_does_not_stop_the_rest(self):
        s3 = FakeS3()

        def q(table, params, **kw):
            if table == "SFP":
                raise RuntimeError("Sharadar HTTP 500 on SFP")
            return fake_query(table, params)
        with patch.object(B, "access", return_value="paid"), patch.object(B, "query", side_effect=q), \
                patch.object(B, "bulk", side_effect=fake_bulk):
            out = E.run(NOW, s3)
        self.assertIn("error", out["steps"]["sfp"])
        self.assertEqual(out["steps"]["daily"]["last_day"], "2026-12-15")
        self.assertIn("sfp", s3.doc("data/sharadar.json")["errors"])

    def test_missed_days_are_caught_up(self):
        s3, asked = FakeS3(), []
        B.save_state(s3, {"sep_last_day": "2026-11-20", "sfp_last_day": "2026-12-15", "daily_last_day": "2026-12-15"})

        def q(table, params, **kw):
            asked.append((table, params.get("date.gte")))
            return fake_query(table, params)
        with patch.object(B, "access", return_value="paid"), patch.object(B, "query", side_effect=q), \
                patch.object(B, "bulk", side_effect=fake_bulk):
            E.run(NOW, s3)
        self.assertIn(("SEP", "2026-11-20"), asked)

    def test_breadth_counts_members_of_the_day_and_adds_only_new_days(self):
        import sharadar_breadth as SB
        s3 = FakeS3()
        B.bank_sp500(s3, [{"date": "2026-12-15", "action": "current", "ticker": t} for t in ("UP", "DN")] +
                     [{"date": "2000-01-01", "action": "added", "ticker": "UP"}, {"date": "2000-01-01", "action": "added", "ticker": "DN"}])
        days = ["2026-11-%02d" % d for d in range(2, 30)] + ["2026-12-%02d" % d for d in range(1, 16)]
        for i, d in enumerate(days):
            B.put_json(s3, B.day_key("sep", d), {"UP": [0, 0, 0, 0, 100, 10 + i, 0], "DN": [0, 0, 0, 0, 100, 100 - i, 0],
                                                 "OUT": [0, 0, 0, 0, 100, 50 + i, 0]})
        self.assertEqual(SB.refresh(s3)["note"][:7], "waiting")          # no history: never counts 7,000 days in an engine
        got = SB.refresh(s3, from_scratch=True)
        doc = s3.doc(SB.DOC)
        self.assertEqual(got["last"], "2026-12-15")
        last = doc["rows"][-1]
        self.assertEqual(last[:4], ["2026-12-15", 2, 1, 1])               # OUT is no member, so it is not counted
        self.assertNotIn("closeadj", json.dumps(doc))
        doc["rows"] = doc["rows"][:-2]
        B.put_json(s3, SB.DOC, doc, public=True)
        self.assertEqual(SB.refresh(s3)["added"], 2)
        self.assertEqual(s3.doc(SB.DOC)["rows"][-1], last)

    def test_quarter_ends(self):
        self.assertEqual(E.quarter_ends(date(2026, 12, 24), 2), ["2026-09-30", "2026-06-30"])
        self.assertEqual(E.quarter_ends(date(2027, 1, 2), 2), ["2026-12-31", "2026-09-30"])


class Client(unittest.TestCase):
    """sharadar_api: its own window and names, pages to the end, stops for good at a refusal, key never sent on."""

    def setUp(self):
        SA._S.update(last=0.0, blocked=None)

    def test_rows(self):
        got = []

        def call(table, params, **kw):
            got.append(params)
            n = 2 if params["skip"] == 0 else 1
            return json.dumps({"data": [{"ticker": "AAPL", "date": "2026-10-30"}] * n}).encode()
        with patch.object(SA, "call", side_effect=call):
            r = list(SA.rows("SF1", {"dimension": "ARQ", "date.gte": "2026-01-01"}, per_page=2))
        self.assertEqual((len(r), r[0]["datekey"]), (3, "2026-10-30"))
        self.assertEqual((got[0]["from"], got[1]["skip"]), ("2026-01-01", 2))
        self.assertIn("to", got[0])                       # their default is the prior day: always named here
        self.assertEqual(SA.old_names("TICKERS", {"table": "stocks"})["table"], "SEP")
        self.assertEqual(SA.old_names("TICKERS", {"table": "SEP"})["table"], "SEP")

    def test_refusal_stops_every_later_call(self):
        import io
        import urllib.error
        n = []

        def refuse(url, timeout):
            n.append(url)
            raise urllib.error.HTTPError(url, 429, "x", {}, io.BytesIO(b"slow down k123"))
        with patch.object(SA, "key", return_value="k123"), patch.object(SA, "_open", side_effect=refuse), patch.object(SA, "GAP_S", 0):
            for _ in range(3):
                with self.assertRaises(SA.Blocked) as e:
                    SA.call("SEP", {})
                self.assertNotIn("k123", str(e.exception))
        self.assertEqual(len(n), 1)

    def test_key_does_not_follow_the_redirect(self):
        import urllib.request
        req = urllib.request.Request("https://api.sharadar.com/v1.0/data/stocks?years=full", headers={"x-api-key": "k"})
        new = SA._NoKeyOnRedirect().redirect_request(req, None, 302, "Found", {}, "https://files.example.com/a.zip")
        self.assertNotIn("k", new.headers.values())


class History(unittest.TestCase):
    def test_holder_moves_count_only_funds_that_filed_both_times(self):
        csv = "ticker,investorid,securitytype,date,value,units\n%s"
        before = H.positions(csv % "".join("AAA,f%d,SHR,d,1,100\nBBB,f%d,SHR,d,1,10\n" % (i, i) for i in range(6)))
        now = {"f%d" % i: {"AAA": 400.0} for i in range(4)}                     # a 4 for 1 split: nobody added
        now.update(f4={"AAA": 800.0, "CCC": 5.0}, new={"AAA": 1.0, "BBB": 1.0})   # f4 doubled and started CCC; f5 did not file
        m = H.holder_moves(now, before, before)
        self.assertEqual(m["AAA"], [5, 5, 0, 0, 1, 0, 5, 5])
        self.assertEqual(m["BBB"], [5, 0, 0, 5, 0, 0, 5, 0])
        self.assertEqual(m["CCC"], [0, 1, 1, 0, 0, 0, 0, 1])
        self.assertEqual(H.positions(csv % "AAA,f1,PUT,d,1,100\n"), {})

    def test_split_and_year(self):
        import tempfile
        import zipfile
        with tempfile.TemporaryDirectory() as td:
            z = Path(td) / "a.zip"
            with zipfile.ZipFile(z, "w") as f:
                f.writestr("stocks.csv", "ticker,date,open,high,low,close,volume,closeadj,closeunadj,lastupdated\n"
                           "GONE,1999-12-30,1,1,1,1,5,1,1,x\nGONE,1999-12-31,1,2,1,2,5,1.8,2,x\nAAPL,2000-01-03,3,3,3,3,7,3,3,x\n")
            n = H.split(z, Path(td) / "o", H.by_date(4), ("ticker", "date"))
            self.assertEqual(n, {"1999": 2, "2000": 1})
            s3 = FakeS3()
            with patch.object(H, "s3", return_value=s3):
                r = H.year_job(("SEP", "1999", str(Path(td) / "o" / "1999.csv"), {"GONE"}))
                pieces = [str(x) for x in (Path(td) / "o").glob("dead-*.jsonl")]
                self.assertEqual(H.dead_job(pieces), ["GONE"])
        self.assertEqual((r["days"], r["rows"], r["last"]), (2, 2, "1999-12-31"))
        self.assertEqual(r["month"], [["GONE", "1999-12", "1999-12-31", 1.8, 10]])
        self.assertEqual(s3.doc("sharadar-bank/dead/GONE.json.gz")["bars"][1], ["1999-12-31", 1, 2, 1, 2, 5, 1.8])
        self.assertEqual(s3.doc("sharadar-bank/sep/d/1999/1999-12-31.json.gz")["GONE"], [1, 2, 1, 2, 5, 1.8, 2])


if __name__ == "__main__":
    unittest.main(verbosity=1)
