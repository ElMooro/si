"""justhodl-lobbying-intel 2.0.0: the lda.gov reader, the bank, the ticker matching, the scoring and the handler.

Dependency free (boto3 and the network are stubbed). The filings below are test cases for the mechanics, shaped
like lda.gov API answers; nothing here is shown on a page.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import sys
import types
import unittest
import urllib.error

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
sys.path.insert(0, str(HERE.parents[3] / "aws" / "shared"))
import lda_bank as B  # noqa: E402
import lobby_model as M  # noqa: E402

SEC = [{"ticker": "GOOGL", "title": "Alphabet Inc."}, {"ticker": "GOOG", "title": "Alphabet Inc."},
       {"ticker": "AMZN", "title": "AMAZON COM INC"}, {"ticker": "STT", "title": "STATE STREET CORP"},
       {"ticker": "LMT", "title": "LOCKHEED MARTIN CORP"}, {"ticker": "GM", "title": "General Motors Co"},
       {"ticker": "PFE", "title": "PFIZER INC"}, {"ticker": "NVDA", "title": "NVIDIA CORP"},
       {"ticker": "TGT", "title": "TARGET CORP"}]


def filing(uuid, client, registrant, year, period, amount, codes=("TAX",), text="", ftype=None, posted=None,
           self_filer=False):
    q = B.PERIODS[period]
    return {
        "filing_uuid": uuid, "filing_type": ftype or f"Q{q}", "filing_year": year, "filing_period": period,
        "dt_posted": posted or f"{year + (q == 4)}-{(3 * q) % 12 + 1:02d}-15T10:00:00-05:00",
        "client": {"id": hash(client) % 100000, "name": client, "client_self_select": self_filer},
        "registrant": {"id": hash(registrant) % 100000, "name": registrant},
        "income": None if self_filer else (str(amount) if amount is not None else None),
        "expenses": str(amount) if self_filer and amount is not None else None,
        "lobbying_activities": [{"general_issue_code": c, "general_issue_code_display": {"TAX": "Taxation/Internal Revenue Code", "DEF": "Defense", "CPI": "Computer Industry", "HCR": "Health Issues", "TRD": "Trade (domestic/foreign)"}.get(c, c), "description": text} for c in codes],
    }


class TestBank(unittest.TestCase):
    def test_bills(self):
        self.assertEqual(B.extract_bills("H.R. 1234, S. 567 and H.Res.12; S.J.Res. 4; HR 99"),
                         ["H.R.1234", "H.R.99", "H.Res.12", "S.567", "S.J.Res.4"])
        self.assertEqual(B.extract_bills("Section 5 of US 30 rules, S 3 notes"), [])

    def test_normalize(self):
        r = B.normalize(filing("u1", "PFIZER INC", "PFIZER INC", 2026, "third_quarter", 2500000.0,
                               codes=("HCR", "TAX"), text="H.R. 5 drug pricing", self_filer=True))
        self.assertEqual((r["y"], r["q"], r["a"], r["i"], r["b"]), (2026, 3, 2500000.0, ["HCR", "TAX"], ["H.R.5"]))
        reg = filing("u2", "X", "Y", 2026, "third_quarter", None)
        reg["filing_type"] = "RR"
        self.assertIsNone(B.normalize(reg))

    def test_window_and_merge(self):
        w = B.quarter_window(datetime(2026, 12, 12, tzinfo=timezone.utc), 6)
        self.assertEqual(w, ["2025-Q3", "2025-Q4", "2026-Q1", "2026-Q2", "2026-Q3", "2026-Q4"])
        d = B.empty_quarter("2026-Q3")
        a = {"u": "1", "a": 1}
        self.assertEqual(B.merge(d, [a, {"u": "2", "a": 2}]), 2)
        self.assertEqual(B.merge(d, [{"u": "1", "a": 1}, {"u": "2", "a": 5}]), 1)
        self.assertEqual([r["a"] for r in d["records"]], [1, 5])

    def test_reader_waits_out_429(self):
        calls = []

        class Resp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def opener(req, timeout=60):
            calls.append(req.full_url)
            if len(calls) == 1:
                raise urllib.error.HTTPError(req.full_url, 429, "x", {"Retry-After": "0"}, None)
            if "page=9" in req.full_url:
                raise urllib.error.HTTPError(req.full_url, 404, "x", {}, None)
            return Resp(json.dumps({"count": 1, "results": [], "next": None}).encode())

        rd = B.Reader(gap=0, opener=opener, log=lambda *a: None)
        B.time.sleep = lambda s: None
        self.assertEqual(rd.get("filings/", {"page": 1})["count"], 1)
        self.assertEqual(rd.n_throttled, 1)
        self.assertIsNone(rd.get("filings/", {"page": 9}))


class TestMatch(unittest.TestCase):
    def setUp(self):
        self.m = M.TickerMatcher(SEC)

    def test_names(self):
        cases = {"ALPHABET INC.": "GOOGL", "Google LLC": "GOOGL", "AMAZON.COM SERVICES LLC": "AMZN",
                 "Amazon Web Services, Inc.": "AMZN", "STATE STREET CORPORATION": "STT",
                 "Lockheed Martin Corporation": "LMT", "GENERAL MOTORS LLC": "GM", "Target Corporation": "TGT",
                 "NATIONAL ASSOCIATION OF REALTORS": None, "STATE OF TEXAS": None, "TARGET ZERO COALITION": None,
                 "AMAZON WATCH": None, "CITY OF AMAZON": None, "NVIDIA Corporation": "NVDA",
                 "NAVIGATORS GLOBAL LLC ON BEHALF OF PFIZER INC.": "PFE",
                 "ROSS TAYLOR & ASSOCIATES, LLC ON BEHALF OF UNIVERSITY OF FLORIDA FOUNDATION": None}
        for name, want in cases.items():
            self.assertEqual(self.m(name), want, name)


class TestModel(unittest.TestCase):
    def quarters(self):
        P = {1: "first_quarter", 2: "second_quarter", 3: "third_quarter", 4: "fourth_quarter"}
        qs = {}
        n = 0
        for (y, q) in [(2025, 3), (2025, 4), (2026, 1), (2026, 2), (2026, 3)]:
            recs = []
            # Pfizer self-files 2M a quarter, plus an outside firm (not added on top)
            recs.append(filing(f"p{y}{q}", "PFIZER INC", "PFIZER INC", y, P[q], 2_000_000, ("HCR",), self_filer=True))
            recs.append(filing(f"po{y}{q}", "PFIZER INC", "AKIN GUMP", y, P[q], 300_000, ("HCR",)))
            # Lockheed 500k a quarter, then 1.6M in 2026-Q3 with a new issue area and a bill
            big = (y, q) == (2026, 3)
            recs.append(filing(f"l{y}{q}", "LOCKHEED MARTIN CORP", "LOCKHEED MARTIN CORP", y, P[q],
                               1_600_000 if big else 500_000, ("DEF", "TRD") if big else ("DEF",),
                               "S. 2296 NDAA" if big else "", self_filer=True))
            # NVIDIA only in the latest quarter, through two outside firms
            if big:
                recs.append(filing("n1", "NVIDIA CORPORATION", "FIRM A", y, P[q], 120_000, ("CPI", "TRD")))
                recs.append(filing("n2", "NVIDIA CORPORATION", "FIRM B", y, P[q], 80_000, ("TRD",)))
                recs.append(filing("g1", "GOOGLE LLC", "FIRM C", y, P[q], 900_000, ("TRD", "CPI")))
            # filler so every quarter has a similar count
            for i in range(40):
                n += 1
                recs.append(filing(f"f{n}", f"NATIONAL ASSOCIATION {i}", f"FIRM {i}", y, P[q], 10_000))
            qs[B.quarter_key(y, q)] = [B.normalize(f) for f in recs]
        # an amendment of Lockheed's 2026-Q3 report replaces it
        am = filing("l20263A", "LOCKHEED MARTIN CORP", "LOCKHEED MARTIN CORP", 2026, "third_quarter", 1_700_000,
                    ("DEF", "TRD"), "S. 2296 NDAA", ftype="3A", posted="2026-11-20T10:00:00-05:00", self_filer=True)
        qs["2026-Q3"].append(B.normalize(am))
        # a few early 2026-Q4 reports: too few to be the latest quarter
        qs["2026-Q4"] = [B.normalize(filing("e1", "PFIZER INC", "PFIZER INC", 2026, "fourth_quarter", 50,
                                            self_filer=True, posted="2026-12-10T09:00:00-05:00"))]
        return qs

    def test_analyse(self):
        res = M.analyse(self.quarters(), M.TickerMatcher(SEC), {"TRD": "Trade (domestic/foreign)", "DEF": "Defense"})
        self.assertEqual(res["recent_quarter"], "2026-Q3")
        self.assertEqual(res["baseline_quarters"], ["2025-Q3", "2025-Q4", "2026-Q1", "2026-Q2"])
        rows = {r["ticker"]: r for r in res["rows"]}
        self.assertEqual(rows["PFE"]["recent_amount_usd"], 2_000_000)     # own report only, not +300k
        self.assertEqual(rows["PFE"]["acceleration_ratio"], 1.0)
        lmt = rows["LMT"]
        self.assertEqual(lmt["recent_amount_usd"], 1_700_000)              # the amendment wins
        self.assertEqual(lmt["acceleration_ratio"], 3.4)
        self.assertIn("Trade (domestic/foreign)", lmt["new_issues"])
        self.assertEqual(lmt["bills_mentioned"], ["S.2296"])
        self.assertEqual(lmt["score"], 45 + 5 + 5 + 10)
        self.assertTrue(rows["NVDA"]["is_new_entrant"])
        self.assertEqual(rows["NVDA"]["recent_amount_usd"], 200_000)
        self.assertEqual(res["rows"][0]["ticker"], "LMT")
        trd = [c for c in res["clusters"] if c["issue_code"] == "TRD"][0]
        self.assertEqual((trd["n_tickers"], trd["baseline_n_tickers"], trd["change_n_tickers"]), (3, 0.0, 3.0))
        self.assertEqual(res["clusters"][0]["issue_code"], "TRD")
        self.assertEqual(res["bills"][0]["bill"], "S.2296")


class FakeS3:
    def __init__(self):
        self.objs = {}

    def get_object(self, Bucket, Key):
        if Key not in self.objs:
            raise Exception("NoSuchKey")
        return {"Body": io.BytesIO(self.objs[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objs[Key] = Body


class TestHandler(unittest.TestCase):
    def test_handler_writes_v1_fields(self):
        boto3 = types.ModuleType("boto3")
        fake = FakeS3()
        boto3.client = lambda *a, **k: fake
        sys.modules["boto3"] = boto3
        sentry = types.ModuleType("_sentry_lite")
        sentry.track_errors = lambda f: f
        sys.modules["_sentry_lite"] = sentry
        se = types.ModuleType("system_events")
        sent = []
        se.publish_many = lambda ev: sent.extend(ev)
        sys.modules["system_events"] = se
        import lambda_function as E
        E.s3 = fake
        E.load_sec_rows = lambda: SEC
        qs = TestModel().quarters()
        now = datetime.now(timezone.utc)
        for qk, recs in qs.items():
            d = B.empty_quarter(qk)
            d["records"] = recs
            d["complete"] = True
            d["fetched_at"] = "2026-12-12T06:00:00+00:00"
            d["issue_names"] = {"TRD": "Trade (domestic/foreign)", "DEF": "Defense"}
            fake.objs[B.bank_key(qk)] = gzip.compress(json.dumps(d).encode())
        E.B.quarter_window = lambda now_, n=6: list(qs)
        E.STALE_AFTER_H = 10 ** 9
        out = json.loads(E.handler({"skip_fetch": True}, None)["body"])
        self.assertTrue(out["ok"], out)
        doc = json.loads(fake.objs[E.OUTPUT_KEY])
        for k in ("source_status", "stale_cache", "generated_at", "method", "lobbying_source", "n_records_total",
                  "n_tickers", "n_clusters", "n_spike_alerts", "n_new_lobbyists", "n_bills_tracked", "highlights",
                  "all_tickers", "windows", "notes", "attribution"):
            self.assertIn(k, doc)
        self.assertFalse(doc["stale_cache"])
        self.assertIn("cannot vouch for the data", doc["attribution"])
        r0 = doc["all_tickers"][0]
        for k in ("ticker", "client", "score", "recent_amount_usd", "acceleration_ratio", "new_issues",
                  "is_new_entrant", "bills_mentioned", "thesis"):
            self.assertIn(k, r0)
        self.assertEqual({e[0] for e in sent}, {"lobbying.crowd_signal"})
        self.assertIn(B.STATE_KEY, fake.objs)
        E.STALE_AFTER_H = 1                                  # the newest filing on file is days old -> stale
        E.handler({"skip_fetch": True}, None)
        doc = json.loads(fake.objs[E.OUTPUT_KEY])
        self.assertTrue(doc["stale_cache"])
        self.assertTrue(doc["source_status"].startswith("STALE"))


if __name__ == "__main__":
    res = unittest.main(exit=False, verbosity=1).result
    sys.exit(0 if res.wasSuccessful() else 1)
