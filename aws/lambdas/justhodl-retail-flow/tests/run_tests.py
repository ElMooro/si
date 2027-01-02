"""Tests for justhodl-retail-flow: rf_core reads and one whole engine run on made-up rows through a fake S3.
Run: python aws/lambdas/justhodl-retail-flow/tests/run_tests.py"""
import gzip
import io
import json
import math
import os
import random
import sys
import unittest
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
SRC = HERE.parent / "source"
ROOT = HERE.parents[3]
sys.path.insert(0, str(SRC))
sys.path.insert(0, str(ROOT / "aws" / "shared"))

import rf_core as C  # noqa: E402


def trading_days(start, n):
    d, out = date.fromisoformat(start), []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


class CoreTests(unittest.TestCase):
    def test_smh_copy_matches(self):
        a = (SRC / "smh_build.py").read_bytes()
        b = (ROOT / "aws/lambdas/justhodl-smart-money-heat/source/smh_build.py").read_bytes()
        self.assertEqual(a, b, "smh_build.py must stay a byte copy of justhodl-smart-money-heat's")

    def test_norm(self):
        self.assertEqual(C.norm("brk/b"), "BRK.B")
        self.assertEqual(C.norm("BRK-B"), "BRK.B")

    def test_classify(self):
        sp = {"AAPL", "NEM"}
        self.assertEqual(C.classify("AAPL", None, {"sec": "Technology"}, sp)[0], "S&P 500")
        g, aggs, _ = C.classify("NEM", None, None, sp)
        self.assertEqual(g, "S&P 500")
        self.assertIn("metals", aggs)
        self.assertIn("sp500", aggs)
        g, aggs, _ = C.classify("MSTR", None, None, sp)
        self.assertEqual(g, "Crypto")
        self.assertIn("crypto", aggs)
        etf = {"cls": "Currency", "cat": "", "focus": "Cryptocurrency", "n": "iShares Bitcoin Trust"}
        g, aggs, _ = C.classify("IBIT", etf, None, sp)
        self.assertEqual(g, "Crypto")
        self.assertIn("etf", aggs)
        lev = {"lev": 3, "bear": None, "n": "Direxion Daily Semiconductor Bull 3X"}
        g, aggs, _ = C.classify("SOXL", lev, None, sp)
        self.assertEqual(g, "Leveraged and inverse")
        self.assertIn("lev", aggs)
        inv = {"lev": 3, "bear": 1, "n": "ProShares UltraPro Short QQQ"}
        self.assertIn("inv", C.classify("SQQQ", inv, None, sp)[1])
        cash = {"cls": "Fixed Income", "cat": "U.S. Government", "focus": "", "n": "iShares 0-3 Month Treasury Bond ETF"}
        self.assertEqual(C.classify("SGOV", cash, None, sp)[0], "Cash and T-bill funds")

    def test_day_aggregate(self):
        doc = {"date": "2026-12-15", "t": ["A", "B", "C"], "a": [0.5, 0.3, 0.2], "s": [10, -20, None]}
        g, conc = C.day_aggregate(doc, lambda t: ["all", "x"] if t == "A" else ["all"])
        self.assertAlmostEqual(g["all"][0], 1.0)
        self.assertAlmostEqual(g["all"][1], (0.5 * 10 - 0.3 * 20) / 0.8)
        self.assertAlmostEqual(g["all"][2], 0.5 / 0.8)
        self.assertEqual(g["all"][3], 3)
        self.assertAlmostEqual(g["x"][0], 0.5)
        self.assertAlmostEqual(conc["top10"], 1.0)
        self.assertAlmostEqual(conc["eff"], 1 / (0.25 + 0.09 + 0.04))

    def test_panel_pads_and_skips_duplicates(self):
        p = C.Panel()
        p.add({"date": "d1", "t": ["A"], "a": [0.1], "s": [5]})
        p.add({"date": "d2", "t": ["A", "B", "b"], "a": [0.2, 0.3, 0.9], "s": [6, 7, 8]})
        p.add({"date": "d3", "t": ["B"], "a": [0.4], "s": [None]})
        p.finish()
        self.assertEqual(len(p.act["A"]), 3)
        self.assertTrue(math.isnan(p.act["A"][2]))
        self.assertTrue(math.isnan(p.act["B"][0]))
        self.assertAlmostEqual(p.act["B"][1], 0.3, places=6)
        self.assertTrue(math.isnan(p.sen["B"][2]))

    def test_states(self):
        self.assertEqual(C.state(-40, -2.0, 1.6, -0.2, -0.3), "CAPITULATING")
        self.assertEqual(C.state(-40, -2.0, 1.0, -0.2, -0.3), "SELLING")
        self.assertEqual(C.state(-40, -2.5, 1.5, None, None), "CAPITULATING")
        self.assertEqual(C.state(30, 1.2, 1.0, -0.15, -0.2), "BUYING_DIP")
        self.assertEqual(C.state(40, 2.0, 2.0, 0.3, 0.0), "CHASING")
        self.assertEqual(C.state(-15, -1.2, 1.0, 0.2, 0.0), "SELLING_RIP")
        self.assertEqual(C.state(5, 0, 1, 0, 0), "NEUTRAL")
        self.assertEqual(C.state(None, None, None, None, None), "NEUTRAL")

    def test_daily_states_end_matches_ticker_read(self):
        rnd = random.Random(7)
        days = trading_days("2024-01-02", 400)
        act = [0.001 * (1 + 0.1 * rnd.random()) for _ in days]
        sen = [20 + 5 * rnd.gauss(0, 1) for _ in days]
        for k in range(390, 400):               # a crash: heavy selling, more activity, price down
            sen[k] = -40
            act[k] = 0.004
        px, closes = 100.0, {}
        for k, d in enumerate(days):
            px *= 0.97 if k >= 380 else 1.001
            closes[d] = px
        from array import array
        A, S = array("f", act), array("f", sen)
        sts = C.daily_states(A, S, closes, days, 0)
        pr = C.price_reads(sorted(closes.items()))
        rd = C.ticker_read("X", A, S, days, pr)
        self.assertEqual(sts[-1], rd["state"])
        self.assertEqual(rd["state"], "CAPITULATING")
        self.assertLess(rd["z"], -1.5)
        self.assertEqual(rd["streak"], -10)

    def test_weekly_yoy_z(self):
        days = trading_days("2016-01-04", 600)
        rows = [[float(i), None] for i in range(len(days))]
        weeks, out = C.weekly(days, rows)
        self.assertEqual(len(weeks), len(out))
        self.assertTrue(all(date.fromisoformat(w).weekday() == 4 for w in weeks))
        self.assertIsNone(out[0][1])
        y = C.yoy(weeks, [w[0] for w in out])
        self.assertIsNone(y[0])
        self.assertAlmostEqual(y[60], out[60][0] - out[8][0])
        z = C.zscores([0.0] * 30 + [1.0] * 30 + [10.0])
        self.assertGreater(z[-1], 2)

    def test_market_research(self):
        weeks = [C.week_of(d) for d in trading_days("2016-01-04", 3000)[::5]]
        weeks = sorted(set(weeks))
        zs = [(-2.0 if i % 10 == 0 else 0.0) for i in range(len(weeks))]
        price = {w: 100 * (1.002 ** i) for i, w in enumerate(weeks)}
        res = C.market_research(weeks, zs, price)
        heavy = res["buckets"][0]
        self.assertTrue(heavy["bucket"].startswith("Heavy selling"))
        self.assertGreater(heavy["1 month"]["n"], 10)
        self.assertEqual(heavy["1 month"]["up"], 100.0)

    def test_splits_and_jumps(self):
        rows = [("2024-01-02", 400.0), ("2024-01-03", 404.0), ("2024-01-04", 101.0)]
        adj = C.adjust_splits(rows, [["2024-01-04", 0.25]])
        self.assertAlmostEqual(adj[0][1], 100.0)
        self.assertEqual(len(C.clean_jumps(rows)), 1)
        self.assertEqual(len(C.clean_jumps(adj)), 3)


# ---------------------------------------------------------------- a whole run on a fake bucket
class FakeBody:
    def __init__(self, b):
        self.b = b

    def read(self):
        return self.b


class FakeS3:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        return {"Body": FakeBody(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body if isinstance(Body, bytes) else Body.encode()

    def get_paginator(self, name):
        fake = self

        class P:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k} for k in sorted(fake.o) if k.startswith(Prefix)]}
        return P()


def gz(obj):
    return gzip.compress(json.dumps(obj).encode())


class EngineRun(unittest.TestCase):
    def test_engine_end_to_end(self):
        os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
        import rtat_bank as RB
        import lambda_function as L
        fake = FakeS3()
        L.s3 = fake
        RB.s3c = lambda: fake
        rnd = random.Random(3)
        tickers = ["SPY", "AAPL", "NVDA", "TSLA", "MSTR", "IBIT", "GLD", "NEM", "SOXL", "SQQQ", "SGOV", "TLT", "XYZ"]
        tickers += ["S%03d" % i for i in range(60)]
        days = trading_days("2021-01-04", 1500)
        today_year = date.today().year
        days = [d for d in days if int(d[:4]) <= today_year]
        rows = []
        for k, d in enumerate(days):
            for i, t in enumerate(tickers):
                a = (0.05 / (i + 1)) * (1 + 0.2 * rnd.random())
                s = 15 + 10 * rnd.gauss(0, 1)
                if t == "TSLA" and k >= len(days) - 8:
                    s, a = -45, a * 4
                rows.append({"date": d, "ticker": t, "activity": a, "sentiment": round(s, 2)})
        by_year = {}
        for r in rows:
            by_year.setdefault(int(r["date"][:4]), []).append(r)
        RB.access = lambda: ("paid", "")
        RB.query = lambda table, params, **kw: iter([])

        def export_rows(params, wait_s=900):
            return iter(by_year.get(int(params["date.gte"][:4]), []))
        RB.export_rows = export_rows
        # prices: grouped day files (falling TSLA at the end), splits none
        px = {t: 100.0 for t in tickers}
        for k, d in enumerate(days):
            if d < "2021-08-26":
                continue
            res = []
            for t in tickers:
                px[t] *= (0.96 if (t == "TSLA" and k >= len(days) - 30) else 1.0005)
                res.append({"T": t, "c": px[t], "v": 1e6})
            res += [{"T": "Z%03d" % j, "c": 10.0, "v": 1e5} for j in range(60)]
            fake.o["%s%s/%s.json.gz" % (L.GROUPED, d[:4], d)] = gz({"results": res})
        fake.o["data/smart-money-footprints/etfs.json"] = json.dumps({
            "columns": ["t", "n", "cls", "cat", "focus", "lev", "bear", "score", "verdict"],
            "rows": [["SPY", "SPDR S&P 500", "Equity", "Size and Style", "Large Cap", None, None, 10, "BUY"],
                     ["IBIT", "iShares Bitcoin Trust", "Currency", "", "Cryptocurrency", None, None, 5, "BUY"],
                     ["GLD", "SPDR Gold Shares", "Commodities", "Precious Metals", "Gold", None, None, 0, "HOLD"],
                     ["SOXL", "Direxion Daily Semiconductor Bull 3X", "Equity", "Sector", "Technology", 3, None, 0, ""],
                     ["SQQQ", "ProShares UltraPro Short QQQ", "Equity", "Size and Style", "Large Cap", 3, 1, 0, ""],
                     ["SGOV", "iShares 0-3 Month Treasury Bond ETF", "Fixed Income", "U.S. Government", "", None,
                      None, 0, ""],
                     ["TLT", "iShares 20+ Year Treasury Bond ETF", "Fixed Income", "U.S. Government", "", None, None,
                      0, ""]]}).encode()
        fake.o["data/smart-money-footprints/stocks.json"] = json.dumps({
            "columns": ["t", "n", "sec", "score", "verdict"],
            "rows": [["AAPL", "Apple", "Technology", 30, "BUY"], ["TSLA", "Tesla", "Consumer Cyclical", 40, "BUY"],
                     ["NVDA", "Nvidia", "Technology", -30, "SELL"]]}).encode()
        fake.o["data/sp500.json"] = json.dumps({"members": {"AAPL": {}, "NVDA": {}, "TSLA": {}, "NEM": {}}}).encode()
        fake.o["data/stock-order.json"] = json.dumps({"leaders": ["NVDA", "AAPL"]}).encode()
        spy_rows = [[d, 100 * 1.0004 ** k] for k, d in enumerate(trading_days("2015-01-02", 3200))]
        fake.o["asset-returns-bank/SPY.json.gz"] = gz({"rows": spy_rows})
        res = L.lambda_handler({"budget_s": 840})
        self.assertIn(res["status"], ("live", "partial"))
        dump = os.environ.get("RF_DUMP")
        if dump:  # page fixtures: tests/fixtures/retail-flow (synthetic tickers, no licensed rows)
            for k in ("data/retail-flow.json", "data/retail-flow/history.json", "data/retail-flow/t/TSLA.json"):
                fn = os.path.join(dump, k.split("/")[-1] if k.count("/") < 3 else "t-" + k.split("/")[-1])
                with open(fn, "wb") as fh:
                    fh.write(fake.o[k])
        out = json.loads(fake.o["data/retail-flow.json"])
        self.assertEqual(out["as_of"], days[-1])
        self.assertEqual(out["coverage"]["days"], len(days))
        cols = out["row_cols"]
        tsla = [dict(zip(cols, r)) for r in out["tiles"] if r[0] == "TSLA"][0]
        self.assertEqual(tsla["state"], "CAPITULATING")
        self.assertIn("TSLA", [r[0] for r in out["lists"]["capitulating"]])
        keys = [g["key"] for g in out["groups"]]
        self.assertEqual(keys, C.AGG)
        hist = json.loads(fake.o["data/retail-flow/history.json"])
        self.assertEqual(len(hist["weeks"]), len(hist["groups"]["all"]["sen"]))
        self.assertTrue(any(k.startswith("data/retail-flow/t/") for k in fake.o))
        self.assertIn("rtat-bank/y/%d.jsonl.gz" % (today_year - 1), fake.o)
        # nothing licensed under data/: no public key holds the raw columns
        for k, v in fake.o.items():
            if k.startswith("data/retail-flow"):
                self.assertNotIn(b'"activity"', v)
                self.assertNotIn(b'"t":["', v)
        self.assertTrue(out["research"]["events"] is None or "states" in out["research"]["events"])
        # a second run with nothing new reads the same
        res2 = L.lambda_handler({"budget_s": 840})
        self.assertEqual(res2["days"], res["days"])

    def test_waiting_when_locked(self):
        import rtat_bank as RB
        import lambda_function as L
        fake = FakeS3()
        L.s3 = fake
        RB.s3c = lambda: fake
        RB.access = lambda: ("none", "NDAQ/RTAT HTTP 429 QELx06 account temporarily disabled")
        res = L.lambda_handler({})
        self.assertEqual(res["status"], "waiting")
        out = json.loads(fake.o["data/retail-flow.json"])
        self.assertEqual(out["status"], "waiting")
        self.assertIn("locked", out["status_note"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
