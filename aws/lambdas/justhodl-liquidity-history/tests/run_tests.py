"""Tests for justhodl-liquidity-history: the arithmetic (liquidity_history) on small made-up series and on a cut of the
real record (ops 8260, 2026-12-16: the FRED series the resolver serves, S&P 500 and Bitcoin closes, the fails desk's
dealers document; daily series thinned to one row a week), and the handler end to end on an in-memory bucket.
Run: python run_tests.py"""
import gzip
import io
import json
import os
import sys
import unittest
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import liquidity_history as H  # noqa: E402
from test_liquidity_turn import Line as TurnLine, Test as TurnTest  # noqa: E402,F401  (the deploy runs this file only)
import lambda_function as L  # noqa: E402

with gzip.open(os.path.join(HERE, "fixtures", "liquidity-inputs.json.gz"), "rb") as fh:
    FX = json.loads(fh.read())
NOW = datetime(2026, 12, 16, 15, 0, tzinfo=timezone.utc)
DOC = H.build(FX, NOW)


class Arithmetic(unittest.TestCase):
    def test_clean_sorts_dedupes_and_drops_blanks(self):
        self.assertEqual(H.clean([["2020-01-02", "2"], ["2020-01-01", 1], ["2020-01-02", 3], ["2020-01-03", None], ["2020-01-04", "."]]),
                         [("2020-01-01", 1.0), ("2020-01-02", 3.0)])

    def test_rank_and_corr(self):
        vals = list(range(1, 41))
        self.assertEqual(H.rank_pct(vals, 100), 100.0)
        self.assertEqual(H.rank_pct(vals, 0), 0.0)
        self.assertIsNone(H.rank_pct([1, 2, 3], 2))
        c, n = H.corr(list(range(40)), [2 * v + 1 for v in range(40)])
        self.assertAlmostEqual(c, 1.0, places=6)

    def test_change_series(self):
        self.assertEqual([round(v, 6) for v in H.change_series([100, 110, 121], 1, "pct")[1:]], [10.0, 10.0])
        self.assertEqual(H.change_series([5, 8, 6], 2, "diff")[2], 1)
        self.assertIsNone(H.change_series([5, 8, 6], 2, "diff")[1])


class RealRecord(unittest.TestCase):
    def test_weekly_grid_starts_with_the_balance_sheet(self):
        W = DOC["weekly"]
        self.assertEqual(W["weeks"][0], "2002-12-18")
        self.assertEqual(W["weeks"][-1], "2026-12-09")
        for k in ("walcl", "tga", "rrp", "net", "reserves", "global_usd", "dollar", "sofr_iorb_bp", "spx", "btc", "fails"):
            self.assertEqual(len(W[k]), len(W["weeks"]), k)

    def test_net_is_the_three_legs(self):
        W = DOC["weekly"]
        full = [i for i in range(len(W["weeks"])) if None not in (W["net"][i], W["walcl"][i], W["tga"][i], W["rrp"][i])]
        self.assertGreater(len(full), 1100)
        for i in full[::50] + [full[-1]]:
            self.assertAlmostEqual(W["net"][i], W["walcl"][i] - W["tga"][i] - W["rrp"][i], delta=0.2)
        self.assertTrue(5500 < W["net"][-1] < 6300)

    def test_long_view_reaches_1996_and_tracks_net(self):
        lg = DOC["long"]
        self.assertEqual(lg["months"][0], "1996-01")
        self.assertGreater(lg["base_vs_net"]["level_corr"], 0.95)

    def test_heat_rows_and_direction(self):
        keys = [r["key"] for r in DOC["heat"]]
        self.assertEqual(keys[0], "net")
        for k in ("walcl", "tga", "rrp", "reserves", "global_usd", "dollar", "sofr_iorb_bp", "fed_lending", "fails", "m2"):
            self.assertIn(k, keys)
        tga = next(r for r in DOC["heat"] if r["key"] == "tga")
        c = tga["cells"]["13w"]
        self.assertAlmostEqual(c["adds"], 100.0 - c["rank"], places=1)
        m2 = next(r for r in DOC["heat"] if r["key"] == "m2")
        self.assertIsNone(m2["cells"]["1w"])

    def test_studies_and_read(self):
        sp = DOC["studies"]["spx"]
        self.assertEqual(set(sp["groups"]), {"draining", "flat", "rising"})
        self.assertGreater(sp["groups"]["rising"]["fwd_13w"]["n"], 150)
        self.assertTrue("2013-09" <= sp["from"] < "2014-03", sp["from"])
        self.assertTrue(DOC["studies"]["spx_since_2003"]["from"].startswith("2003"))
        self.assertIn("since_2003", DOC["relation"]["spx"])
        n = DOC["now"]
        self.assertIn(n["word"], ("RISING", "DRAINING", "FLAT"))
        self.assertIn("spx_after", n)
        self.assertIn(DOC["relation"]["spx"]["best_lag_weeks"], range(-26, 27))

    def test_fails_since_1990(self):
        f = DOC["fails_since_1990"]
        self.assertTrue(f["weeks"][0].startswith("1990"))
        self.assertEqual(len(f["weeks"]), len(f["deliver_bn"]))

    def test_strict_json(self):
        json.dumps(DOC, allow_nan=False)


class FakeS3:
    def __init__(self):
        self.put = {}

    def get_object(self, Bucket, Key):
        if Key == L.DEALERS:
            return {"Body": io.BytesIO(json.dumps(FX["dealers"]).encode())}
        raise KeyError(Key)

    def put_object(self, Bucket, Key, Body, **kw):
        self.put[Key] = Body


class Handler(unittest.TestCase):
    def serve(self, sid):
        if sid not in FX["fred"]:
            raise ValueError(sid)
        return FX["fred"][sid]

    def market(self, sym):
        return FX["yf"][sym]

    def test_writes_document(self):
        s3 = FakeS3()
        out, doc = L.run(s3, serve=self.serve, market=self.market, pause=0, log=lambda *_: None, now=NOW)
        self.assertTrue(out["ok"])
        self.assertIn(L.OUT, s3.put)
        self.assertEqual(json.loads(s3.put[L.OUT])["contract"], "liquidity-history.v1")

    def test_a_turn_line_that_fails_leaves_the_first_document_alone(self):
        s3 = FakeS3()

        def no_hqm(sid):
            if sid == "HQMCB10YRP":
                raise ValueError("down")
            return self.serve(sid)
        out, _ = L.run(s3, serve=no_hqm, market=self.market, pause=0, log=lambda *_: None, now=NOW)
        self.assertTrue(out["ok"])
        self.assertFalse(out["turn"]["ok"])
        self.assertIn(L.OUT, s3.put)
        self.assertNotIn(L.TURN_OUT, s3.put)

    def test_dry_run_writes_nothing(self):
        s3 = FakeS3()
        out, _ = L.run(s3, serve=self.serve, market=self.market, dry=True, pause=0, log=lambda *_: None, now=NOW)
        self.assertTrue(out["ok"])
        self.assertEqual(s3.put, {})

    def test_missing_required_input_writes_nothing(self):
        s3 = FakeS3()

        def no_walcl(sid):
            if sid == "WALCL":
                raise ValueError("down")
            return self.serve(sid)
        out, doc = L.run(s3, serve=no_walcl, market=self.market, pause=0, log=lambda *_: None, now=NOW)
        self.assertFalse(out["ok"])
        self.assertIsNone(doc)
        self.assertEqual(s3.put, {})


if __name__ == "__main__":
    unittest.main(verbosity=1)
