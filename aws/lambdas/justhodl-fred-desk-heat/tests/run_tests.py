"""Tests for justhodl-fred-desk-heat on made-up series (shapes like the real ones: weekly Wednesday H.4.1 levels in
millions of dollars, daily ICE BofA spreads and yields in percent, total return indexes), and the handler on an in-memory
bucket. Run: python run_tests.py"""
import json
import math
import os
import sys
import unittest
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import fh_common as C  # noqa: E402
import soma_heat as S  # noqa: E402
import bofa_heat as B  # noqa: E402
import lambda_function as L  # noqa: E402

NOW = datetime(2026, 12, 16, 23, 30, tzinfo=timezone.utc)


def weeks(start, end):
    d = date.fromisoformat(start)
    while d.weekday() != 2:
        d += timedelta(days=1)
    out = []
    while d.isoformat() <= end:
        out.append(d.isoformat())
        d += timedelta(days=7)
    return out


def days(start, end):
    d, out = date.fromisoformat(start), []
    while d.isoformat() <= end:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def soma_raw():
    """total = parts; a QE-like jump in 2020 and a run-off from mid 2022; long record 1996-2018 agrees with WSHOSHO."""
    raw = {}
    wk = weeks("2002-12-18", "2026-12-09")

    def total(d):
        y = int(d[:4]) + int(d[5:7]) / 12.0
        if y < 2020.2:
            return 600000 + (y - 2003) * 20000
        if y < 2022.5:
            return 940000 + (y - 2020.2) * 1500000
        return 940000 + 2.3 * 1500000 - (y - 2022.5) * 300000
    share = {"WSHOBL": 0.08, "WSHONBNL": 0.55, "WSHONBIIL": 0.06, "WSHOICL": 0.02, "WSHOMCB": 0.28, "WSHOFADSL": 0.01}
    raw["WSHOSHO"] = [[d, total(d)] for d in wk]
    for k, s in share.items():
        raw[k] = [[d, total(d) * s] for d in wk]
    raw["WSHOTSL"] = [[d, total(d) * 0.71] for d in wk]
    raw["RESPPALGUONNWW"] = [[d, total(d) * 0.63] for d in wk]
    for i, k in enumerate(["TREAS15", "TREAS1590", "TREAS911Y", "TREAS1T5", "TREAS5T10", "TREAS10Y"]):
        raw[k] = [[d, total(d) * 0.71 * (i + 1) / 21] for d in wk]
    # the long record: weekly back to 1996, equal to the total where both print, ends 2018
    lw = weeks("1996-01-03", "2018-12-26")
    raw["RAGSOTBO"] = [[d, (total(d) if d >= "2002-12-18" else 380000 + (int(d[:4]) - 1996) * 30000)] for d in lw]
    # a long record that disagrees: must not be joined
    raw["RAGSOUSB"] = [[d, 999999.0] for d in lw]
    raw["WUPSHO"] = [[d, 50000.0] for d in wk]
    return raw


def bofa_raw():
    raw = {}
    dd = days("1996-12-31", "2026-12-15")
    for n, g, oas, ey, ytw, tr in B.INDEXES:
        base = 1.0 if "High Yield" not in n and "CCC" not in n else 4.0
        if "CCC" in n:
            base = 9.0
        s, t = [], 100.0
        rows_o, rows_e, rows_y, rows_t = [], [], [], []
        for i, d in enumerate(dd):
            o = base * (1 + 0.4 * math.sin(i / 700.0)) + (2.0 * base if "2008-09" <= d <= "2009-06" else 0)
            t *= 1.0002
            rows_o.append([d, round(o, 2)])
            rows_e.append([d, round(o + 3.0, 2)])
            rows_y.append([d, round(o + 2.9, 2)])
            rows_t.append([d, round(t, 3)])
        raw[oas], raw[ey], raw[ytw], raw[tr] = rows_o, rows_e, rows_y, rows_t
    return raw


SOMA = S.build(soma_raw(), "2026-12-16T23:30:00Z")
BOFA = B.build(bofa_raw(), "2026-12-16T23:30:00Z")


class Common(unittest.TestCase):
    def test_clean_and_lookups(self):
        self.assertEqual(C.clean([["2020-01-02", "2"], ["2020-01-01", 1], ["2020-01-02", 3], ["2020-01-03", "."]]),
                         [("2020-01-01", 1.0), ("2020-01-02", 3.0)])
        line = C.Line([("2020-01-01", 1.0), ("2020-01-08", 2.0)])
        self.assertEqual(line.at("2020-01-07"), ("2020-01-01", 1.0))
        self.assertIsNone(line.at("2020-03-01", tolerance=10))
        self.assertIsNone(line.at("2019-12-31"))

    def test_splice_only_when_the_records_agree(self):
        new = [("2003-01-01", 100.0), ("2003-01-08", 101.0)]
        rows, note = C.splice(new, [("2002-12-25", 99.0), ("2003-01-01", 100.5)])
        self.assertEqual(rows[0], ("2002-12-25", 99.0))
        self.assertIsNotNone(note)
        rows, note = C.splice(new, [("2002-12-25", 50.0), ("2003-01-01", 50.0)])
        self.assertEqual(rows, new)
        self.assertIsNone(note)

    def test_expanding_rank_has_no_look_ahead(self):
        r = C.expanding_rank(list(range(20)))
        self.assertIsNone(r[5])
        self.assertEqual(r[19], 100.0)
        r2 = C.expanding_rank(list(range(20)) + [-1])
        self.assertEqual(r2[:20], r)


class Soma(unittest.TestCase):
    def test_totals_first_and_every_line_present(self):
        self.assertEqual(SOMA["rows"][0]["id"], "WSHOSHO")
        ids = [r["id"] for r in SOMA["rows"]]
        self.assertIn("WSHOBL", ids)
        self.assertIn("MBS15", SOMA["missing"])          # not in the made-up inputs: reported, not invented
        self.assertEqual(SOMA["as_of"], "2026-12-09")

    def test_long_record_joined_only_where_it_agrees(self):
        tot = SOMA["rows"][0]
        self.assertEqual(tot["start"], "1996-01-03")
        self.assertEqual(tot["hist"][0][0], "1996-01")
        bills = [r for r in SOMA["rows"] if r["id"] == "WSHOBL"][0]
        self.assertEqual(bills["start"], "2002-12-18")
        self.assertIsNone(bills["joined"])

    def test_changes_shares_and_states(self):
        tot = SOMA["rows"][0]
        self.assertLess(tot["d"]["w52"], 0)
        self.assertAlmostEqual(tot["d"]["w52"], -300.0, delta=15)
        bills = [r for r in SOMA["rows"] if r["id"] == "WSHOBL"][0]
        self.assertAlmostEqual(bills["share"], 8.0, delta=0.1)
        self.assertEqual(len(tot["wk"]), 26)
        self.assertEqual(SOMA["state"], "shrinking")
        states = [e["state"] for e in SOMA["episodes"]]
        self.assertIn("buying", states)
        self.assertEqual(states[-1], "shrinking")
        self.assertIn("2008", tot["years"])
        self.assertIsNotNone(tot["rank"]["w52"])
        self.assertTrue(SOMA["read"].startswith("Week of 2026-12-09"))


class Bofa(unittest.TestCase):
    def test_us_corporate_first_and_all_indexes(self):
        self.assertEqual(BOFA["rows"][0]["n"], "US Corporate")
        self.assertEqual(len(BOFA["rows"]), 48)
        self.assertEqual(BOFA["as_of"], "2026-12-15")

    def test_units_and_record(self):
        hy = [r for r in BOFA["rows"] if r["n"] == "US High Yield"][0]
        self.assertTrue(100 < hy["oas"]["lvl"] < 2000)            # basis points
        self.assertTrue(3 < hy["ey"]["lvl"] < 30)                 # percent
        self.assertEqual(hy["rec"]["hi"][0][:4], "2008")
        self.assertIsNotNone(hy["rec"]["pct_5y"])
        self.assertAlmostEqual(hy["tr"]["r"]["y1"], (1.0002 ** 261 - 1) * 100, delta=0.3)
        self.assertIn("1997", hy["years"])
        self.assertIsNotNone(hy["state"])

    def test_pairs(self):
        keys = [p["k"] for p in BOFA["pairs"]]
        self.assertEqual(keys[0], "hy_ig")
        hyig = BOFA["pairs"][0]
        self.assertGreater(hyig["gap"]["lvl"], 0)


class Handler(unittest.TestCase):
    class S3:
        def __init__(self):
            self.put = {}

        def put_object(self, **kw):
            self.put[kw["Key"]] = kw["Body"]

    def test_writes_both_and_one_failure_does_not_stop_the_other(self):
        raw = dict(soma_raw())
        raw.update(bofa_raw())

        def serve(sid):
            if sid not in raw:
                raise KeyError(sid)
            return raw[sid]
        s3 = self.S3()
        out = L.run(s3, serve=serve, now=NOW, log=lambda *_: None, workers=2)
        self.assertTrue(out["ok"])
        self.assertEqual(set(s3.put), {"data/soma-heat.json", "data/bofa-heat.json"})
        json.loads(s3.put["data/soma-heat.json"])

        del raw["WSHOSHO"]
        s3 = self.S3()
        out = L.run(s3, serve=serve, now=NOW, log=lambda *_: None, workers=2)
        self.assertFalse(out["ok"])
        self.assertEqual(set(s3.put), {"data/bofa-heat.json"})

    def test_dry_run_writes_nothing(self):
        raw = bofa_raw()
        s3 = self.S3()
        out = L.run(s3, desk="bofa", serve=lambda s: raw[s], dry=True, now=NOW, log=lambda *_: None, workers=2)
        self.assertTrue(out["ok"])
        self.assertEqual(s3.put, {})


if __name__ == "__main__":
    res = unittest.main(exit=False, verbosity=1).result
    n = res.testsRun
    if res.wasSuccessful():
        print("%d tests passed" % n)
    sys.exit(0 if res.wasSuccessful() else 1)
