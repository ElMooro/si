"""Tests for justhodl-plumbing-gauges: the grading arithmetic (gauge_math) on small made-up series, the thirteen gauges
(gauges) on a cut of the real record (ops 7258, 2026-12-06: the bank's two documents as it writes them, the banked OFR
hedge-fund-monitor series, the Treasury curve's fit errors since 1996), and the handler end to end on an in-memory
bucket. Deployed first on 2026-12-06. Run: python run_tests.py"""
import gzip
import io
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import gauge_math as G  # noqa: E402
import gauges as B  # noqa: E402
import lambda_function as L  # noqa: E402

with gzip.open(os.path.join(HERE, "fixtures", "plumbing-cut.json.gz"), "rb") as fh:
    FX = json.loads(fh.read())
NOW = "2026-12-06T18:30:00Z"


def inputs():
    return {"rde": FX["rde"], "dlod": FX["dlod"], "ofr": FX["ofr"], "curve": FX["curve"]}


def gauge(doc, gid):
    return next(g for g in doc["gauges"] if g["id"] == gid)


class Arithmetic(unittest.TestCase):
    def test_times_needs_half_a_year_and_grades_by_multiples(self):
        values = [10.0] * 30 + [12.0, 13.0, 16.0, 21.0]
        g = G.grade_times(values, "w", steps=(1.25, 1.5, 2.0), least=1.0)
        self.assertIsNone(g["x"][20])                            # under half a year of weeks before it
        self.assertEqual(g["normal"][30], 10.0)
        self.assertEqual([round(x, 2) for x in g["x"][30:]], [1.2, 1.3, 1.6, 2.1])
        self.assertEqual(g["grade"][30:], [0, 1, 2, 3])          # no five years behind it yet: extreme stands on the multiple alone

    def test_extreme_is_kept_for_a_five_year_high(self):
        values = [10.0] * 60 + [40.0] + [10.0] * 60 + [21.0]
        g = G.grade_times(values, "w", steps=(1.25, 1.5, 2.0))
        self.assertEqual((g["grade"][60], round(g["x"][-1], 2), g["rank"][-1], g["grade"][-1]), (3, 2.1, 99, 2))

    def test_a_small_rise_is_not_an_alarm(self):
        values = [0.2] * 30 + [0.5]
        self.assertEqual(G.grade_times(values, "w", least=1.0)["grade"][-1], 0)
        self.assertEqual(G.grade_times(values, "w", least=0.1)["grade"][-1], 3)

    def test_smoothing_ignores_one_odd_observation(self):
        values = [5.0] * 20 + [30.0, 5.0, 5.0]
        self.assertEqual(G.smooth(values, 3)[20:], [5.0, 5.0, 5.0])
        self.assertEqual(G.smooth(values, 1), values)

    def test_record_grades_the_top_quarter_and_a_new_high(self):
        values = [float(v) for v in range(1, 21)] + [5.0, 15.0, 19.5, 25.0]
        g = G.grade_record(values)
        self.assertEqual(g["grade"][:16], [0] * 16)              # too short a record to grade
        self.assertEqual((g["rank"][20], g["grade"][20]), (20, 0))
        self.assertEqual((g["rank"][21], g["grade"][21]), (71, 0))
        self.assertEqual(g["grade"][22:], [2, 2])                # above nine tenths of the record; a new high
        low = G.grade_record([float(v) for v in range(20, 0, -1)] + [0.5], stress=-1)
        self.assertEqual(low["grade"][-1], 2)

    def test_floor_steps_work_in_both_directions(self):
        self.assertEqual(G.grade_floor([5.0, 10.0, 25.0, 78.0], (10.0, 25.0, 50.0))["grade"], [0, 1, 2, 3])
        self.assertEqual(G.grade_floor([2.0, -10.0, -17.4, -32.2], (-10.0, -15.0, -25.0), stress=-1)["grade"], [0, 1, 2, 3])

    def test_band_reads_the_new_york_feds_own_edges(self):
        g = G.grade_band([0.1, -0.33, -0.7, -1.34], [0.4, -0.11, -0.3, -0.94], [0.7, 0.11, -0.05, -0.48])
        self.assertEqual(g["grade"], [0, 1, 2, 3])

    def test_stretches_join_across_a_short_quiet_gap(self):
        dates = ["2020-01-%02d" % d for d in range(1, 11)]
        runs = G.stretches(dates, [1, 5, 6, 1, 7, 1, 1, 1, 9, 1], [0, 1, 2, 0, 1, 0, 0, 0, 3, 0], gap=1)
        self.assertEqual([(r["from"], r["to"], r["n"], r["level"], r["peak"], r["peak_date"]) for r in runs],
                         [("2020-01-02", "2020-01-05", 3, 2, 7, "2020-01-05"), ("2020-01-09", "2020-01-09", 1, 3, 9, "2020-01-09")])

    def test_change_and_episode_reading(self):
        self.assertEqual([None if v is None else round(v, 6) for v in G.change([100.0, 110.0, 99.0], 1)], [None, 10.0, -10.0])
        self.assertEqual(G.change([1.0, 3.0], 1, percent=False), [None, 2.0])
        dates = ["2020-03-06", "2020-03-13", "2020-03-20", "2020-03-27", "2020-04-03"]
        r = G.episode_reading(dates, [3.0, 9.0, 4.0, 2.0, 11.0], [0, 2, 1, 0, 3], "2020-03-09", "2020-03-27", 0)
        self.assertEqual(r, {"value": 9.0, "date": "2020-03-13", "level": 2})
        self.assertEqual(G.episode_reading(dates, [3.0, 9.0, 4.0, 2.0, 11.0], [0, 2, 1, 0, 3], "2020-03-09", "2020-03-27", 1)["value"], 11.0)
        self.assertIsNone(G.episode_reading(dates, [1.0] * 5, [0] * 5, "2021-01-01", "2021-01-05", 0))

    def test_a_smooth_curve_fits_itself_and_a_kink_shows(self):
        smooth = [(m, 4.0 + 0.5 * G._loadings(m, 1.8)[1] - 0.3 * G._loadings(m, 1.8)[2]) for _, m in G.MATURITIES]
        self.assertLess(G.fit_error(smooth), 0.01)
        kinked = [(m, y + (0.25 if m == 20.0 else 0.0)) for m, y in smooth]
        self.assertGreater(G.fit_error(kinked), 4.0)
        self.assertIsNone(G.fit_error(smooth[:7]))

    def test_the_real_curve_in_september_2008_and_now(self):
        errors = G.curve_errors(FX["cmt_days"], since="2008-01-01")
        self.assertEqual(sorted(errors), ["2008-09-15", "2008-09-16", "2008-09-17", "2008-09-18", "2008-09-19", "2026-12-01", "2026-12-02", "2026-12-03"])
        self.assertEqual(errors["2008-09-17"], FX["curve"]["2008-09-17"])
        self.assertGreater(errors["2008-09-17"], 20.0)
        self.assertEqual(G.curve_errors(FX["cmt_days"], known={"2008-09-17": 1.0}, since="2008-01-01")["2008-09-17"], 1.0)


DOC = B.build(inputs(), NOW)


class TheGaugesOnTheRealRecord(unittest.TestCase):
    def setUp(self):
        self.doc = DOC

    def test_thirteen_gauges_in_four_groups(self):
        d = self.doc
        self.assertEqual((d["contract"], d["n"], [g["id"] for g in d["groups"]]), ("plumbing-gauges.v1", 13, ["reserves", "treasury", "funds", "dealers"]))
        self.assertEqual([g["id"] for g in d["gauges"]], ["rde", "dlod_peak", "dlod_avg", "curve_fit", "basis_short", "basis_unwind", "hf_leverage", "hf_repo", "hf_overnight",
                                                           "rv_leverage", "repo_top10", "scoos_terms", "scoos_leverage"])
        self.assertEqual(sum(len(g["gauges"]) for g in d["groups"]), 13)
        for g in d["gauges"]:
            self.assertEqual((len(g["dates"]), len(g["grade"])), (g["n"], g["n"]), g["id"])
            self.assertEqual(g["dates"], sorted(set(g["dates"])), g["id"])
            self.assertTrue(g["what"] and g["how"] and g["publisher"] and g["url"], g["id"])
            self.assertEqual(g["now"]["level"], G.LEVELS[g["grade"][-1]], g["id"])
        self.assertFalse(d["calls_eligible"] or d["execution_eligible"])

    def test_reserve_scarcity_reads_the_band(self):
        g = gauge(self.doc, "rde")
        self.assertEqual((g["first"], g["last"], g["now"]["value"], g["now"]["level"], g["stress"]), ("2010-01-20", "2026-11-16", -0.3268, "elevated", "lower"))
        self.assertEqual(sorted(g["bands"]), ["p16", "p2_5", "p84", "p97_5"])
        self.assertEqual((g["episodes"]["repo2019"]["level"], g["episodes"]["mar2023"]["level"]), ("extreme", "normal"))
        long_one = next(a for a in g["alarms"] if a["from"] <= "2019-09-16" <= a["to"])
        self.assertEqual((long_one["from"], long_one["to"], long_one["level"]), ("2018-08-27", "2020-08-18", "extreme"))

    def test_daylight_overdrafts(self):
        g = gauge(self.doc, "dlod_peak")
        self.assertEqual((g["first"], g["unit"], g["record"]), ("1994-04-27", "$bn", {"value": 275.563, "date": "2008-10-08"}))
        self.assertEqual((g["episodes"]["lehman2008"]["value"], g["episodes"]["lehman2008"]["level"]), (275.563, "high"))
        self.assertEqual((g["now"]["date"], g["now"]["value"], g["now"]["level"], g["now"]["x"]), ("2026-09-30", 9.406, "high", 1.53))
        self.assertEqual(sum(1 for a in g["alarms"] if a["level"] == "extreme"), 1)

    def test_the_curve_gauge_since_1996(self):
        g = gauge(self.doc, "curve_fit")
        self.assertEqual((g["first"], g["n"], g["freq"]), ("1996-01-02", 7736, "d"))
        self.assertEqual((g["episodes"]["lehman2008"]["level"], g["episodes"]["aug2007"]["level"], g["episodes"]["repo2019"]["level"]), ("extreme", "extreme", "normal"))
        self.assertEqual((g["now"]["value"], g["now"]["level"], g["now"]["late"]), (10.34, "elevated", False))

    def test_the_basis_trade_and_its_unwind(self):
        size, move = gauge(self.doc, "basis_short"), gauge(self.doc, "basis_unwind")
        self.assertEqual((size["last"], size["now"]["value"], size["record"]["date"]), ("2026-10-13", 877.16, "2024-10-22"))
        self.assertTrue(size["now"]["late"])                      # the cut is the bank before its refresh reached this dataset
        self.assertEqual((move["episodes"]["taper2013"]["level"], move["episodes"]["mar2020"]["level"], move["episodes"]["mar2020"]["value"]), ("extreme", "high", -17.377))
        self.assertEqual(move["stress"], "lower")

    def test_hedge_funds_and_dealers(self):
        self.assertEqual((gauge(self.doc, "hf_leverage")["now"]["value"], gauge(self.doc, "hf_leverage")["now"]["level"]), (2.5155, "high"))
        self.assertEqual((gauge(self.doc, "hf_repo")["now"]["value"], gauge(self.doc, "hf_repo")["now"]["level"]), (61.37, "elevated"))
        terms = gauge(self.doc, "scoos_terms")
        self.assertEqual((terms["record"], terms["episodes"]["mar2020"]["level"], terms["now"]["level"]), ({"value": 78.26, "date": "2020-06-30"}, "extreme", "normal"))
        self.assertEqual(gauge(self.doc, "scoos_leverage")["episodes"]["apr2025"]["level"], "elevated")

    def test_the_headline_counts_what_the_gauges_say(self):
        h = self.doc["headline"]
        self.assertEqual(h["counts"], {"normal": 8, "elevated": 3, "high": 2, "extreme": 0})
        self.assertEqual([a["id"] for a in h["above_normal"]], ["dlod_peak", "hf_leverage", "rde", "curve_fit", "hf_repo"])
        self.assertEqual((h["worst"], h["late"], h["newest"]), ("high", ["basis_short", "basis_unwind"], "2026-12-03"))

    def test_a_missing_input_drops_its_gauges_and_too_few_stop_the_build(self):
        some = inputs()
        del some["rde"]
        doc = B.build(some, NOW)
        self.assertEqual((doc["n"], "rde" in [g["id"] for g in doc["gauges"]]), (12, False))
        with self.assertRaises(ValueError):
            B.build({"rde": FX["rde"], "dlod": FX["dlod"], "ofr": {}}, NOW)


class Bucket:
    def __init__(self, objects):
        self.objects, self.puts = dict(objects), []

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objects[Key] = Body
        self.puts.append(Key)


def warehouse():
    objects = {L.RDE_KEY: json.dumps(FX["rde"]).encode(), L.DLOD_KEY: json.dumps(FX["dlod"]).encode()}
    for m, body in FX["ofr"].items():
        objects[L.OFR_SERIES % m] = gzip.compress(json.dumps({m: body}).encode())
    return objects


def served(sid):
    return [[d, 4.0 + 0.1 * i] for d in ("2026-12-01", "2026-12-02") for i in [0]] if sid != "DGS30" else (_ for _ in ()).throw(ValueError("HTTP 500"))


class Handler(unittest.TestCase):
    def test_reads_the_warehouse_and_writes_one_document(self):
        s3 = Bucket(warehouse())
        out, doc = L.run(s3, serve=lambda sid: FX["cmt_days"][sid], log=lambda *_: None, pause=0)
        self.assertEqual(s3.puts, [L.OUT])
        written = json.loads(s3.objects[L.OUT])
        self.assertEqual((written["engine"], written["version"], written["n"], written["inputs_missing"]), ("justhodl-plumbing-gauges", "1.0.0", 12, []))
        self.assertEqual(written["left_out"], ["curve_fit"])                          # eight days of yields are not a record: the gauge is left out, not invented
        self.assertEqual((out["ok"], out["n"], out["dry_run"]), (True, 12, False))

    def test_a_dry_run_writes_nothing_and_a_missing_series_is_named(self):
        objects = warehouse()
        del objects[L.OFR_SERIES % "SCOOS-NET_HF_CREDITTERMS"]
        s3 = Bucket(objects)
        out, doc = L.run(s3, serve=lambda sid: FX["cmt_days"][sid], dry=True, log=lambda *_: None, pause=0)
        self.assertEqual((s3.puts, out["n"], out["inputs_missing"]), ([], 11, ["SCOOS-NET_HF_CREDITTERMS (KeyError)"]))

    def test_no_provider_is_asked_and_no_contact_string(self):
        for name in ("lambda_function.py", "gauges.py", "gauge_math.py"):
            text = open(os.path.join(HERE, "..", "source", name), encoding="utf-8").read()
            self.assertNotIn("\x40", text, name)
            for host in ("newyorkfed.org/medialibrary", "federalreserve.gov/paymentsystems/files", "data.financialresearch.gov", "api.stlouisfed.org"):
                self.assertNotIn(host, text, name)


if __name__ == "__main__":
    unittest.main(verbosity=1)
