"""Tests for justhodl-plumbing-gauges: the grading arithmetic (gauge_math) on small made-up series, the twenty-three
gauges (gauges) on cuts of the real record (ops 7258: the bank's two documents as it writes them, the banked OFR
hedge-fund-monitor series, the Treasury curve's fit errors since 1996; ops 7263-7265: the Fed's exchange rates, bill rate
and target, ICE BofA yields to worst, the repo board's two histories, the two official ten-year yields, the Eurosystem's
foreign-currency claims), and the handler end to end on an in-memory bucket. Deployed first on 2026-12-06;
version 1.1.0 (twenty-three gauges, the combined view) the same day.
Run: python run_tests.py"""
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
with gzip.open(os.path.join(HERE, "fixtures", "more-cut.json.gz"), "rb") as fh:
    MORE = json.loads(fh.read())
NOW = "2026-12-06T18:30:00Z"


def rows(cols):
    return [list(r) for r in zip(cols[0], cols[1])]


def daily(steps):
    """A target series as the warehouse serves it (one value a day), from the dates it changed."""
    from datetime import date, timedelta
    out, marks = [], steps["steps"] + [[steps["last"], None]]
    for (start, value), (stop, _) in zip(marks, marks[1:]):
        day, end = date.fromisoformat(start), date.fromisoformat(stop)
        while day < end:
            out.append([day.isoformat(), value])
            day += timedelta(days=1)
    out.append([steps["last"], steps["steps"][-1][1]])
    return out


SERVED = dict({k: rows(v) for k, v in MORE["fx"].items()}, **{k: rows(v) for k, v in MORE["ytw"].items()})
SERVED["DTB4WK"] = rows(MORE["DTB4WK"])
SERVED.update({k: daily(v) for k, v in MORE["targets"].items()})


def inputs():
    spread, note = G.splice_spread(rows(MORE["btp_history"]), MORE["italy"], MORE["germany"])
    return {"rde": FX["rde"], "dlod": FX["dlod"], "ofr": FX["ofr"], "curve": FX["curve"],
            "fx": {k: SERVED[k] for k in B.FX_LEGS}, "ytw": {y[1]: SERVED[y[1]] for y in B.YIELDS}, "btp": spread, "btp_note": json.dumps(note),
            "repo_target": rows(MORE["repo_target"]), "fx_claims": rows(MORE["fx_claims"]),
            "bill4w": G.over_target(SERVED["DTB4WK"], G.policy_target(SERVED["DFEDTAR"], SERVED["DFEDTARU"], SERVED["DFEDTARL"]))}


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


    def test_pace_grades_the_move_not_the_level(self):
        values = [100.0] * 5 + [104.0, 106.0, 109.0, 113.0, 90.0]
        g = G.grade_pace(values, 5, (5.0, 8.0, 12.0))
        self.assertEqual(g["grade"], [0, 0, 0, 0, 0, 0, 1, 2, 3, 0])
        self.assertEqual((g["pace"][4], round(g["pace"][8], 6), g["level"]), (None, 13.0, values))

    def test_either_way_is_strain(self):
        g = G.grade_either([0.0, 15.0, 35.0, 65.5, -74.0, -80.0, -130.0, -290.0], (15.0, 30.0, 60.0), (-75.0, -125.0, -175.0))
        self.assertEqual(g["grade"], [0, 1, 2, 3, 0, 1, 2, 3])
        self.assertEqual(G.far(0)(-290.0), 290.0)
        runs = G.stretches(["a", "b", "c"], [20.0, -200.0, 40.0], [1, 3, 2], stress=0)
        self.assertEqual((runs[0]["peak"], runs[0]["peak_date"], runs[0]["level"]), (-200.0, "b", 3))
        self.assertEqual(G.episode_reading(["a", "b", "c"], [20.0, -200.0, 40.0], [1, 3, 2], "a", "c", 0, stress=0)["value"], -200.0)

    def test_the_dollar_index_is_rebuilt_from_six_rates(self):
        legs = {"DEXUSEU": [["2024-01-02", 1.0942], ["2024-01-03", 1.0920]], "DEXJPUS": [["2024-01-02", 142.17], ["2024-01-03", 143.5]], "DEXUSUK": [["2024-01-02", 1.2625]],
                "DEXCAUS": [["2024-01-02", 1.3316]], "DEXSDUS": [["2024-01-02", 10.2192]], "DEXSZUS": [["2024-01-02", 0.8499]]}
        self.assertEqual(G.dollar_index(legs), [("2024-01-02", 102.235)])          # only the day all six printed
        real = G.dollar_index(SERVED)
        self.assertEqual((len(real), real[0][0], real[-1]), (6994, "1999-01-04", ("2026-11-23", 104.427)))

    def test_the_feds_target_and_a_rate_over_it(self):
        target = G.policy_target([["2008-12-15", 1.0]], [["2008-12-16", 0.25], ["2008-12-17", 0.25]], [["2008-12-16", 0.0], ["2008-12-17", 0.0]])
        self.assertEqual(target, {"2008-12-15": 1.0, "2008-12-16": 0.125, "2008-12-17": 0.125})
        over = G.over_target([["2008-12-12", 0.02], ["2008-12-15", 0.03], ["2008-12-17", 0.05], ["2008-12-19", 0.02], ["2009-01-15", 0.1]], target)
        self.assertEqual(over, [("2008-12-15", -97.0), ("2008-12-17", -7.5), ("2008-12-19", -10.5)])      # none before the first target; none once the target is ten days old

    def test_a_banked_spread_is_carried_on_only_where_the_two_agree(self):
        banked = [["2026-09-%02d" % d, 80.0 + d] for d in range(1, 11)]
        italy = [["2026-09-%02d" % d, 4.0 + 0.01 * d] for d in range(5, 14)]
        germany = [["2026-09-%02d" % d, 3.18] for d in range(5, 14)]
        joined, note = G.splice_spread(banked, italy, germany)
        self.assertEqual((joined[-1], len(joined), note), (("2026-09-13", 95.0), 13, {"banked_to": "2026-09-10", "joined": True, "overlap_days": 6, "overlap_gap": 2.0}))
        apart, note = G.splice_spread(banked, italy, [[d, 2.0] for d, _ in germany])
        self.assertEqual((len(apart), note["joined"], note["overlap_gap"]), (10, False, 120.0))
        self.assertEqual(G.splice_spread(banked, [], [])[1]["joined"], False)
        real, note = G.splice_spread(rows(MORE["btp_history"]), MORE["italy"], MORE["germany"])
        self.assertEqual((note, real[-1], len(real)), ({"banked_to": "2026-10-01", "joined": True, "overlap_days": 21, "overlap_gap": 3.3}, ("2026-12-04", 94.4), 7669))

    def test_months_carry_a_slow_gauge_and_stop_when_it_has_gone_quiet(self):
        months = G.month_range("2020-01-15", "2020-09-30")
        self.assertEqual((months[0], months[-1], len(months)), ("2020-01", "2020-09", 9))
        grades, ranks = G.monthly(["2020-02-10", "2020-02-20", "2020-05-05"], [5.0, 9.0, 1.0], [1, 3, 0], months, carry=2)
        self.assertEqual(grades, [None, 3, 3, 3, 0, 0, 0, None, None])
        self.assertEqual(ranks, [None, 66, 66, 66, 0, 0, 0, None, None])
        self.assertEqual(G.record_ranks([1.0, -5.0, 3.0], stress=0), [0, 66, 33])


DOC = B.build(inputs(), NOW)


class TheGaugesOnTheRealRecord(unittest.TestCase):
    def setUp(self):
        self.doc = DOC

    def test_twenty_three_gauges_in_six_groups(self):
        d = self.doc
        self.assertEqual((d["contract"], d["n"], [g["id"] for g in d["groups"]]), ("plumbing-gauges.v2", 23, ["reserves", "money", "treasury", "markets", "funds", "dealers"]))
        self.assertEqual([g["id"] for g in d["gauges"]], ["rde", "dlod_peak", "dlod_avg", "curve_fit", "basis_short", "basis_unwind", "repo_spike", "bill4w", "dxy", "ig_ytw", "hy_ytw",
                                                           "ccc_ytw", "eurohy_ytw", "em_ytw", "btp_bund", "fx_claims", "hf_leverage", "hf_repo", "hf_overnight",
                                                           "rv_leverage", "repo_top10", "scoos_terms", "scoos_leverage"])
        self.assertEqual(sum(len(g["gauges"]) for g in d["groups"]), 23)
        self.assertEqual(sorted(set(g["mode"] for g in d["gauges"])), ["band", "either", "floor", "pace", "record", "times"])
        for g in d["gauges"]:
            self.assertEqual((len(g["dates"]), len(g["grade"])), (g["n"], g["n"]), g["id"])
            self.assertFalse(any(k.startswith("_") or k == "x" for k in g), g["id"])           # working columns are not published; times normal is not stored twice
            for column in ("level", "normal", "pace", "rank"):
                self.assertEqual(len(g.get(column) or g["dates"]), g["n"], g["id"])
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

    def test_the_repo_rate_and_the_four_week_bill(self):
        repo, bill = gauge(self.doc, "repo_spike"), gauge(self.doc, "bill4w")
        self.assertEqual((repo["first"], repo["record"], repo["unit"], repo["stress"]), ("1998-02-20", {"value": 312.5, "date": "2019-09-17"}, "bp", "higher"))
        self.assertEqual([repo["episodes"][k]["level"] for k in ("ltcm1998", "repo2019", "mar2020", "lehman2008")], ["high", "extreme", "high", "normal"])
        self.assertEqual((repo["now"]["value"], repo["now"]["level"]), (5.5, "normal"))
        self.assertEqual((bill["first"], bill["stress"], bill["mode"], bill["record"]), ("2001-07-31", "either", "either", {"value": -290.0, "date": "2007-08-20"}))
        self.assertEqual((bill["episodes"]["lehman2008"], bill["now"]["value"], bill["now"]["level"]), ({"value": -194.0, "date": "2008-09-29", "level": "extreme"}, 23.5, "elevated"))
        up = next(a for a in bill["alarms"] if a["from"] <= "2022-07-21" <= a["to"])
        self.assertEqual((up["peak"], up["level"]), (49.5, "high"))

    def test_the_dollar_credit_and_europe(self):
        dxy = gauge(self.doc, "dxy")
        self.assertEqual((dxy["n"], dxy["first"], dxy["mode"], dxy["now"]["value"], dxy["now"]["pace"], dxy["now"]["level"]), (6994, "1999-01-04", "pace", 104.427, 5.58, "elevated"))
        self.assertEqual((dxy["episodes"]["lehman2008"]["level"], dxy["episodes"]["gilt2022"]["level"], dxy["record"]), ("extreme", "high", {"value": 120.855, "date": "2001-07-05"}))
        hy = gauge(self.doc, "hy_ytw")
        self.assertEqual((hy["first"], hy["record"], hy["now"]["value"], hy["now"]["level"], hy["episodes"]["mar2020"]["level"]),
                         ("1996-12-31", {"value": 22.66, "date": "2008-12-12"}, 8.58, "normal", "high"))
        self.assertEqual([(gauge(self.doc, k)["now"]["value"], gauge(self.doc, k)["now"]["level"]) for k in ("ig_ytw", "ccc_ytw", "eurohy_ytw", "em_ytw")],
                         [(6.0, "elevated"), (18.31, "elevated"), (6.74, "normal"), (6.73, "normal")])
        btp = gauge(self.doc, "btp_bund")
        self.assertEqual((btp["first"], btp["last"], btp["n"], btp["record"], btp["now"]["value"], btp["now"]["level"]),
                         ("1991-03-01", "2026-12-04", 7669, {"value": 727.0, "date": "1992-10-15"}, 94.4, "normal"))
        self.assertEqual((btp["episodes"]["aug2011"]["level"], btp["episodes"]["mar2020"]["level"]), ("extreme", "high"))
        self.assertIn('"joined": true', btp["attribution"])
        claims = gauge(self.doc, "fx_claims")
        self.assertEqual((claims["first"], claims["record"], claims["now"]["value"], claims["now"]["level"]), ("1999-01-01", {"value": 248.854, "date": "2008-12-05"}, 19.843, "normal"))
        self.assertEqual((claims["episodes"]["lehman2008"]["level"], claims["episodes"]["mar2020"]["level"], claims["episodes"]["repo2019"]["level"]), ("extreme", "extreme", "normal"))

    def test_the_combined_view_month_by_month(self):
        c, d = self.doc["combined"], self.doc
        self.assertEqual((c["months"][0], c["months"][-1], len(c["months"])), ("1991-03", "2026-12", 430))
        self.assertEqual(sorted(c["grade"]), sorted(g["id"] for g in d["gauges"]))
        for gid, row in c["grade"].items():
            self.assertEqual((len(row), len(c["rank"][gid]), set(row) <= set("-0123")), (430, 430, True), gid)
        at = lambda m: tuple(c[k][c["months"].index(m)] for k in ("have", "elevated", "high", "extreme"))  # noqa: E731
        self.assertEqual((at("1991-03"), at("2008-10"), at("2019-09"), at("2020-03")), ((1, 0, 0, 0), (13, 1, 5, 6), (23, 3, 3, 2), (23, 3, 10, 2)))
        self.assertEqual(at("2026-12"), (23, 7, 2, 0))             # the newest month: every gauge still stands, slow ones on their last reading
        self.assertEqual(c["grade"]["repo_spike"][c["months"].index("2019-09")], "3")
        self.assertEqual(c["grade"]["hf_leverage"][c["months"].index("2012-12")], "-")

    def test_the_headline_counts_what_the_gauges_say(self):
        h = self.doc["headline"]
        self.assertEqual(h["counts"], {"normal": 14, "elevated": 7, "high": 2, "extreme": 0})
        self.assertEqual([a["id"] for a in h["above_normal"]], ["dlod_peak", "hf_leverage", "rde", "curve_fit", "bill4w", "dxy", "ig_ytw", "ccc_ytw", "hf_repo"])
        self.assertEqual((h["worst"], h["late"], h["newest"]), ("high", ["basis_short", "basis_unwind"], "2026-12-04"))

    def test_a_missing_input_drops_its_gauges_and_too_few_stop_the_build(self):
        some = inputs()
        del some["rde"]
        doc = B.build(some, NOW)
        self.assertEqual((doc["n"], "rde" in [g["id"] for g in doc["gauges"]]), (22, False))
        del some["fx"]["DEXSZUS"]                                 # five of the six rates are not the index
        self.assertEqual(B.build(some, NOW)["n"], 21)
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
    for name, cols in (("D_REPO_TARGET", MORE["repo_target"]), ("D_BTP_BUND_D", MORE["btp_history"])):
        objects[L.REPO_HISTORY % name] = json.dumps({"id": name, "label": "as the repo board writes it", "dates": cols[0], "values": cols[1]}).encode()
    for name, obs in (("it-10y-tv", MORE["italy"]), ("de-10y-bbk", MORE["germany"])):
        objects[L.OFFICIAL_YIELD % name] = json.dumps({"id": name, "observations": [{"date": d, "value": v} for d, v in obs]}).encode()
    objects[L.DOLLAR_SHORTAGE] = json.dumps({"series": {"AUX_FX_EA": {"d": MORE["fx_claims"][0], "v": MORE["fx_claims"][1]}}}).encode()
    return objects


def serve(sid):
    return FX["cmt_days"][sid] if sid in FX["cmt_days"] else SERVED[sid]


def served(sid):
    return [[d, 4.0 + 0.1 * i] for d in ("2026-12-01", "2026-12-02") for i in [0]] if sid != "DGS30" else (_ for _ in ()).throw(ValueError("HTTP 500"))


class Handler(unittest.TestCase):
    def test_reads_the_warehouse_and_writes_one_document(self):
        s3 = Bucket(warehouse())
        out, doc = L.run(s3, serve=serve, log=lambda *_: None, pause=0)
        self.assertEqual(s3.puts, [L.OUT])
        written = json.loads(s3.objects[L.OUT])
        self.assertEqual((written["engine"], written["version"], written["n"], written["inputs_missing"]), ("justhodl-plumbing-gauges", "1.1.0", 22, []))
        self.assertEqual(written["left_out"], ["curve_fit"])                          # eight days of yields are not a record: the gauge is left out, not invented
        self.assertEqual((out["ok"], out["n"], out["dry_run"]), (True, 22, False))
        ids = [g["id"] for g in written["gauges"]]
        self.assertTrue(all(k in ids for k in ("repo_spike", "bill4w", "dxy", "hy_ytw", "btp_bund", "fx_claims")))
        btp = gauge(written, "btp_bund")
        self.assertEqual((btp["last"], btp["now"]["value"]), ("2026-12-04", 94.4))
        self.assertIn("to 2026-10-01; from then on Italy's ten-year yield less the Bundesbank's Bund yield", btp["attribution"])
        self.assertEqual(gauge(written, "bill4w")["now"]["value"], gauge(DOC, "bill4w")["now"]["value"])

    def test_a_dry_run_writes_nothing_and_a_missing_series_is_named(self):
        objects = warehouse()
        del objects[L.OFR_SERIES % "SCOOS-NET_HF_CREDITTERMS"]
        del objects[L.OFFICIAL_YIELD % "it-10y-tv"]
        del objects[L.DOLLAR_SHORTAGE]
        s3 = Bucket(objects)

        def some(sid):
            if sid in ("DEXJPUS", "DFEDTARL"):
                raise ValueError("HTTP 500")
            return serve(sid)
        out, doc = L.run(s3, serve=some, dry=True, log=lambda *_: None, pause=0)
        self.assertEqual((s3.puts, out["n"]), ([], 18))            # without: dealers' terms, the dollar index, the bill, the Eurosystem claims
        self.assertEqual(out["inputs_missing"], ["SCOOS-NET_HF_CREDITTERMS (KeyError)", "DEXJPUS (ValueError)", "DFEDTARL (ValueError)", "official ten-year yields (KeyError)",
                                                 "AUX_FX_EA (KeyError)"])
        btp = gauge(doc, "btp_bund")
        self.assertEqual(btp["last"], "2026-10-01")                # the banked record alone: nothing is invented past its end
        self.assertIn("could not be joined", btp["attribution"])

    def test_no_provider_is_asked_and_no_contact_string(self):
        for name in ("lambda_function.py", "gauges.py", "gauge_math.py"):
            text = open(os.path.join(HERE, "..", "source", name), encoding="utf-8").read()
            self.assertNotIn("\x40", text, name)
            for host in ("newyorkfed.org/medialibrary", "federalreserve.gov/paymentsystems/files", "data.financialresearch.gov", "api.stlouisfed.org", "tradingview", "bundesbank.de/statistic-rmi",
                         "data-api.ecb.europa.eu"):
                self.assertNotIn(host, text, name)


if __name__ == "__main__":
    unittest.main(verbosity=1)
