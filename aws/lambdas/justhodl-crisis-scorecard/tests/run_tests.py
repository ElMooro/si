"""justhodl-crisis-scorecard: point-in-time reads, the event study's arithmetic, each replay's formula on small
made-up inputs, the crisis score's weighting, and a whole build on synthetic history.

The synthetic history is invented for the tests only (a calm series with a bump at each episode day); the engine
itself reads only real published data.
"""
from datetime import date, datetime, timezone
from pathlib import Path
import json
import math
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
sys.path.append(str(Path(__file__).resolve().parents[3] / "shared"))
import cs_inputs as I  # noqa: E402
import cs_replay as R  # noqa: E402
import cs_study as T  # noqa: E402
import lambda_function as E  # noqa: E402
from cs_series import Series, auc, expanding_pct, rolling_pct, fridays, iso, ordinal, pct_le, pct_mid  # noqa: E402

DAYS = [ordinal(d) for _, d, *_ in T.EPISODES]


def bump(o, height=1.0, width=40, lead=30):
    """Largest near each episode day, peaking `lead` days before it."""
    x = 0.0
    for d in DAYS:
        x = max(x, height * math.exp(-((o - (d - lead)) / width) ** 2))
    return x


def daily(sid, base, height, start="1995-01-02", end="2026-12-10", lag=1, freq="d", step=1, wiggle=0.05, lead=30):
    a, b = ordinal(start), ordinal(end)
    pts = [(iso(o), base + height * bump(o, lead=lead) + wiggle * math.sin(o / 17.0)) for o in range(a, b + 1, step)]
    return Series(sid, pts, freq=freq, lag=lag)


class SeriesTests(unittest.TestCase):
    def test_lag_hides_unpublished(self):
        s = Series("x", [("2020-01-01", 1), ("2020-01-08", 2)], freq="w")
        self.assertEqual(s.at(ordinal("2020-01-10")), 1)      # the 8 Jan value is public on 15 Jan
        self.assertEqual(s.at(ordinal("2020-01-15")), 2)
        self.assertIsNone(s.at(ordinal("2019-12-31")))
        self.assertIsNone(s.at(ordinal("2020-06-01"), max_age=30))

    def test_window_and_fridays(self):
        s = Series("x", [("2020-01-%02d" % d, d) for d in range(1, 11)], lag=0)
        self.assertEqual(s.window(ordinal("2020-01-05"), count=3), [3.0, 4.0, 5.0])
        self.assertEqual(s.window(ordinal("2020-01-05"), count=3, include_current=False), [2.0, 3.0, 4.0])
        f = fridays(ordinal("2020-01-01"), ordinal("2020-01-31"))
        self.assertEqual([iso(x) for x in f], ["2020-01-03", "2020-01-10", "2020-01-17", "2020-01-24", "2020-01-31"])

    def test_stats(self):
        self.assertEqual(pct_le(3, [1, 2, 3, 4]), 75.0)
        self.assertAlmostEqual(auc([1, 2, 3, 4], [False, False, True, True]), 1.0)
        self.assertAlmostEqual(auc([1, 1, 1, 1], [False, True, False, True]), 0.5)
        self.assertIsNone(auc([1, 2], [True, True]))
        p = expanding_pct([1, 2, 3, None, 4], min_n=2)
        self.assertEqual(p, [None, 100.0, 100.0, None, 100.0])
        self.assertEqual(expanding_pct([4, 3, 2, 1], min_n=1), [100.0, 50.0, 100.0 / 3, 25.0])
        # a ten-year window forgets: 9 is the top of its last three readings even after a 10 left the window
        self.assertEqual(rolling_pct([10, 1, 2, 9], window=3, min_n=1), [100.0, 50.0, 200.0 / 3, 100.0])
        self.assertEqual(rolling_pct([1, None, 1], window=2, min_n=2), [None, None, 100.0])

    def test_inputs_parse(self):
        csv = b"Date,OFR FSI,Credit,Funding,Volatility\n2020-03-16,10.1,2,3,4\n2020-03-17,9.5,2,3,.\n"
        o = I.ofr(fetch=lambda url, timeout=60: csv)
        self.assertEqual(o["ofr_fsi"].v, [10.1, 9.5])
        self.assertEqual(len(o["ofr_volatility"]), 1)
        doc = {"series": {"EA_CISS": {"d": ["2020-03-13"], "v": [0.4]}, "CLIFS_DE": {"d": ["2020-03-13"], "v": [1]}}}
        self.assertEqual(sorted(I.ciss(doc)), ["EA_CISS"])
        ts = int(datetime(2020, 3, 16, 20, tzinfo=timezone.utc).timestamp())
        sp = I.spx({"bars": [[ts, 1, 1, 1, 2386.1, 0], [ts + 86400, 1, 1, 1, None, 0]]})
        self.assertEqual((iso(sp.o[0]), sp.v), ("2020-03-16", [2386.1]))

    def test_fred_keeps_going_after_a_refusal(self):
        calls = []

        def fetch(url, timeout=45):
            calls.append(url)
            if "NFCI" in url:
                raise OSError("refused")
            return json.dumps({"obs": [["2020-01-%02d" % d, d] for d in range(1, 13)]}).encode()
        out, errors = I.fred(deadline=1e18, fetch=fetch, sleep=lambda s: None, ids=["NFCI", "STLFSI4"])
        self.assertIn("STLFSI4", out)
        self.assertEqual(errors.get("NFCI"), "OSError")


class StudyTests(unittest.TestCase):
    def setUp(self):
        self.grid = fridays(E.START, ordinal("2026-12-04"))
        self.spx = daily("SPX", 1000, -300, lead=-20, wiggle=5)       # falls after each episode day
        self.falls = T.forward_falls(self.grid, self.spx)

    def test_leading_reading_is_scored_as_leading(self):
        s = daily("x", 0.0, 10.0)
        vals = [s.at(t) for t in self.grid]
        ev = T.evaluate(self.grid, vals, [v >= 5 for v in vals], self.falls)
        line = ev["own_line"]
        self.assertEqual(line["episodes_covered"], 7)
        self.assertEqual(line["episodes_hit"], 7)
        self.assertGreater(line["median_lead_days"], 14)
        self.assertEqual(line["false_alarms"], 0)
        self.assertGreater(ev["auc_episode"], 0.9)
        self.assertEqual(T.verdict(ev), "leads")

    def test_noise_is_no_edge(self):
        vals = [math.sin(i * 1.7) for i in range(len(self.grid))]
        ev = T.evaluate(self.grid, vals, [v > 0.99 for v in vals], self.falls)
        self.assertLess(abs(ev["auc_episode"] - 0.5), 0.1)
        self.assertIn(T.verdict(ev), ("no edge", "misses too often"))

    def test_choose_caps_and_blend(self):
        s = daily("x", 0.0, 10.0)
        good = [s.at(t) for t in self.grid]
        res = {}
        for name, v in (("a", good), ("b", good), ("c", [x * 0.5 for x in good])):
            ev = T.evaluate(self.grid, v, [x >= 5 for x in v], self.falls)
            ev["_auc_wo"] = T.auc_by_leaving_out(self.grid, v)
            res[name] = ev
        w, picks = T.choose(res, {"one": ("a",), "two": ("b",), "three": ("c",)})
        self.assertAlmostEqual(sum(w.values()), 1.0, places=3)
        self.assertTrue(all(x <= T.CHANNEL_CAP + 1e-6 for x in w.values()))
        score = T.blend(self.grid, res, w, picks)
        self.assertEqual(len(score), len(self.grid))
        self.assertEqual(T.band(95), "CRISIS")
        self.assertEqual(T.band(10), "CALM")
        self.assertEqual(T.band(84, 85), "ELEVATED")
        self.assertEqual(T.band(85, 85), "STRESSED")
        self.assertEqual(T.band(95, 85), "CRISIS")
        self.assertEqual(T.band(59, 85), "CALM")
        w2, _ = T.choose(res, {"one": ("a",)}, exclude="March 2020")
        self.assertEqual(list(w2), ["one"])

    def test_score_is_mean_of_top_three_channels(self):
        res = {n: {"pct": [p]} for n, p in (("a", 95.0), ("b", 90.0), ("c", 80.0), ("d", 20.0), ("e", 10.0), ("f", 5.0))}
        w = {c: 1 / 6.0 for c in "abcdef"}
        picks = {c: (c, 0.7) for c in "abcdef"}
        self.assertEqual(T.blend([0], res, w, picks), [88.33])
        self.assertEqual(T.blend([0], res, w, picks, top=None), [50.0])
        res2 = {n: {"pct": [p]} for n, p in (("a", 95.0), ("b", None), ("c", None), ("d", None), ("e", None), ("f", None))}
        self.assertEqual(T.blend([0], res2, w, picks), [None])

    def test_a_short_record_cannot_be_picked(self):
        s = daily("x", 0.0, 10.0, start="2019-01-01")
        v = [s.at(t) for t in self.grid]
        ev = T.evaluate(self.grid, v, [x is not None and x >= 5 for x in v], self.falls)
        self.assertLess(ev["common_line"]["episodes_covered"], 5)
        self.assertEqual(T.choose({"a": ev}, {"one": ("a",)})[0], {})


class ReplayTests(unittest.TestCase):
    grid = fridays(ordinal("2018-01-05"), ordinal("2020-12-25"))

    def test_credit_label_ladder(self):
        self.assertEqual(R.label_value(R.credit_label(9.0, 3.0, 2.0, -0.1)), 92)
        self.assertEqual(R.credit_label(3.0, -0.5, 0.8, 1.0), "BENIGN")
        self.assertEqual(R.label_value("BENIGN"), 50)          # crisis-composite read every calm label as 50
        self.assertEqual(R.label_value("STRESS_BUILDING"), 70)

    def test_funding_plumbing_tga_units(self):
        S = {k: daily(k, 1000.0, 0.0, start="2017-01-01", end="2021-01-01", freq="w", lag=2, step=7)
             for k in ("WALCL", "WRESBAL", "WLCFLPCL", "H41RESPPALDKNWW", "SWPT")}
        S["WTREGEN"] = daily("WTREGEN", 400000.0, 300000.0, start="2017-01-01", end="2021-01-01", freq="w", lag=2, step=7, wiggle=0)
        S["RRPONTSYD"] = daily("RRPONTSYD", 0.0, 0.0, start="2017-01-01", end="2021-01-01")
        a = R.funding_plumbing(self.grid, S)
        b = R.funding_plumbing(self.grid, S, fixed=True)
        self.assertEqual(len(a["values"]), len(self.grid))
        self.assertNotEqual([x for x in a["values"] if x is not None], [x for x in b["values"] if x is not None])

    def test_fed_lending_rule(self):
        """Khalid 2026-12-14: banks' Fed borrowing going exponential. Calm at $0.1bn, a jump to $350bn in 13 weeks is CRISIS."""
        o0 = ordinal("2022-06-01")
        pts = [(iso(o0 + 7 * i), 100.0 if i < 40 else 100.0 + 27000.0 * (i - 39)) for i in range(60)]
        S = {"WLCFLL": Series("WLCFLL", pts, freq="w", lag=2)}
        grid = [o0 + 7 * i + 2 for i in range(60)]
        out = R.fed_lending(grid, S)
        self.assertIsNone(out["values"][5])
        self.assertFalse(out["alarm"][30])
        self.assertLess(out["values"][30], 85)
        self.assertTrue(out["alarm"][52])
        self.assertEqual(out["values"][52], 99.8)
        self.assertEqual(R.lending_band(10.0, 2.0), "CALM")
        self.assertEqual(R.lending_band(2.5, 435.0), "CRISIS")
        self.assertIn("fed_lending", E.CHANNELS["funding and dollar"])

    def test_level_and_change(self):
        s = Series("x", [(iso(t - 1), 100 + i) for i, t in enumerate(self.grid)], lag=1)
        lv = R.level(self.grid, s, alarm_at=110)
        self.assertEqual(lv["values"][0], 100)
        self.assertTrue(lv["alarm"][20])
        ch = R.change_pct(self.grid, s, weeks=13)
        self.assertIsNone(ch["values"][5])
        self.assertAlmostEqual(ch["values"][13], 13.0)

    def test_canary_reads_newest_month_end(self):
        months = [{"day": "20200131", "pct_earned": 50}, {"day": "20200229", "pct_earned": 95}]
        r = R.canary_record(fridays(ordinal("2020-02-07"), ordinal("2020-03-13")), months)
        self.assertEqual(r["values"][:5], [50.0, 50.0, 50.0, 50.0, 95.0])   # 29 Feb 2020 is a Saturday
        self.assertTrue(r["alarm"][4])


def synthetic_inputs():
    S = {}
    for sid, (freq, lag) in I.FRED.items():
        if freq in ("w", "m", "q"):
            step = {"w": 7, "m": 30, "q": 91}[freq]
            S[sid] = daily(sid, 1.0, 2.0, freq=freq, lag=lag, step=step)
        else:
            S[sid] = daily(sid, 2.0, 3.0, lag=lag)
    ofr = {k: daily(k, 0.0, 10.0, start="2000-01-03", lag=2) for k in ("ofr_fsi", "ofr_credit", "ofr_funding", "ofr_volatility")}
    ciss = {k: daily(k, 0.05, 0.4, start="1999-01-01", step=7, lag=3)
            for k in ["EA_CISS"] + ["CISS_" + c for c in R.SYS_CISS] + ["SOV_" + c for c in R.SYS_SOV]}
    spx = daily("SPX", 1000, -300, start="1990-01-02", lead=-20, wiggle=5)
    months = [{"day": date.fromordinal(o).strftime("%Y%m%d"), "pct_earned": 50 + 45 * bump(o)}
              for o in range(ordinal("1995-01-31"), ordinal("2026-11-30"), 30)]
    return S, ofr, ciss, spx, months


class BuildTests(unittest.TestCase):
    def test_whole_build(self):
        S, ofr, ciss, spx, months = synthetic_inputs()
        card, score, hist = E.build(S, ofr, ciss, spx, months, now=datetime(2026, 12, 11, 16, tzinfo=timezone.utc))
        ids = {e["id"] for e in card["engines"]}
        for need in ("systemic_stress", "credit_stress", "bank_stress", "funding_plumbing_fixed", "canary_warroom"):
            self.assertIn(need, ids)
        self.assertTrue(card["benchmarks"])
        self.assertIsNotNone(score["score"])
        self.assertIn(score["band"], [b for _, b in T.bands(score["alarm_at"])])
        self.assertAlmostEqual(sum(score["record_share"].values()), 1.0, places=3)
        self.assertEqual(set(score["leave_one_out"]), set(T.SCORED_GROUPS))
        self.assertEqual(len(hist["weeks"]), len(hist["crisis_score"]))
        for e in card["engines"]:
            self.assertNotIn("pct", e)
            self.assertIn("verdict", e)

    def test_his_lists_have_a_third_of_the_say_and_the_score_without_them_stays(self):
        plug = {"day": "2026-12-27", "targets": {"crisis-score": {"on": True, "lean": 0.9, "share": 1 / 3, "own": [float(x) for x in range(101)], "mix": [x / 50 - 1 for x in range(101)], "lists": [], "what": "x",
        "odds": {"own": [i / 60 for i in range(21)], "mix": [i / 40 for i in range(21)], "usual": 0.19, "hit": "a fall"}}}}
        doc = {"score": 70.6, "band": "WATCH", "alarm_at": 85, "combine": "mean"}
        self.assertEqual(E.with_lists(dict(doc), None), doc)
        d = E.with_lists(dict(doc), plug)
        self.assertEqual(d["without_lists"], {"score": 70.6, "band": "WATCH"})
        self.assertTrue(70.6 < d["score"] <= 100)
        self.assertEqual(d["band"], T.band(d["score"], 85))


if __name__ == "__main__":
    unittest.main(verbosity=1)
