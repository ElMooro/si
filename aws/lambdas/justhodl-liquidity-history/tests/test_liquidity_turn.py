"""Khalid's liquidity turn line (liquidity_turn.py): equals his chart, its rule, the test, and that it never takes the first document down."""
import gzip
import json
import pathlib
import sys
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "source"), str(HERE.parents[2] / "shared")]
import liquidity_turn as T  # noqa: E402

FX = json.loads(gzip.decompress((HERE / "fixtures" / "liquidity-turn.json.gz").read_bytes()))
DOC = T.build(FX["fred"], FX["spx"], "2027-01-02", "2027-01-02T03:30:00Z")


class Line(unittest.TestCase):
    def test_equals_his_chart(self):
        c = T.copp({m: 1 / v for m, v in T.by_month(FX["fred"][T.SID]).items()})
        self.assertEqual(sorted(T.ym(m) for m in c), sorted(FX["chart"]))
        for m, v in c.items():
            self.assertAlmostEqual(v, FX["chart"][T.ym(m)], places=9)
        self.assertEqual((DOC["copp"], DOC["inverse"], DOC["yield"]), (-18.3, 0.1718, 5.82))      # the figures in his photos

    def test_state_and_dates(self):
        self.assertEqual((DOC["state"], DOC["since"], DOC["known"], DOC["end"]), ("falling", "2026-06", "2026-07", "2026-04"))

    def test_a_turn_needs_two_months(self):
        v = [1, 2, 3, 4, 3.5, 4.2, 4, 3.8, 3.9]
        s = T.states(dict(enumerate(v)))
        self.assertEqual([s.get(i) for i in range(9)], [None, None, "r", "r", "r", "r", "r", "f", "f"])
        R = T.reading(dict(enumerate(v)), s)
        self.assertEqual((R["state"], R["way"]), ("turning up", "down"))

    def test_missing_month_breaks_the_line_instead_of_bridging_it(self):
        x = {m: 1 / v for m, v in T.by_month(FX["fred"][T.SID]).items()}
        del x[2015 * 12]
        self.assertNotIn(2016 * 12 + 2, T.copp(x))


class Test(unittest.TestCase):
    def test_no_reading_uses_a_later_month(self):
        cut = {k: [r for r in v if r[0] < "2019-06-15"] for k, v in FX["fred"].items()}
        d = T.build(cut, [r for r in FX["spx"] if r[0] < "2019-06-15"], "2019-06-15", "x")
        mine = [t for t in DOC["turns"] if t["known"] <= "2019-06"]
        self.assertEqual([(t["known"], t["way"], t["end"]) for t in d["turns"]], [(t["known"], t["way"], t["end"]) for t in mine])
        self.assertEqual(d["copp_line"], DOC["copp_line"][:len(d["copp_line"])])

    def test_swings(self):
        x = dict(enumerate([50, 60, 80, 70, 50, 40, 45, 70, 90, 80]))
        self.assertEqual(T.swings(x), [(0, "r"), (2, "f"), (5, "r")])

    def test_timing_counts_months_early(self):
        self.assertEqual(T.timing([(100, "r"), (200, "f"), (300, "r")], [(96, "r"), (203, "f"), (320, "r")]), [(100, "r", 4), (200, "f", -3), (300, "r", None)])

    def test_a_line_that_leads_by_four_months_is_seen(self):
        L = T.liquidity(FX["fred"])
        sw = sorted((t - 4, w) for t, w in T.swings(L["all"]) if t > T.M0 + 5)
        s, now = {}, "f" if sw[0][1] == "r" else "r"
        for m in range(T.M0, max(L["all"]) + 1):
            now = dict(sw).get(m, now)
            s[m] = now
        r = T.judge(s, L, max(s))["all_all"]
        self.assertGreaterEqual(r["in_time"], r["n"] - 1)
        self.assertEqual(r["middle"], 4)
        self.assertLessEqual(r["luck_as_good"], 2)

    def test_the_record_and_the_words_agree(self):
        t = DOC["test"]["line"]["all_all"]
        self.assertEqual(t["n"], t["early"] + t["same"] + t["late"] + t["missed"])
        self.assertIn("in time for %d" % t["in_time"], DOC["say"][2])
        self.assertEqual(DOC["weight"], 0)
        self.assertEqual([c["id"] for c in DOC["test"]["crises"]], ["1998", "2008", "2019", "2020"])

    def test_kept_while_no_new_month(self):
        old = json.loads(json.dumps(DOC))
        old["test"]["mark"] = 1
        self.assertEqual(T.build(FX["fred"], FX["spx"], "2027-01-03", "x", old)["test"]["mark"], 1)
        old["test_key"][1] = "2026-10"
        self.assertNotIn("mark", T.build(FX["fred"], FX["spx"], "2027-01-03", "x", old)["test"])

    def test_estimate_is_labelled_and_only_for_months_not_out(self):
        fred = dict(FX["fred"])
        days = ["2026-%02d-%02d" % (m, d) for m in (10, 11, 12) for d in range(1, 21)]
        for k in T.HELP:
            fred[k] = [[d, 6.0 if d < "2026-12" else 6.1] for d in days]
        d = T.build(fred, FX["spx"], "2027-01-02", "x")
        self.assertEqual([(e["month"], e["yield"], e["whole"], e["way"]) for e in d["estimate"]], [("2026-12", 5.92, True, "down")])
        self.assertEqual(d["as_of"], "2026-11")

    def test_strict_json_and_size(self):
        self.assertLess(len(json.dumps(DOC, allow_nan=False)), 90000)


if __name__ == "__main__":
    unittest.main(verbosity=1)
