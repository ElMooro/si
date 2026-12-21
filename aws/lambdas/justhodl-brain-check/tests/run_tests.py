"""justhodl-brain-check: the rule tests, the verdicts, the document and the new-note count, on recorded real data.

The fixture is the month-by-month history of the 34 series the rules read, as the data proxy served it on 2026-12-12
(ops 7625). No note text is used anywhere: the new-note count is tested on made-up notes.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
sys.path.insert(0, str(HERE.parents[3] / "aws" / "shared"))
import bc_core as C  # noqa: E402
import lambda_function as E  # noqa: E402

NOW = datetime(2026, 12, 12, 17, 30, tzinfo=timezone.utc)
DATA = json.loads(gzip.decompress((HERE / "fixtures" / "monthly_20261212.json.gz").read_bytes()))
DOC, _ = E.run(None, now=NOW, dry=True, data=DATA, notes=[], log=lambda *a: None)
BY = {r["key"]: r for r in DOC["rules"]}


class Core(unittest.TestCase):
    def test_monthly(self):
        self.assertEqual(C.to_monthly([["2024-01-05", 1], ["2024-01-20", 3], ["bad", 1], ["2024-02-01", "4"]]),
                         {"2024-01": 2.0, "2024-02": 4.0})
        self.assertEqual(C.to_monthly([["2024-01-05", 1], ["2024-01-20", 3]], "max"), {"2024-01": 3})
        self.assertEqual(C.carry({"2024-01": 5.0, "2024-04": 6.0}), {"2024-01": 5.0, "2024-02": 5.0, "2024-03": 5.0,
                                                                     "2024-04": 6.0, "2024-05": 6.0, "2024-06": 6.0})

    def test_lag_and_onsets(self):
        meas = {"2020-%02d" % i: v for i, v in enumerate([0, 1, 1, 0, 0, 0, 0, 0, 0, 1, 1, 0], start=1)}
        on, onsets = C.fired_months(meas, C.make_fire(">", 0.5), lag=1, gap=6)
        self.assertTrue(on["2020-03"])  # February's reading is usable in March
        self.assertFalse(on["2020-02"])
        self.assertEqual(onsets, ["2020-03", "2020-11"])  # six quiet months in between, so a second event
        on2, onsets2 = C.fired_months(meas, C.make_fire(">", 0.5), lag=0, gap=5)
        self.assertEqual(onsets2, ["2020-02", "2020-10"])

    def test_targets(self):
        s = {"2020-%02d" % i: v for i, v in enumerate([100, 90, 80, 120], start=1)}
        self.assertAlmostEqual(C.fwd_pct(s, 3)["2020-01"], 20.0)
        dd = C.fwd_drawdown(s, 2)
        self.assertAlmostEqual(dd["2020-01"], -20.0)
        rec = {"2020-%02d" % i: v for i, v in enumerate([0, 0, 1, 1, 0, 0], start=1)}
        r = C.fwd_recession(rec, 2)
        self.assertEqual((r["2020-01"], r["2020-02"]), (100.0, 100.0))
        self.assertNotIn("2020-03", r)


class Document(unittest.TestCase):
    def test_every_rule_is_tested_on_real_data(self):
        self.assertEqual(len(DOC["rules"]), len(C.RULES))
        self.assertEqual(DOC["series_read"], 34)
        self.assertFalse([r["key"] for r in DOC["rules"] if r["verdict"] == "no_data"])

    def test_held_first_then_strongest(self):
        order = [C.VERDICT_ORDER[r["verdict"]] for r in DOC["rules"]]
        self.assertEqual(order, sorted(order))

    def test_findings_of_2026_12_12(self):
        # what the review reported: these held up in both eras, these did not
        self.assertEqual(BY["oil_spike_stocks"]["verdict"], "held")
        self.assertEqual(BY["credit_first"]["verdict"], "held")
        for k in ("resteepen", "first_cut", "dollar_oil_em"):
            self.assertEqual(BY[k]["verdict"], "held_thin", k)
        for k in ("dollar_surge", "vix_high", "breadth_narrow", "utilities_lead", "fed_bs_shrink", "yen_surge"):
            self.assertEqual(BY[k]["verdict"], "failed", k)
        self.assertEqual(BY["halving"]["verdict"], "too_few")

    def test_known_events(self):
        self.assertIn("2007-07", BY["credit_first"]["onsets"])
        self.assertIn("2019-08", BY["first_cut"]["onsets"])
        self.assertIn("2007-06", BY["resteepen"]["onsets"])
        self.assertIn("2020-03", BY["hy_widen"]["onsets"])

    def test_halves_and_robustness(self):
        r = BY["oil_spike_stocks"]
        self.assertEqual([h["span"] for h in r["halves"]], [["1996-01", "2009-12"], ["2010-01", "2025-12"]])
        self.assertLess(r["halves"][0]["diff"], -3)
        self.assertLess(r["halves"][1]["diff"], -3)
        self.assertTrue(r["robust"]["same"])
        self.assertEqual(len(r["robust"]["checks"]), 2)

    def test_spx_first_and_chart(self):
        self.assertEqual(DOC["spx"]["month"], "2026-12")
        self.assertEqual(DOC["spx_chart"][0][0], "1996-01")
        self.assertTrue(all(len(p) == 3 for p in BY["credit_first"]["chart"]))
        self.assertIn("2008-06", DOC["recessions"])

    def test_document_is_plain_json_and_small(self):
        body = json.dumps(DOC, allow_nan=False)
        self.assertLess(len(body), 900_000)

    def test_firing_now_only_ideas_with_a_record(self):
        for f in DOC["firing_now"]:
            self.assertIn(f["verdict"], ("held", "held_thin", "partly"))


class Intake(unittest.TestCase):
    def test_counts_new_notes_by_theme_without_text(self):
        old = {"created": E.REVIEWED["newest_ms"] - 1, "text": "dollar"}
        new = [{"created": E.REVIEWED["newest_ms"] + 10, "text": "The dollar and high yield spreads"},
               {"created": E.REVIEWED["newest_ms"] + 20, "text": "CPI inflation is sticky"},
               {"created": E.REVIEWED["newest_ms"] + 30, "text": "grocery list"}]
        it = E.intake({"intake_new": 1}, notes=[old] + new, log=lambda *a: None)
        self.assertEqual(it["new_since_review"], 3)
        self.assertEqual(it["new_since_last_run"], 2)
        self.assertEqual(it["tested_themes"], {"Dollar": 1, "Credit": 1})
        self.assertEqual(it["untested_topics"], {"Inflation": 1})
        self.assertEqual(it["no_market_theme"], 1)
        self.assertNotIn("high yield spreads", json.dumps(it))
        self.assertNotIn("text", it)

    def test_store_unreachable(self):
        E_http = E.http_json

        def boom(*a, **k):
            raise OSError("down")
        E.http_json = boom
        E._service_token_saved = E._service_token
        E._service_token = lambda: "x"
        try:
            it = E.intake({}, log=lambda *a: None)
        finally:
            E.http_json = E_http
            E._service_token = E._service_token_saved
        self.assertFalse(it["ok"])


DATA2 = json.loads(gzip.decompress((HERE / "fixtures" / "monthly_20261221.json.gz").read_bytes()))
DOC2, _ = E.run(None, now=datetime(2026, 12, 21, 17, 30, tzinfo=timezone.utc), dry=True, data=DATA2, notes=[],
                log=lambda *a: None)
import bc_expr as X  # noqa: E402
import bc_round2 as R2  # noqa: E402
import bc_rules2 as RL2  # noqa: E402


class Round2(unittest.TestCase):
    """Round 2 (2026-12-21): the whole brain and the TradingView notes, 446 tested ideas, on 139 recorded series."""

    def test_every_rule_parses_on_known_series_and_targets(self):
        for r in RL2.RULES2:
            used = X.names_in(r["expr"])
            self.assertTrue(used <= set(R2.VOCAB), r["key"])
            self.assertIn(r["target"], C.TARGETS, r["key"])
            self.assertIn(r["dir"], (-1, 1))
        self.assertEqual(len({r["key"] for r in RL2.RULES2}), len(RL2.RULES2))

    def test_round1_unchanged_on_the_wider_data(self):
        by = {r["key"]: r["verdict"] for r in DOC2["rules"]}
        self.assertEqual(by["oil_spike_stocks"], "held")
        self.assertEqual(by["credit_first"], "held")
        self.assertEqual(DOC2["series_read"], 139)

    def test_every_round2_idea_runs(self):
        self.assertEqual(len(DOC2["rules2"]), len(RL2.RULES2))
        self.assertFalse([r["key"] for r in DOC2["rules2"] if r["verdict"] in ("no_data", "error")])
        self.assertEqual(sum(DOC2["counts2"].values()), len(RL2.RULES2))

    def test_luck_checks(self):
        held = [r for r in DOC2["rules2"] if r["verdict"] in ("held", "held_thin")]
        self.assertTrue(1 <= len(held) <= 60)
        for r in held:
            self.assertLessEqual(r["p_shift"], R2.P_THIN)
            self.assertTrue(all(x["verdict"] in ("held", "held_thin") for x in r["robust"] or []), r["key"])
        self.assertGreater(DOC2["counts2"].get("chance", 0), 0)

    def test_perturb_scales_thresholds_not_windows(self):
        self.assertEqual(R2.perturb("chg(dgs10, 6) < -0.8", 1.25), "chg(dgs10, 6) < -1.0")
        self.assertEqual(R2.perturb("(pct(oil, 12) > 50) & cross_up(t10y2y, 0.4)", 0.5),
                         "(pct(oil, 12) > 25.0) & cross_up(t10y2y, 0.2)")

    def test_expr_language_refuses_anything_else(self):
        for bad in ("__import__('os')", "spx.d", "[1, 2]", "lambda: 1", "spx if vix else oil", "1 < spx < 2"):
            with self.assertRaises(Exception):
                X.names_in(bad)

    def test_known_events_round2(self):
        by = {r["key"]: r for r in DOC2["rules2"]}
        # industrial production turning negative on the year came before the 2001, 2008 and 2020 job losses
        self.assertEqual(by["g4_018"]["verdict"], "held")
        self.assertEqual(by["g4_018"]["target"], "unrate_12m")

    def test_document_parts_and_privacy(self):
        for k in ("rules2", "counts2", "by_topic", "wisdom", "review2", "method2"):
            self.assertIn(k, DOC2)
        self.assertNotIn("_charts2", DOC2)
        self.assertTrue(set(DOC2["wisdom"]) <= {"checklist", "risk_check", "weighting", "behavior", "tested_rule"})
        self.assertEqual(DOC2["review2"]["distinct_ideas"], 880)
        body = json.dumps(DOC2, allow_nan=False)
        self.assertLess(len(body), 2_500_000)
        self.assertTrue(E.LAST_CHARTS)


if __name__ == "__main__":
    unittest.main(verbosity=1)
