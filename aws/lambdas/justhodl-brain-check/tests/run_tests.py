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


if __name__ == "__main__":
    unittest.main(verbosity=1)
