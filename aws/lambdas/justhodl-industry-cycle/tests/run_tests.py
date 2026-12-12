"""justhodl-industry-cycle: the measures, the no-look-ahead scoring, the stages, the published test and the build.

Khalid, 2026-12-12: "build an engine for Strong ve weak industries based on pending orders, manufacturing employment
in that sector, trade statistic for that industry, firing, and what capacity is each industry runnjng at ... predict
which industries are about to boom and which are about to bust". The fixture is real public data (FRED, BLS, the
Census M3 bank, Census trade) as ops 7541/7542 read it on 2026-12-12, cut to 13 manufacturing industries.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import math
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
sys.path.insert(0, str(HERE.parents[3] / "aws" / "shared"))
import ic_catalog as C  # noqa: E402
import ic_fetch as F  # noqa: E402
import ic_model as M  # noqa: E402
import lambda_function as E  # noqa: E402

FX = json.loads(gzip.decompress((HERE / "fixtures" / "sources_excerpt.json.gz").read_bytes()))
NOW = datetime(2026, 12, 12, 16, 20, tzinfo=timezone.utc)


def excerpt_catalog():
    """The catalog cut to the fixture's industries."""
    class Cut:
        pass
    cut = Cut()
    for k in dir(C):
        if not k.startswith("_"):
            setattr(cut, k, getattr(C, k))
    cut.MANUFACTURING = [r for r in C.MANUFACTURING if r[0] in FX["keep"]]
    cut.OTHER = C.OTHER[:2]
    return cut


class Measures(unittest.TestCase):
    def test_orders_momentum_on_steady_growth(self):
        no = {i: 100 * (1.01 ** i) for i in range(0, 60)}
        m = M.measures({"no": no, "vs": dict(no)})
        i = 40
        self.assertAlmostEqual(m["orders_3m"][i], math.log(1.01 ** 3) * 400, places=6)
        self.assertAlmostEqual(m["orders_yoy"][i], math.log(1.01 ** 12) * 100, places=6)
        self.assertAlmostEqual(m["book_to_bill"][i], 0.0, places=9)

    def test_zscores_never_look_ahead(self):
        s = {i: math.sin(i / 5.0) + i * 0.01 for i in range(200)}
        z1 = M.zscores(s)
        s2 = dict(s)
        s2[199] = 1e6
        z2 = M.zscores(s2)
        for i in range(198):
            if i in z1:
                self.assertEqual(z1[i], z2[i])
        self.assertNotIn(10, z1)                 # needs MIN_HIST months first
        self.assertLessEqual(max(abs(v) for v in z2.values()), M.CLIP)

    def test_capacity_gap_needs_five_years(self):
        cu = {i: 75.0 + (i % 7) for i in range(130)}
        m = M.measures({"cu": cu})
        self.assertNotIn(50, m["cu_gap"])
        self.assertIn(100, m["cu_gap"])

    def test_stages(self):
        self.assertEqual(E.stage_of(80, 70), "Booming")
        self.assertEqual(E.stage_of(80, 30), "About to boom")
        self.assertEqual(E.stage_of(20, 70), "About to bust")
        self.assertEqual(E.stage_of(20, 30), "Busting")
        self.assertEqual(E.stage_of(50, 50), "Neutral")
        self.assertIsNone(E.stage_of(None, 50))

    def test_best_month_waits_for_current_parts(self):
        comp = {i: 0.1 for i in range(100, 121)}
        parts = [{i: 1 for i in range(0, 121)}, {i: 1 for i in range(0, 119)}, {i: 1 for i in range(0, 60)}]
        self.assertEqual(E.best_month(comp, parts), 118)   # the discontinued third part is ignored


class Catalog(unittest.TestCase):
    def test_ids(self):
        self.assertEqual(C.jolts_id("320000", "LD"), "JTS320000000000000LDR")
        self.assertTrue(all(C.is_ces(s) for s in C.ces_series()))
        self.assertFalse(any(C.is_ces(s) for s in C.fred_series()))
        self.assertEqual(len(set(r[0] for r in C.MANUFACTURING)), len(C.MANUFACTURING))

    def test_m3_bank_reader(self):
        rows = [["cell_value", "data_type_code", "category_code", "seasonally_adj", "time"],
                ["10", "NO", "33S", "yes", "2026-09"], ["11", "NO", "33S", "yes", "2026-10"],
                ["99", "NO", "33S", "no", "2026-10"], ["5", "MPCNO", "33S", "yes", "2026-10"]]
        out, miss = F.m3_from_bank(rows, ["33S", "34S"], log=lambda *a: None)
        self.assertEqual(out["33S:NO"], [("2026-09", 10.0), ("2026-10", 11.0)])
        self.assertEqual(miss, [("34S", "not in bank")])


class Build(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        real = E.C
        E.C = excerpt_catalog()
        try:
            src = {k: FX[k] for k in ("fred", "ces", "jolts", "m3", "trade")}
            src["missing"] = {}
            market = {"SPY": {"date": "2026-12-11", "close": 600.0, "r1m": 1.0, "r3m": 3.0, "r12m": 12.0},
                      "SMH": {"date": "2026-12-11", "close": 300.0, "r1m": 2.0, "r3m": 9.0, "r12m": 30.0, "r3m_vs_spy": 6.0}}
            cls.doc, cls.hist = E.build(src, NOW, log=lambda *a: None, market=market)
        finally:
            E.C = real

    def test_bench_on_top_then_leaders(self):
        self.assertEqual(self.doc["bench"][0]["name"], "S&P 500 (SPY)")
        self.assertEqual(self.doc["bench"][0]["market"]["close"], 600.0)
        self.assertEqual(self.doc["bench"][1]["key"], "all_manufacturing")
        scores = [r["forward_score"] for r in self.doc["manufacturing"] if r["forward_score"] is not None]
        self.assertEqual(scores, sorted(scores, reverse=True))
        self.assertEqual([r["rank"] for r in self.doc["manufacturing"]], list(range(1, len(self.doc["manufacturing"]) + 1)))

    def test_rows_carry_readable_numbers_and_reasons(self):
        mach = next(r for r in self.doc["manufacturing"] if r["key"] == "machinery")
        self.assertEqual(mach["forward_month"], "2026-10")
        self.assertIsNotNone(mach["now"]["capacity_use_pct"])
        self.assertIsNotNone(mach["now"]["payrolls_thousands"])
        self.assertIsNotNone(mach["now"]["backlog_bn"])
        self.assertIsNotNone(mach["now"]["exports_yoy_pct"])
        self.assertTrue(mach["why"])
        semis = next(r for r in self.doc["manufacturing"] if r["key"] == "semiconductors")
        self.assertIn("computers and electronics", " ".join(semis["notes"]))
        self.assertEqual(semis["market"]["r3m_vs_spy"], 6.0)
        food = next(r for r in self.doc["manufacturing"] if r["key"] == "food")
        self.assertIn("shipments stand in", " ".join(food["notes"]))

    def test_published_test_still_holds(self):
        t = self.doc["test"]
        chosen = next(v for v in t["variants"] if v["chosen"])
        self.assertGreater(chosen["in_sample"]["mean_ic"], 0.08)
        self.assertGreater(chosen["out_of_sample"]["mean_ic"], 0.05)
        self.assertEqual(t["in_sample_years"], "1996-01 to 2009-12")
        self.assertTrue(t["episodes"])
        self.assertTrue(t["caveats"])

    def test_json_is_clean(self):
        json.dumps(self.doc, allow_nan=False)
        json.dumps(self.hist, allow_nan=False)
        self.assertIn("machinery", self.hist["series"])
        self.assertTrue(self.hist["series"]["machinery"][0][0] >= E.HISTORY_FROM)

    def test_signals_follow_the_thresholds(self):
        import types
        seen = []
        fake = types.ModuleType("signals_emit")

        def log_signal(table, st, t, direction, windows, px, **kw):
            seen.append((st, t, direction, windows, kw.get("benchmark")))
            return True
        fake.log_signal = log_signal
        sys.modules["signals_emit"] = fake
        doc = json.loads(json.dumps(self.doc))
        semis = next(r for r in doc["manufacturing"] if r["key"] == "semiconductors")
        semis["forward_score"] = 80
        semis["market"] = {"close": 300.0}
        food = next(r for r in doc["manufacturing"] if r["key"] == "food")
        food["forward_score"] = 50
        food["market"] = {"close": 80.0}
        food["etf"] = "XLP"
        n = E.log_signals(doc, table=object(), log=lambda *a: None)
        self.assertEqual(n, 1)
        self.assertEqual(seen[0], ("industry_cycle", "SMH", "OUTPERFORM", [30, 91, 182], "SPY"))


if __name__ == "__main__":
    res = unittest.main(exit=False, verbosity=1).result
    sys.exit(0 if res.wasSuccessful() else 1)
