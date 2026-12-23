"""justhodl-manufacturing: readings, the cycle scores and their test, the Richmond and AISI readers, world rows.

Khalid, 2026-12-12: "manufacturing and capacity utilization and industrial output should have their own engine". The
fixture is real public data (FRED copies of G.17, M3, BLS, regional Fed surveys, IMF metal prices; OECD KEI from the
warehouse) as ops 7582 read it on 2026-12-12, cut to 1988 onward.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import sys
import unittest
import zipfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
sys.path.insert(0, str(HERE.parents[3] / "aws" / "shared"))
import lambda_function as E  # noqa: E402
import mf_catalog as C  # noqa: E402

NOW = datetime(2026, 12, 12, 16, 30, tzinfo=timezone.utc)
FX = json.loads(gzip.decompress((HERE / "fixtures" / "sources_excerpt.json.gz").read_bytes()))


def src():
    kei = {a: {k: [tuple(p) for p in v] for k, v in d.items()} for a, d in FX["kei"].items()}
    return {"fred": FX["fred"], "kei": kei, "aisi": E.parse_aisi(FX["aisi_html"]), "missing": []}


class Readings(unittest.TestCase):
    def test_index_stats(self):
        pts = [["2025-%02d" % m, 100.0] for m in range(1, 13)] + [["2026-01", 101.0], ["2026-02", 102.0], ["2026-03", 103.0]]
        st = E.stats(pts, "idx")
        self.assertEqual(st["month"], "2026-03")
        self.assertAlmostEqual(st["yoy_pct"], 3.0, places=0)
        self.assertGreater(st["ann_3m_pct"], 0)

    def test_changes_are_percent_changes_not_log_changes(self):
        pts = [["2025-%02d" % m, 100.0] for m in range(11, 13)] + [["2026-%02d" % m, 100.0] for m in range(1, 11)] + [["2026-11", 111.95]]
        st = E.stats(pts, "usd")
        self.assertEqual((st["yoy_pct"], st["chg_1m_pct"]), (11.9, 11.95))

    def test_pct_stats_vs_long_run(self):
        pts = [["2020-%02d" % m, 80.0] for m in range(1, 13)] + [["2021-01", 77.0]]
        st = E.stats(pts, "pct")
        self.assertEqual(st["chg_12m"], -3.0)
        self.assertLess(st["vs_long_run"], 0)
        self.assertEqual(st["percentile"], 8)

    def test_catalog_has_no_duplicates(self):
        ids = C.fred_ids()
        self.assertEqual(len(ids), len(set(ids)))
        self.assertTrue(set(ids) <= set(FX["fred"]))


class Readers(unittest.TestCase):
    def test_aisi_tags_and_spaces(self):
        h = ('<p>In the week ending <strong>December 5, 2026</strong>, domestic raw steel production was 1,927,000&nbsp;net '
             'tons, while the capability utilization rate was 83.5 percent. Production was 1,728,000 net tons in the week '
             'ending December 5, 2025, while the capability utilization then was 75.4 percent.</p>')
        w = E.parse_aisi(h)
        self.assertEqual([x["week"] for x in w if x["current"]], ["2026-12-05"])
        self.assertEqual(w[0]["tons"], 1927000)
        # the live page (2026-12-12): "In the week ending on December 5, 2026 , domestic raw steel production was ..."
        live = ('In the week ending on December 5, 2026 , domestic raw steel production was 1,927,000 net tons, while the '
                'capability utilization rate was 83.5 percent. Production was 1,728,000 net tons in the week ending on '
                'December 5, 2025 , while the capability utilization then was 75.4 percent.')
        w = E.parse_aisi(live)
        self.assertEqual([x["week"] for x in w if x["current"]], ["2026-12-05"])
        self.assertEqual(sorted(x["week"] for x in w), ["2025-12-05", "2026-12-05"])

    def test_aisi(self):
        w = E.parse_aisi(FX["aisi_html"])
        self.assertEqual({x["week"] for x in w}, {"2026-12-05", "2025-12-05"})
        self.assertEqual([x for x in w if x["week"] == "2026-12-05"][0]["utilization"], 83.5)

    def test_richmond_excel_dates(self):
        rows = [{"A": "date", "N": "sa_mfg_composite", "P": "sa_mfg_new_orders_c"},
                {"A": "46327", "N": "3", "P": "2"}, {"A": "46296", "N": "#N/A", "P": "-1"}]
        r = E.richmond_from_rows(rows)
        self.assertEqual(r["composite"], [("2026-11", 3.0)])
        self.assertEqual(r["new_orders"][-1], ("2026-10", -1.0))

    def test_xlsx_table(self):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("xl/sharedStrings.xml", "<sst><si><t>date</t></si><si><t>sa_mfg_composite</t></si></sst>")
            z.writestr("xl/worksheets/sheet1.xml", '<worksheet><sheetData><row r="1"><c r="A1" t="s"><v>0</v></c>'
                       '<c r="B1" t="s"><v>1</v></c></row><row r="2"><c r="A2"><v>46327</v></c><c r="B2"><v>3</v></c>'
                       '</row></sheetData></worksheet>')
        rows = E.xlsx_table(buf.getvalue())
        self.assertEqual(rows[0], {"A": "date", "B": "sa_mfg_composite"})
        self.assertEqual(rows[1]["B"], "3")

    def test_kei_csv(self):
        txt = ("DATAFLOW,REF_AREA,FREQ,MEASURE,UNIT_MEASURE,ACTIVITY,ADJUSTMENT,TRANSFORMATION,TIME_PERIOD,OBS_VALUE\n"
               "x,DEU,M,PRVM,GR,C,Y,GY,2026-09,-1.5\nx,DEU,M,PRVM,IX,C,Y,_Z,2026-09,97\n"
               "x,DEU,M,PRVM,GR,BTE,Y,GY,2026-09,9\nx,DEU,Q,PRVM,GR,C,Y,GY,2026-Q3,1\n")
        k = E.kei_from_csv(txt)
        self.assertEqual(k["DEU"]["yoy"], [("2026-09", -1.5)])
        self.assertEqual(k["DEU"]["index"], [("2026-09", 97.0)])


class Build(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.doc, cls.hist = E.build(src(), NOW, log=lambda *a: None,
                                    market={"SPY": {"close": 600.0, "r12m": 12.0}, "XLI": {"close": 140.0, "r12m": 9.0}})

    def test_headline(self):
        h = self.doc["headline"]
        self.assertEqual(self.doc["data_month"], "2026-10")
        self.assertTrue(0 <= h["forward_score"] <= 100)
        self.assertIn(h["stage"], ("Booming", "About to boom", "Busting", "About to bust", "Leaning up", "Leaning down"))
        self.assertIn("capacity use", h["sentence"])

    def test_tables_lead_with_totals_then_strongest(self):
        out = self.doc["output"]
        self.assertEqual([r["key"] for r in out[:2]], ["total", "manufacturing"])
        rest = [r["yoy_pct"] for r in out[2:] if r.get("yoy_pct") is not None]
        self.assertEqual(rest, sorted(rest, reverse=True))
        self.assertEqual(self.doc["market"][0]["key"], "sp500")
        self.assertEqual(self.doc["world"][0]["area"], "USA")

    def test_out_of_sample_test_published(self):
        t = self.doc["test"]
        self.assertGreater(t["out_of_sample"]["months"], 150)
        self.assertGreater(t["out_of_sample"]["correlation"], 0.05)
        self.assertEqual(set(t["parts_out_of_sample"]), set(E.FORWARD_PARTS))

    def test_metals_verdict_and_live_check(self):
        self.assertIn("Not added", self.doc["metals_test"]["verdict"])
        self.assertEqual(len(self.doc["metals_live_check"]), 6)

    def test_steel_week(self):
        s = self.doc["steel_week"]
        self.assertEqual(s["yoy_pct"], 11.5)

    def test_history_score_stops_at_headline_month(self):
        scored = [r["m"] for r in self.hist["months"] if r["score"] is not None]
        self.assertEqual(max(scored), self.doc["data_month"])
        import mf_catalog
        self.assertEqual(mf_catalog.KEI_NAMES["HRV"], "Croatia")

    def test_history_months(self):
        ms = self.hist["months"]
        self.assertEqual(ms[0]["m"], "2000-01")
        self.assertEqual(ms[-1]["m"], "2026-10")
        self.assertTrue(any(r["rec"] for r in ms))
        self.assertIn("USA", self.hist["world"])

    def test_json_clean(self):
        json.dumps(self.doc, allow_nan=False)
        json.dumps(self.hist, allow_nan=False)


if __name__ == "__main__":
    unittest.main(verbosity=1)
