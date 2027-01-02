"""justhodl-category-odds: conditions, similar months, runs, the record and the document, on recorded real data.

The fixture is the monthly history the data proxy served on 2026-12-12 (from the brain-check fixture, ops 7625):
S&P 500, SPY, XLU, RSP, KRE and the FRED series the seven readings use (TOTRESNS stands in for the monetary base).
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
import co_core as C  # noqa: E402
import lambda_function as E  # noqa: E402

NOW = datetime(2026, 12, 12, 22, 0, tzinfo=timezone.utc)
DATA = json.loads(gzip.decompress((HERE / "fixtures" / "monthly_20261212.json.gz").read_bytes()))


class Core(unittest.TestCase):
    def test_months(self):
        self.assertEqual(C.month_add("2024-11", 3), "2025-02")
        self.assertEqual(C.month_add("2024-01", -1), "2023-12")
        self.assertEqual(len(C.months_between("2024-01", "2024-12")), 12)

    def test_episodes(self):
        self.assertEqual(C.episodes(["2001-01", "2001-02", "2001-05", "2002-01"]), [["2001-01", "2001-05"], ["2002-01", "2002-01"]])

    def test_runs(self):
        px = {}
        m = "2000-01"
        path = [100, 110, 120, 130, 100, 95, 90, 100, 110, 130, 150, 170, 180, 140, 130, 150, 165]
        for i in range(40):
            px[C.month_add(m, i)] = path[i % len(path)] * (1 + i / 400)
        out = C.runs(px, 0.20)
        self.assertTrue(out["done"])
        self.assertIn("gain_pct", out["now"])
        self.assertGreaterEqual(out["typical"]["n"], 1)

    def test_call(self):
        self.assertEqual(C.call({"n": 40, "episodes": 4, "up": 0.8, "median": 9}), "FAVORS")
        self.assertEqual(C.call({"n": 40, "episodes": 4, "up": 0.4, "median": -2}), "AGAINST")
        self.assertEqual(C.call({"n": 40, "episodes": 4, "up": 0.58, "median": 3}), "MIXED")
        self.assertEqual(C.call({"n": 5, "episodes": 1, "up": 1, "median": 9}), "TOO_FEW")

    def test_basket_and_splice(self):
        a = {"2000-01": 10, "2000-02": 11, "2000-03": 12.1}
        b = {"2000-01": 20, "2000-02": 20, "2000-03": 20}
        bk = C.basket([a, b])
        self.assertAlmostEqual(bk["2000-02"], 105.0)
        sp = C.splice({"2000-03": 50}, {"2000-01": 1, "2000-02": 2, "2000-03": 5})
        self.assertAlmostEqual(sp["2000-02"], 20.0)


class Document(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.doc, cls.cal = E.run(None, now=NOW, dry=True, data=DATA, log=lambda *a: None)

    def test_conditions(self):
        c = self.doc["conditions"]
        self.assertEqual(len(c["readings"]), 7)
        self.assertGreaterEqual(c["similar"]["full_year_months"], 1)
        self.assertGreaterEqual(c["similar"]["episodes"], 1)
        print("today", c["month"], [(x["id"], x["on"]) for x in c["readings"]], c["similar"])

    def test_categories(self):
        by = {x["id"]: x for x in self.doc["categories"]}
        self.assertIn("market", by)
        self.assertIn("defensive", by)          # basket from XLU alone in the fixture
        m = by["market"]
        for h in ("1m", "3m", "12m"):
            self.assertGreater(m["all"][h]["n"], 100)
        self.assertIn(m["verdict"], ("FAVORS", "AGAINST", "MIXED", "TOO_FEW"))
        self.assertIsNotNone(m["record"])
        print("market", m["verdict"], m["similar"]["12m"], m["all"]["12m"], m["record"], m["run"])

    def test_calendar(self):
        rows = self.cal["months"]
        self.assertEqual(len(rows[0]), 9)
        self.assertEqual(rows[-1][0], self.cal["today"])
        self.assertTrue(any(r[-1] for r in rows))

    def test_json(self):
        json.dumps(self.doc, allow_nan=False)
        json.dumps(self.cal, allow_nan=False)


if __name__ == "__main__":
    unittest.main(verbosity=1)
