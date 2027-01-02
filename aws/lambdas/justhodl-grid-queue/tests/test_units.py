"""Dates, unreadable signatures and the size of the sector estimate. No network, no AWS."""
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parents[1] / "shared"))
with mock.patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=lambda *a, **k: None)}):
    spec = importlib.util.spec_from_file_location("grid_queue_engine", ROOT / "source/lambda_function.py")
    G = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(G)


class Units(unittest.TestCase):
    def test_spreadsheet_dates(self):
        self.assertEqual(G.sheet_day("42856.2916666667"), "2017-05-01")
        self.assertEqual(G.sheet_day("12/31/2027"), "12/31/2027")
        self.assertEqual(G.sheet_day(""), "")

    def test_no_signature_found_is_unknown_not_zero(self):
        gaps = []
        b = G._mk_iso("NYISO", [{"mw": 500.0, "status": "", "ia": ""}], "u", "status_regex", gaps)
        self.assertIsNone(b["mw_with_executed_ia"])
        self.assertEqual(b["headline_mw"], 500.0)
        self.assertTrue(gaps)
        b = G._mk_iso("CAISO", [{"mw": 500.0, "ia": "Executed"}, {"mw": 1, "ia": ""}], "u", "column", gaps)
        self.assertEqual(b["mw_with_executed_ia"], 500.0)

    def test_the_shock_is_a_share(self):
        src = (ROOT / "source/lambda_function.py").read_text(encoding="utf-8")
        self.assertIn("_shock = (_shock or 0) / _base", src)


if __name__ == "__main__":
    unittest.main()
