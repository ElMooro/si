"""Each series votes once, names say what the series is, and survey balances change in points. No network, no AWS."""
import importlib.util
import sys
import types
import unittest
from collections import Counter
from datetime import date
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parents[1] / "shared"))
fake = {"boto3": types.SimpleNamespace(client=lambda *a, **k: None),
        "managed_secret": types.SimpleNamespace(managed_secret=lambda *a, **k: "x")}
with mock.patch.dict(sys.modules, fake):
    spec = importlib.util.spec_from_file_location("supply_engine", ROOT / "source/lambda_function.py")
    E = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(E)


class Signals(unittest.TestCase):
    def test_no_series_twice(self):
        n = Counter(s["symbol"] for s in E.INFLECTION_SIGNALS.values())
        self.assertEqual([k for k, v in n.items() if v > 1], [])
        self.assertNotIn("ISM_PMI", E.INFLECTION_SIGNALS)

    def test_balance_in_points(self):
        bars = [{"date": date(2026, m, 1), "close": v} for m, v in zip(range(6, 13), (10, 11, 12, 13, 5, -5.9, 7.4))]
        m = E.compute_metrics(bars, balance=True)
        self.assertIsNone(m["pct_change_30d"])
        self.assertEqual(m["change_30d_points"], 13.3)
        self.assertGreater(E.score_inflection(m, "up_is_tight")[0], 35)
        self.assertIn("pct_change_30d", E.compute_metrics(bars))
        self.assertTrue(E.BALANCES <= set(E.INFLECTION_SIGNALS))


if __name__ == "__main__":
    unittest.main()
