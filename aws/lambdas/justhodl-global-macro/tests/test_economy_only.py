"""A country without one economic figure gets no reading, and an ended series does not vote. No network, no AWS."""
import importlib.util
import sys
import types
import unittest
from datetime import date, timedelta
from pathlib import Path
from unittest import mock

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"
with mock.patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=lambda *a, **k: None),
                                   "managed_secret": types.SimpleNamespace(managed_secret=lambda *a, **k: "x")}):
    spec = importlib.util.spec_from_file_location("global_macro_engine", SRC)
    E = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(E)


def series(last, n=80, step=30, start=100.0):
    return [{"date": (last - timedelta(days=step * (n - 1 - i))).isoformat(), "value": start + i * 0.1} for i in range(n)]


class Economy(unittest.TestCase):
    def run_one(self, spec, last):
        shares = [{"price": 110.0}] * 59 + [{"price": 100.0}] * 5
        with mock.patch.object(E, "fetch_fred_series", side_effect=lambda sid, n_obs=24: series(last if sid != "FX" else date.today())), \
                mock.patch.object(E, "fetch_fmp_history", return_value=shares):
            return E.assemble_country(spec)

    def test_shares_and_currency_alone_are_no_reading(self):
        r = self.run_one(("IN", "India", None, None, None, "INDA", "FX", False), date.today())
        self.assertIsNone(r["composite_score"])
        self.assertEqual((r["regime"], r["n_components"]), ("UNKNOWN", 2))
        self.assertGreater(r["markets_only_score"], 50)

    def test_ended_series_does_not_vote(self):
        old = self.run_one(("DE", "Germany", None, "PMI", None, "EWG", "FX", True), date(2024, 3, 1))
        self.assertTrue(old["pmi"]["stale"])
        self.assertIsNone(old["composite_score"])
        new = self.run_one(("DE", "Germany", None, "PMI", None, "EWG", "FX", True), date.today() - timedelta(days=60))
        self.assertIsNotNone(new["composite_score"])


if __name__ == "__main__":
    unittest.main()
