"""An ended series keeps its last level but carries no turn, move or place in its range. No network, no AWS."""
import importlib.util
import sys
import types
import unittest
from datetime import date, timedelta
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parents[1] / "shared"))
with mock.patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=lambda *a, **k: None),
                                   "managed_secret": types.SimpleNamespace(managed_secret=lambda *a, **k: "x")}):
    spec = importlib.util.spec_from_file_location("macro_predict_engine", ROOT / "source/lambda_function.py")
    E = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(E)


def row(last):
    vals = [100 + (60 - i if i < 50 else i - 40) * 0.5 for i in range(60)]
    pts = [{"date": (last - timedelta(days=30 * (59 - i))).isoformat(), "value": v} for i, v in enumerate(vals)]
    with mock.patch.dict(sys.modules, {"blackswan_resolver": types.SimpleNamespace(paid_out=lambda s, x: x)}), \
            mock.patch.object(E, "extract_series", return_value=pts):
        return E.analyze("FRED:X", {}, "x")


class Ended(unittest.TestCase):
    def test_ended(self):
        live, old = row(date.today() - timedelta(days=20)), row(date.today() - timedelta(days=500))
        self.assertIsNotNone(live["move_z"])
        self.assertEqual(old["last"], live["last"])
        self.assertTrue(old["stale"])
        self.assertEqual((old["reversal"], old["reversal_conf"], old["move_state"], old["range_state"]), ("NONE", "NONE", "STALE", "STALE"))
        self.assertIsNone(old["move_z"])


if __name__ == "__main__":
    unittest.main()
