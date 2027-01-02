"""A dollar total that only ever grows is scored on its growth, so a slowdown reads as one. No network, no AWS."""
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"
with mock.patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=lambda *a, **k: None),
                                   "managed_secret": types.SimpleNamespace(managed_secret=lambda *a, **k: "x")}):
    spec = importlib.util.spec_from_file_location("consumer_pulse_engine", SRC)
    E = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(E)


def months(n, value):
    out = []
    for i in range(n):
        k = 2026 * 12 + 10 - i
        out.append(("%04d-%02d-01" % (k // 12, k % 12 + 1), value(n - i)))
    return out


class Growth(unittest.TestCase):
    def test_slowing_growth_is_not_firm(self):
        # grows about 6% a year with a wobble, then stalls for six months: the level is still the highest ever
        lv, vals = 100.0, {}
        for k in range(1, 151):
            lv *= 1 + (0.0 if k > 144 else 0.005 + (0.001 if k % 24 < 12 else -0.001))
            vals[k] = lv
        with mock.patch.object(E, "fred", return_value=months(150, lambda k: vals[k])):
            grown = E.process("RSAFS", "Retail", "g", "m", False, 1)
            level = E.process("UMCSENT", "Mood", "g", "m", False, 1)
        self.assertGreater(level["signal"], 0)
        self.assertLess(grown["signal"], 0)
        self.assertEqual(grown["scored_on"], "growth over a year")
        self.assertEqual(grown["latest"], round(vals[150], 4))
        self.assertLess(grown["growth_yoy_pct"], 4)


if __name__ == "__main__":
    unittest.main()
