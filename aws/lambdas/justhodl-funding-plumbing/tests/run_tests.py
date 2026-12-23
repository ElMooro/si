"""justhodl-funding-plumbing: the Treasury General Account is read in billions.

FRED serves WTREGEN in millions (H.4.1).  Before 2026-12-11 the four-week change was compared with +-100 as if it
were billions, so a $0.1B move read as a surge or a drain.  The readings below are invented stand-ins in FRED's units.
"""
from pathlib import Path
import json
import sys
import types
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
sys.modules.setdefault("managed_secret", types.SimpleNamespace(managed_secret=lambda *a, **k: "test"))
try:
    import boto3  # noqa: F401
except ImportError:
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: None)
import lambda_function as L  # noqa: E402


class FakeS3:
    def __init__(self):
        self.put = {}

    def get_object(self, **kw):
        raise KeyError(kw.get("Key"))

    def put_object(self, Bucket, Key, Body, **kw):
        self.put[Key] = json.loads(Body)


def series(values):
    return [("2026-12-%02d" % (28 - i), v) for i, v in enumerate(values)]


def run(tga_millions, reserves=3.0e6, walcl=None):
    base = {"walcl": walcl or [6.6e6] * 10, "reserves": [reserves] * 10, "rrp": [5.0] * 10, "sofr": [3.9] * 10,
            "sofr99": [4.0] * 10, "sofr75": [3.92] * 10, "iorb": [3.9] * 10, "effr": [3.88] * 10, "tga": tga_millions}
    ids = {v: k for k, v in L.SERIES.items()}
    L.fred = lambda sid, n=80: series(base[ids[sid]])
    L._telegram = lambda msg: None
    L.s3 = FakeS3()
    L.lambda_handler({}, None)
    return next(iter(L.s3.put.values()))


class TgaTests(unittest.TestCase):
    def test_a_small_move_is_flat(self):
        doc = run([962700.0, 962000.0, 961500.0, 961000.0, 962600.0])       # +$0.1B over four weeks
        self.assertIn("flat", doc["signals"]["tga"]["note"].lower())
        self.assertEqual(doc["signals"]["tga"]["tga_usd_b"], 963)

    def test_a_real_rebuild_counts(self):
        doc = run([900000.0, 860000.0, 820000.0, 790000.0, 750000.0])       # +$150B over four weeks
        self.assertIn("rising", doc["signals"]["tga"]["note"].lower())
        self.assertEqual(doc["signals"]["tga"]["chg_4wk_usd_b"], 150)

    def test_reserves_are_judged_against_the_range_of_estimates(self):
        note = lambda r: run([962000.0] * 5, reserves=r)["signals"]["reserves"]["note"]
        self.assertIn("inside the range", note(2.996e6))          # $3.00T was called "BELOW LCLoR, danger"
        self.assertIn("BELOW every estimate", note(2.6e6))
        self.assertIn("above every estimate", note(3.6e6))

    def test_the_balance_sheet_change_is_written_in_billions(self):
        doc = run([962000.0] * 5, walcl=[6.556e6] + [6.6e6] * 9)
        self.assertIn("(-44B over 8wk)", doc["signals"]["balance_sheet"]["note"])


if __name__ == "__main__":
    unittest.main(verbosity=1)
