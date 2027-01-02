"""The since-2010 comparison runs to the newest sale and leaves out test-size sales; linked notes have their own list."""
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT.parents[1] / "shared"), str(ROOT / "source")]
with mock.patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=lambda *a, **k: None)}):
    spec = importlib.util.spec_from_file_location("auction_desk_rows", ROOT / "source/lambda_function.py")
    L = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(L)


def sale(cusip, day, total=5e10, btc=2.5, kind="NOMINAL_COUPON"):
    return {"cusip": cusip, "auction_date": day, "total_accepted": total, "btc": btc, "instrument_kind": kind}


class Rows(unittest.TestCase):
    def test_newer_sales_are_added_and_tests_left_out(self):
        full = [sale("A", "2021-12-02", 25000100.0), sale("B", "2026-10-21"), sale("C", "2026-10-22", btc=None)]
        desk = [sale("C", "2026-10-22"), sale("D", "2026-12-22"), sale("E", "2026-12-29"), sale("F", "2026-12-22", btc=None)]
        rows = {r["cusip"]: r for r in L.comparison_rows(full, desk, "2026-12-22")}
        self.assertEqual(sorted(rows), ["B", "C", "D"])
        self.assertEqual(rows["C"]["btc"], 2.5)

    def test_linked_and_floating_sales_apart(self):
        a = {"type": "Note", "term": "10-Year"}
        self.assertEqual(L.term_key(dict(a, instrument_kind="NOMINAL_COUPON")), "Note 10-Year")
        self.assertEqual(L.term_key(dict(a, instrument_kind="TIPS")), "Note 10-Year (inflation-linked)")


if __name__ == "__main__":
    unittest.main()
