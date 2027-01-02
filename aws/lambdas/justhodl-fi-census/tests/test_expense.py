"""A fund's yearly cost is published in percent, as the provider gives it (AGG 0.03%), in both censuses."""
import re
import unittest
from pathlib import Path

LAMBDAS = Path(__file__).resolve().parents[2]


class Expense(unittest.TestCase):
    def test_no_second_times_hundred(self):
        for name in ("justhodl-fi-census", "justhodl-etf-census"):
            src = (LAMBDAS / name / "source/lambda_function.py").read_text(encoding="utf-8")
            self.assertRegex(src, r'rec\["expense_pct"\] = round\(er, 4\)')
            self.assertIsNone(re.search(r"round\(er \* 100", src))


if __name__ == "__main__":
    unittest.main()
