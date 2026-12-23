"""Labels say what the FRED series are: M159 is the change from a year ago, M158 the one-month annualized rate."""
import re
import unittest
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")


class Labels(unittest.TestCase):
    def test_labels_match_the_series(self):
        pairs = re.findall(r'\("(\w+M15[89]\w+)", "([^"]+)"\)', SRC)
        self.assertEqual(len(pairs), 5)
        for sid, label in pairs:
            self.assertEqual("M159" in sid, label.endswith("(12m %)"), sid)

    def test_wage_series_exist_under_these_names(self):
        self.assertIn("FRBATLWGT12MMUMHWGJSW", SRC)
        self.assertIn("FRBATLWGT12MMUMHWGJST", SRC)


if __name__ == "__main__":
    unittest.main()
