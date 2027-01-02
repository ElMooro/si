"""The United States stress index is read from the ECB's daily series, not the one that ended on 2025-05-02."""
import ast
import unittest
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")


class T(unittest.TestCase):
    def test_all_three_use_the_living_index(self):
        node = next(n for n in ast.parse(SRC).body if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "ECB_SERIES_MAP")
        series = ast.literal_eval(node.value)
        for k in ("CISS_US", "CISS_EA", "CISS_CN"):
            self.assertTrue(series[k][1].endswith(".SS_CIN.IDX"), k)


if __name__ == "__main__":
    unittest.main()
