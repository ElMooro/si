"""A quarter carries its last month, and a series that is already a percent change gets no percent change of its own."""
import ast
import unittest
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_bls_agent.py").read_text(encoding="utf-8")
TREE = ast.parse(SRC)
ENV = {}
exec(compile(ast.Module(body=[n for n in TREE.body if (isinstance(n, ast.FunctionDef) and n.name == "period_month")
                              or (isinstance(n, ast.Assign) and n.targets[0].id in ("RATE_SERIES", "INFLATION"))],
                        type_ignores=[]), "n", "exec"), ENV)


class Periods(unittest.TestCase):
    def test_quarters_and_months(self):
        self.assertEqual([ENV["period_month"]("2026", p) for p in ("Q01", "Q02", "Q03", "Q04", "M11")],
                         ["2026-03", "2026-06", "2026-09", "2026-12", "2026-11"])

    def test_employment_costs_are_a_rate(self):
        self.assertIn("eci_compensation", ENV["RATE_SERIES"])
        self.assertTrue(ENV["INFLATION"]["eci_compensation"].endswith("A"))  # suffix A: 12-month percent change


if __name__ == "__main__":
    unittest.main()
