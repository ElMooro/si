"""An asset that did not trade in a crisis has no returns for it."""
import ast
import json
import unittest
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")


class T(unittest.TestCase):
    def test_same_returns_in_two_crises_are_dropped(self):
        env = {"json": json}
        exec(compile(ast.Module(body=[n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name == "_no_borrowed_returns"], type_ignores=[]), "n", "exec"), env)
        false = {"d21": -29.5, "d63": -34.1, "d126": -31.8}
        lib = {"crises": [{"date": "2008-10-10", "fwd": {"BTCUSD": dict(false), "SPY": {"d21": -5.0}}}, {"date": "2011-11-25", "fwd": {"BTCUSD": dict(false), "SPY": {"d21": 6.0}}}, {"date": "2020-03-23", "fwd": {"BTCUSD": {"d21": 5.7}}}]}
        out = env["_no_borrowed_returns"](lib)["crises"]
        self.assertEqual([sorted(c["fwd"]) for c in out], [["SPY"], ["SPY"], ["BTCUSD"]])

    def test_new_library_asks_for_a_price_near_the_day(self):
        node = next(n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name == "_crisis_analogs")
        self.assertIn("days > 10", ast.unparse(node))


if __name__ == "__main__":
    unittest.main()
