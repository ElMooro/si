"""Two rising figures are never described as conflicting."""
import ast
import unittest
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")


class T(unittest.TestCase):
    def test_both_rising(self):
        handler = next(n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name == "lambda_handler")
        loop = next(n for n in ast.walk(handler) if isinstance(n, ast.For) and "between the stage limits" in ast.unparse(n))
        pair = lambda v, vol, st="MIXED": {"stage": st, "why": "legs conflict", "value": {"yoy_pct": v}, "volume": {"vs_baseline_pct": vol}}
        pairs = [pair(31.4, 6.9), pair(9.0, 2.6), pair(3, -10), pair(None, 4, "NA")]
        exec(compile(ast.Module(body=[loop], type_ignores=[]), "n", "exec"), {"pairs": pairs})
        self.assertIn("both rise", pairs[0]["why"])
        self.assertIn("both rise", pairs[1]["why"])
        self.assertEqual([p["why"] for p in pairs[2:]], ["legs conflict"] * 2)


if __name__ == "__main__":
    unittest.main()
