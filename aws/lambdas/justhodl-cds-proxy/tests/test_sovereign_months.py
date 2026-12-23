"""Monthly country yields: same month compared, change over one month, none over five days."""
import ast
import unittest
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")


class T(unittest.TestCase):
    def test_rows(self):
        env = {}
        exec(compile(ast.Module(body=[n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name == "sovereign_row"], type_ignores=[]), "n", "exec"), env)
        ob = lambda **k: [{"date": d.replace("_", "-")[1:] + "-01", "value": v} for d, v in k.items()]
        us = ob(m2026_12=5.0, m2026_11=4.9, m2026_10=4.5)
        row = env["sovereign_row"](ob(m2026_11=4.8, m2026_10=4.6), us)
        self.assertEqual((row["spread_vs_us_bp"], row["change_30d_bp"], row["change_5d_bp"], row["as_of"]), (-10.0, -20.0, None, "2026-11"))
        self.assertIsNone(env["sovereign_row"](ob(m2026_11=4.8, m2026_09=4.6), us)["change_30d_bp"])
        self.assertIsNone(env["sovereign_row"](ob(m2017_01=4.8), us))


if __name__ == "__main__":
    unittest.main()
