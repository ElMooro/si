"""Every stablecoin share names its own bottom number. Offline."""
import ast
import unittest
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"


class Share(unittest.TestCase):
    def test_share_of_all_crypto(self):
        text = SRC.read_text(encoding="utf-8"); env = {}
        fn = next(n for n in ast.parse(text).body if isinstance(n, ast.FunctionDef) and n.name == "share_of_all")
        exec(compile(ast.Module(body=[fn], type_ignores=[]), "s", "exec"), env)
        self.assertEqual(env["share_of_all"](278.88e9, 1782.84e9), 15.64)
        self.assertIsNone(env["share_of_all"](278.88e9, None))
        self.assertIn('"now_pct_basis"', text)


if __name__ == "__main__":
    unittest.main()
