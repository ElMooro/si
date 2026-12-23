"""The 200-day average of the altcoin total is unknown until 200 days exist; unknown is not "below". Offline."""
import ast
import unittest
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"


class Unknown(unittest.TestCase):
    def test_unknown_average_gives_no_side(self):
        found = [v for d in ast.walk(ast.parse(SRC.read_text(encoding="utf-8"))) if isinstance(d, ast.Dict)
                 for k, v in zip(d.keys, d.values) if isinstance(k, ast.Constant) and k.value == "above_200dma"
                 and ("t2_" in ast.unparse(v) or isinstance(v, ast.Constant))]
        self.assertEqual(len(found), 2)
        side = lambda now, avg: [eval(compile(ast.Expression(v), "s", "eval"), {"t2_now": now, "t2_200": avg}) for v in found]
        self.assertEqual(side(8e11, None), [None, None])
        self.assertIn(True, side(8e11, 7e11))
        self.assertIn(False, side(8e11, 9e11))


if __name__ == "__main__":
    unittest.main()
