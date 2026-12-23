"""The macro regime brief names the quadrant, not the liquidity overlay."""
import ast
import types
import unittest
from datetime import datetime, timezone
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")


class T(unittest.TestCase):
    def brief(self, feed, doc):
        env = {"datetime": datetime, "timezone": timezone, "s3io": types.SimpleNamespace(get_json=lambda k, default=None: doc if k == feed else default)}
        exec(compile(ast.Module(body=[n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name in ("_det_state", "_det_brief")], type_ignores=[]), "n", "exec"), env)
        return env["_det_brief"]("x", {"primary_feed": feed, "title": "T"})

    def test_quadrant(self):
        doc = {"engine": "e", "current": {"quadrant": "GOLDILOCKS", "liquidity_state": "EASY"}}
        self.assertEqual(self.brief("data/regime.json", doc)["regime"], "GOLDILOCKS")
        self.assertEqual(self.brief("data/other.json", doc)["regime"], "EASY")


if __name__ == "__main__":
    unittest.main()
