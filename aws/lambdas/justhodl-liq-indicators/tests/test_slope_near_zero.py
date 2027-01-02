"""A series near or across zero has no slope in percent of its level; its direction stays."""
import ast
import math
import sys
import types
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")
KEEP = {"ols_slope", "trend_block", "analyze", "cadence_label"}


class T(unittest.TestCase):
    def row(self, values):
        env = {"math": math, "datetime": datetime, "timezone": timezone, "SRC_OF": {}, "POLARITY": {}, "extract_series": lambda node: node, "TREND_WIN": {"DoD": (20, 60)}, "cadence_label": lambda se: "DoD"}
        body = [n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name in KEEP - {"cadence_label"}]
        exec(compile(ast.Module(body=body, type_ignores=[]), "n", "exec"), env)
        day = date.today()
        se = [{"date": (day - timedelta(days=len(values) - i)).isoformat(), "value": v} for i, v in enumerate(values)]
        with patch.dict(sys.modules, {"blackswan_resolver": types.SimpleNamespace(paid_out=lambda s, x: x)}):
            return env["analyze"]("X", se, "X")

    def test_crossing_zero(self):
        row = self.row([math.sin(i / 15) for i in range(200)])
        self.assertEqual(row["basis"], "diff-z")
        self.assertIsNone(row["slope_now_pct"])
        self.assertIn(row["trend_state"], ("UP", "DOWN"))

    def test_ordinary_series_keeps_its_slope(self):
        row = self.row([100 + i * 0.5 + math.sin(i) for i in range(200)])
        self.assertEqual(row["basis"], "pct-z")
        self.assertGreater(row["slope_now_pct"], 0)


if __name__ == "__main__":
    unittest.main()
