"""Market hours follow New York's clock and the exchange's days off, and the daily alert report goes on the run the engine has."""
import ast
from datetime import datetime, timezone
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "aws/shared"))
from factory_core import NY, session  # noqa: E402

PULSE = (ROOT / "aws/lambdas/justhodl-intraday-pulse/source/lambda_function.py").read_text(encoding="utf-8")
WATCH = (ROOT / "aws/lambdas/justhodl-alert-sentinel/source/lambda_function.py").read_text(encoding="utf-8")


class NewYorkClock(unittest.TestCase):
    def setUp(self):
        fn = next(n for n in ast.parse(PULSE).body if isinstance(n, ast.FunctionDef) and n.name == "market_hours")
        scope = {"NY": NY, "session": session}
        exec(compile(ast.Module([fn], []), "market_hours", "exec"), scope)
        self.open = lambda *a: scope["market_hours"](datetime(*a, tzinfo=timezone.utc))

    def test_the_last_hour_counts_in_winter(self):
        self.assertTrue(self.open(2026, 12, 21, 20, 30))
        self.assertTrue(self.open(2026, 12, 21, 21, 15))
        self.assertFalse(self.open(2026, 12, 21, 21, 25))
        self.assertFalse(self.open(2026, 12, 21, 14, 0))

    def test_summer_hours_stay(self):
        self.assertTrue(self.open(2026, 7, 1, 13, 35))
        self.assertFalse(self.open(2026, 7, 1, 20, 30))

    def test_christmas_and_weekends_are_closed(self):
        self.assertFalse(self.open(2026, 12, 25, 16, 0))
        self.assertFalse(self.open(2026, 12, 26, 16, 0))

    def test_the_daily_report_does_not_wait_for_an_hour_the_engine_never_runs_at(self):
        self.assertNotIn("SEND_HOUR_UTC", WATCH)
        self.assertIn("or last_sent != today)", WATCH)
        ast.parse(WATCH)


if __name__ == "__main__":
    unittest.main()
