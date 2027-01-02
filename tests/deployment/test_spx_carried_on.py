"""The S&P 500 the crisis score and the canary record read goes on after the held chart engine's last day."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "aws/shared"))
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-symdir/source"))
import spx_tail  # noqa: E402
import fmp_lane  # noqa: E402


def day(n):
    return datetime(2026, 12, 1, 14, 30, tzinfo=timezone.utc) + timedelta(days=n)


class CarriedOn(unittest.TestCase):
    def setUp(self):
        self.bank = {"symbol": "I:SPX", "bars": [[int(day(n).timestamp()), 0, 0, 0, 7000.0 + n, 1] for n in range(10)]}
        self.now = {"d": [day(n).date().isoformat() for n in range(14)], "c": [7000.0 + n for n in range(14)]}

    def test_the_missing_days_are_added_and_the_bank_is_not_changed(self):
        out = spx_tail.carry_on(self.bank, self.now)
        self.assertEqual([b[4] for b in out["bars"]], [7000.0 + n for n in range(14)])
        self.assertEqual(out["bars"][:10], self.bank["bars"])
        self.assertEqual(len(self.bank["bars"]), 10)
        self.assertEqual(out["carried_on"]["days"], 4)

    def test_closes_that_disagree_add_nothing(self):
        self.now["c"][8] *= 1.01
        self.assertIs(spx_tail.carry_on(self.bank, self.now), self.bank)

    def test_nothing_newer_or_nothing_read_leaves_the_bank(self):
        for doc in (None, {}, {"d": self.now["d"][:10], "c": self.now["c"][:10]}):
            self.assertIs(spx_tail.carry_on(self.bank, doc), self.bank)

    def test_both_readers_use_it(self):
        for f in ("justhodl-crisis-scorecard/source/lambda_function.py", "justhodl-warroom-weights/source/record_io.py"):
            self.assertIn("spx_tail.carry_on(", (ROOT / "aws/lambdas" / f).read_text(encoding="utf-8"))

    def test_the_stopped_ids_have_a_daily_source(self):
        for tv, fmp in (("TVC:US10Y", "^TNX"), ("I:SPX", "^GSPC"), ("US:^MOVE", "^MOVE"), ("US:^IRX", "^IRX")):
            self.assertEqual(fmp_lane.candidates(tv), [fmp])


if __name__ == "__main__":
    unittest.main()
