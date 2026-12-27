"""The engines that take his watchlists into their score ask for a reading that the daily run tests, and leave without it unharmed."""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TAKERS = (("crisis-scorecard", "crisis-score"), ("canary-warroom", "canaries"), ("decision-desk", "decisions"), ("regime-verdict", "regime-verdict"))


class Takers(unittest.TestCase):
    def test_the_targets_are_tested_ones(self):
        table = (ROOT / "scripts/watch_barometers/plug.py").read_text(encoding="utf-8")
        for engine, target in TAKERS:
            s = (ROOT / ("aws/lambdas/justhodl-%s/source/lambda_function.py" % engine)).read_text(encoding="utf-8")
            self.assertIn("import watch_plug", s)
            self.assertIn('"%s"' % target, s)
            row = next(x for x in table.splitlines() if x.startswith('    ("%s",' % target))
            self.assertTrue(row.rstrip(",").rstrip("]").endswith('"in")'), row)
        self.assertEqual(table.count('"in"),'), len(TAKERS))

    def test_those_that_read_the_crisis_score_and_the_lists_count_them_once(self):
        for engine in ("alarm-board", "buy-check"):
            self.assertIn('get("without_lists")', (ROOT / ("aws/lambdas/justhodl-%s/source/lambda_function.py" % engine)).read_text(encoding="utf-8"))

    def test_his_own_engine_is_left_alone(self):
        self.assertNotIn("watch_plug", "".join(p.read_text(encoding="utf-8") for p in (ROOT / "aws/lambdas/justhodl-khalid").rglob("*.py")))


if __name__ == "__main__":
    unittest.main()
