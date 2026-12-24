"""Yahoo closes a currency's day where it opened and stamps it at midnight in London (aws/shared/yahoo_currency.py)."""
import sys, unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "aws" / "shared"))
import yahoo_currency as Y

MON = int(datetime(2026, 6, 1, tzinfo=timezone.utc).timestamp())


def week(n, flat=True):
    ts, q, d = [], {"open": [], "high": [], "low": [], "close": []}, 0
    while len(ts) < n:
        t = MON + d * 86400
        d += 1
        if datetime.fromtimestamp(t, timezone.utc).weekday() > 4:
            continue
        o = 1.1 + .001 * ((len(ts) * 7) % 11)
        ts.append(t - 3600)                                   # summer in London
        for k, v in (("open", o), ("high", o + .004), ("low", o - .004), ("close", o if flat else o + .003)):
            q[k].append(v)
    return ts, q


class T(unittest.TestCase):
    def test_a_finished_day_closes_where_the_next_opens_on_its_own_date(self):
        ts, q = week(60)
        t2, c = Y.own_days("EURUSD=X", ts, q)
        self.assertEqual({datetime.fromtimestamp(t, timezone.utc).weekday() for t in t2}, {0, 1, 2, 3, 4})
        self.assertEqual(c[:-1], q["open"][1:])
        self.assertEqual(c[-1], q["close"][-1])

    def test_real_closes_and_other_symbols_are_left_alone(self):
        ts, q = week(60, False)
        self.assertEqual(Y.own_days("EURUSD=X", ts, q)[1], q["close"])
        ts, q = week(60)
        self.assertEqual(Y.own_days("AAPL", ts, q), (ts, q["close"]))

    def test_a_missing_day_stays_missing(self):
        ts, q = week(60)
        for k in q:
            q[k][10] = None
        c = Y.own_days("JPY=X", ts, q)[1]
        self.assertIsNone(c[10])
        self.assertEqual(c[9], q["open"][11])

    def test_every_engine_that_reads_yahoo_currencies_day_by_day_uses_it(self):
        for name in ("systematic-flows", "carry-trade", "buy-check", "live-scorecard"):
            src = (ROOT / "aws/lambdas" / ("justhodl-" + name) / "source/lambda_function.py").read_text()
            self.assertIn("yahoo_currency.own_days(", src, name)


def test_currency_days():
    got = unittest.TextTestRunner(verbosity=0).run(unittest.defaultTestLoader.loadTestsFromTestCase(T))
    assert got.wasSuccessful() and got.testsRun == 4


if __name__ == "__main__":
    unittest.main()
