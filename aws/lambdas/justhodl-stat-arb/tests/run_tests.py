"""justhodl-stat-arb pure logic tests (no network). Run: python3 tests/run_tests.py"""
import math
import os
import random
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import sa_build as B  # noqa: E402


def day(i):
    from datetime import date, timedelta
    return (date(2000, 1, 3) + timedelta(days=i)).isoformat()


def pair(n=900, phi=0.9, beta=1.3, seed=7, kick=None):
    """A random-walk B and an A tied to it by a mean-reverting spread (AR(1) with phi)."""
    rnd = random.Random(seed)
    lb, e = [math.log(50.0)], [0.0]
    for i in range(1, n):
        lb.append(lb[-1] + rnd.gauss(0, 0.015))
        e.append(phi * e[-1] + rnd.gauss(0, 0.01))
    if kick:
        e[-1] += kick
    la = [0.2 + beta * lb[i] + e[i] for i in range(n)]
    a = [[day(i), math.exp(la[i])] for i in range(n)]
    b = [[day(i), math.exp(lb[i])] for i in range(n)]
    return a, b


class T(unittest.TestCase):
    def test_align_drops_missing_and_bad(self):
        ds, xa, xb = B.align([["d1", 10], ["d2", 11], ["d3", 0]], [["d2", 5], ["d3", 6], ["d1", 4]])
        self.assertEqual(ds, ["d1", "d2"])
        self.assertAlmostEqual(xa[1], math.log(11))

    def test_ols_recovers_line(self):
        a, b = B.ols([1, 2, 3, 4], [3, 5, 7, 9])
        self.assertAlmostEqual(a, 1)
        self.assertAlmostEqual(b, 2)

    def test_cointegrated_pair_found_with_half_life(self):
        a, b = pair()
        ds, ya, xb = B.align(a, b)
        m = B.live(ds, ya, xb)
        self.assertTrue(m["coint"], m["adf_t"])
        self.assertAlmostEqual(m["beta"], 1.3, delta=0.1)
        hl = math.log(2) / -math.log(0.9)
        self.assertAlmostEqual(m["half_life"], hl, delta=3.5)

    def test_random_walks_not_cointegrated(self):
        rnd = random.Random(3)
        la, lb = [0.0], [0.0]
        for i in range(899):
            la.append(la[-1] + rnd.gauss(0, 0.02))
            lb.append(lb[-1] + rnd.gauss(0, 0.02))
        ds = [day(i) for i in range(900)]
        m = B.live(ds, la, lb)
        self.assertFalse(m["coint"])
        self.assertEqual(B.state(m), "not cointegrated")

    def test_kick_makes_a_setup_and_legs_point_right(self):
        a, b = pair(kick=0.08)
        ds, ya, xb = B.align(a, b)
        m = B.live(ds, ya, xb)
        self.assertGreater(m["z"], 2)
        self.assertEqual(B.state(m), "setup")
        lg = B.legs("A", "B", m)
        self.assertEqual((lg["sell"], lg["buy"]), ("A", "B"))

    def test_adf_on_white_noise_is_very_negative(self):
        rnd = random.Random(1)
        e = [rnd.gauss(0, 1) for _ in range(500)]
        self.assertLess(B.adf_t(e), -10)

    def test_record_counts_reversions_and_no_overlap(self):
        a, b = pair(n=2000, phi=0.85, seed=11)
        ds, ya, xb = B.align(a, b)
        tr = B.record(ds, ya, xb)
        self.assertGreater(len(tr), 10)
        s = B.summarize(tr)
        self.assertGreater(s["rate"], 60)
        for p, q in zip(tr, tr[1:]):
            self.assertGreater(q["d"], p["exit"])     # a new entry only after the last trade closed

    def test_rolling_sums_match_direct_fit(self):
        a, b = pair(n=400, seed=5)
        ds, ya, xb = B.align(a, b)
        rz = dict(B.rolling_z(ds, ya, xb, roll=252, step=1))
        t = 300
        al, be = B.ols(xb[t - 251:t + 1], ya[t - 251:t + 1])
        e = [ya[i] - al - be * xb[i] for i in range(t - 251, t + 1)]
        self.assertAlmostEqual(rz[ds[t]], round(e[-1] / B.sd(e), 2), delta=0.011)

    def test_years_and_change(self):
        tr = [{"d": "2000-02-01", "out": "reverted", "pnl": 1.0, "days": 5},
              {"d": "2000-05-01", "out": "stopped", "pnl": -2.0, "days": 9},
              {"d": "2001-02-01", "out": "reverted", "pnl": 1.0, "days": 7},
              {"d": "2001-03-01", "out": "open", "pnl": 0.0, "days": 1}]
        ys = B.years(tr)
        self.assertEqual([y["signals"] for y in ys], [2, 1])
        self.assertEqual(ys[0]["rate"], 50.0)
        self.assertEqual(ys[1]["signals_yoy_pct"], -50.0)
        self.assertEqual(ys[1]["rate_yoy_pts"], 50.0)

    def test_basket_equal_weight(self):
        s1 = [["d1", 10], ["d2", 11]]
        s2 = [["d1", 20], ["d2", 18], ["d3", 18]]
        bk = B.basket([s1, s2])
        self.assertAlmostEqual(bk[1][1], 100 * (1 + (0.1 - 0.1) / 2))
        self.assertEqual(len(bk), 3)

    def test_merge_rows_flags_rebase(self):
        old = [["2020-01-01", 10.0], ["2020-01-02", 10.5]]
        rows, full = B.merge_rows(old, [["2020-01-02", 10.5], ["2020-01-03", 11.0]])
        self.assertFalse(full)
        self.assertEqual(rows[-1], ["2020-01-03", 11.0])
        rows, full = B.merge_rows(old, [["2020-01-02", 10.3], ["2020-01-03", 11.0]])
        self.assertTrue(full)

    def test_parse_fmp_prefers_adjusted(self):
        rows = B.parse_fmp_rows([{"date": "2020-01-02", "adjClose": 9.5, "close": 10}, {"date": "2020-01-01", "close": 9}, {"date": "x"}])
        self.assertEqual(rows, [["2020-01-01", 9.0], ["2020-01-02", 9.5]])


if __name__ == "__main__":
    res = unittest.main(exit=False, verbosity=1).result
    n = res.testsRun - len(res.failures) - len(res.errors)
    print("%d tests passed" % n)
    sys.exit(0 if res.wasSuccessful() else 1)
