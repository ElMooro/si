"""The judge must find a planted signal, find nothing in noise, and never let a year see itself."""
import unittest

import numpy as np

import features as F
import learn as L
import series as Q


def made(signal, seed=1):
    r = np.random.default_rng(seed)
    days = F.grid("2020-12-25", "1994-01-07")
    X = r.normal(size=(len(days), 12))
    y = signal * X[:, 3] + r.normal(size=len(days))
    y[days + 28 > days[-1]] = np.nan
    return X, y, days


class Judge(unittest.TestCase):
    def run_one(self, signal, fit):
        X, y, days = made(signal)
        e = np.where(np.isfinite(y), (y > 0).astype(float), np.nan)
        raw = L.walk(X, y, days, 28, fit)
        p, b = L.odds(raw, e, days, 28, 4)
        return L.judge_odds(p, b, e, days, 2011, 2100, 8)

    def test_finds_a_planted_signal(self):
        for f in (L.ridge(3.0), L.trees(rounds=80)):
            j = self.run_one(1.0, f)
            self.assertGreater(j["skill"], 0.08)
            self.assertLess(j["luck"], 0.01)

    def test_noise_earns_nothing(self):
        self.assertLess(self.run_one(0.0, L.ridge(3.0))["skill"], 0.01)

    def test_a_year_never_sees_itself(self):
        """changing the outcomes of 2015 on must not move a single score before 2016 but the later ones."""
        X, y, days = made(1.0)
        y2 = np.where(L.years(days) >= 2015, 99.0, y)
        a, b = L.walk(X, y, days, 28, L.ridge(3.0)), L.walk(X, y2, days, 28, L.ridge(3.0))
        early = L.years(days) <= 2015
        self.assertTrue(np.array_equal(a[early], b[early], equal_nan=True))
        self.assertFalse(np.array_equal(a[~early], b[~early], equal_nan=True))

    def test_scaling_uses_only_the_past(self):
        x = np.random.default_rng(2).normal(size=(400, 1))
        z = F.scaled(x)
        x2 = x.copy()
        x2[300:] = 50
        self.assertTrue(np.allclose(z[:300], F.scaled(x2)[:300], equal_nan=True))

    def test_unfinished_weeks_have_no_outcome(self):
        px = [(Q.ds(d), 100.0 + d % 7) for d in range(Q.dn("2020-01-01"), Q.dn("2020-12-31"))]
        days = np.array([Q.dn("2020-06-05"), Q.dn("2020-12-25")])
        r = F.fwd(px, days, 28)
        self.assertTrue(np.isfinite(r[0]) and not np.isfinite(r[1]))


if __name__ == "__main__":
    unittest.main()
