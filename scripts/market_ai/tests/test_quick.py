"""The short predictions: measured on the right day, taught only on what was known, on a market made up of random numbers."""
import unittest

import numpy as np

import quick as K
import series as Q


def world(n=4200, seed=3, leak=False):
    """an invented market: random walks, and a VIX that moves against the S&P 500 the same day."""
    r = np.random.default_rng(seed)
    a = Q.dn("2003-01-02")
    d = np.array([a + i for i in range(int(n * 1.45)) if (a + i + 3) % 7 < 5][:n])
    day = [Q.ds(x) for x in d]
    spy = r.normal(.0003, .01, n)
    px = {"SPY": list(zip(day, 100 * np.exp(np.cumsum(spy))))}
    for s in ("TLT", "GOLD", "DXY"):
        px[s] = list(zip(day, 50 * np.exp(np.cumsum(r.normal(0, .007, n)))))
    vix = 20 + np.cumsum(-300 * spy * .1 + r.normal(0, .3, n))
    ser = {"px:" + k: Q.Series("px:" + k, "prices", k, "", v, 0, "price") for k, v in px.items()}
    ser["fred:VIXCLS"] = Q.Series("fred:VIXCLS", "volatility", "VIX", "", list(zip(day, vix)), 1)
    ser["fred:DGS10"] = Q.Series("fred:DGS10", "rates", "10-year yield", "", list(zip(day, 4 + np.cumsum(r.normal(0, .05, n)))), 1)
    ser["ice:BAMLH0A0HYM2"] = Q.Series("ice:BAMLH0A0HYM2", "credit", "High yield spread", "", list(zip(day, 5 + np.cumsum(r.normal(0, .05, n)))), 1)
    return {"ser": ser, "px": px, "as_of": day[-1]}, d, spy, vix


class Quick(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.P, cls.d, cls.spy, cls.vix = world()
        cls.days = K.rows(cls.P)
        cls.ts = {t["id"]: t for t in K.targets(cls.P, cls.days)}

    def test_each_is_measured_on_its_own_day(self):
        t, i = self.ts["up_SPY_day"], 2000
        self.assertAlmostEqual(t["x"][i], np.exp(self.spy[i + 1]) - 1, 9)
        self.assertTrue(np.isnan(t["y"][-1]))
        self.assertAlmostEqual(self.ts["vix_day"]["x"][i], self.vix[i + 1] - self.vix[i], 9)
        self.assertEqual(self.ts["up_SPY_week"]["to"][i], self.days[i] + 7)

    def test_nothing_known_early(self):
        """changing tomorrow must not change what is known today."""
        X, names = K.table(self.P, self.days)
        P2, *_ = world()
        for s in P2["ser"].values():
            s.v = np.where(s.t > self.days[3000], s.v * 1.5, s.v)
        Y, _ = K.table(P2, self.days)
        self.assertTrue(np.array_equal(np.nan_to_num(X[:3001]), np.nan_to_num(Y[:3001])))
        self.assertFalse(np.array_equal(np.nan_to_num(X[3001:]), np.nan_to_num(Y[3001:])))

    def test_random_markets_teach_nothing(self):
        X, names = K.table(self.P, self.days)
        for k in ("up_SPY_day", "vix_day"):
            t = self.ts[k]
            r = K.study(X, names, t, self.days, "all core readings")
            self.assertLess(r["unseen"]["skill"], .02, k)

    def test_the_day_after_is_the_next_open_day(self):
        self.assertTrue(all((self.ts["up_SPY_day"]["to"][:-1] - self.days[:-1] >= 1)))

    def test_today_can_be_said_and_explained(self):
        X, names = K.table(self.P, self.days)
        t = self.ts["fall_SPY_week"]
        r = K.study(X, names, t, self.days, "both together")
        v = K.teach(X, names, t, self.days, "both together", r["raw"], int(self.days[-1]))
        p, push = K.say(v, X[-1], names)
        self.assertTrue(0 < p < 1 and len(push) > 5)


if __name__ == "__main__":
    unittest.main()
