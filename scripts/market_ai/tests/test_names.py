"""Ranks, delisted names and the monthly judge on made-up companies."""
import unittest

import numpy as np

import cross as C
import stocks as K


def world(n=300, m=240, power=0.03, seed=3):
    r = np.random.default_rng(seed)
    good = r.normal(size=(n, m))
    ret = power * K.roll(good, 1) + r.normal(0, 0.08, (n, m))
    ret[:, 0] = 0
    px = 100 * np.exp(np.cumsum(np.nan_to_num(ret), 1))
    ok = np.ones((n, m), bool)
    ms = K.months("2003-01", K.shift("2003-01", m - 1))
    f = {"good": K.rank(good, ok), C.MOM: K.rank(r.normal(size=(n, m)), ok), "noise": K.rank(r.normal(size=(n, m)), ok)}
    gap = np.zeros((n, m))
    return {"names": ["N%03d" % i for i in range(n)], "months": ms, "ok": ok, "feats": f, "fwd1": K.forward(px, gap, 1), "fwd3": K.forward(px, gap, 3), "member": ok}


class Names(unittest.TestCase):
    def test_a_real_edge_is_found_and_noise_is_not(self):
        P = world()
        P["ok"][:, :12] = True
        s = C.walk(P, "fwd1", C.fit_line(), 2006)
        self.assertGreater(C.judge(P, s, lo="2011-01")["ic_t"], 5)
        self.assertLess(abs(C.judge(P, P["feats"]["noise"].astype(float), lo="2011-01")["ic_t"]), 3)

    def test_a_dead_name_keeps_its_last_price(self):
        px = np.array([[10.0, 5.0, np.nan, np.nan], [10.0, 11.0, 12.0, 13.0]])
        f = K.forward(px, None, 1)
        self.assertAlmostEqual(-0.5, f[0, 0])
        self.assertAlmostEqual(0.0, f[0, 1])
        self.assertTrue(np.isnan(f[1, 3]))

    def test_ranks_run_from_minus_one_to_one(self):
        x = np.arange(30.0)[:, None]
        r = K.rank(x, np.ones((30, 1), bool))
        self.assertEqual((-1.0, 1.0), (float(r.min()), float(r.max())))


if __name__ == "__main__":
    unittest.main()
