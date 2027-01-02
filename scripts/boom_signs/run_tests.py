"""Checks of the industry booms and busts study on made-up numbers with known answers."""
import os
import sys
import unittest

import numpy as np

sys.path[:0] = [os.path.dirname(os.path.abspath(__file__))]
import inputs as I  # noqa: E402
import join as J  # noqa: E402
import metals as Q  # noqa: E402
import panel as P  # noqa: E402
import pick as K  # noqa: E402
import signs as G  # noqa: E402
import study as Y  # noqa: E402
import words as W_  # noqa: E402
from industries import HIRE, MAP  # noqa: E402


class Study(unittest.TestCase):
    def test_every_sign_has_words_and_every_drive_a_series(self):
        for q in J.FAMILY.values():
            for k in q:
                self.assertIn(k, W_.SIGN)
        for d in MAP.values():
            for k in d["drive"]:
                self.assertIn(k, I.SERIES)
        self.assertGreater(len(MAP), 110)
        self.assertGreater(len(HIRE), 90)

    def test_no_company_weighs_more_than_its_cap(self):
        w = P.capped(np.array([50, 10, 10, 10, 10, 10.]))
        self.assertAlmostEqual(w.sum(), 1)
        self.assertLessEqual(w.max(), P.CAP + 1e-9)

    def test_a_report_counts_only_from_the_month_it_was_filed(self):
        ms = P.months_between("2000-01", "2003-12")
        doc = {"quarters": {}}
        for i in range(12):
            y, m = 1999 + i // 4, (3, 6, 9, 12)[i % 4]
            end = "%d-%02d-%d" % (y, m, 30 if m in (6, 9) else 31)
            f = "%d-%02d-15" % (y if m < 11 else y + 1, (m + 1) % 12 + 1 if m >= 11 else m + 2)
            doc["quarters"][end] = {"datekey": f, "reportperiod": end, "revenue": 100. + i}
        q = P.quarters(doc, {m: i for i, m in enumerate(ms)}, len(ms))
        r = q[:, 0, P.FIELDS.index("revenue")]
        self.assertEqual(r[ms.index("2000-04")], 103)            # the March quarter of 2000 came out in May
        self.assertEqual(r[ms.index("2000-05")], 104)
        self.assertEqual(q[ms.index("2000-05"), 2, P.FIELDS.index("revenue")], 100)

    def test_the_past_never_changes_when_the_future_does(self):
        rng = np.random.default_rng(3)
        x = rng.normal(0, 1, (200, 12))
        y = x.copy()
        y[150:] = 9
        for f in (lambda a: G.own_past(a), lambda a: G.smooth(a, 3), lambda a: G.later(G.grow(np.exp(a), 12), 2), lambda a: Y.past(a / 50, 1, 12)):
            np.testing.assert_allclose(f(x)[:150], f(y)[:150], equal_nan=True)

    def test_series_wait_until_they_are_public(self):
        ms = P.months_between("1990-01", "1995-12")
        D = {"m3:A31ANO": {m: 100. * 1.01 ** i for i, m in enumerate(ms)}}
        D["m3:A31ANO"]["1995-09"] *= 3
        w = G.World(D, ms, ["Steel"])
        w.soft = False
        o = w.each(lambda d: G.later(G.grow(w.m3(d, "NO"), 12), 2))[:, 0]
        self.assertAlmostEqual(o[ms.index("1995-10")], 12 * np.log(1.01), 6)
        self.assertGreater(o[ms.index("1995-11")], 1)

    def test_a_month_under_way_looks_back_from_today(self):
        r = np.full((40, 1), .01)
        r[-1] = 1.01 ** .5 - 1
        self.assertAlmostEqual(Y.past(r, 0, 6, .5)[-1, 0], 1.01 ** 6 - 1, 3)
        self.assertAlmostEqual(Y.past(r, 1, 12, .5)[-1, 0], 1.01 ** 11 - 1, 3)

    def test_a_perfect_sign_is_found_and_noise_is_not(self):
        rng = np.random.default_rng(7)
        ms = P.months_between("1998-01", "2020-12")
        ret, sp = rng.normal(.01, .05, (len(ms), 40)), rng.normal(.01, .03, len(ms))
        T = Y.Test(ms, ret, sp)
        self.assertGreater(T.sums(T.F[6], 6)["since"]["ic"], .99)
        self.assertLess(abs(T.sums(rng.normal(0, 1, ret.shape), 6)["since"]["t"]), 3)
        o = J.owned(np.vstack([ret[1:], ret[-1:]]), ret, sp, ms, "2003-01", "2019-12")
        self.assertGreater(o["year"], .5)
        self.assertLess(J.owned(np.vstack([ret[1:], ret[-1:]]), ret, sp, ms, "2003-01", "2019-12", low=True)["year"], 0)

    def test_a_price_that_stands_still_is_not_under_its_average(self):
        import stocks as Z
        R = np.zeros((5, 140))
        R[:, 1:30] = np.array([.1, .07, .03, .013, .0007])[:, None]                      # then a hundred months without a move
        z = {"R": R, "M": np.full(R.shape, 1e6), "buyers": np.zeros(R.shape), "sellers": np.zeros(R.shape), "inds": np.array(["A"]), "g": np.zeros(5, int),
             "months": np.array(["%d-%02d" % (1998 + m // 12, m % 12 + 1) for m in range(140)])}
        self.assertTrue((Z.by_industry(z, ["A"])["above_average"][45:, 0] == 1).all())

    def test_a_stock_that_dies_keeps_its_loss(self):
        R = np.array([[.1, -.5, np.nan, np.nan, np.nan]])
        self.assertAlmostEqual(K.after(R, 3)[0, 0], -.5)

    def test_metal_users_come_from_the_use_table(self):
        w = G.World({"ip:N3323": {}}, ["2000-01"], ["Steel"], {"331110": {"332310": 30., "336111": 70., "T001": 100., "F040": 9.}})
        self.assertEqual({k: round(v, 2) for k, v in Q.buyers(w, ("331110",)).items()}, {"336111": .7, "332310": .3})

    def test_fed_file(self):
        self.assertEqual(I.g17("ip", '"G331"  2026  1.5  2.5\n"G331: Primary metal"')["ip:G331"], {"2026-01": 1.5, "2026-02": 2.5})


if __name__ == "__main__":
    unittest.main(verbosity=1)
