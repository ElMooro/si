"""python3 run_tests.py - the rules, the test arithmetic and the coin bank of justhodl-crypto-strategies on small made-up series."""
import math
import os
import random
import sys
import unittest
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
import crypto_bank as K  # noqa: E402
import cs_build as U  # noqa: E402
import cs_core as C  # noqa: E402
import cs_picks as P  # noqa: E402

DAYS = C.days_between("2010-07-18", "2024-12-31")
R = random.Random(5)


def walk(mu, sd, x=100.0):
    out = []
    for _ in DAYS:
        x *= math.exp(R.gauss(mu, sd))
        out.append(x)
    return out


class Core(unittest.TestCase):
    def test_position_earns_the_next_day_only(self):
        ps, ds = [100, 100, 200, 200], ["2020-01-01", "2020-01-02", "2020-01-03", "2020-01-04"]
        g, _, _ = C.play([0, 1, 0, 0], C.ret(ps), [0] * 4, ds, 0, 3, free=True)
        self.assertEqual([round(x, 6) for x in g], [1.0, 1.0, 2.0, 2.0])
        g, _, _ = C.play([0, 0, 1, 1], C.ret(ps), [0] * 4, ds, 0, 3, free=True)
        self.assertEqual(g[-1], 1.0)   # a signal on the day of the jump comes too late

    def test_costs(self):
        ds = ["2020-01-0%d" % i for i in range(1, 5)]
        g, _, _ = C.play([1, 0, 0, 0], [0] * 4, [0] * 4, ds, 0, 3)
        self.assertAlmostEqual(g[-1], (1 - .0025) ** 2)

    def test_no_look_ahead(self):
        ps = walk(.001, .03)
        x = {"mvrv": [1 + abs(R.gauss(1, .5)) for _ in DAYS], "hash": walk(.001, .02), "fg": [R.randint(5, 95) for _ in DAYS], "fund": [R.random() * .5 for _ in DAYS], "stable": walk(.001, .001), "spx": walk(.0003, .01)}
        a = C.btc_rules(DAYS, ps, x)
        n = 3000
        b = C.btc_rules(DAYS[:n], ps[:n], {k: v[:n] for k, v in x.items()})
        for k in a:
            self.assertEqual(a[k][:n], b[k], k)

    def test_latch_and_step(self):
        self.assertEqual(C.latch([0, 1, 0, 0, 0], [0, 0, 0, 1, 0]), [0, 1, 1, 0, 0])
        self.assertEqual(C.step_week([.5, .55, .61, .3, 0]), [.5, .5, .61, .3, 0])

    def test_luck_knows_a_real_timer(self):
        rs = [R.gauss(0, .03) for _ in range(2000)]
        see = [1 if rs[min(i + 1, 1999)] > 0 else 0 for i in range(2000)]
        self.assertLess(C.luck(see, rs, [0] * 2000, 0, 1999, n=200), .02)
        dice = [1 if R.random() > .5 else 0 for _ in range(2000)]
        self.assertGreater(C.luck(dice, rs, [0] * 2000, 0, 1999, n=200), .005)
        self.assertIsNone(C.luck([1] * 2000, rs, [0] * 2000, 0, 1999, n=50))

    def test_stats(self):
        s = C.stats([1.0] * 200 + [.5] * 100 + [1.0] * 66, [0] * 400, 0)
        self.assertEqual((s["ann"], s["worst"]), (0.0, -.5))


class Bank(unittest.TestCase):
    def test_a_second_coin_starts_after_a_break_with_a_jump(self):
        d = date(2022, 5, 1)
        rows = [(d + timedelta(i), 80.0, 1e6) for i in range(10)] + [(d + timedelta(14 + i), 9.0, 1e6) for i in range(5)]
        self.assertEqual([len(r[1]) for r in K.runs(rows)], [10, 5])
        self.assertEqual([len(r[1]) for r in K.runs(rows[:10] + [(d + timedelta(14), 70.0, 1e6)])], [15])   # a short stop at a like price is filled

    def test_what_is_a_coin(self):
        self.assertTrue(all(K.is_coin(x) for x in ("BTC", "JUP", "PEPE", "BNB")))
        self.assertFalse(any(K.is_coin(x) for x in ("USDC", "BTCUP", "ETHBEAR", "WBTC", "EUR", "BULL")))
        late = (date(2026, 10, 1) - K.D0).days
        self.assertTrue(K.is_share("NVDAB", late))
        self.assertFalse(K.is_share("SHIB", 1300) or K.is_share("ARB", 2000) or K.is_share("NEAR", late))

    def test_picks_count_the_dead(self):
        n = 1500
        coins = {"C%d" % i: {"s": 0, "c": [100 * 1.0005 ** j for j in range(n)], "v": [9000 + i] * n} for i in range(30)}
        coins["DEAD"] = {"s": 0, "c": [100.0 * 1.02 ** j for j in range(400)] + [100 * 1.02 ** 400 * .5 ** j for j in range(1, 15)], "v": [90000] * 414}
        B = P.Bank({"d0": "2017-08-17", "last": (K.D0 + timedelta(n - 1)).isoformat(), "coins": coins})
        g = P.run(B, 200, [True] * n)
        coins.pop("DEAD")
        alive = P.run(P.Bank({"d0": "2017-08-17", "last": (K.D0 + timedelta(n - 1)).isoformat(), "coins": coins}), 200, [True] * n)
        k = 415 - 200
        self.assertLess(g[("field", 0)][k] / g[("field", 0)][k - 40], alive[("field", 0)][k] / alive[("field", 0)][k - 40])   # its fall is in the record
        out = P.run(B, 200, [False] * n)
        self.assertEqual(round(out[("mom28", 1)][-1], 6), 1.0)   # the brake keeps it in dollars


class Build(unittest.TestCase):
    def test_documents(self):
        ps, spy, cash = walk(.0015, .035), walk(.0004, .01), [1.0] * len(DAYS)
        x = {"mvrv": [1 + abs(R.gauss(1, .5)) for _ in DAYS], "hash": walk(.001, .02), "fg": [None] * 3000 + [50] * (len(DAYS) - 3000), "fund": [None] * 3500 + [.1] * (len(DAYS) - 3500), "stable": walk(.001, .001), "spx": spy}
        doc, cur, _ = U.rules_doc(DAYS, {"BTC": ps, "ETH": [None] * 1900 + ps[1900:]}, x, spy, walk(.0001, .01), cash)
        U.vote(doc)
        self.assertGreaterEqual(doc["tested"], 20)
        self.assertTrue({r["id"] for r in doc["rules"]} <= set(U.NAMES))
        self.assertTrue(all(r["verdict"] in ("more", "calmer", "mixed", "no", "new") for r in doc["rules"]))
        self.assertIn("ETH", doc["other"])
        self.assertEqual(len(doc["mixes"]), 14)
        self.assertIn("trend and momentum rules are in Bitcoin today", doc["read"])
        s = U.seasons_doc(DAYS, {"btc": ("Bitcoin", ps), "spy": ("S&P 500", spy)})
        self.assertEqual(len(s["halvings"]["cycles"]), 4)
        self.assertTrue(all(c["top_day"] <= 800 for c in s["halvings"]["cycles"]))
        self.assertEqual(len(s["assets"]["btc"]["table"]), 12)


if __name__ == "__main__":
    unittest.main(verbosity=1)
