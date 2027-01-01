import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "shared"))
import avb_build as B  # noqa: E402
import lambda_function as L  # noqa: E402

NAN = float("nan")


def world(n_alts=20, days=800, winners=5):
    cal = B.days_between("2020-01-01", "2030-01-01")[:days]
    mk = lambda g, m: [100.0 * (1 + g) ** (i / 365) for i in range(days)]  # noqa: E731
    btc = mk(.5, 1)
    coins = {"cmc:1": {"kind": "btc", "px": btc, "mc": [1e12] * days, "added": "2010-07-13", "sym": "BTC"}}
    for a in range(n_alts):
        px = mk(1.0 if a < winners else .1, 1)
        coins["cmc:%d" % (a + 2)] = {"kind": "alt", "px": px, "mc": [1e9 * (50 - a)] * days, "added": "2018-01-01", "sym": "A%d" % a}
    coins["cmc:99"] = {"kind": "stable", "px": [1.0] * days, "mc": [1e11] * days, "added": "2015-01-01", "sym": "USDT"}
    return cal, coins


class T(unittest.TestCase):
    def test_breadth_and_median(self):
        cal, coins = world()
        br, a50, top = B.breadth(cal, coins, 370, sizes=(100,))
        self.assertAlmostEqual(br["1y"][100]["b"][-1], 25.0)                       # 5 of 20 beat bitcoin
        self.assertAlmostEqual(br["1y"][100]["m"][-1], (1.1 / 1.5 - 1) * 100, places=6)
        self.assertEqual(br["1y"][100]["n"][-1], 20)
        self.assertAlmostEqual(a50[-1], 25.0)
        self.assertEqual(top[0], "cmc:2")

    def test_rank_is_that_days_rank(self):
        cal, coins = world(n_alts=40, winners=20)
        for a in range(40):                                                        # small losers pass the winners on the last day
            m = coins["cmc:%d" % (a + 2)]["mc"]
            m[-1] = 1e9 * (a + 1)
        br, _, _ = B.breadth(cal, coins, 370, sizes=(20,))
        self.assertAlmostEqual(br["1y"][20]["b"][-2], 100.0)
        self.assertAlmostEqual(br["1y"][20]["b"][-1], 0.0)

    def test_ytd_uses_the_prior_years_close(self):
        cal = B.days_between("2020-12-30", "2021-01-03")
        self.assertEqual(B.ytd_index(cal), [-1, -1, 1, 1, 1])

    def test_dominance(self):
        cal, coins = world()
        d = B.dominance(cal, coins, 700, ns=(2, 10))
        self.assertAlmostEqual(d["d2"][-1], 100 * 1e12 / 1.1e12)                   # bitcoin and the stablecoin
        self.assertAlmostEqual(d["d2es"][-1], 100 * 1e12 / 1.05e12)
        self.assertAlmostEqual(d["c2016"][-1], 100 * 1e12 / (1e12 + 1e9 * sum(range(31, 51))))
        self.assertAlmostEqual(d["top10"][-1], 1e12 + 1e11 + 1e9 * sum(range(43, 51)))

    def test_equal_weight(self):
        cal, coins = world(winners=20)
        usd, inb = B.equal_weight(cal, coins, 0)
        self.assertAlmostEqual(usd[-1] / 100, 2.0 ** (799 / 365), places=6)
        self.assertAlmostEqual(inb[-1] / 100, (2 / 1.5) ** (799 / 365), places=6)

    def test_kinds(self):
        self.assertEqual(B.kind_of("BTC", "Bitcoin", []), "btc")
        self.assertEqual(B.kind_of("USDX", "Some dollar", ["stablecoin"]), "stable")
        self.assertEqual(B.kind_of("NVDAX", "Nvidia tokenized stock (xStock)", []), "copy")
        self.assertEqual(B.kind_of("SOL", "Solana", ["layer-1"]), "alt")
        n = 100
        self.assertEqual(B.kind_by_price("abc", [1.0] * n, [5e4] * n, [2e3] * n), "stable")
        self.assertEqual(B.kind_by_price("xbt", [5e4 * 1.01] * n, [5e4] * n, [2e3] * n), "copy")

    def test_match_needs_the_price_to_agree(self):
        p = {i: 2.0 for i in range(10)}
        self.assertEqual(B.match("x", p, [("x", {i: 2.02 for i in range(10)})]), "x")
        self.assertIsNone(B.match("x", p, [("x", {i: 3.0 for i in range(10)})]))

    def test_copies_and_bogus_values(self):
        import random
        random.seed(1)
        eth = [2000.0]
        for _ in range(200):
            eth.append(eth[-1] * (1 + random.gauss(0, .03)))
        staked = [e * 1.2 * (1 + i * 1e-4) for i, e in enumerate(eth)]
        self.assertTrue(B.pegged(staked, eth))
        self.assertFalse(B.pegged([e * (1 + random.gauss(0, .02)) for e in eth], eth))
        self.assertTrue(B.bogus(3e20, 1e5, 9e11))
        self.assertTrue(B.bogus(6e11, 1e5, 9e11))
        self.assertFalse(B.bogus(8e9, 9e5, 9e11))                                  # thinly traded, but real

    def test_joined_market_values(self):
        v = B.join_caps([100.0, 110.0, 120.0], [NAN, 55.0, 60.0])
        self.assertEqual(v, [50.0, 55.0, 60.0])

    def test_risk_formula(self):
        r = B.risk_gauge([9.0], [54.89], [55.4], [70.0], [4400.0], [.03243], [5.5], [60.0])[0]
        self.assertAlmostEqual(r, (9 / 54.89 * 100 + 55.4 + 70 / 4.4 + 32.43 + 5.5 / 4400 * 1e4 + 70 / 60 * 10) / 6)

    def test_super_metric_looks_only_back(self):
        cal = B.days_between("2017-01-01", "2020-12-31")
        up = [float(i) for i in range(len(cal))]
        a, det = B.super_metric(cal, {"x": (100, up)})
        cut = B.super_metric(cal[:900], {"x": (100, up[:900])})[0]
        self.assertEqual([x for x in a if x[0] < cal[899][:7]], [x for x in cut if x[0] < cal[899][:7]])
        self.assertGreater(a[-1][1], 74)
        self.assertEqual(det["x"][1], 100.0)

    def test_hash_ribbons(self):
        cal = B.days_between("2020-01-01", "2020-12-31")
        v = [100.0] * 100 + [60.0] * 60 + [120.0] * (len(cal) - 160)
        d, rib, buys = B.hash_ribbons(list(zip(cal, v)), {x: 100.0 + i for i, x in enumerate(cal)})
        self.assertLess(min(x for x in rib if x == x), -10)
        self.assertEqual(len(buys), 1)
        self.assertGreater(buys[0], cal[150])

    def test_board_puts_bitcoin_and_ether_first(self):
        cal, coins = world()
        coins["cmc:1027"] = coins.pop("cmc:5")
        meta = {k: {"sym": {"cmc:1": "BTC", "cmc:1027": "ETH"}.get(k, "Z" + k), "name": k, "rank": 9 if k == "cmc:1027" else 1 if k == "cmc:1" else 2,
                    "price": coins[k]["px"][-1], "chg": {}} for k in coins}
        r = B.board(cal, coins, meta)
        self.assertEqual([r[0]["s"], r[1]["s"]], ["BTC", "ETH"])
        self.assertEqual(r[0]["b"]["1y"], 0)
        self.assertAlmostEqual(r[2]["u"]["1y"], 100.0, places=1)
        self.assertEqual(r[2]["ath"], r[2]["p"])

    def test_listing_is_compacted(self):
        rows = [{"id": i, "symbol": "S%d" % i, "name": "N", "tags": ["memes"], "date_added": "2020-01-01T00:00:00Z",
                 "quote": {"USD": {"price": 1.23456789, "market_cap": i * 1e6, "volume_24h": 5}}} for i in range(1, 6)] + [{"id": 9, "quote": {"USD": {"price": 0}}}]
        out, nm = L.compact_listing(rows, limit=3)
        self.assertEqual([r[0] for r in out], [5, 4, 3])
        self.assertEqual(nm["5"], ["S5", "N", "2020-01-01", "alt"])
        self.assertNotIn("1", nm)

    def test_thin_keeps_every_day_from_2023(self):
        ds = B.days_between("2022-12-01", "2023-01-10")
        w, d0, d = L.thin(ds, [float(i) for i in range(len(ds))])
        self.assertEqual((d0, len(d)), ("2023-01-01", 10))
        self.assertEqual(w[0][0], "2022-12-01")

    def test_totals_stamped_at_midnight_belong_to_the_day_before(self):
        self.assertEqual(B.stamp_day("2025-03-01T00:00:00.000Z"), "2025-02-28")
        self.assertEqual(B.stamp_day("2025-03-01T21:52:59.999Z"), "2025-03-01")
        self.assertNotIn("justhodl", B.METHOD)


if __name__ == "__main__":
    unittest.main()
