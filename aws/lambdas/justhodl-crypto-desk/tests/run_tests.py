"""python3 run_tests.py - fees, screener and today's lines of justhodl-crypto-desk on small made-up documents."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
import cd_build as B  # noqa: E402


def fee(i, name, f30, **k):
    return dict({"defillamaId": i, "name": name, "displayName": name, "category": "Dexs", "total30d": f30, "total60dto30d": f30 / 2, "total1y": f30 * 12, "total24h": f30 / 30, "total7d": f30 / 4}, **k)


def row(i, s, mc, r, **k):
    u = {x: 10.0 for x in ("1d", "7d", "30d", "90d", "180d", "1y")}
    return dict({"id": i, "s": s, "n": s + " coin", "r": r, "k": "alt", "p": 2.0, "mc": mc, "v": mc * .05, "u": u, "b": u, "fdv": mc, "sup": 1, "max": 1}, **k)


PROT = [{"id": "1", "name": "Uniswap V2", "tvl": 5e8, "parentProtocol": "parent#uniswap"}, {"id": "2", "name": "Uniswap V3", "tvl": 7e8, "parentProtocol": "parent#uniswap"}, {"id": "3", "name": "Aave", "cmcId": "7278", "tvl": 1e9}]


class Desk(unittest.TestCase):
    def groups(self):
        fs = [fee("1", "Uniswap V2", 1e6, parentProtocol="parent#uniswap"), fee("2", "Uniswap V3", 3e6, parentProtocol="parent#uniswap"), fee("3", "Aave", 2e6), fee("c", "Solana", 5e6, protocolType="chain", category="Chain")]
        return B.fee_groups(fs, fs, [], PROT, [{"name": "Solana", "cmcId": "5426", "tvl": 4e9}])

    def test_versions_of_one_business_are_one_row_and_find_their_coin(self):
        coins = {"7083": {"s": "UNI", "n": "Uniswap", "r": 30, "mc": 4.8e8, "y1": -.5, "m3": -.1}, "9": {"s": "UNI", "n": "Copy", "r": 900, "mc": 1e6}, "7278": {"s": "AAVE", "n": "Aave", "r": 40, "mc": 2.4e8}, "5426": {"s": "SOL", "n": "Solana", "r": 6, "mc": 6e10}}
        d = B.fees_doc(self.groups(), coins, "2026-12-31")
        uni = [x for x in d["apps"] if "niswap" in x["n"]]
        self.assertEqual(len(uni), 1)
        self.assertEqual((uni[0]["s"], uni[0]["cmc"], uni[0]["f30"]), ("UNI", "7083", 4e6))   # the larger coin of that symbol
        self.assertAlmostEqual(uni[0]["pf"], 4.8e8 / (4e6 * 365 / 30), delta=.05)
        self.assertEqual([x["n"] for x in d["chains"]], ["Solana"])
        self.assertEqual(d["apps"][0]["n"], uni[0]["n"])   # leaders on top

    def test_a_missing_document_leaves_the_others_standing(self):
        t = B.lines({"strategies": {"vote": {"trend_in": 0, "trend_n": 10}}})
        self.assertGreater(len(t), 15)
        self.assertEqual(t[0]["now"], "0 of 10 trend rules are in Bitcoin")
        self.assertTrue(any(x["now"] is None for x in t))
        self.assertFalse(any(x["href"] in B.SOON for x in t))   # nothing leads to a page that isn't there

    def test_flags(self):
        spy = {"s": "SPY", "n": "S&P 500"}
        rows = [row("1", "BTC", 1e12, 1), row("2", "NEWC", 1e8, 200, fdv=3e8, v=1e4), row("3", "USDX", 1e9, 50, k="stable")]
        d = B.screener({"as_of": "2026-12-30", "rows": rows}, {"coins": [{"id": "2", "fund": 80.0}]}, {"coins": []}, {"coins": {"BTC": {"s": 0, "c": [100.0 + i for i in range(400)], "v": [1e6] * 400}}}, lambda k, s: False, [], spy, "2026-12-31")
        by = {x["s"]: x for x in d["rows"]}
        self.assertNotIn("USDX", by)
        self.assertEqual(d["rows"][0]["s"], "BTC")
        for f in ("dilution", "thin", "crowded"):
            self.assertIn(f, by["NEWC"]["fl"])
        self.assertEqual(by["BTC"].get("fl") or [], [])

    def test_the_pages_lines_as_library_series(self):
        import cd_series as SR
        n = [i for _, _, i, _, _, _ in SR.L]
        self.assertEqual(len(n), len(set(n)))
        self.assertTrue(all(c in SR.CATS for *_, c in SR.L))
        d = ["2026-01-%02d" % (i + 1) for i in range(31)]
        o = SR.build({"dominance": {"series": {"btc": {"d": d, "v": [None] + [60.0] * 30}, "stable": {"d": d[:5], "v": [1] * 5}}}, "chains": {"share": {"Hyperliquid L1": {"d": d, "v": [2.0] * 31}}},
                      "whales": {"keep": {"2026-01-01": [50, 40, 30, 1, 1]}}}, "x", "now")
        self.assertEqual([(s["id"], len(s["obs"])) for s in o["series"]], [("dominance_btc", 30), ("tvl_share_hyperliquid_l1", 31)])   # too short or missing: left out, never made up


if __name__ == "__main__":
    unittest.main()
