"""python3 run_tests.py - what is kept, the merge of new days, and the three documents of justhodl-bitcoin-onchain on made-up series."""
import json
import math
import os
import random
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
import bo_build as B  # noqa: E402
import bo_pick as P  # noqa: E402
import crypto_study as S  # noqa: E402
import lambda_function as L  # noqa: E402

DAYS = S.days_between("2009-01-01", "2026-12-30")
R = random.Random(4)
IDS = ["price_close", "realized_price", "sth_realized_price", "lth_realized_price", "true_market_mean", "nupl", "lth_nupl", "supply_in_profit_share", "sth_supply_share", "lth_supply_share", "sth_mvrv", "lth_mvrv", "mvrv", "mvrv_z", "sopr_1w", "sth_sopr_1w",
       "lth_sopr_1w", "sopr_1m", "lth_sopr_1m", "age_over_1y_supply_share", "lth_supply_in_loss_share", "sth_supply_in_loss_share", "lth_supply", "realized_profit_sum_24h", "realized_loss_sum_24h", "dormancy_1m", "hashrate", "hashrate_sma_1w", "puell_multiple", "mayer_multiple",
       "terminal_price", "balanced_price", "cvdd", "rhodl_ratio", "reserve_risk", "nvt_signal", "aviv", "stock_to_flow_price", "burger_power_law_floor", "price_drawdown", "difficulty", "hash_price", "fee_share_1w", "tx_fee_avg_24h_usd", "tx_count_sum_24h",
       "transfer_volume_sum_24h_usd", "days_to_halving", "active_address_count", "block_fullness_avg_1w", "pool_foundryusa_block_share_1m", "pool_antpool_block_share_1m", "pool_ghashio_block_share_1m"]
IDS += ["age_%s_supply_share" % x for _, _, xs in B.WAVES for x in xs] + ["balance_%s%s" % (k, x) for k in [q + "_btc" for q in B.BIG] + ["1m_to_10m_sats"] for x in ("_address_count", "_supply", "_supply_share")]


def walk(x, sd):
    out = []
    for i in range(len(DAYS)):
        x *= math.exp(R.gauss(0, sd))
        out.append(None if i < 600 else round(x, 6))
    return out


V = {i: walk(10.0 if "share" in i else 1.0 if "mvrv" in i or "sopr" in i else 100.0, .01) for i in IDS}


class Onchain(unittest.TestCase):
    def test_keeps_what_the_paid_platforms_show_and_drops_the_rest(self):
        yes = {"sth_realized_price": "holders", "sopr_24h": "holders", "mvrv_z": "holders", "age_1y_to_18m_supply_share": "age", "balance_1k_to_10k_btc_address_count": "addresses", "reserve_risk": "cointime", "pool_foundryusa_block_share_1m": "pools", "hash_price": "mining", "nvt_signal": "supply",
               "tx_fee_avg_24h_usd": "mining", "loss_10_to_20_percent_supply_share": "profitability"}
        no = {"realized_profit_cumulative": "holders", "sth_supply_usd": "holders", "sopr_2w": "holders", "fees_p10_24h": "mining", "p2pk_input_count": "inputs", "price_sma_21d": "market", "pool_foundryusa_fees_sum_24h": "pools", "age_1y_to_18m_spent_utxo_count": "age", "version_bit_0_block_count": "blocks"}
        for n, r in yes.items():
            self.assertTrue(P.keep(n, r), n)
        for n, r in no.items():
            self.assertFalse(P.keep(n, r), n)

    def test_names_read_as_words(self):
        self.assertEqual(P.label("sth_realized_price"), "Short-term holders: realized price")
        self.assertEqual(P.label("age_1y_to_18m_supply_share"), "Coins held 1y to 18m: supply share")
        self.assertEqual(P.label("sopr_24h"), "SOPR, 1 day")
        self.assertEqual(P.label("fees_sum_24h_usd"), "Fees, 1 day in dollars")
        self.assertEqual(P.choose({"holders": {"all": {"a": {"name": "mvrv", "indexes": ["height", "day1"], "kind": "Multiple", "type": "number"}, "b": {"name": "x", "indexes": ["height"], "kind": "Multiple"}}}})[0]["unit"], "Multiple")

    def test_new_days_replace_the_old_ones_and_a_gap_asks_for_the_whole(self):
        self.assertEqual(L.merge([1, 2, 3, 4], 2, [30, 40, 50]), [1, 2, 30, 40, 50])
        self.assertIsNone(L.merge([1, 2], 3, [4]))
        self.assertEqual(L.clean([1, None, "NaN", float("nan"), 2.5]), [1, None, None, None, 2.5])

    def test_the_three_documents_hold_together(self):
        h = B.holders(V, DAYS, None)
        self.assertEqual((len(h["tests"]), len(h["waves"]["k"]), len(h["big"])), (10, 8, 7))
        i = len(h["waves"]["d"]) - 1
        self.assertAlmostEqual(h["waves"]["v"]["y2"][i], V["age_1y_to_18m_supply_share"][-1] + V["age_18m_to_2y_supply_share"][-1], delta=.02)
        c = B.cycle(V, DAYS)
        self.assertEqual(c["top"], sum(1 for x in c["rows"] if x["state"] == "top"))
        self.assertIn("bottom signals", c["line"])
        self.assertTrue(all(x["id"] in c["series"] for x in c["rows"]))
        n = B.network(V, DAYS, {"ln": [{"added": 1788048000, "total_capacity": 2e11, "channel_count": 9}]}, {"ln": {"2020-01-01": [5, 1]}})
        self.assertEqual(n["ln_now"], [2000, 9])
        self.assertIn("2020-01-01", n["ln"])
        self.assertLessEqual(len(n["keep"]), 10)
        for d in (h, c, n):
            json.dumps(d, allow_nan=False)

    def test_weekly_strength_is_100_when_it_only_rises(self):
        x = B.rsi_week([1.01 ** i for i in range(400)])
        self.assertEqual(x[-1], 100.0)
        self.assertIsNone(x[10])


if __name__ == "__main__":
    unittest.main()
