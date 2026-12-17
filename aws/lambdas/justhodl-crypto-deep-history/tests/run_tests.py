"""justhodl-crypto-deep-history pure logic tests (no network). Run: python3 tests/run_tests.py"""
from datetime import date, timedelta
import math  # noqa: F401
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import cdh_build as B  # noqa: E402


def d(i):
    return (date(2015, 8, 7) + timedelta(days=i)).isoformat()


def px(i):
    import math
    return 50.0 + i * 0.5 + 20 * math.sin(i / 2.0)     # a moving price, so a day's shift is visible


def bank(a, b, scale=1.0):
    return {d(i): [px(i) * scale, px(i) * scale * 1.01, px(i) * scale * 0.99, px(i) * scale, 1000.0] for i in range(a, b + 1)}


class T(unittest.TestCase):
    def test_days(self):
        self.assertEqual(B.to_day("2015-08-07 00:00:00"), "2015-08-07")
        self.assertEqual(B.to_day(1438905600000), "2015-08-07")
        self.assertEqual(B.to_day(1438905600), "2015-08-07")
        self.assertIsNone(B.to_day("x"))

    def test_bitfinex_order_is_open_close_high_low(self):
        r = B.bitfinex_rows([[1438905600000, 2.0, 3.0, 3.5, 1.5, 100.0]])
        self.assertEqual(r["2015-08-07"], [2.0, 3.5, 1.5, 3.0, 100.0])

    def test_bad_rows(self):
        self.assertIsNone(B.clean_bar(1, 2, 0.5, 0, 1))
        self.assertIsNone(B.clean_bar(1, 100, 1, 1, 1))          # 100x within a day
        self.assertEqual(B.clean_bar(None, None, None, 5, None), [5.0, 5.0, 5.0, 5.0, None])

    def test_coinmetrics_prefers_the_earlier_metric(self):
        m = {"PriceUSD": [[d(i), px(i)] for i in range(10, 50)], "ReferenceRateUSD": [[d(i), px(i)] for i in range(0, 50)],
             "volume_reported_spot_usd_1d": [[d(0), 5.0]]}
        cl, used, vol = B.coinmetrics_rows(m)
        self.assertEqual(used, "ReferenceRateUSD")
        self.assertEqual(min(cl), d(0))
        self.assertEqual(vol[d(0)], 5.0)

    def test_eth_reaches_its_first_day_fmp_first_then_coin_metrics(self):
        bk = bank(900, 1200)
        fmp = bank(100, 1200, 1.002)
        cm = {d(i): px(i) for i in range(1, 1200)}
        doc = B.build("ETH", bk, {"fmp": fmp, "coinmetrics": cm, "cm_vol": {}})
        self.assertEqual(doc["first"], d(1))
        self.assertEqual(doc["bank_first"], d(900))
        self.assertEqual(doc["last"], d(990))                  # 90 days past the bank's first day
        self.assertEqual(doc["sources_used"], ["fmp", "coinmetrics"])
        self.assertEqual(doc["by_source"], {"fmp": 891, "coinmetrics": 99})
        self.assertEqual(doc["close_only_days"], 99)
        first, nxt = doc["rows"][0], doc["rows"][1]
        self.assertEqual(first[1], first[4])                    # the very first close-only day opens at its own close
        self.assertEqual(nxt[1], first[4])                      # the next opens at the day before's close
        self.assertEqual(doc["rows"][99][6], "f")

    def test_another_coin_under_the_same_letters_is_refused(self):
        doc = B.build("TON", bank(900, 1200), {"fmp": bank(0, 1200, 0.004)})
        self.assertEqual(doc["rows"], [])
        self.assertEqual(doc["refused"][0]["source"], "fmp")

    def test_an_older_era_that_does_not_join_is_left_out(self):
        bk = bank(900, 1200)
        fmp = bank(500, 1200)
        cm = {d(i): px(i) * (1.0 if i > 520 else 3.0) for i in range(1, 1200)}     # same coin today, another price before day 520
        doc = B.build("XYZ", bk, {"fmp": fmp, "coinmetrics": cm})
        self.assertEqual(doc["first"], d(500))
        self.assertIn("coinmetrics", [r["source"] for r in doc["refused"]])

    def test_a_one_day_offset_is_found(self):
        bk = bank(900, 1200)
        cm = {d(i + 1): px(i) for i in range(1, 1200)}          # stamped a day late
        doc = B.build("ETH", bk, {"coinmetrics": cm})
        self.assertEqual(doc["checks"]["coinmetrics"]["shift_days"], -1)
        self.assertEqual(doc["first"], d(1))
        self.assertAlmostEqual(doc["rows"][0][4], px(1), places=6)

    def test_bank_too_short(self):
        self.assertEqual(B.build("X", bank(0, 2), {})["rows"], [])


if __name__ == "__main__":
    res = unittest.main(exit=False, verbosity=1).result
    n = res.testsRun - len(res.failures) - len(res.errors)
    print("%d tests passed" % n)
    sys.exit(0 if res.wasSuccessful() else 1)
