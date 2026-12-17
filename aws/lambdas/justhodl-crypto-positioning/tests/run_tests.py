import math
import os
import sys
import unittest
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import cpos_build as B  # noqa: E402

HEAD = ("create_time,symbol,sum_open_interest,sum_open_interest_value,count_toptrader_long_short_ratio,"
        "sum_toptrader_long_short_ratio,count_long_short_ratio,sum_taker_long_short_vol_ratio")


class T(unittest.TestCase):
    def test_metrics_day(self):
        txt = HEAD + "\n2026-12-16 00:05:00,BTCUSDT,100,4500000,1.5,1.2,2.0,0.9\n2026-12-16 23:55:00,BTCUSDT,110,4900000,1.7,1.4,2.2,1.1\n"
        m = B.metrics_day(txt)
        self.assertEqual(m["oi_usd"], 4900000)
        self.assertAlmostEqual(m["top_ls_pos"], 1.3)
        self.assertAlmostEqual(m["taker_ratio"], 1.0)
        # rows out of order, as Binance writes them (ops 10205)
        txt2 = HEAD + "\n2026-12-16 23:55:00,BTCUSDT,110,4900000,1,1,1,1\n2026-12-16 00:00:00,BTCUSDT,100,4500000,1,1,1,1\n2026-12-16 12:00:00,BTCUSDT,105,4700000,1,1,1,1\n"
        self.assertEqual(B.metrics_day(txt2)["oi_usd"], 4900000)

    def test_funding_and_kline(self):
        f = B.funding_days("calc_time,funding_interval_hours,last_funding_rate\n1765843200000,8,0.0001\n1765872000000,8,0.0003\n")
        self.assertAlmostEqual(list(f.values())[0], 0.0002)
        k = B.kline_close("open_time,open,high,low,close\n1765843200000,0,0,0,-0.0005\n1765929600000,0,0,0,0.0002\n")
        self.assertEqual(sorted(k.values()), [-0.0005, 0.0002])

    def test_premium_with_fx_gap(self):
        local = {"2026-12-12": 1430000.0 * 1.02, "2026-12-13": 1430000.0}
        usd = {"2026-12-12": 1000.0, "2026-12-13": 1000.0}
        fx = {"2026-12-12": 1430.0}  # Saturday has no fx print: carried
        p = B.premium(local, usd, fx)
        self.assertAlmostEqual(p["2026-12-12"], 2.0, places=6)
        self.assertAlmostEqual(p["2026-12-13"], 0.0, places=6)
        self.assertAlmostEqual(B.premium({"a": 101.0}, {"a": 100.0})["a"], 1.0)

    def test_build_coin(self):
        d0 = date(2020, 9, 1)
        days = [(d0 + timedelta(days=i)).isoformat() for i in range(700)]
        px = {d: 10000 + 3000 * math.sin(i / 40) for i, d in enumerate(days)}
        mcap = {d: px[d] * 19e6 for d in days}
        met = {d: {"oi_usd": 5e9 * (1 + 0.4 * math.sin(i / 35)), "top_ls_pos": 1 + 0.3 * math.sin(i / 30), "ls_acct": 1.5,
                   "taker_ratio": 1.0} for i, d in enumerate(days)}
        prem = {d: 0.0001 * math.sin(i / 25) for i, d in enumerate(days)}
        fund = {d: 0.0001 + 0.00005 * math.sin(i / 20) for i, d in enumerate(days[:-20])}
        kim = {d: 1.0 for d in days[-50:]}
        c = B.build_coin("BTC", px, mcap, met, prem, fund, kim, None)
        L = c["latest"]
        self.assertEqual(c["first_date"], "2020-09-01")
        self.assertEqual(L["date"], days[-1])
        self.assertIsNotNone(L["crowding"])
        self.assertIn(L["crowding_label"], ("CROWDED LONG", "LEANING LONG", "BALANCED", "LEANING SHORT", "WASHED OUT"))
        self.assertEqual(L["funding_through"], days[-21])
        self.assertIsNotNone(L["funding_7d_ann_pct"])
        self.assertEqual(L["funding_estimated_days"], 20)
        self.assertIsNotNone(c["history"]["funding_ann_pct"][-1])

        self.assertIsNotNone(L["oi_yoy_pct"])
        self.assertTrue(L["quadrant_7d"])
        self.assertEqual(len(c["history"]["dates"]), 700)
        self.assertIsNone(c["history"]["crowding"][100])  # no score before 180 days of history
        self.assertEqual(c["korea_premium"]["pct"], 1.0)
        total = sum(v["days"] for v in c["forward_30d_by_crowding"].values())
        self.assertGreater(total, 400)

    def test_estimate_funding(self):
        e = B.estimate_funding({"2026-11-30": 0.0003, "2026-12-01": 0.0003, "2026-12-02": -0.0001, "2026-12-03": 0.002, "2026-12-04": None}, "2026-11-30")
        self.assertEqual(sorted(e), ["2026-12-01", "2026-12-02", "2026-12-03"])
        self.assertAlmostEqual(e["2026-12-01"], 0.0001)  # inside the clamp: the 0.01% interest rate
        self.assertAlmostEqual(e["2026-12-02"], 0.0001)
        self.assertAlmostEqual(e["2026-12-03"], 0.0015)  # premium beyond the clamp passes through less 0.05%
        self.assertEqual(B.estimate_funding({"2026-12-01": 0.1}, None), {})

    def test_point_in_time(self):
        # a score on day i must not change when later days are added
        d0 = date(2020, 9, 1)
        days = [(d0 + timedelta(days=i)).isoformat() for i in range(400)]
        px = {d: 100.0 + i for i, d in enumerate(days)}
        met = {d: {"oi_usd": 1e9 + (i * 7919 % 1000) * 1e6, "top_ls_pos": 1 + (i * 104729 % 100) / 100} for i, d in enumerate(days)}
        mc = {d: 1e11 for d in days}
        a = B.build_coin("X", px, mc, met, {}, {}, None, None)
        sub = {d: met[d] for d in days[:300]}
        b = B.build_coin("X", px, mc, sub, {}, {}, None, None)
        self.assertEqual(a["history"]["crowding"][250], b["history"]["crowding"][250])

    def test_labels(self):
        self.assertEqual(B.label(80), "CROWDED LONG")
        self.assertEqual(B.label(20), "WASHED OUT")
        self.assertEqual(B.quadrant(-1, 2).split(" (")[0], "new shorts")


if __name__ == "__main__":
    unittest.main(verbosity=1)
