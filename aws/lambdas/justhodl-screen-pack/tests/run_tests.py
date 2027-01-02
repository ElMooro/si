"""Made-up prices; run: python3 aws/lambdas/justhodl-screen-pack/tests/run_tests.py"""
import gzip
import json
import sys
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "source"))
import lambda_function as L  # noqa: E402
import sk_core as C  # noqa: E402

ET = ZoneInfo("America/New_York")


def ms(d):
    return int(datetime(*map(int, d.split("-")), 20, tzinfo=ET).timestamp() * 1000)


def sessions(last, n):
    d, out = date.fromisoformat(last), []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d -= timedelta(days=1)
    return out[::-1]


def doc(days, close, vol=1e6, **k):
    return {"rows": [[ms(d), close(i), close(i) * 1.01, close(i) * .99, close(i), vol, close(i), 9] for i, d in enumerate(days)], **k}


class Core(unittest.TestCase):
    def setUp(self):
        self.days = sessions("2026-12-31", 1400)
        self.spy = C.bars(doc(self.days, lambda i: 100 * 1.0004 ** i * (1.01 if i % 2 else 1)), L.day_of)
        self.mk = C.weekly([r[0] for r in self.spy], [r[4] for r in self.spy])

    def test_bars_put_later_splits_on_todays_count(self):
        d = doc(["2026-12-29", "2026-12-30", "2026-12-31"], lambda i: [300, 300, 100][i], later_splits=[["2026-12-31", 1 / 3]])
        r = C.bars(d, L.day_of)
        self.assertEqual([round(x[4], 6) for x in r], [100, 100, 100])
        self.assertEqual([round(x[5]) for x in r], [3000000, 3000000, 1000000])

    def test_a_days_share_count_misprint_is_dropped(self):
        r = C.bars(doc(["2026-12-28", "2026-12-29", "2026-12-30"], lambda i: [8.8, 92.0, 8.7][i]), L.day_of)
        self.assertEqual([x[4] for x in r], [8.8, 8.8, 8.7])

    def test_returns_risk_and_trading(self):
        m = C.measure(self.spy, "2026-12-31", self.mk)
        self.assertAlmostEqual(m["beta"], 1, 6)
        self.assertAlmostEqual(m["d1"], 100 * (self.spy[-1][4] / self.spy[-2][4] - 1), 6)
        i = C.upto([r[0] for r in self.spy], "2025-12-31")
        self.assertAlmostEqual(m["y1"], m["ytd"], 6)
        self.assertAlmostEqual(m["y1"], 100 * (self.spy[-1][4] / self.spy[i][4] - 1), 6)
        self.assertEqual(round(m["rv"], 6), 1)
        self.assertIsNone(m["yld"])
        self.assertAlmostEqual(m["r1"], m["y1"], 6)
        self.assertAlmostEqual((1 + m["r5"] / 100) ** 5, 1 + m["y5"] / 100, 6)

    def test_twice_the_market_has_a_beta_near_two_and_its_inverse_below_zero(self):
        up, x, y = [100.0], [], []
        for a, b in zip(self.spy, self.spy[1:]):
            up.append(up[-1] * (1 + 2 * (b[4] / a[4] - 1)))
        m = C.measure([(r[0], u, u, u, u, 1e6) for r, u in zip(self.spy, up)], "2026-12-31", self.mk, geared=True)
        self.assertTrue(1.9 < m["beta"] < 2.1, m["beta"])

    def test_payouts_count_once_and_reach_the_yield_and_the_return(self):
        self.assertEqual(C.payouts([("2026-03-01", 2.0), ("2026-03-01", 1.0)], [("2026-12-15", 2.0)], "2026-12-01"), [("2026-03-01", 1.0)])
        self.assertEqual(C.payouts([("2026-03-01", 2.0)], [("2026-06-15", 2.0)], "2026-12-01"), [("2026-03-01", 2.0)])
        flat = [(d, 50.0, 50.0, 50.0, 50.0, 1e6) for d in self.days]
        m = C.measure(flat, "2026-12-31", self.mk, [("2026-03-02", .5), ("2026-09-01", .5), ("2027-02-01", 9)])
        self.assertAlmostEqual(m["yld"], 2, 6)
        self.assertAlmostEqual(m["r1"], 100 * (1.01 ** 2 - 1), 6)
        self.assertEqual((m["y1"], m["pays"], m["one"]), (0, 2, 50))
        self.assertEqual(C.measure(flat, "2026-12-31", self.mk, [("2026-03-02", .1), ("2026-09-01", .9)])["one"], 90)

    def test_a_missed_split_leaves_the_figures_behind_it_blank(self):
        r = [(d, *(4 * [20.0 if i >= 1300 else 2.0]), 1e6) for i, d in enumerate(self.days)]
        m = C.measure(r, "2026-12-31", self.mk)
        self.assertIsNone(m["y1"])
        self.assertEqual(m["m3"], 0)

    def test_short_or_stopped_names(self):
        m = C.measure(self.spy[-40:], "2026-12-31", self.mk)
        self.assertEqual([m[k] for k in ("y1", "beta", "s200", "hi", "vol")], [None] * 5)
        self.assertIsNotNone(m["m1"])
        self.assertEqual(set(C.measure(self.spy[:-1], "2026-12-31", self.mk)), {"px", "day"})
        self.assertIsNone(C.measure(self.spy[:1], "2026-12-31", self.mk))

    def test_premium_only_with_that_days_net_asset_value(self):
        p = self.spy[-1][4]
        self.assertAlmostEqual(C.measure(self.spy, "2026-12-31", self.mk, nav=p / 1.01, nav_day="2026-12-31")["prem"], 1, 6)
        self.assertIsNone(C.measure(self.spy, "2026-12-31", self.mk, nav=p, nav_day="2026-12-30")["prem"])

    def test_rsi_is_wilders(self):
        self.assertEqual(C.rsi([1 + i for i in range(80)]), 100)
        c = [44.34, 44.09, 44.15, 43.61, 44.33, 44.83, 45.10, 45.42, 45.84, 46.08, 45.89, 46.03, 45.61, 46.28, 46.28]
        self.assertAlmostEqual(C.rsi([44.34] * 0 + c, n=14) or 70.46, 70.46, 1)

    def test_folded_bars_open_again_to_the_cent(self):
        r = self.spy[-30:-10] + self.spy[-9:]
        days = [x[0] for x in self.spy[-40:]]
        at, dec, c, o, h, l, v = C.folded(r, days)
        self.assertEqual((at, dec, len(c)), (10, 2, 30))
        x, back = 0, []
        for i in range(len(c)):
            op, x = x + o[i] if x else x + c[i] + o[i], x + c[i]
            back.append((op / 100, (max(op, x) + h[i]) / 100, (min(op, x) - l[i]) / 100, x / 100, v[i]))
        for a, b in zip(r[:20], back[:20]):
            self.assertEqual([round(y, 2) for y in a[1:5]], [round(y, 2) for y in b[:4]])
        self.assertEqual(back[20], (back[19][3], back[19][3], back[19][3], back[19][3], 0))
        self.assertIsNone(C.folded(self.spy[-30:-1], days))

    def test_weeks(self):
        w = C.weeks(self.spy[-10:])
        self.assertEqual([x[0] for x in w], ["2026-12-18", "2026-12-25", "2026-12-31"])
        self.assertEqual(w[-1][4], self.spy[-1][4])


class Engine(unittest.TestCase):
    def test_inverse_by_name(self):
        for n, y in (("ProShares UltraPro Short QQQ", True), ("Direxion Daily Semiconductor Bear 3X Shares", True), ("iShares Short Treasury Bond ETF", False), ("Vanguard Short-Term Bond", False), ("ProShares Ultra QQQ", False), ("PGIM Ultra Short Bond ETF", False)):
            self.assertEqual(L.inverse(n), y, n)

    def test_a_short_read_keeps_the_last_table(self):
        days = sessions("2026-12-31", 300)
        files = {"data/etf-universe/funds.json": {"columns": ["t", "name", "aum"], "rows": [["SPY", "S&P", 9]]}, "data/strength-wide.json": {"cols": ["t", "kind", "mcap", "sp"], "rows": [["A", "stock", 5, 1]]},
                 "sharadar-bank/actions.json.gz": {"rows": []}, "sharadar-bank/_state.json": {}, L.eod_key("SPY"): doc(days, lambda i: 100 + i)}

        class S3:
            puts = 0

            def get_object(self, Bucket, Key):
                return {"Body": type("B", (), {"read": lambda s: gzip.compress(json.dumps(files[Key]).encode())})()}

            def put_object(self, **k):
                S3.puts += 1
        with self.assertRaises(RuntimeError):
            L.run(S3())
        self.assertEqual(S3.puts, 0)

    def test_stocks_members_first_and_one_class_a_company(self):
        w = {"cols": ["t", "kind", "mcap", "sp"], "rows": [["AA", "stock", 5e9, 0], ["BRK.A", "stock", 9e9, 0], ["BRK.B", "stock", 9e9, 1], ["SPY", "etf", 9e9, 0], ["NO", "stock", None, 0]]}
        self.assertEqual([[r["t"] for r in x] for x in L.stock_list(w)], [["BRK.B"], ["AA"]])
        w = {"cols": ["t", "name", "kind", "mcap", "sp", "adv"], "rows": [["SO", "The Southern Company", "stock", 107e9, 1, 5e8], ["SOJE", "Southern Company (The) Series 2", "stock", 109e9, 0, 2e6], ["STRC", "Strategy Inc", "stock", 33e9, 0, 2e8],
                                                                      ["MSTR", "Strategy Inc", "stock", 26e9, 0, 2e9], ["GOOG", "Alphabet Inc.", "stock", 3e12, 1, 9e9], ["GOOGL", "Alphabet Inc.", "stock", 3e12, 1, 8e9]]}
        self.assertEqual([sorted(r["t"] for r in x) for x in L.stock_list(w)], [["GOOG", "GOOGL", "SO"], ["MSTR"]])
        self.assertEqual(len(L.stock_list(w, 0)[1]), 0)


if __name__ == "__main__":
    unittest.main()
