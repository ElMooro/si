"""justhodl-crypto-pressure pure logic tests (no network). Run: python3 tests/run_tests.py"""
import os
import sys
import re
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import cp_build as B  # noqa: E402


def day(i):
    from datetime import date, timedelta
    return (date(2020, 1, 1) + timedelta(days=i)).isoformat()


def rows(n, share=0.5, vol=1e6, close0=100.0, step=0.0):
    return [[day(i), close0 + step * i, vol, vol * share, vol / 100, vol * share / 100, 10] for i in range(n)]


class T(unittest.TestCase):
    def test_kline_row(self):
        k = [1577836800000, "1", "2", "0.5", "1.5", "100", 1577923199999, "150", 42, "60", "90", "0"]
        r = B.row_from_kline(k)
        self.assertEqual(r, ["2020-01-01", 1.5, 150.0, 90.0, 100.0, 60.0, 42])
        bad = list(k)
        bad[10] = "200"          # more bought than traded
        self.assertIsNone(B.row_from_kline(bad))

    def test_window_net_and_share(self):
        rs = rows(40, share=0.6, vol=100.0)
        w = B.window(rs, 30)
        self.assertAlmostEqual(w["vol"], 3000.0)
        self.assertAlmostEqual(w["net"], 600.0)        # 1800 bought - 1200 sold
        self.assertAlmostEqual(w["share"], 0.6)
        self.assertTrue(w["full"])

    def test_states(self):
        self.assertEqual(B.state(0.55, 5), "buyers in control")
        self.assertEqual(B.state(0.55, -5), "absorption: buyers met by supply")
        self.assertEqual(B.state(0.45, -5), "sellers in control")
        self.assertEqual(B.state(0.45, 5), "rising on short covering or thin supply")
        self.assertEqual(B.state(0.502, 5), "balanced")

    def test_rank_uses_own_history(self):
        rs = rows(100, share=0.5) + rows(7, share=0.7)
        for i, r in enumerate(rs):
            r[0] = day(i)
        sm = B.coin_summary("X", rs)
        self.assertGreaterEqual(sm["rank7"], 95)

    def test_flow_in(self):
        rs = rows(120, vol=1e6) + rows(30, vol=2e6)
        for i, r in enumerate(rs):
            r[0] = day(i)
        f = B.vol_flow(rs)
        self.assertAlmostEqual(f["flow"], 100.0)

    def test_aggregate_groups_and_rolling(self):
        series = {"BTC": rows(400, 0.6, 1e6), "ETH": rows(400, 0.4, 1e6), "SOL": rows(400, 0.5, 1e6), "XRP": rows(400, 0.45, 1e6)}
        agg = B.aggregate(series, "2099-01-01")
        self.assertEqual(len(agg), 400)
        self.assertEqual(agg[0][7], 2)                 # two altcoins
        r365 = B.rolling_net(agg, 5, 6, 365)
        self.assertEqual(len(r365), 36)
        # altcoins: SOL nets 0, XRP nets -100k a day
        self.assertAlmostEqual(r365[-1][1], -365 * 1e5, delta=10)

    def test_today_left_out(self):
        rs = rows(5)
        self.assertEqual(len(B.closed(rs, day(4))), 4)

    def test_years_and_yoy(self):
        rs = rows(800, 0.5, 10.0)
        ys = B.years(rs)
        self.assertEqual([y[0] for y in ys], [2020, 2021, 2022])
        self.assertIsNone(ys[0][7])
        self.assertAlmostEqual(ys[1][7], 0.0)

    def test_boards_need_volume_and_rank_leaders_first(self):
        c = []
        for s, net, vol in (("A", 5e6, 50e6), ("B", -9e6, 60e6), ("C", 20e6, 1e6), ("D", 9e6, 90e6)):
            c.append({"s": s, "30d": {"vol": vol, "net": net, "share": 0.5 + net / vol / 2}, "flow": net / 1e6})
        b = B.boards(c, "30d")
        self.assertEqual(b["bought"], ["D", "A"])     # C traded too little
        self.assertEqual(b["sold"], ["B"])
        self.assertEqual(b["flow_in"][0], "D")

    def test_excluded(self):
        for s in ("USDC", "FDUSD", "WBTC", "EUR", "BETH"):
            self.assertTrue(B.excluded(s))
        for s in ("BTC", "SOL", "PEPE", "JUP"):
            self.assertFalse(B.excluded(s))


    def test_crypto_listing(self):
        self.assertTrue(B.crypto_listing({"name": "Solana", "tags": ["layer-1", "solana-ecosystem"]}))
        self.assertFalse(B.crypto_listing({"name": "Ripple USD", "tags": ["stablecoin"]}))
        self.assertFalse(B.crypto_listing({"name": "NVIDIA xStock", "tags": []}))
        self.assertFalse(B.crypto_listing({"name": "Tether Gold", "tags": ["tokenized-gold"]}))
        self.assertFalse(B.crypto_listing(None))


class FakeS3:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        import io
        return {"Body": io.BytesIO(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body


class RunTest(unittest.TestCase):
    """the whole run with Binance and S3 replaced by fakes: documents, rows and boards line up"""

    def test_run(self):
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "shared"))
        import importlib.util
        import gzip
        import json
        spec = importlib.util.spec_from_file_location("cp_lambda", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source", "lambda_function.py"))
        L = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(L)
        fake = FakeS3()
        L.s3 = lambda: fake
        L.cmc_listing = lambda notes: {"BTC": {"name": "Bitcoin", "mc": 1e12, "rank": 1}, "SOL": {"name": "Solana", "tags": ["layer-1"]},
                                       "DOGE": {"name": "Dogecoin", "tags": ["memes"]},
                                       "NVDAB": {"name": "NVIDIA tokenized stock", "tags": ["tokenized-stock"]}}
        import time as _t
        now_ms = int(_t.time() * 1000)
        start = now_ms - 800 * 86400000
        start -= start % 86400000
        shares = {"BTC": 0.52, "ETH": 0.49, "SOL": 0.55, "DOGE": 0.45, "USDC": 0.5, "NVDAB": 0.6, "ODDX": 0.6}

        def http_json(url, **kw):
            if "ticker/24hr" in url:
                return [{"symbol": s + "USDT", "quoteVolume": str(1e9 - i), "closeTime": now_ms} for i, s in enumerate(shares)]
            m = re.search(r"symbol=([A-Z]+)USDT.*startTime=(\d+)", url)
            base, t = m.group(1), int(m.group(2))
            out = []
            t = max(t, start)
            t -= t % 86400000
            while t <= now_ms and len(out) < 1000:
                v = 1e8
                out.append([t, "1", "1", "1", str(100 + (t - start) / 86400000 * 0.1), "1000", t + 86399999, str(v), 50, "500", str(v * shares[base]), "0"])
                t += 86400000
            return out
        L.http_json = http_json
        out = L.run({})
        self.assertTrue(out["ok"])
        doc = json.loads(fake.o["data/crypto-pressure.json"])
        syms = [c["s"] for c in doc["coins"]]
        self.assertEqual(syms[:2], ["BTC", "ETH"])
        self.assertNotIn("USDC", syms)
        self.assertNotIn("NVDAB", syms)   # tokenized stock
        self.assertNotIn("ODDX", syms)    # not on CoinMarketCap's list
        sol = [c for c in doc["coins"] if c["s"] == "SOL"][0]
        self.assertAlmostEqual(sol["30d"]["share"], 0.55, places=4)
        self.assertEqual(sol["state"], "buyers in control")
        self.assertEqual(doc["boards"]["30d"]["sold"], ["DOGE", "ETH"])
        h = json.loads(fake.o["data/crypto-pressure/history.json"])
        alt365 = h["rows"][-1][h["cols"].index("alt_net365")]
        self.assertAlmostEqual(alt365, 365 * 1e8 * (0.1 + -0.1), delta=1e3)   # SOL +10%, DOGE -10% of 1e8 a day
        self.assertIn("rows", json.loads(fake.o["data/crypto-pressure/c/BTC.json"]))
        bank = json.loads(gzip.decompress(fake.o["crypto-pressure-bank/v1/BTC.json.gz"]))
        self.assertGreater(len(bank["rows"]), 700)
        # a second run only asks for the last days and keeps the bank
        out2 = L.run({})
        self.assertEqual(out2["coins"], out["coins"])


if __name__ == "__main__":
    res = unittest.TextTestRunner(verbosity=1).run(unittest.TestSuite([unittest.defaultTestLoader.loadTestsFromTestCase(T), unittest.defaultTestLoader.loadTestsFromTestCase(RunTest)]))
    if res.wasSuccessful():
        print("%d tests passed" % res.testsRun)
    sys.exit(0 if res.wasSuccessful() else 1)
