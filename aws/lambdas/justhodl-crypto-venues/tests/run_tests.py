import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import cv_build as B  # noqa: E402

LIST = [("1", "BTC", 50000.0), ("1027", "ETH", 1500.0), ("24478", "PEPE", 0.000003), ("5", "GM", 0.02), ("6", "SOL", 57.0)]


class T(unittest.TestCase):
    def test_split_and_fix(self):
        self.assertEqual(B.split("ETHBTC"), ("ETH", "BTC"))
        self.assertEqual(B.split("PEPEUSDT"), ("PEPE", "USDT"))
        self.assertEqual(B.bfx("tBTCUSD"), ("BTC", "USD", False))
        self.assertEqual(B.bfx("tBTCF0:USTF0"), ("BTC", "USDT", True))

    def test_thousand_lots_and_wrong_coin(self):
        by = {}
        for a, s, p in LIST:
            by.setdefault(s, []).append((a, p))
        self.assertEqual(B.identify("1000PEPE", 0.00301, by), ("24478", 1000.0))
        self.assertEqual(B.identify("kPEPE", 0.00299, by), ("24478", 1000.0))
        self.assertIsNone(B.identify("GM", 75.0, by))                              # General Motors, not the coin
        self.assertEqual(B.identify("XBT", 50100.0, by), ("1", 1.0))

    def test_coin_totals(self):
        rows = [("Binance", "spot", "BTC", "USDT", 50000.0, 1e9, None, None, None), ("Kraken", "spot", "BTC", "EUR", 40000.0, 8e7, None, None, None),
                ("Kraken", "spot", "ETH", "EUR", 1200.0, 8e6, None, None, None),
                ("OKX", "perp", "BTC", "USDT", 50010.0, 2e9, 10000.0, .0001, 8.0), ("Hyperliquid", "perp", "BTC", "USD", 49990.0, 1e9, 10000.0, .0000125, 1.0),
                ("MEXC", "perp", "GM", "USDT", 75.0, 1e9, 1.0, 0.0, 8.0)]
        c, lost = B.coins(rows, LIST)
        self.assertAlmostEqual(c["1"]["spot"], 1.1e9)                              # 80 million euros at 1.25
        self.assertAlmostEqual(c["1027"]["spot"], 1e7)
        self.assertAlmostEqual(c["1"]["oi"], 1e9)
        self.assertAlmostEqual(c["1"]["fund"], 10.95, places=2)
        self.assertEqual(lost, {"MEXC": 1})
        self.assertNotIn("5", c)

    def test_a_market_cannot_outtrade_its_coin(self):
        rows = [("Bitget", "spot", "SOL", "USDT", 57.0, 2.7e11, None, None, None), ("Kraken", "spot", "SOL", "USD", 57.0, 1e7, None, None, None),
                ("Binance", "spot", "BTC", "USDT", 50000.0, 1e9, None, None, None)]
        c, lost = B.coins(rows, [("1", "BTC", 50000.0, 2e10), ("6", "SOL", 57.0, 1.9e9)])
        self.assertEqual((c["6"]["spot"], lost), (1e7, {"Bitget": 1}))

    def test_exchange_shapes(self):
        r = list(B.rows_okx({"data": [{"instId": "BTC-USDC", "last": "45396.9", "volCcy24h": "35870729"}]},
                            {"data": [{"instId": "BTC-USDT-SWAP", "last": "45000", "volCcy24h": "100"}]},
                            {"data": [{"instId": "BTC-USDT-SWAP", "oiCcy": "11568"}]},
                            {"data": [{"instId": "BTC-USDT-SWAP", "fundingRate": "0.0001", "fundingTime": "1797955200000", "nextFundingTime": "1797969600000"}]}))
        self.assertEqual(r[0][:6], ("OKX", "spot", "BTC", "USDC", 45396.9, 35870729.0))
        self.assertEqual(r[1][5:], (4500000.0, 11568.0, .0001, 4.0))
        g = list(B.rows_gate([{"currency_pair": "BTC3L_USDT", "last": "1", "quote_volume": "1"}],
                             [{"contract": "BTC_USDT", "last": "45405", "volume_24h_quote": "3280041364", "total_size": "785654732", "quanto_multiplier": "0.0001", "funding_rate": "0.00003"}],
                             [{"name": "BTC_USDT", "funding_interval": 14400}]))
        self.assertEqual(len(g), 1)
        self.assertAlmostEqual(g[0][6], 78565.4732)
        self.assertEqual(g[0][8], 4.0)
        k = list(B.rows_kraken_futures({"tickers": [{"symbol": "PF_XBTUSD", "tag": "perpetual", "pair": "XBT:USD", "markPrice": 45000, "last": 45000, "volumeQuote": 1e8, "openInterest": 2000, "fundingRate": .45},
                                                    {"symbol": "FF_SOLUSD_261225", "tag": "week", "pair": "SOL:USD", "markPrice": 57}]}))
        self.assertEqual(len(k), 1)
        self.assertEqual((k[0][2], k[0][7]), ("BTC", .45 / 45000))
        x = list(B.rows_bitfinex([["tBTCF0:USTF0", 1, 1, 1, 1, 1, 1, 45000, 10, 1, 1, 1]], [["tBTCF0:USTF0"] + [None] * 11 + [.0001, None, None, 45426, None, None, 9796.0, None]]))
        self.assertEqual((x[0][1], x[0][6], x[0][7]), ("perp", 9796.0, .0001))

    def test_archive_and_liquidations(self):
        m = "create_time,symbol,sum_open_interest,sum_open_interest_value\n2026-12-21 23:55:00,BTCUSDT,110,4900000\n2026-12-21 00:05:00,BTCUSDT,100,4500000\n"
        k = "open_time,open,high,low,close,volume,close_time,quote_volume\n1797811200000,1,1,1,45000,2,3,90000\n"
        self.assertEqual(B.binance_archive("BTCUSDT", m, k), ("Binance", "perp", "BTC", "USDT", 45000.0, 90000.0, 110.0, None, None))
        self.assertIsNone(B.binance_archive("XUSDT", None, None))
        d = B.liq_rows([{"time": 1797811200, "long_liq_usd": 3.0, "short_liq_usd": 1.0, "open_interest_usd": 10.0, "lsr_account": 1.8, "top_lsr_size": .8, "long_taker_size": 9, "short_taker_size": 10}])
        self.assertEqual(d, {"2026-12-21": [3.0, 1.0, 10.0, 1.8, .8, .9]})


if __name__ == "__main__":
    unittest.main()
