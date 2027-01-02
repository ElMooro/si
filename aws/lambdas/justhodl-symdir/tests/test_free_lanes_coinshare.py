"""free_lanes 2.1: stablecoin-free share, TOTAL3ES over bitcoin, and one coin's share of the market."""
import time
import unittest
from unittest.mock import patch

import free_lanes
from test_free_lanes_fred import FakeS3


DAYS = {"2026-01-%02d" % i: {"total": 1000.0, "alt": 400.0, "btc_d": 60.0, "eth_d": 10.0, "stable": 100.0} for i in range(1, 26)}


class CoinShare(unittest.TestCase):
    def setUp(self):
        free_lanes._CMCG.update({"t": time.time(), "days": DAYS})

    def test_cmc_new_ids(self):
        s3 = FakeS3()
        d = free_lanes.bars(s3, "b", "CRYPTOCAP:TOTALES.D")
        self.assertAlmostEqual(d["ohlc"][-1][4], 90.0)
        d = free_lanes.bars(s3, "b", "CRYPTOCAP:TOTAL3ESBTC")
        self.assertAlmostEqual(d["ohlc"][-1][4], (300.0 - 100.0) / 600.0, places=5)
        self.assertEqual(d["unit"], "ratio")

    def test_coin_share(self):
        s3 = FakeS3()
        self.assertTrue(free_lanes.handles("CRYPTOCAP:USDC.D"))
        caps = [("2026-01-%02d" % i, 42.0) for i in range(1, 26)] + [("2026-02-01", 50.0)]
        with patch.object(free_lanes, "_cm_series", return_value=caps) as cm:
            d = free_lanes.bars(s3, "b", "CRYPTOCAP:USDC.D")
            cm.assert_called_with("usdc", "CapMrktCurUSD")
        self.assertEqual(len(d["ohlc"]), 25)            # days without a CoinMarketCap total are skipped
        self.assertAlmostEqual(d["ohlc"][-1][4], 4.2)
        self.assertEqual(d["unit"], "percent")
        with patch.object(free_lanes, "_cm_series", side_effect=AssertionError("banked copy should answer")):
            self.assertEqual(len(free_lanes.bars(s3, "b", "CRYPTOCAP:USDC.D")["ohlc"]), 25)

    def test_coin_share_too_short(self):
        with patch.object(free_lanes, "_cm_series", return_value=[("2026-01-01", 1.0)]):
            self.assertIsNone(free_lanes.bars(FakeS3(), "b", "CRYPTOCAP:DOGE.D"))


if __name__ == "__main__":
    unittest.main()


class ExchangeAlias(unittest.TestCase):
    def test_index_codes_read_exchange_files(self):
        import json as _j
        from datetime import datetime, timezone
        s3 = FakeS3()
        days = ["2026-03-%02d" % i for i in range(1, 26)]
        for tid, v in (("USI:ADVN.NY", 1500.0), ("USI:DECL.NY", 1000.0)):
            s3.store[free_lanes._ib_key(tid)] = (_j.dumps({"ohlc": [[d, v, v, v, v, 0] for d in days], "name": tid}).encode(),
                                                 datetime.now(timezone.utc))
        free_lanes._IBS.update({"t": time.time(), "ids": {"USI:ADVN.NY", "USI:DECL.NY"}})
        self.assertTrue(free_lanes.handles("INDEX:ADVN"))
        self.assertTrue(free_lanes.handles("INDEX:ADRN"))
        self.assertFalse(free_lanes.handles("INDEX:ADVQ"))           # Nasdaq file not written: not claimed
        self.assertEqual(free_lanes.bars(s3, "b", "INDEX:ADVN")["ohlc"][-1][4], 1500.0)
        d = free_lanes.bars(s3, "b", "INDEX:ADRN")
        self.assertAlmostEqual(d["ohlc"][-1][4], 1.5)
        self.assertIn("NYSE", d["name"])


class CboeQ(unittest.TestCase):
    def test_cboe_history_kind(self):
        import json as _j
        free_lanes._AM.update({"t": time.time(), "map": {"CBOE:SKEW": {"kind": "cboeq", "symbol": "SKEW", "name": "Cboe SKEW"},
                                                         "BAD:CB": {"kind": "cboeq", "symbol": "SK/../EW"}}})
        self.assertTrue(free_lanes.handles("CBOE:SKEW"))
        self.assertFalse(free_lanes.handles("BAD:CB"))
        data = [{"date": "2026-01-%02d" % i, "open": 140, "high": 141, "low": 139, "close": 140 + i, "volume": 0} for i in range(1, 21)]

        def fake(url, timeout=40):
            self.assertIn("/_SKEW.json", url)
            return 200, _j.dumps({"timestamp": "2026-01-21 00:00:00", "symbol": "_SKEW", "data": data}).encode()
        with patch.object(free_lanes, "_http", side_effect=fake):
            d = free_lanes.bars(FakeS3(), "b", "CBOE:SKEW")
        self.assertEqual(d["ohlc"][-1][4], 160.0)
        self.assertEqual(d["provider"], "Cboe")
