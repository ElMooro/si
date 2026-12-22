"""free_lanes 1.6 cmcglobal: CRYPTOCAP dominance and totals from CoinMarketCap's whole-market files in the provider bank."""
import gzip
import json
import unittest
from datetime import date, timedelta

import free_lanes


class FakeS3:
    def __init__(self):
        self.store = {}

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError(Key)
        raw = self.store[Key]

        class B:
            def read(self_inner):
                return raw
        return {"Body": B(), "LastModified": None}

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k} for k in sorted(self.store) if k.startswith(Prefix)], "IsTruncated": False}


def days(n, start=date(2026, 10, 1)):
    return [(start + timedelta(days=i)).isoformat() for i in range(n)]


class CmcLane(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        hist = days(30)
        quotes = [{"timestamp": (date.fromisoformat(d) + timedelta(days=1)).isoformat() + "T00:00:00.000Z", "btc_dominance": 60.0, "eth_dominance": 10.0,
                   "quote": {"USD": {"total_market_cap": 2.0e12, "altcoin_market_cap": 0.8e12}}} for d in hist]
        self.s3.store[free_lanes.CMC_ROOT + "global-metrics-historical/latest.json.gz"] = gzip.compress(json.dumps({"data": {"quotes": quotes}}).encode())
        for d in days(25, date(2026, 10, 25)):
            data = {"last_updated": d + "T21:52:59.999Z", "btc_dominance": 55.0, "eth_dominance": 10.0,
                    "quote": {"USD": {"total_market_cap": 1.6e12, "altcoin_market_cap": 0.72e12, "stablecoin_market_cap": 0.16e12,
                                      "defi_market_cap": 0.05e12}}}
            self.s3.store[free_lanes.CMC_ROOT + "global-metrics/daily/%s.json.gz" % d] = gzip.compress(json.dumps({"data": data}).encode())
        free_lanes._CMCG.update({"t": 0.0, "days": None})

    def tearDown(self):
        free_lanes._CMCG.update({"t": 0.0, "days": None})

    def test_dominance_history_and_daily(self):
        self.assertTrue(free_lanes.handles("CRYPTOCAP:BTC.D"))
        out = free_lanes.bars(self.s3, "b", "cryptocap:btc.d")
        self.assertEqual(out["ohlc"][0][:2], ["2026-10-01", 60.0])
        self.assertEqual(out["ohlc"][-1][:2], ["2026-11-18", 55.0])       # daily pulls win on shared dates
        self.assertEqual(len(out["ohlc"]), 49)
        self.assertIn("CoinMarketCap", out["name"])
        self.assertTrue(out["lane"].startswith("free-lanes.v"))

    def test_derived(self):
        t3 = free_lanes.bars(self.s3, "b", "CRYPTOCAP:TOTAL3")
        self.assertEqual(t3["ohlc"][0][4], 2.0e12 * 0.3)
        self.assertEqual(t3["ohlc"][-1][4], 1.6e12 * 0.35)
        st = free_lanes.bars(self.s3, "b", "CRYPTOCAP:STABLE.C.D")
        self.assertEqual(len(st["ohlc"]), 25)                              # daily files only
        self.assertEqual(st["ohlc"][-1][4], 10.0)
        es = free_lanes.bars(self.s3, "b", "CRYPTOCAP:TOTAL2ES")
        self.assertEqual(es["ohlc"][-1][4], round(0.72e12 - 0.16e12))

    def test_too_short_or_unknown(self):
        for k in list(self.s3.store):
            if "/daily/" in k and k > free_lanes.CMC_ROOT + "global-metrics/daily/2026-10-30":
                del self.s3.store[k]
        self.assertIsNone(free_lanes.bars(self.s3, "b", "CRYPTOCAP:TOTALDEFI"))     # 6 daily points only
        self.assertFalse(free_lanes.handles("CRYPTOCAP:NOSUCH.D"))

    def test_a_midnight_stamp_is_the_close_of_the_day_before(self):
        self.assertEqual(free_lanes._cmc_stamp_day("2025-03-01T00:00:00.000Z"), "2025-02-28")
        self.assertEqual(free_lanes._cmc_stamp_day("2025-03-01T23:59:59.999Z"), "2025-03-01")


if __name__ == "__main__":
    unittest.main()
