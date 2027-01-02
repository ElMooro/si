"""free_lanes 2.9: crypto market less its 10 / 50 / 100 largest coins, from the banked daily CoinMarketCap listings."""
import gzip
import json
import time
import unittest

import free_lanes
from test_free_lanes_fred import FakeS3


class ListS3(FakeS3):
    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k} for k in sorted(self.store) if k.startswith(Prefix)], "IsTruncated": False}


def listing(scale):
    return gzip.compress(json.dumps({"data": [{"cmc_rank": i + 1, "quote": {"USD": {"market_cap": (200 - i) * scale}}}
                                              for i in range(200)]}).encode())


class TopN(unittest.TestCase):
    def setUp(self):
        free_lanes._CMCG.update({"t": 0.0, "days": None})

    def test_others_and_shares(self):
        s3 = ListS3()
        from datetime import datetime, timezone
        for i in range(1, 23):
            s3.store[free_lanes.CMC_ROOT + "listings-latest/daily/2026-11-%02d.json.gz" % i] = (listing(1.0), datetime.now(timezone.utc))
        total = float(sum(200 - i for i in range(200)))           # 20,100
        days = {"2026-11-%02d" % i: {"total": total} for i in range(1, 23)}
        orig = free_lanes._cmc_days
        try:
            free_lanes._cmc_days = lambda s, b: dict((d, dict(v, **free_lanes._cmc_topn(s, b)[d])) for d, v in days.items())
            o = free_lanes.cmc_global(s3, "b", "CRYPTOCAP:OTHERS")
            self.assertEqual(o["ohlc"][-1][4], round(total - sum(200 - i for i in range(10))))
            d = free_lanes.cmc_global(s3, "b", "CRYPTOCAP:TOTALE100.D")
            self.assertAlmostEqual(d["ohlc"][-1][4], round(100.0 * (total - sum(200 - i for i in range(100))) / total, 4))
            self.assertIn(free_lanes.CMC_TOPN_KEY, s3.store)        # summed days are banked
        finally:
            free_lanes._cmc_days = orig

    def test_history_before_the_listings_is_joined(self):
        from datetime import datetime, timezone
        s3 = ListS3()
        s3.store[free_lanes.CMC_LONG_KEY] = (gzip.compress(json.dumps({"days": {"others_d": [["2021-01-%02d" % i, 20.0 + i] for i in range(1, 31)] + [["2026-11-02", 99.0]],
                                                                                "stable_d": [["2021-01-01", 4.0]]}}).encode()), datetime.now(timezone.utc))
        orig = free_lanes._cmc_days
        try:
            free_lanes._CMCG.pop("long", None)
            free_lanes._cmc_days = lambda s, b: {"2026-11-%02d" % i: {"total": 1000.0, "t10": 900.0} for i in range(1, 5)}
            o = free_lanes.cmc_global(s3, "b", "CRYPTOCAP:OTHERS.D")
            self.assertEqual([r[4] for r in o["ohlc"]][:2] + [r[4] for r in o["ohlc"]][-4:], [21.0, 22.0, 10.0, 10.0, 10.0, 10.0])   # the listings win on their own days
            self.assertEqual(free_lanes._cmc_long(s3, "b", "total_es_d"), [("2021-01-01", 96.0)])
            self.assertEqual(free_lanes._cmc_long(s3, "b", "total"), [])
        finally:
            free_lanes._cmc_days = orig
            free_lanes._CMCG.pop("long", None)

    def test_a_value_nobody_trades_at_is_left_out(self):
        from datetime import datetime, timezone
        s3 = ListS3()
        rows = [{"id": i + 1, "quote": {"USD": {"market_cap": (200 - i) * 1e9, "volume_24h": 1e8}}} for i in range(200)]
        rows += [{"id": 900, "quote": {"USD": {"market_cap": 3e20, "volume_24h": 5e3}}}, {"id": 901, "quote": {"USD": {"market_cap": 9e10, "volume_24h": 0}}},
                 {"id": 902, "quote": {"USD": {"market_cap": 9e11, "volume_24h": 1e9}}}]
        s3.store[free_lanes.CMC_ROOT + "listings-latest/daily/2026-11-22.json.gz"] = (gzip.compress(json.dumps({"data": rows}).encode()), datetime.now(timezone.utc))
        got = free_lanes._cmc_topn(s3, "b")["2026-11-22"]
        self.assertEqual((got["n"], got["t10"], got["v"]), (200, sum(200 - i for i in range(10)) * 1e9, free_lanes.TOPN_V))

    def test_a_day_the_listings_miss_is_filled(self):
        from datetime import datetime, timezone
        s3 = ListS3()
        s3.store[free_lanes.CMC_LONG_KEY] = (gzip.compress(json.dumps({"days": {"others_d": [["2026-11-%02d" % i, 50.0 + i] for i in range(1, 25)]}}).encode()), datetime.now(timezone.utc))
        orig = free_lanes._cmc_days
        try:
            free_lanes._CMCG.pop("long", None)
            free_lanes._cmc_days = lambda s, b: {"2026-11-%02d" % i: dict({"total": 1000.0}, **({} if i == 3 else {"t10": 900.0})) for i in range(1, 25)}
            o = free_lanes.cmc_global(s3, "b", "CRYPTOCAP:OTHERS.D")
            self.assertEqual([r[4] for r in o["ohlc"]][1:4], [10.0, 53.0, 10.0])
        finally:
            free_lanes._cmc_days = orig
            free_lanes._CMCG.pop("long", None)

    def test_long_listing_uses_its_own_tail(self):
        r = {"total": 1000.0, "t100": 999.5, "n": 2000, "r100": 4.0, "r50": 20.0}
        self.assertEqual(free_lanes._cmc_value("e100", r), 4.0)
        self.assertAlmostEqual(free_lanes._cmc_value("e100_d", r), 0.4)
        self.assertEqual(free_lanes._cmc_value("e50", r), 20.0)

    def test_short_listing_ignored(self):
        s3 = ListS3()
        from datetime import datetime, timezone
        s3.store[free_lanes.CMC_ROOT + "listings-latest/daily/2026-11-01.json.gz"] = (
            gzip.compress(json.dumps({"data": [{"quote": {"USD": {"market_cap": 5}}}]}).encode()), datetime.now(timezone.utc))
        self.assertEqual(free_lanes._cmc_topn(s3, "b"), {})


if __name__ == "__main__":
    unittest.main()
