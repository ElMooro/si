import gzip
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import lambda_function as E  # noqa: E402


class FakeS3:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)

        class B:
            def __init__(s, b):
                s.b = b

            def read(s):
                return s.b
        return {"Body": B(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body

    def j(self, k):
        b = self.o[k]
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


DAY = 86400


def fake(url):
    t0 = 1609459200                                          # 2021-01-01
    if url.endswith("/v2/historicalChainTvl"):
        return [{"date": t0 + i * DAY, "tvl": 1e9 + i} for i in range(5)]
    if "/v2/chains" in url:
        return [{"name": "Ethereum", "tvl": 9e10}, {"name": "Tron", "tvl": 5e9}, {"name": "Tiny", "tvl": None}]
    if "/v2/historicalChainTvl/" in url:
        return [{"date": t0 + i * DAY, "tvl": 5e8 + i} for i in range(4)]
    if url.endswith("/protocols"):
        return [{"slug": "aave", "name": "Aave", "tvl": 3e10, "category": "Lending"}, {"slug": "binance-cex", "tvl": 9e10, "category": "CEX"}]
    if "/protocol/aave" in url:
        return {"tvl": [{"date": t0 + i * DAY, "totalLiquidityUSD": 2e10 + i} for i in range(4)]}
    if "stablecoincharts/all?stablecoin=" in url:
        return [{"date": str(t0 + i * DAY), "totalCirculatingUSD": {"peggedUSD": 7e10 + i}} for i in range(4)]
    if "stablecoincharts/all" in url:
        return [{"date": str(t0 + i * DAY), "totalCirculatingUSD": {"peggedUSD": 1e11 + i, "peggedEUR": 1e8}} for i in range(4)]
    if "/stablecoins?" in url:
        return {"peggedAssets": [{"id": "1", "name": "Tether", "symbol": "USDT", "circulating": {"peggedUSD": 1.7e11}}]}
    if "/overview/dexs" in url:
        return {"totalDataChart": [[t0 + i * DAY, 1e9] for i in range(4)]}
    if "/overview/" in url:
        raise RuntimeError("answered 404")
    if "get_volatility_index_data" in url:
        if "currency=BTC" in url or "currency=ETH" in url:
            return {"result": {"data": [[(t0 + 70 * DAY + i * DAY) * 1000, 60, 65, 55, 61 + i] for i in range(4)]}}
        return {"result": {"data": []}}
    raise RuntimeError("unknown " + url)


class T(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        E._s3[0] = self.s3

    def test_run(self):
        out = E.lambda_handler({}, None, fetch=fake)
        lla = {s["id"]: s for s in self.s3.j(E.OUT["defillama"])["series"]}
        for k in ("tvl.total", "tvl.chain.ethereum", "tvl.chain.tron", "tvl.protocol.aave", "stablecoins.total", "stablecoins.peg.usd",
                  "stablecoins.peg.eur", "stablecoins.coin.usdt", "activity.dexs.dailyvolume"):
            self.assertIn(k, lla)
        self.assertNotIn("tvl.protocol.binance-cex", lla)
        self.assertEqual(lla["tvl.total"]["obs"][0], ["2021-01-01", 1e9])
        self.assertEqual(lla["stablecoins.total"]["obs"][0][1], 1e11 + 1e8)
        der = {s["id"]: s for s in self.s3.j(E.OUT["deribit"])["series"]}
        self.assertIn("dvol.btc.close", der)
        self.assertIn("dvol.eth.daily-low", der)
        self.assertNotIn("dvol.sol.close", der)
        self.assertTrue(out["sources"]["defillama"]["errors"])          # the overview endpoints that failed are named
        self.assertEqual(self.s3.j(E.STATE)["lease_until"], 0)

    def test_failed_part_keeps_last_series(self):
        E.lambda_handler({}, None, fetch=fake)

        def worse(url):
            if "/protocol/" in url:
                raise RuntimeError("answered 503")
            return fake(url)
        E.lambda_handler({"sources": ["defillama"]}, None, fetch=worse)
        lla = {s["id"] for s in self.s3.j(E.OUT["defillama"])["series"]}
        self.assertIn("tvl.protocol.aave", lla)

    def test_dex_volume_by_chain(self):
        t0 = 1609459200

        def chains(url):
            if "/overview/dexs?" in url and "excludeTotalDataChart=true" in url:
                return {"allChains": ["Chain %d" % i for i in range(12)]}
            if "/overview/dexs/" in url:
                k = int(url.split("Chain%20")[1].split("?")[0])
                return {"totalDataChart": [[t0 + i * DAY, 100.0 * (k + 1)] for i in range(400)]}
            return fake(url)
        E.lambda_handler({"sources": ["defillama"]}, None, fetch=chains)
        d = self.s3.j(E.DEX)
        self.assertEqual(d["chains"][0]["chain"], "Chain 11")
        self.assertEqual((d["chains"][0]["d1"], d["chains"][0]["d7"], d["chains"][0]["y30"]), (1200, 8400, 36000))
        self.assertEqual(d["chains"][0]["w"][-1][1], 8400)
        self.assertIn("dex.chain.chain-11", {s["id"] for s in self.s3.j(E.OUT["defillama"])["series"]})
        self.assertIn("activity.dexs.dailyvolume", {s["id"] for s in self.s3.j(E.OUT["defillama"])["series"]})

    def test_day(self):
        self.assertEqual(E.day("1511913600"), "2017-11-29")
        self.assertEqual(E.day(1511913600000), "2017-11-29")
        self.assertIsNone(E.day(5))


if __name__ == "__main__":
    unittest.main()
