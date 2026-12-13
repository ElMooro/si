import gzip
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import lambda_function as L  # noqa: E402


class FakeS3:
    def __init__(self):
        self.o = {}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)

        class B:
            def __init__(s, b):
                s.b = b

            def read(s):
                return s.b
        return {"Body": B(self.o[Key])}


CATV2 = {"data": [
    {"asset": "btc", "metrics": [{"metric": m, "frequencies": [{"frequency": "1d", "min_time": "2026-12-01T00:00:00Z", "max_time": "2026-12-12T00:00:00Z", "community": True}]}
                                 for m in ("PriceUSD", "AdrActCnt", "AssetCompletionTime", "FeeTotNtv", "volume_reported_spot_usd_1d")]},
    {"asset": "tiny", "metrics": [{"metric": "volume_reported_spot_usd_1d", "frequencies": [{"frequency": "1d", "min_time": "2026-12-01T00:00:00Z", "max_time": "2026-12-12T00:00:00Z"}]}]},
]}
INFO = {"data": [{"metric": "PriceUSD", "full_name": "Price, USD", "unit": "USD", "category": "Market"},
                 {"metric": "AdrActCnt", "full_name": "Addresses, active, count", "unit": "Addresses"},
                 {"metric": "FeeTotNtv", "full_name": "Fees, total, native units", "unit": "Native Units"}]}


def ts(start):
    days = ["2026-12-%02d" % d for d in range(1, 13)]
    return {"data": [{"asset": "btc", "time": d + "T00:00:00.000000000Z", "PriceUSD": str(40000 + i), "AdrActCnt": str(600000 + i),
                      "FeeTotNtv": None if i == 0 else "1.5", "volume_reported_spot_usd_1d": "123.4"} for i, d in enumerate(days)
                     if not start or d >= start]}


class T(unittest.TestCase):
    def test_select(self):
        cat = L.daily_catalogue(CATV2["data"])
        self.assertNotIn("AssetCompletionTime", cat["btc"])
        chosen, vol_only, over = L.select(cat)
        self.assertEqual(chosen, ["btc"])
        self.assertEqual(vol_only, 1)
        self.assertEqual(L.select(cat, cap=10), ([], 1, 1))

    def test_handler(self):
        fs = FakeS3()
        L._s3[0] = fs
        asked = []

        def fetch(url):
            asked.append(url)
            if "catalog-v2/asset-metrics" in url:
                return CATV2
            if "catalog/asset-metrics" in url:
                return INFO
            if "reference-data/assets" in url:
                return {"data": [{"asset": "btc", "full_name": "Bitcoin"}]}
            if "timeseries/asset-metrics" in url:
                st = None
                if "start_time=" in url:
                    st = url.split("start_time=")[1].split("&")[0]
                return ts(st)
            raise AssertionError(url)
        out = L.lambda_handler({}, fetch=fetch)
        self.assertEqual(out["coins"], 1, out)
        self.assertEqual(out["series"], 4, out)
        idx = json.loads(gzip.decompress(fs.o[L.INDEX]))
        part = json.loads(gzip.decompress(fs.o[idx["parts"][0]]))
        by = {s["id"]: s for s in part["series"]}
        self.assertEqual(by["btc.PriceUSD"]["name"], "Bitcoin - Price, USD")
        self.assertEqual(by["btc.FeeTotNtv"]["unit"], "BTC")
        self.assertEqual(by["btc.PriceUSD"]["cat_name"], "Bitcoin (BTC)")
        self.assertEqual(len(by["btc.FeeTotNtv"]["obs"]), 11)
        self.assertEqual(out["bitcoin_latest"]["PriceUSD"], ["2026-12-12", 40011.0])
        again = L.lambda_handler({}, fetch=fetch)
        self.assertEqual(again["series"], 4)
        self.assertIn("start_time=", [u for u in asked if "timeseries" in u][-1])
        bank = json.loads(gzip.decompress(fs.o[L.BANK % "btc"]))
        self.assertEqual(len(bank["m"]["PriceUSD"]), 12)


if __name__ == "__main__":
    unittest.main()
