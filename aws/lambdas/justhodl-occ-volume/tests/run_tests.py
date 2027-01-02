import gzip
import json
import os
import sys
import unittest
from datetime import date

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


# shaped like OCC's answer for 2026-12-10 (ops 7691), cut to three exchanges
REAL = {"total_volume": [{"exchange": "CBOE ", "calls": 8735536, "puts": 7261362, "ratio": 0.83, "volume": 15996898, "market_share": 20.65},
                         {"exchange": "PHLX ", "calls": 3744922, "puts": 3910041, "ratio": 1.04, "volume": 7654963, "market_share": 9.88},
                         {"exchange": "MXTO ", "calls": 492219, "puts": 367575, "ratio": 0.75, "volume": 859794, "market_share": 1.11},
                         {"exchange": "Total", "calls": 40340553, "puts": 37142430, "ratio": 0.92, "volume": 77482983, "market_share": 100.0}],
        "equity_volume": [{"exchange": "CBOE ", "calls": 4400134, "puts": 3156210, "ratio": 0.72, "volume": 7556344, "market_share": 10.96},
                          {"exchange": "Total", "calls": 35959242, "puts": 32976550, "ratio": 0.92, "volume": 68935792, "market_share": 100.0}],
        "index_volume": [{"exchange": "CBOE ", "calls": 4335402, "puts": 4105152, "ratio": 0.95, "volume": 8440554, "market_share": 98.75},
                         {"exchange": "Total", "calls": 4381311, "puts": 4165880, "ratio": 0.95, "volume": 8547191, "market_share": 100.0}],
        "debt_volume": [],
        "futures_volume": [{"exchange": "CFE  ", "equity_volume": 0, "index_volume": 390368, "oof_volume": 56, "total_volume": 390424, "market_share": 98.64},
                           {"exchange": "Total", "equity_volume": 0, "index_volume": 395735, "oof_volume": 56, "total_volume": 395791, "market_share": 100.0}]}
EMPTY = {"total_volume": [], "equity_volume": [], "index_volume": [], "debt_volume": [], "futures_volume": []}


class T(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        E._s3[0] = self.s3
        E.START = date(2026, 11, 30)

    def test_compact(self):
        c = E.compact(REAL)
        self.assertEqual(c["options"]["TOTAL"], [40340553, 37142430, 77482983])
        self.assertEqual(c["options"]["CBOE"], [8735536, 7261362, 15996898])
        self.assertEqual(c["futures"]["CFE"], [390368, 0, 56, 390424])
        self.assertNotIn("debt", c)
        self.assertIsNone(E.compact(EMPTY))

    def test_run(self):
        asked = []

        def fetch(url):
            d = url.rsplit("=", 1)[1]
            asked.append(d)
            if d in ("2026-12-01", "2026-12-02", "2026-12-03"):
                return {"statusType": "OK", "entity": REAL}
            return {"statusType": "OK", "entity": EMPTY}
        out = E.lambda_handler({}, None, fetch)
        self.assertEqual(out["trading_days"], 3)
        self.assertEqual(out["first_day"], "2026-12-01")
        self.assertEqual(out["latest"]["put_call"], round(37142430 / 40340553, 3))
        self.assertTrue(all(date.fromisoformat(d).weekday() < 5 for d in asked))
        doc = self.s3.j(E.SERIES)
        ids = {s["id"]: s for s in doc["series"]}
        self.assertEqual(ids["options.total.volume"]["obs"][0], ["2026-12-01", 77482983])
        self.assertEqual(ids["options.total.pcr"]["obs"][0][1], round(37142430 / 40340553, 4))
        self.assertEqual(ids["options.cboe.share"]["obs"][0][1], round(100.0 * 15996898 / 77482983, 3))
        self.assertIn("Cboe Options", ids["options.cboe.volume"]["name"])
        self.assertIn("exchange MXTO", ids["options.mxto.volume"]["name"])
        self.assertEqual(ids["index.total.volume"]["cat"], "index")
        self.assertEqual(ids["equity.cboe.volume"]["cat"], "equity-exchanges")
        self.assertEqual(ids["futures.cfe.index"]["obs"][0][1], 390368)
        self.assertIn("options.total.index_share", ids)
        # a later run asks again only the recent days and keeps the figures
        asked.clear()
        E.lambda_handler({}, None, fetch)
        self.assertEqual(self.s3.j(E.SUMMARY)["trading_days"], 3)


if __name__ == "__main__":
    unittest.main()
