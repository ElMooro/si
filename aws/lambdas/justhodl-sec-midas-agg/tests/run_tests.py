"""justhodl-sec-midas-agg tests: a small MIDAS-shaped zip through aggregate/read_zip/build_series and the handler on a fake S3."""
import csv
import gzip
import io
import json
import os
import sys
import unittest
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", "..", "..", ".."))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(ROOT, "aws", "shared")]
import lambda_function as L  # noqa: E402

HEADER = ["Date", "Exchange", "Security", "Ticker", "McapRank", "TurnRank", "VolatilityRank", "PriceRank", "Cancels", "Trades",
          "LitTrades", "OddLots", "Hidden", "TradesForHidden", "OrderVol ('000)", "TradeVol ('000)", "LitVol ('000)", "OddLotVol ('000)",
          "HiddenVol ('000)", "TradeVolForHidden ('000)"]
ROWS = [
    ["20260701", "NYSE", "Stock", "AAA", "1", "1", "3", "1", "1000", "110", "100", "40", "20", "100", "500", "60", "50", "5", "10", "50"],
    ["20260701", "Nasdaq", "Stock", "BBB", "10", "9", "8", "9", "3000", "110", "100", "60", "30", "100", "1500", "60", "50", "10", "20", "50"],
    ["20260701", "NYSE", "ETF", "CCC", "", "", "", "", "200", "60", "50", "10", "5", "50", "100", "30", "25", "1", "5", "25"],
    ["20260702", "NYSE", "Stock", "AAA", "1", "1", "3", "1", "500", "55", "50", "10", "10", "50", "250", "30", "25", "2", "5", "25"],
]


def make_zip():
    sio = io.StringIO()
    w = csv.writer(sio)
    w.writerow(HEADER)
    w.writerows(ROWS)
    bio = io.BytesIO()
    with zipfile.ZipFile(bio, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("individual_security_exchange_2026_q3.csv", sio.getvalue())
    return bio.getvalue()


def make_zip_titled():
    sio = io.StringIO()
    w = csv.writer(sio)
    w.writerow(["MAR User Data"])
    w.writerow([])
    w.writerow(HEADER)
    w.writerows(ROWS)
    bio = io.BytesIO()
    with zipfile.ZipFile(bio, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("readme.txt", "MAR User Data\nThis file explains the columns.\n")
        z.writestr("individual_security_exchange_2026_q3.csv", sio.getvalue())
    return bio.getvalue()


def make_zip_bad():
    bio = io.BytesIO()
    with zipfile.ZipFile(bio, "w") as z:
        z.writestr("readme.txt", "MAR User Data\n")
    return bio.getvalue()


class FakeS3:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body

    def download_file(self, Bucket, Key, path):
        open(path, "wb").write(self.o[Key])

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k, "ETag": '"e1"', "Size": len(v)} for k, v in sorted(self.o.items()) if k.startswith(Prefix)], "IsTruncated": False}


def make_zip_nested():
    """2012 Q1 / 2014 Q1 shape: the quarter zip holds one zip per month."""
    bio = io.BytesIO()
    with zipfile.ZipFile(bio, "w") as z:
        z.writestr("jan/individual_security_exchange_jan.zip", make_zip())
    return bio.getvalue()


class T(unittest.TestCase):
    def test_nested_month_zips(self):
        open("/tmp/_midas_n.zip", "wb").write(make_zip_nested())
        cols, groups = L.read_zip("/tmp/_midas_n.zip")
        self.assertIn("cancels", cols)
        self.assertEqual(sorted(groups["all"]), ["2026-07-01", "2026-07-02"])

    def test_titled_file_and_readme(self):
        open("/tmp/_midas_t.zip", "wb").write(make_zip_titled())
        cols, groups = L.read_zip("/tmp/_midas_t.zip")
        self.assertIn("cancels", cols)
        self.assertEqual(sorted(groups["all"]), ["2026-07-01", "2026-07-02"])
        open("/tmp/_midas_b.zip", "wb").write(make_zip_bad())
        with self.assertRaises(ValueError):
            L.read_zip("/tmp/_midas_b.zip")

    def test_norm_and_iso(self):
        self.assertEqual(L.norm("OrderVol ('000)"), "ordervol")
        self.assertEqual(L.norm("TradesForHidden"), "tradesforhidden")
        self.assertEqual(L.iso("20260701"), "2026-07-01")
        self.assertEqual(L.iso("7/1/2026"), "2026-07-01")

    def test_aggregate_groups(self):
        cols, g = L.aggregate([HEADER] + ROWS)
        self.assertNotIn("mcaprank", cols)
        self.assertIn("ordervol", cols)
        i = cols.index("littrades")
        self.assertEqual(g["all"]["2026-07-01"][i], 250)
        self.assertEqual(g["type:Stock"]["2026-07-01"][i], 200)
        self.assertEqual(g["type:ETF"]["2026-07-01"][i], 50)
        self.assertEqual(g["ex:NYSE"]["2026-07-01"][i], 150)
        self.assertEqual(g["mcap:1"]["2026-07-02"][i], 50)
        self.assertNotIn("mcap:", "".join(k for k in g if "ETF" in k))

    def test_series_ratios(self):
        p = "/tmp/_midas_test.zip"
        open(p, "wb").write(make_zip())
        cols, g = L.read_zip(p)
        rows = L.build_series([{"cols": cols, "groups": g}])
        by = {r["id"]: r for r in rows}
        self.assertEqual(rows[0]["id"].split(".")[0], "all")
        ctt = by["all.cancel_to_trade"]
        self.assertEqual(ctt["obs"][0], ["2026-07-01", 4200 / 250])
        self.assertEqual(by["all.odd_lot_rate"]["obs"][0], ["2026-07-01", 100 * 110 / 250])
        self.assertEqual(by["all.hidden_rate"]["obs"][1], ["2026-07-02", 20.0])
        self.assertEqual(by["all.trade_to_order_vol"]["obs"][0][1], round(100 * 125 / 2100, 6))
        self.assertIn("type-stock.cancel_to_trade", by)
        self.assertIn("ex-nasdaq.littrades", by)
        self.assertEqual(by["mcap-10.cancels"]["obs"], [["2026-07-01", 3000.0]])
        self.assertEqual(by["type-etf.cancels"]["cat_name"], "By security type")
        self.assertEqual(by["all.ordervol"]["unit"], "thousand shares")

    def test_handler_builds_and_assembles(self):
        fake = FakeS3()
        fake.o["data/warm/sec-midas/raw/individual_security_exchange_2026_q3.zip"] = make_zip()
        L._s3[0] = fake
        L.chain_guard.begin = lambda e, c=None: None
        res = L.lambda_handler({"no_chain": True}, None)
        self.assertEqual(res["built"], ["2026_q3"])
        self.assertEqual(res["left"], 0)
        self.assertGreater(res["series"], 30)
        doc = json.loads(gzip.decompress(fake.o["data/sec-midas-agg/series.json.gz"]))
        self.assertEqual(doc["quarters"], ["2026_q3"])
        summ = json.loads(fake.o["data/sec-midas-agg.json"])
        self.assertEqual(summ["last"], "2026-07-02")
        again = L.lambda_handler({"no_chain": True}, None)
        self.assertEqual(again["built"], [])


if __name__ == "__main__":
    r = unittest.main(exit=False, verbosity=1).result
    sys.exit(0 if r.wasSuccessful() else 1)
