"""justhodl-finra-agg tests: FINRA-shaped rows through aggregate/build_series and the handler on a fake S3."""
import gzip
import io
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", "..", "..", ".."))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(ROOT, "aws", "shared")]
import lambda_function as L  # noqa: E402

WEEKLY = [
    {"weekStartDate": "2026-08-03", "summaryTypeCode": "ATS_W_SMBL", "tierIdentifier": "T1", "issueSymbolIdentifier": "AAA",
     "totalWeeklyShareQuantity": 100, "totalWeeklyTradeCount": 10, "firmCRDNumber": None},
    {"weekStartDate": "2026-08-03", "summaryTypeCode": "ATS_W_SMBL", "tierIdentifier": "T2", "issueSymbolIdentifier": "BBB",
     "totalWeeklyShareQuantity": 50, "totalWeeklyTradeCount": 5},
    {"weekStartDate": "2026-08-03", "summaryTypeCode": "ATS_W_FIRM", "tierIdentifier": "T1", "firmCRDNumber": 7,
     "totalWeeklyShareQuantity": 150, "totalWeeklyTradeCount": 15},
    {"weekStartDate": "2026-08-10", "summaryTypeCode": "ATS_W_SMBL", "tierIdentifier": "T1", "issueSymbolIdentifier": "AAA",
     "totalWeeklyShareQuantity": 200, "totalWeeklyTradeCount": 20},
]
REGSHO = [
    {"tradeReportDate": "2026-08-03", "securitiesInformationProcessorSymbolIdentifier": "AAA", "shortParQuantity": 40,
     "shortExemptParQuantity": 1, "totalParQuantity": 100, "marketCode": "Q", "reportingFacilityCode": "N"},
    {"tradeReportDate": "2026-08-03", "securitiesInformationProcessorSymbolIdentifier": "BBB", "shortParQuantity": 10,
     "shortExemptParQuantity": 0, "totalParQuantity": 100, "marketCode": "N", "reportingFacilityCode": "D"},
    {"tradeReportDate": "2026-08-04", "securitiesInformationProcessorSymbolIdentifier": "AAA", "shortParQuantity": 30,
     "shortExemptParQuantity": 0, "totalParQuantity": 60, "marketCode": "Q", "reportingFacilityCode": "N"},
]


def gzlines(rows, members=1):
    out = b""
    step = max(1, len(rows) // members)
    for i in range(0, len(rows), step):
        out += gzip.compress("".join(json.dumps(r) + "\n" for r in rows[i:i + step]).encode())
    return out


class FakeS3:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body

    def head_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        import datetime
        return {"ETag": '"%d"' % len(self.o[Key]), "ContentLength": len(self.o[Key]),
                "LastModified": datetime.datetime(2026, 12, 13, tzinfo=datetime.timezone.utc)}


class T(unittest.TestCase):
    def test_weekly_types_never_added_together(self):
        d = L.aggregate("weeklySummary", [json.dumps(r) for r in WEEKLY])
        g = d["groups"]
        self.assertNotIn("all", g)
        self.assertEqual(g["summaryTypeCode=ATS_W_SMBL"]["2026-08-03"]["totalWeeklyShareQuantity"], 150)
        self.assertEqual(g["summaryTypeCode=ATS_W_FIRM"]["2026-08-03"]["totalWeeklyShareQuantity"], 150)
        self.assertEqual(g["summaryTypeCode=ATS_W_SMBL|tierIdentifier=T1"]["2026-08-10"]["totalWeeklyTradeCount"], 20)
        self.assertFalse(any("firmCRDNumber" in v for gd in g.values() for v in gd.values()))

    def test_regsho_ratio_and_groups(self):
        d = L.aggregate("regShoDaily", [json.dumps(r) for r in REGSHO])
        rows = {s["id"]: s for s in L.build_series({"regShoDaily": d})}
        self.assertEqual(rows["regsho.all.short_share"]["obs"], [["2026-08-03", 25.0], ["2026-08-04", 50.0]])
        self.assertIn("regsho.q.shortParQuantity", rows)
        self.assertEqual(rows["regsho.all.totalParQuantity"]["unit"], "shares")
        self.assertEqual(rows["regsho.all.short_share"]["freq"], "D")

    def test_identifier_fields_never_become_series(self):
        doc = {"groups": {"all": {"2026-11-28": {"accountingYearMonthNumber": 202611.0, "currentShortPositionQuantity": 5.0}}}}
        ids = {s["id"] for s in L.build_series({"consolidatedShortInterest": doc})}
        self.assertFalse(any("accountingYearMonth" in i for i in ids), ids)
        self.assertTrue(any(i.endswith("currentShortPositionQuantity") for i in ids), ids)

    def test_handler_streams_multi_member_gzip(self):
        fs = FakeS3()
        L._s3[0] = fs
        fs.o[L.SRC % "weeklySummary"] = gzlines(WEEKLY, members=3)
        fs.o[L.SRC % "regShoDaily"] = gzlines(REGSHO, members=2)
        out = L.lambda_handler({"no_chain": True})
        self.assertEqual(sorted(out["built"]), ["regShoDaily", "weeklySummary"], out)
        doc = json.loads(gzip.decompress(fs.o[L.SERIES]))
        ids = {s["id"] for s in doc["series"]}
        self.assertIn("weekly.ats-w-smbl-t1.totalWeeklyShareQuantity", ids)
        self.assertIn("regsho.all.short_share", ids)
        st = json.loads(fs.o[L.STATE])
        self.assertEqual(st["done"]["weeklySummary"]["rows"], 4)
        again = L.lambda_handler({"no_chain": True})
        self.assertEqual(again["built"], [])


if __name__ == "__main__":
    unittest.main()
