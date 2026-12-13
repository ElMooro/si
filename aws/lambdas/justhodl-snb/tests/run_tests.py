"""justhodl-snb tests: listing walk, cube parsing, and the handler on a fake S3 and fake portal."""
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

CUBE = {"timeseries": [
    {"header": [{"dim": "Overview", "dimItem": "Assets - Gold holdings"}], "metadata": {"key": "EPB@SNB.snbbipo{GFG}", "frequency": "P1M",
                                                                                     "scale": "", "unit": "In CHF millions"},
     "values": [{"date": "1996-12", "value": 11903.9}, {"date": "1997-01", "value": 11904.0}, {"date": "1997-02", "value": None}]},
    {"header": [{"dim": "Overview", "dimItem": "Rates - 1 year"}], "metadata": {"key": "EPB@SNB.snbbipo{R,1J}", "frequency": "P1D_L",
                                                                              "scale": "", "unit": "In percent"},
     "values": [{"date": "2026-12-01", "value": 0.1}, {"date": "2026-12-02", "value": 0.2}]},
    {"header": [], "metadata": {"key": "EPB@SNB.snbbipo{Q}", "frequency": "P3M"}, "values": [{"date": "2026-Q3", "value": 1.5}]}]}
LISTING = {"topics": [{"name": "Interest rates", "children": [{"name": "Money market", "cubes": [{"cubeId": "zimoma", "title": "Money market rates"}]},
                                                             {"title": "Bonds", "link": "/en/topics/ziredev/cube/rendoblid"}]}]}


class FakeS3:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body


class T(unittest.TestCase):
    def test_busy_errors_uncounted(self):
        self.assertTrue(L.busy("data HTTP 503"))
        self.assertTrue(L.busy("data HTTP 429"))
        self.assertTrue(L.busy("data HTTP 0"))
        self.assertFalse(L.busy("data HTTP 404"))
        self.assertFalse(L.busy("no series"))

    def test_walk_listing(self):
        got = L.walk_listing(LISTING)
        self.assertEqual(got["zimoma"], {"title": "Money market rates", "topic": "Money market"})
        self.assertEqual(got["rendoblid"]["topic"], "Interest rates")

    def test_parse_cube(self):
        rows = L.parse_cube("snbbipo", CUBE)
        by = {r["id"]: r for r in rows}
        self.assertEqual(sorted(by), ["snbbipo.GFG", "snbbipo.Q", "snbbipo.R.1J"])
        self.assertEqual(by["snbbipo.GFG"]["d"], ["1996-12-01", "1997-01-01"])
        self.assertEqual(by["snbbipo.GFG"]["freq"], "M")
        self.assertEqual(by["snbbipo.R.1J"]["freq"], "D")
        self.assertEqual(by["snbbipo.Q"]["d"], ["2026-07-01"])

    def test_handler(self):
        fs = FakeS3()
        L._s3[0] = fs
        calls = []

        def fake_http(path, timeout=60):
            calls.append(path)
            if path.startswith("/json/application/properties"):
                return 200, b'{"pageViewTime":"20261213_040659"}'
            if "getTopicsWithRootSubTopics" in path:
                assert "pageViewTime=20261213_040659" in path, path
                return 200, json.dumps({"publicationTopics": [{"topicId": "ziredev"}], "warehouseTopics": [{"topicId": "BSTA"}]}).encode()
            if "getNavigationTree" in path and "isWarehouse=false" in path and "pageViewTime=" in path:
                return 200, json.dumps(LISTING).encode()
            if "getNavigationTree" in path and "isWarehouse=true" in path:
                return 200, json.dumps({"id": "BSTA", "title": "Banks in Switzerland",
                                        "children": [{"id": "x", "title": "Balance sheet", "cubeId": "BSTA@SNB.JAHR_U.BIL"}]}).encode()
            if path.startswith("/api/warehouse/cube/BSTA@"):
                return 400, b'{"code":"400","message":"warehouse cubeId contains illegal characters"}'
            if path == "/api/warehouse/cube/BSTA.SNB.JAHR_U.BIL/dimensions/en":
                return 200, b'{"cubeId": "BSTA.SNB.JAHR_U.BIL", "dimensions": [{"id":"K","dimensionItems":[{"id":"U","name":"Parent company"}]}]}'
            if path.startswith("/api/warehouse/cube/BSTA.SNB.JAHR_U.BIL/"):
                return (200, b'{"editionDate":"2026-11-30"}') if path.endswith("lastUpdate") else (200, json.dumps(CUBE).encode())
            if path.endswith("/dimensions/en"):
                cid = path.split("/")[3]
                if cid in ("zimoma", "rendoblid", "snbbipo"):
                    return 200, json.dumps({"cubeId": cid, "dimensions": [{"dimensionItems": [{"name": cid.upper() + " overview"}]}]}).encode()
                return 404, b""
            if path.endswith("/lastUpdate"):
                return 200, b'{"editionDate":"2026-12-01"}'
            if path.endswith("/data/json/en"):
                return 200, json.dumps(CUBE).encode()
            return 404, b""
        L.http = fake_http
        out = L.lambda_handler({"no_chain": True})
        self.assertEqual(out["cubes"], 4, out)
        self.assertEqual(out["fetched"], 4, out)
        self.assertEqual(out["pending"], 0, out)
        cat = json.loads(gzip.decompress(fs.o[L.CATALOG]))
        self.assertEqual(cat["cubes"]["zimoma"]["title"], "Money market rates")
        self.assertEqual(cat["cubes"]["snbbipo"]["series"], 3)
        self.assertTrue(cat["cubes"]["BSTA@SNB.JAHR_U.BIL"]["wh"])
        self.assertEqual(cat["cubes"]["BSTA@SNB.JAHR_U.BIL"]["topic"], "Banks in Switzerland")
        self.assertEqual(cat["listing"]["warehouse_found"], 1)
        cube = json.loads(gzip.decompress(fs.o[L.CUBES % "zimoma"]))
        self.assertEqual(cube["topic"], "Money market")
        again = L.lambda_handler({"no_chain": True})
        self.assertEqual(again["checked"], 0)


if __name__ == "__main__":
    unittest.main()
