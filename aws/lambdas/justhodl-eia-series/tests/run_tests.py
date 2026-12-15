"""Offline tests: eia_core rules, the engine on a fake bank, and the symbol directory's resolver on its output."""
import gzip
import json
import os
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SRC = HERE.parent / "source"
SYM = HERE.parents[1] / "justhodl-symdir" / "source"
sys.path.insert(0, str(SRC))
try:
    import boto3  # noqa: F401
except ImportError:                                  # offline: stand-ins, the tests swap in a fake S3 client
    import types
    _b = types.ModuleType("boto3")
    _b.client = lambda *a, **k: None
    _bc = types.ModuleType("botocore")
    _bcc = types.ModuleType("botocore.config")
    _bcc.Config = lambda *a, **k: None
    sys.modules.update({"boto3": _b, "botocore": _bc, "botocore.config": _bcc})
import types as _types  # noqa: E402
CHAINS = []
_cg = _types.ModuleType("chain_guard")               # stand-in for aws/shared/chain_guard.py: records continuations
_cg.begin = lambda event, context=None: None
_cg.chain_invoke = lambda payload, event=None, context=None, **k: CHAINS.append(payload) or {"chained": True}
sys.modules["chain_guard"] = _cg


class FakeS3:
    def __init__(self):
        self.o = {}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body if isinstance(Body, bytes) else Body.encode()

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        import io
        return {"Body": io.BytesIO(self.o[Key])}

    def delete_object(self, Bucket, Key):
        self.o.pop(Key, None)

    def list_objects_v2(self, Bucket, Prefix, **kw):
        ks = sorted(k for k in self.o if k.startswith(Prefix))
        return {"Contents": [{"Key": k, "ETag": '"%d"' % len(self.o[k])} for k in ks], "IsTruncated": False}

    def j(self, key):
        raw = self.o[key]
        try:
            raw = gzip.decompress(raw)
        except OSError:
            pass
        return json.loads(raw)


def gz(obj):
    return gzip.compress(json.dumps(obj).encode())


def bank(fs):
    B = "data/warm/eia-bank/"
    leaves = {
        "/petroleum/pri/spt": {"default_frequency": "weekly", "data_fields": ["value"], "name": "Spot prices"},
        "/petroleum/pri/dup": {"default_frequency": "weekly", "data_fields": ["value"], "name": "Duplicate route"},
        "/electricity/retail-sales": {"default_frequency": "monthly", "data_fields": ["customers", "price", "revenue", "sales"], "name": "Retail sales"},
        "/electricity/rto/region-data": {"default_frequency": "hourly", "data_fields": ["value"], "name": "Hourly"},
        "/aeo/2018": {"default_frequency": "annual", "data_fields": ["value"], "name": "AEO 2018"},
        "/steo": {"default_frequency": "monthly", "data_fields": ["value"], "name": "STEO"},
    }
    spt = [{"period": "2026-10-%02d" % d, "duoarea": "YCUOK", "area-name": "NA", "product": "EPCWTI", "product-name": "WTI", "process": "PF4",
            "process-name": "Spot", "series": "RWTC", "series-description": "Cushing, OK WTI Spot Price FOB (Dollars per Barrel)", "value": str(60 + d), "units": "$/BBL"}
           for d in (2, 9, 16)]
    spt += [{"period": "2026-10-02", "duoarea": "ZEU", "area-name": "NA", "product": "EPCBRENT", "product-name": "Brent", "process": "PF4", "process-name": "Spot",
             "series": "RBRTE", "series-description": "Europe Brent Spot Price FOB (Dollars per Barrel)", "value": "70.5", "units": "$/BBL"}]
    rs = []
    for st in ("AK", "CA", "TX"):
        for m in ("2026-07", "2026-08"):
            rs.append({"period": m, "stateid": st, "stateDescription": {"AK": "Alaska", "CA": "California", "TX": "Texas"}[st], "sectorid": "RES",
                       "sectorName": "residential", "customers": "100", "price": "21.5", "revenue": "9", "sales": "50", "price-units": "cents per kilowatt-hour",
                       "customers-units": "number of customers", "revenue-units": "million dollars", "sales-units": "million kilowatt hours"})
    steo = [{"period": "2027-12", "seriesId": "zwhd_wsc_10yr", "seriesDescription": "Heating degree days", "value": "403.9", "unit": "degree days"}]
    fs.o[B + "_catalog/leaves.json.gz"] = gz(leaves)
    fs.o[B + "catalog.json"] = json.dumps({"leaf_state": {
        "/petroleum/pri/spt": {"total": 4, "complete": True, "offset": 4}, "/petroleum/pri/dup": {"total": 3, "complete": True, "offset": 3},
        "/electricity/retail-sales": {"total": 6, "complete": True, "offset": 6}, "/electricity/rto/region-data": {"total": 10, "complete": True},
        "/aeo/2018": {"total": 1000, "complete": False, "offset": 100}, "/steo": {"total": 1, "complete": True, "offset": 1}}}).encode()
    fs.o[B + "petroleum_pri_spt/weekly/pages/p000000.json.gz"] = gz({"response": {"data": spt[:2]}})
    fs.o[B + "petroleum_pri_spt/weekly/pages/p000001.json.gz"] = gz({"response": {"data": spt[2:]}})
    fs.o[B + "petroleum_pri_dup/weekly/pages/p000000.json.gz"] = gz({"response": {"data": spt[:3]}})
    fs.o[B + "electricity_retail-sales/monthly/pages/p000000.json.gz"] = gz({"response": {"data": rs}})
    fs.o[B + "steo/monthly/pages/p000000.json.gz"] = gz({"response": {"data": steo}})


class Core(unittest.TestCase):
    def test_rules(self):
        import eia_core as C
        self.assertEqual(C.iso("2024", "annual"), "2024-01-01")
        self.assertEqual(C.iso("2024-07", "monthly"), "2024-07-01")
        self.assertEqual(C.iso("2024-Q3", "quarterly"), "2024-07-01")
        self.assertEqual(C.route_of("eia:RWTC"), None)
        self.assertEqual(C.route_of("eia:electricity/retail-sales:CA.RES:price"), "electricity/retail-sales")
        self.assertEqual(C.category("/petroleum/pri/spt"), ("petroleum/pri", "Petroleum · prices"))
        self.assertEqual(C.category("/aeo/2026")[1], "Annual Energy Outlook 2026")
        self.assertLess(C.cat_rank("petroleum/pri"), C.cat_rank("aeo/2026"))
        self.assertEqual(C.key_cols(["period", "stateid", "stateDescription", "price", "price-units", "sectorid", "sectorName"], ["price"]), ["sectorid", "stateid"])
        self.assertIsNone(C.num("NA"))
        self.assertTrue(0 <= C.shard_of("eia:RWTC", 7) < 7)

    def test_core_copies_identical(self):
        self.assertEqual((SRC / "eia_core.py").read_bytes(), (SYM / "eia_core.py").read_bytes(), "symdir's eia_core.py must equal the engine's")


class Engine(unittest.TestCase):
    def run_engine(self, values_per_pass=None):
        import importlib
        if values_per_pass:
            os.environ["EIA_SERIES_VALUES_PER_PASS"] = str(values_per_pass)
        else:
            os.environ.pop("EIA_SERIES_VALUES_PER_PASS", None)
        import lambda_function as L
        L = importlib.reload(L)
        fs = FakeS3()
        bank(fs)
        L.s3 = fs
        out = L.lambda_handler({})
        return L, fs, out

    def check(self, fs, out):
        O = "data/library/eia/"
        lv = fs.j(O + "leaves.json")["routes"]
        self.assertEqual(lv["/petroleum/pri/spt"]["status"], "built")
        self.assertEqual(lv["/electricity/rto/region-data"]["status"], "files only")
        self.assertEqual(lv["/aeo/2018"]["status"], "downloading")
        lst = fs.j(O + "list/petroleum_pri_spt.json.gz")["rows"]
        dup = fs.j(O + "list/petroleum_pri_dup.json.gz")["rows"]
        ids = {r[0]: r for r in lst + dup}
        self.assertEqual(ids["eia:RWTC"][5:8], ["2026-10-02", "2026-10-16", 3])
        self.assertIn("eia:RBRTE", {r[0] for r in lst})
        # the duplicate route repeats RWTC: listed once, under the route that owns the code
        self.assertEqual(sum(1 for r in lst + dup if r[0] == "eia:RWTC"), 1)
        rs = {r[0]: r for r in fs.j(O + "list/electricity_retail-sales.json.gz")["rows"]}
        self.assertIn("eia:electricity/retail-sales:RES.CA:price", rs)
        self.assertEqual(rs["eia:electricity/retail-sales:RES.CA:price"][1], "residential · California · price")
        self.assertEqual(len(rs), 12)
        st = {r[0] for r in fs.j(O + "list/steo.json.gz")["rows"]}
        self.assertEqual(st, {"eia:STEO.ZWHD_WSC_10YR"})
        srch = fs.j(O + "search.json.gz")["rows"]
        self.assertEqual(len(srch), 2 + 12 + 1)
        return lv

    def test_one_pass(self):
        L, fs, out = self.run_engine()
        self.check(fs, out)
        self.resolve(fs)

    def test_many_passes(self):
        L, fs, out = self.run_engine(values_per_pass=5)
        lv = self.check(fs, out)
        self.assertGreater(lv["/electricity/retail-sales"]["passes"], 1)
        self.resolve(fs)

    def test_unchanged_route_not_rebuilt(self):
        L, fs, out = self.run_engine()
        out2 = L.lambda_handler({})
        self.assertEqual(out2["built"], [])

    def test_lease_and_codes_repair(self):
        import time as _t
        L, fs, out = self.run_engine()
        st = fs.j("data/warm/eia-series/_state.json")
        self.assertEqual(st["lease_until"], 0)
        st["lease_until"] = _t.time() + 600
        fs.o["data/warm/eia-series/_state.json"] = json.dumps(st).encode()
        self.assertIn("skipped", L.lambda_handler({}))
        st["lease_until"] = 0
        fs.o["data/warm/eia-series/_state.json"] = json.dumps(st).encode()
        for k in [k for k in fs.o if k.startswith("data/library/eia/codes/")]:
            fs.o[k] = gz({})
        L.lambda_handler({"codes": True})
        self.resolve(fs)

    def test_pages_read_through_a_bounded_window(self):
        # 1.2.0: a route's pages are fetched at most PAGES_AHEAD ahead of the one handled (all at once filled 3008 MB)
        import threading
        import time as _t
        L, fs, out = self.run_engine()
        live, peak, lock = [0], [0], threading.Lock()

        def fetch(i):
            with lock:
                live[0] += 1
                peak[0] = max(peak[0], live[0])
            return i

        got = []
        for x in L.bounded_map(fetch, range(200), workers=8, ahead=5):
            _t.sleep(0.001)
            got.append(x)
            with lock:
                live[0] -= 1
        self.assertEqual(got, list(range(200)))
        self.assertLessEqual(peak[0], 6)

    def test_continues_when_time_runs_short(self):
        import importlib
        import lambda_function as L
        L = importlib.reload(L)
        fs = FakeS3()
        bank(fs)
        L.s3 = fs
        real = L.left
        L.left = lambda: 170.0                        # past the route guard, short of a pass: every route waits
        del CHAINS[:]
        out = L.lambda_handler({})
        self.assertTrue(out["pending"])
        self.assertEqual(CHAINS, [{"continued": True}])
        self.assertEqual(fs.j("data/warm/eia-series/_state.json")["lease_until"], 0)
        del CHAINS[:]
        L.lambda_handler({"no_chain": True})
        self.assertEqual(CHAINS, [])
        L.left = real
        out = L.lambda_handler({"continued": True})
        self.assertEqual(out["pending"], [])
        self.assertEqual(CHAINS, [])
        self.check(fs, out)

    def resolve(self, fs):
        if str(SYM) not in sys.path:
            sys.path.append(str(SYM))
        import importlib
        import eia_series as R
        R = importlib.reload(R)

        def result(sid, prov, obs, name=None, unit=None, freq=None, source=None, extra=None):
            return {"id": sid, "obs": obs, "name": name, "unit": unit, "freq": freq, "extra": extra}
        r = R.fetch("eia:rwtc", fs, "b", result)
        self.assertEqual(r["id"], "eia:RWTC")
        self.assertEqual(r["obs"][-1], ["2026-10-16", 76.0])
        self.assertEqual(r["unit"], "$/BBL")
        r = R.fetch("eia:electricity/retail-sales:RES.TX:sales", fs, "b", result)
        self.assertEqual(r["obs"], [["2026-07-01", 50.0], ["2026-08-01", 50.0]])
        self.assertEqual(r["unit"], "million kilowatt hours")
        r = R.fetch("eia:STEO.zwhd_wsc_10yr", fs, "b", result)
        self.assertEqual(r["obs"], [["2027-12-01", 403.9]])
        with self.assertRaises(ValueError):
            R.fetch("eia:NOPE", fs, "b", result)
        d = R.directory("brent", 10, fs, "b")
        self.assertEqual([x["id"] for x in d["rows"]], ["eia:RBRTE"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
