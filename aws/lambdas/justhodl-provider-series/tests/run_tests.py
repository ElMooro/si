"""Offline tests: ps_core rules, every adapter on fake stored files, the engine's store, and the symbol directory's resolver on it."""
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

    def head_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        return {"ETag": '"%d"' % len(self.o[Key]), "ContentLength": len(self.o[Key])}

    def j(self, key):
        raw = self.o[key]
        try:
            raw = gzip.decompress(raw)
        except OSError:
            pass
        return json.loads(raw)


def gz(obj):
    return gzip.compress(json.dumps(obj).encode())


def files(fs):
    fs.o["data/fhfa-hpi.json"] = json.dumps({"description": "FHFA purchase-only index", "series_order": ["US_SA", "ST_TX"], "series": {
        "US_SA": {"label": "United States purchase-only HPI (SA)", "unit": "index", "freq": "monthly", "group": "national"},
        "ST_TX": {"label": "Texas", "unit": "index", "freq": "quarterly", "group": "state"}}}).encode()
    fs.o["data/warm/fhfa-hpi/state.json"] = json.dumps({"generated_at": "2026-12-12T02:40:17+00:00", "n_series": 2, "catalog": ["US_SA", "ST_TX"]}).encode()
    fs.o["data/warm/fhfa-hpi/series/US_SA.json.gz"] = gz({"id": "US_SA", "points": [["1991-01-31", 100.0], ["2026-09-30", 385.1], ["2026-08-31", "384.8"]]})
    fs.o["data/warm/fhfa-hpi/series/ST_TX.json.gz"] = gz({"id": "ST_TX", "points": [["2026Q2", 300.0], ["2026Q3", 301.5]]})
    fs.o["data/warm/official-yields/_state.json"] = json.dumps({"banked_at": "x", "count": 1, "catalog": [
        {"id": "au-10y-rba", "key": "data/warm/official-yields/au-10y-rba.json", "last": "2026-12-09", "n_obs": 2}]}).encode()
    fs.o["data/warm/official-yields/au-10y-rba.json"] = json.dumps({"title": "Australia 10Y", "observations": [{"date": "2026-12-08", "value": 4.1}, {"date": "2026-12-09", "value": 4.2}]}).encode()
    fs.o["data/warm/te-mirror/_state.json"] = json.dumps({"as_of": "y", "catalog": ["DGS10", "UNRATE"], "done": ["DGS10"]}).encode()


def engine(fs, only=None):
    for m in ("lambda_function", "adapters", "ps_core"):
        sys.modules.pop(m, None)
    sys.path.insert(0, str(SRC))
    import lambda_function as E
    E.s3 = fs
    import adapters as A
    keep = {"fhfa-hpi", "official-yields", "te-mirror"}
    for k in list(A.ADAPTERS):
        if k not in keep:
            A.ADAPTERS.pop(k)
    return E


class T(unittest.TestCase):
    def test_rules(self):
        import ps_core as P
        self.assertEqual(P.iso("2026Q3"), "2026-07-01")
        self.assertEqual(P.iso("Q1 2020"), "2020-01-01")
        self.assertEqual(P.iso("2026M04"), "2026-04-01")
        self.assertEqual(P.iso("Mar-2024"), "2024-03-01")
        self.assertEqual(P.iso("12/31/2025"), "2025-12-31")
        self.assertEqual(P.iso("20261209"), "2026-12-09")
        self.assertEqual(P.iso("202603"), "2026-03-01")
        self.assertIsNone(P.iso("total"))
        self.assertEqual(P.num("1,234.5"), 1234.5)
        self.assertIsNone(P.num("NA"))
        self.assertEqual(P.parse_id("lib:fhfa-hpi/US_SA"), ("fhfa-hpi", "US_SA"))
        with self.assertRaises(ValueError):
            P.parse_id("fred:DGS10")
        self.assertEqual(P.clean_obs([["2026-01-31", "1"], {"date": "2026-02-28", "value": None}, ["2025-12", 2]]), [["2025-12-01", 2.0], ["2026-01-31", 1.0]])

    def test_core_copies_identical(self):
        self.assertEqual((SRC / "ps_core.py").read_bytes(), (SYM / "ps_core.py").read_bytes())

    def test_build_and_resolve(self):
        fs = FakeS3()
        files(fs)
        E = engine(fs)
        out = E.lambda_handler({})
        self.assertEqual(sorted(out["built"]), ["fhfa-hpi", "official-yields", "te-mirror"], out)
        ix = fs.j("data/library/x/index.json")
        self.assertEqual(ix["providers"]["fhfa-hpi"]["series"], 2)
        self.assertEqual(ix["providers"]["fhfa-hpi"]["stored"], 2)
        self.assertEqual(ix["providers"]["te-mirror"]["series"], 1)
        lst = fs.j("data/library/x/fhfa-hpi/list.json.gz")["rows"]
        us = [r for r in lst if r[0] == "lib:fhfa-hpi/US_SA"][0]
        self.assertEqual(us[5:8], ["1991-01-31", "2026-09-30", 3])
        self.assertEqual(us[8:], ["national", "National"])
        oy = fs.j("data/library/x/official-yields/list.json.gz")["rows"][0]
        self.assertEqual(oy[0], "official-yields:au-10y-rba")
        self.assertEqual(oy[5:8], ["2026-12-08", "2026-12-09", 2])
        self.assertEqual(len(fs.j("data/library/x/search.json.gz")["rows"]), 4)
        # second run: nothing changed -> nothing rebuilt
        self.assertEqual(E.lambda_handler({})["built"], [])
        # resolver
        sys.path.append(str(SYM))
        sys.modules.pop("provider_series", None)
        import provider_series as R

        def result(sid, prov, obs, name=None, unit=None, freq=None, source=None, extra=None):
            return {"id": sid, "provider": prov, "obs": obs, "name": name, "unit": unit, "freq": freq, "source": source, **(extra or {})}
        got = R.fetch("lib:fhfa-hpi/US_SA", fs, "b", result)
        self.assertEqual(got["obs"][-1], ["2026-09-30", 385.1])
        self.assertEqual(got["name"], "United States purchase-only HPI (SA)")
        self.assertEqual(got["library_provider"], "fhfa-hpi")
        tx = R.fetch("lib:FHFA-HPI/ST_TX", fs, "b", result)
        self.assertEqual(tx["obs"][0], ["2026-04-01", 300.0])
        with self.assertRaises(ValueError):
            R.fetch("lib:fhfa-hpi/NOPE", fs, "b", result)
        d = R.directory("texas", 10, fs, "b")
        self.assertEqual([r["id"] for r in d["rows"]], ["lib:fhfa-hpi/ST_TX"])
        d = R.directory("", 10, fs, "b", prov="official-yields")
        self.assertEqual([r["id"] for r in d["rows"]], ["official-yields:au-10y-rba"])
        self.assertIn("fhfa-hpi", R.providers(fs, "b"))

    def test_changed_files_rebuild(self):
        fs = FakeS3()
        files(fs)
        E = engine(fs)
        E.lambda_handler({})
        fs.o["data/warm/fhfa-hpi/state.json"] = json.dumps({"generated_at": "2026-12-13T02:40:17+00:00", "n_series": 2}).encode()
        self.assertEqual(E.lambda_handler({})["built"], ["fhfa-hpi"])

    def test_every_adapter_named(self):
        sys.modules.pop("adapters", None)
        sys.path.insert(0, str(SRC))
        import adapters as A
        for slug, ad in A.ADAPTERS.items():
            self.assertTrue(ad.get("name") and callable(ad["sig"]) and callable(ad["build"]), slug)


if __name__ == "__main__":
    unittest.main(verbosity=1)
