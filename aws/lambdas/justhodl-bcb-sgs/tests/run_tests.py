"""justhodl-bcb-sgs offline tests: the catalogue, whole and windowed reads, the bank's buckets and the daily refresh plan."""
from datetime import date, datetime, timezone
from pathlib import Path
import gzip
import io
import json
import sys
import types
import unittest
import urllib.parse

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
CHAINS = []
_cg = types.ModuleType("chain_guard")
_cg.begin = lambda event, context=None: None
_cg.chain_invoke = lambda payload, event=None, context=None, **k: CHAINS.append(payload) or {"chained": True}
sys.modules["chain_guard"] = _cg
import lambda_function as E  # noqa: E402


class FakeS3:
    def __init__(self):
        self.store = {}

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body

    def doc(self, key):
        b = self.store[key]
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def rows(pairs):
    return json.dumps([{"data": "%s/%s/%s" % (d[8:], d[5:7], d[:4]), "valor": v} for d, v in pairs]).encode()


PACKAGES = [
    {"name": "433-ipca", "title": "433 - Índice nacional de preços ao consumidor-amplo (IPCA)", "notes": "Inflação mensal",
     "organization": {"title": "Depec"}, "groups": [{"title": "Preços"}], "tags": [{"name": "inflação"}],
     "resources": [{"url": "https://api.bcb.gov.br/dados/serie/bcdata.sgs.433/dados?formato=json"}]},
    {"name": "1-dolar", "title": "1 - Taxa de câmbio - Livre - Dólar americano (venda) - diário", "notes": "",
     "organization": {"title": "Depec"}, "groups": [{"title": "Câmbio"}], "tags": [],
     "resources": [{"url": "https://api.bcb.gov.br/dados/serie/bcdata.sgs.1/dados?formato=csv"},
                   {"url": "https://api.bcb.gov.br/dados/serie/bcdata.sgs.1/dados?formato=json"}]},
    {"name": "no-sgs", "title": "Relatório", "resources": [{"url": "https://www.bcb.gov.br/x.pdf"}]},
]
MONTHLY = [("1980-01-01", "6.62"), ("1980-02-01", "4.62"), ("1980-03-01", "6.04"), ("1980-04-01", "")]


def make_fetch(calls, daily_fail=False):
    def fetch(url, timeout=60, tries=4):
        calls.append(url)
        u = urllib.parse.urlparse(url)
        q = dict(urllib.parse.parse_qsl(u.query))
        if "package_search" in url:
            start = int(q.get("start", 0))
            return 200, json.dumps({"result": {"count": 3, "results": PACKAGES[start:start + 500]}}).encode()
        if "bcdata.sgs.433" in url:
            return 200, rows(MONTHLY)
        if "bcdata.sgs.1/" in url:
            if "dataInicial" not in q:
                return 406, b'{"error":"janela de 10 anos"}'
            if daily_fail:
                return 500, b"boom"
            a = datetime.strptime(q["dataInicial"], "%d/%m/%Y").date()
            if a.year < 1990:
                return 404, b"[]"
            return 200, rows([("%d-01-02" % a.year, "1.5"), ("%d-01-03" % a.year, "1.6"), ("%d-01-04" % a.year, "1.7")])
        return 404, b""
    return fetch


class BCB(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        E._s3[0] = self.s3
        CHAINS.clear()

    def test_parse_skips_blanks_and_orders(self):
        self.assertEqual(E.parse(rows([("2020-02-01", "2"), ("2020-01-01", "1,5"), ("2020-03-01", "")])), [["2020-01-01", 1.5], ["2020-02-01", 2.0]])
        self.assertIsNone(E.parse(b"<html>"))

    def test_catalog(self):
        cat, total = E.catalog_from_ckan(make_fetch([]))
        self.assertEqual(total, 3)
        self.assertEqual(sorted(cat), ["1", "433"])
        self.assertEqual(cat["433"]["groups"], ["Preços"])

    def test_first_fill_and_windows(self):
        calls = []
        out = E.lambda_handler({}, None, fetch=make_fetch(calls))
        self.assertEqual((out["listed"], out["held"], out["failed"]), (2, 2, 0))
        doc = self.s3.doc(E.bucket_key(E.bucket("433")))
        self.assertEqual(doc["433"]["d"], ["1980-01-01", "1980-02-01", "1980-03-01"])
        d1 = self.s3.doc(E.bucket_key(E.bucket("1")))["1"]
        self.assertGreaterEqual(len(d1["d"]), 6)
        self.assertEqual(d1["d"][0], "1990-01-02")
        cat = self.s3.doc(E.CATALOG)
        self.assertEqual(cat["codes"]["1"]["freq"], "D")
        self.assertEqual(cat["codes"]["433"]["freq"], "M")
        self.assertEqual(self.s3.doc(E.STATE)["lease_until"], 0)
        # a second run the same day reads nothing
        calls.clear()
        out = E.lambda_handler({}, None, fetch=make_fetch(calls))
        self.assertEqual(out["read"], 0)
        self.assertFalse([c for c in calls if "sgs" in c])

    def test_refresh_plan(self):
        t, today = datetime(2026, 12, 13, 12, tzinfo=timezone.utc), date(2026, 12, 13)
        self.assertEqual(E.plan({}, t, today), ("whole", None))
        daily = {"n": 9, "freq": "D", "last": "2026-12-11", "fetched_at": "2026-12-12T10:00:00+00:00"}
        self.assertEqual(E.plan(daily, t, today), ("recent", "2024-12-13"))
        self.assertIsNone(E.plan(dict(daily, fetched_at="2026-12-13T08:00:00+00:00"), t, today))
        old = {"n": 9, "freq": "M", "last": "2019-01-01", "fetched_at": "2026-12-10T10:00:00+00:00"}
        self.assertIsNone(E.plan(old, t, today))
        self.assertEqual(E.plan(dict(old, fetched_at="2026-12-01T10:00:00+00:00"), t, today), ("whole", None))
        failed = {"tries": 3, "tried_at": "2026-12-12T10:00:00+00:00"}
        self.assertIsNone(E.plan(failed, t, today))
        busy = {"soft": 5, "tried_at": "2026-12-13T11:00:00+00:00"}          # a busy answer an hour ago: wait
        self.assertIsNone(E.plan(busy, t, today))
        self.assertEqual(E.plan(dict(busy, tried_at="2026-12-13T09:00:00+00:00"), t, today), ("whole", None))
        parked_busy = {"tries": 3, "err": "SGS 433 answered 503", "tried_at": "2026-12-13T08:00:00+00:00"}   # 1.0.0 record
        self.assertEqual(E.plan(parked_busy, t, today), ("whole", None))
        self.assertTrue(E.TRANSIENT_RE.search("SGS 11 answered 503 for 2020-01-01..2026-12-13"))
        self.assertFalse(E.TRANSIENT_RE.search("SGS 4151 sent something that is not a series"))

    def test_failure_recorded_and_kept(self):
        E.lambda_handler({}, None, fetch=make_fetch([]))
        st = self.s3.doc(E.STATE)
        st["series"]["1"]["fetched_at"] = "2026-01-01T00:00:00+00:00"
        self.s3.put_object(None, E.STATE, json.dumps(st).encode())
        before = self.s3.doc(E.bucket_key(E.bucket("1")))["1"]
        out = E.lambda_handler({}, None, fetch=make_fetch([], daily_fail=True))
        self.assertEqual(out["failed"], 1)
        self.assertEqual(self.s3.doc(E.bucket_key(E.bucket("1")))["1"], before)
        self.assertIn("500", self.s3.doc(E.CATALOG)["codes"]["1"]["err"])

    def test_lease(self):
        self.s3.put_object(None, E.STATE, json.dumps({"lease_until": 9e12}).encode())
        self.assertIn("skipped", E.lambda_handler({}, None, fetch=make_fetch([])))


if __name__ == "__main__":
    r = unittest.main(verbosity=1, exit=False)
    sys.exit(0 if r.result.wasSuccessful() else 1)
