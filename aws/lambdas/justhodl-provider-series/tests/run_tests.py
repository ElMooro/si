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
sys.path.append(str(HERE.parents[2] / "shared"))     # shared readers are bundled into every Lambda zip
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
        return {"Contents": [{"Key": k, "ETag": '"%d"' % len(self.o[k]), "Size": len(self.o[k])} for k in ks], "IsTruncated": False}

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


def xlsx(sheets):
    """A minimal real .xlsx (inline strings, numbers) for the spreadsheet readers."""
    import io as _io
    import zipfile
    from xml.sax.saxutils import escape

    def col(j):
        s = ""
        j += 1
        while j:
            j, r = divmod(j - 1, 26)
            s = chr(65 + r) + s
        return s
    b = _io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        ns = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"'
        z.writestr("xl/workbook.xml", "<workbook %s><sheets>%s</sheets></workbook>" % (ns, "".join(
            '<sheet name="%s" sheetId="%d" r:id="rId%d"/>' % (escape(n), i + 1, i + 1) for i, n in enumerate(sheets))))
        z.writestr("xl/_rels/workbook.xml.rels", '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">%s</Relationships>' % "".join(
            '<Relationship Id="rId%d" Target="worksheets/sheet%d.xml"/>' % (i + 1, i + 1) for i in range(len(sheets))))
        for i, rows in enumerate(sheets.values()):
            xml = []
            for r, row in enumerate(rows):
                cells = []
                for j, v in enumerate(row):
                    ref = "%s%d" % (col(j), r + 1)
                    if v is None:
                        continue
                    if isinstance(v, str):
                        cells.append('<c r="%s" t="inlineStr"><is><t>%s</t></is></c>' % (ref, escape(v)))
                    else:
                        cells.append('<c r="%s"><v>%s</v></c>' % (ref, v))
                xml.append('<row r="%d">%s</row>' % (r + 1, "".join(cells)))
            z.writestr("xl/worksheets/sheet%d.xml" % (i + 1), "<worksheet %s><sheetData>%s</sheetData></worksheet>" % (ns, "".join(xml)))
    return b.getvalue()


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

    def test_files_providers(self):
        import io as _io
        import zipfile
        fs = FakeS3()
        rows = [{"SeriesCode": "A191RL", "LineNumber": "1", "LineDescription": "Gross domestic product", "TimePeriod": t, "METRIC_NAME": "Fisher Quantity Index",
                 "CL_UNIT": "Percent change, annual rate", "UNIT_MULT": "0", "DataValue": v} for t, v in (("2025Q4", "1.9"), ("2026Q1", "2.1"), ("2026Q2", "1,003.5"))]
        fs.o["data/warm/usgov/bea/tables/NIPA/T10101.json.gz"] = gz({"table": "T10101", "rows": rows})
        xml = ('<?xml version="1.0"?><m:MessageGroup xmlns:m="m" xmlns:kf="kf" xmlns:frb="frb" xmlns:common="c"><m:Header><m:Name>H.15 Selected Interest Rates</m:Name></m:Header>'
               '<kf:DataSet><kf:Series SERIES_NAME="RIFSPFF_N.B" UNIT="Percent:_Per_Year" UNIT_MULT="1" FREQ="9"><frb:Annotations><common:Annotation>'
               '<common:AnnotationType>Long Description</common:AnnotationType><common:AnnotationText>Federal funds effective rate</common:AnnotationText></common:Annotation></frb:Annotations>'
               '<frb:Obs TIME_PERIOD="2026-12-08" OBS_VALUE="3.64"/><frb:Obs TIME_PERIOD="2026-12-09" OBS_VALUE="3.63"/><frb:Obs TIME_PERIOD="2026-12-10" OBS_VALUE="ND"/>'
               '<frb:Obs TIME_PERIOD="2026-12-11" OBS_VALUE="3.62"/></kf:Series></kf:DataSet></m:MessageGroup>')
        b = _io.BytesIO()
        with zipfile.ZipFile(b, "w") as z:
            z.writestr("H15_data.xml", xml)
        fs.o["data/warm/frbddp-full/H15.zip"] = b.getvalue()
        fs.o["data/warm/tic-full/mfhhis01.txt"] = ("\tMAJOR FOREIGN HOLDERS\r\n\tDec\tNov\tOct\tSep\tAug\tJul\r\nCountry\t2025\t2025\t2025\t2025\t2025\t2025\r\n\t---\t---\t---\r\n"
                                                   "Japan\t1185.5\t1202.7\t1200\t1\t2\t3\r\n\"China, Mainland\"\t684.4\t683.9\t687.7\t1\t2\t3\r\nGrand Total\t9000\t9001\t9002\t1\t2\t3\r\n").encode()
        fs.o["data/warm/dol-full/src/ar539.csv"] = ('"st","rptdate","c1","c2","c3","c8"\n"TX","2026-11-21",1,2026-11-14,100,900\n'
                                                    '"TX","2026-11-28",1,2026-11-21,110,910\n"TX","2026-12-05",1,2026-11-28,120,920\n').encode()
        fs.o["data/warm/banxico/core-series.json.gz"] = gz({"payload": {"bmx": {"series": [{"idSerie": "SF43718", "titulo": "Tipo de  cambio FIX", "datos": [
            {"fecha": "10/12/2026", "dato": "17.90"}, {"fecha": "11/12/2026", "dato": "17.95"}, {"fecha": "12/12/2026", "dato": "N/E"}, {"fecha": "13/12/2026", "dato": "18.00"}]}]}}})
        fs.o["data/cds-desk-history.json"] = json.dumps({"names": {"REPUBLIC OF TURKEY": {"points": [["2026-12-01", 250.0], ["2026-12-02", 251.0], ["2026-12-03", 249.5]]}},
                                                         "long": {"series": {"ECB_X": [["2026-12-01", 1]]}}}).encode()
        fs.o["data/cryptoquant-series.json"] = json.dumps({"series": {"btc_exchange_netflow": {"d": ["2026-12-01", "2026-12-02", "2026-12-03"], "v": [1.5, -2.0, 3.0]}}}).encode()
        E = engine(fs)
        import adapters as A
        sys.modules.pop("adapters", None)
        import adapters as A2
        for slug in ("bea", "fed-board", "tic", "dol", "banxico", "dtcc", "cryptoquant"):
            A.ADAPTERS[slug] = A2.ADAPTERS[slug]
        out = E.lambda_handler({"providers": ["bea", "fed-board", "tic", "dol", "banxico", "dtcc", "cryptoquant"]})
        self.assertEqual(sorted(out["built"]), ["banxico", "bea", "cryptoquant", "dol", "dtcc", "fed-board", "tic"], out)

        def rows(slug):
            return {r[0]: r for r in fs.j("data/library/x/%s/list.json.gz" % slug)["rows"]}
        bea = rows("bea")["lib:bea/T10101.A191RL.L1.Q"]
        self.assertEqual(bea[1], "Gross domestic product · Table 1.1.1")
        self.assertEqual(bea[5:8], ["2025-10-01", "2026-04-01", 3])
        fed = rows("fed-board")["lib:fed-board/RIFSPFF_N.B"]
        self.assertEqual(fed[1], "Federal funds effective rate")
        self.assertEqual(fed[3], "Percent Per Year")
        self.assertEqual(fed[7], 3)
        tic = rows("tic")
        self.assertIn("lib:tic/holders.Japan", tic)
        self.assertIn("lib:tic/holders.China-Mainland", tic)
        self.assertEqual(tic["lib:tic/holders.Japan"][5:8], ["2025-07-01", "2025-12-01", 6])
        dol = rows("dol")
        self.assertEqual(dol["lib:dol/ar539.TX.ic"][5:8], ["2026-11-21", "2026-12-05", 3])
        self.assertEqual(dol["lib:dol/ar539.TX.cw"][5:8], ["2026-11-14", "2026-11-28", 3])       # continued weeks dated to the week they cover
        bmx = rows("banxico")["lib:banxico/SF43718"]
        self.assertEqual((bmx[1], bmx[3], bmx[5], bmx[6], bmx[7]), ("Tipo de cambio FIX", "Pesos per US dollar", "2026-12-10", "2026-12-13", 3))
        self.assertEqual(list(rows("dtcc")), ["lib:dtcc/cds.REPUBLIC-OF-TURKEY"])                 # other providers' series in the same file are left out
        cq = list(rows("cryptoquant").values())[0]
        self.assertEqual(cq[1], "Bitcoin exchange netflow")
        sys.path.append(str(SYM))
        sys.modules.pop("provider_series", None)
        import provider_series as R

        def result(sid, prov, obs, name=None, unit=None, freq=None, source=None, extra=None):
            return {"id": sid, "provider": prov, "obs": obs, "name": name}
        self.assertEqual(R.fetch("lib:fed-board/RIFSPFF_N.B", fs, "b", result)["obs"][-1], ["2026-12-11", 3.62])
        self.assertEqual(R.fetch("lib:bea/T10101.A191RL.L1.Q", fs, "b", result)["obs"][-1], ["2026-04-01", 1003.5])

    def test_bcb(self):
        fs = FakeS3()
        fs.o["data/warm/bcb/catalog.json.gz"] = gz({"codes_listed": 2, "codes_held": 1, "codes": {
            "433": {"title": "433 - Índice nacional de preços ao consumidor-amplo (IPCA)", "groups": ["Preços"], "freq": "M"},
            "1": {"title": "1 - Dólar", "groups": []}}})
        fs.o["data/warm/bcb/_state.json"] = b"{}"
        fs.o["data/warm/bcb/series/177.json.gz"] = gz({"433": {"d": ["1980-01-01", "1980-02-01", "1980-03-01"], "v": [6.62, 4.62, 6.04]}})
        E = engine(fs)
        import adapters as A
        sys.modules.pop("adapters", None)
        import adapters as A2
        A.ADAPTERS["bcb"] = A2.ADAPTERS["bcb"]
        out = E.lambda_handler({"providers": ["bcb"]})
        self.assertEqual(out["built"], ["bcb"], out)
        r = {x[0]: x for x in fs.j("data/library/x/bcb/list.json.gz")["rows"]}
        row = r["lib:bcb/sgs.433"]
        self.assertEqual(row[1], "Índice nacional de preços ao consumidor-amplo (IPCA) (SGS 433)")
        self.assertEqual(row[5:8], ["1980-01-01", "1980-03-01", 3])

    def test_sec_midas(self):
        fs = FakeS3()
        fs.o["data/sec-midas-agg/series.json.gz"] = gz({"quarters": ["2026_q2", "2026_q3"], "series": [
            {"id": "all.cancel_to_trade", "name": "All securities: Cancel-to-trade ratio", "unit": "ratio", "freq": "D", "cat": "all",
             "cat_name": "Every security", "obs": [["2026-07-01", 16.8], ["2026-07-02", 10.0]]},
            {"id": "ex-nyse.littrades", "name": "NYSE: Lit trades", "unit": "trades", "freq": "D", "cat": "exchanges",
             "cat_name": "By exchange", "obs": [["2026-07-01", 150]]}]})
        E = engine(fs)
        import adapters as A
        sys.modules.pop("adapters", None)
        import adapters as A2
        A.ADAPTERS["sec-midas"] = A2.ADAPTERS["sec-midas"]
        out = E.lambda_handler({"providers": ["sec-midas"]})
        self.assertEqual(out["built"], ["sec-midas"], out)
        r = {x[0]: x for x in fs.j("data/library/x/sec-midas/list.json.gz")["rows"]}
        self.assertIn("lib:sec-midas/all.cancel_to_trade", r)
        self.assertNotIn("lib:sec-midas/ex-nyse.littrades", r)        # one point is not a series

    def test_finra(self):
        fs = FakeS3()
        fs.o["data/finra-agg/series.json.gz"] = gz({"datasets": {"regShoDaily": {"rows": 3}}, "series": [
            {"id": "regsho.all.short_share", "name": "Daily short sale volume (Reg SHO) - All: Short share of reported volume", "unit": "%",
             "freq": "D", "cat": "regsho", "cat_name": "Daily short sale volume (Reg SHO)", "obs": [["2026-08-03", 25.0], ["2026-08-04", 50.0]]}]})
        E = engine(fs)
        import adapters as A
        sys.modules.pop("adapters", None)
        import adapters as A2
        A.ADAPTERS["finra"] = A2.ADAPTERS["finra"]
        out = E.lambda_handler({"providers": ["finra"]})
        self.assertEqual(out["built"], ["finra"], out)
        r = {x[0]: x for x in fs.j("data/library/x/finra/list.json.gz")["rows"]}
        self.assertIn("lib:finra/regsho.all.short_share", r)

    def test_snb(self):
        fs = FakeS3()
        fs.o["data/warm/snb/catalog.json.gz"] = gz({"cubes_held": 1, "series_held": 2, "cubes": {
            "snbbipo": {"title": "SNB balance sheet", "topic": "SNB", "series": 2}, "empty": {"title": "x"}}})
        fs.o["data/warm/snb/cubes/snbbipo.json.gz"] = gz({"cube": "snbbipo", "title": "SNB balance sheet", "topic": "SNB", "series": [
            {"id": "snbbipo.GFG", "key": "EPB@SNB.snbbipo{GFG}", "name": "Assets - Gold holdings", "unit": "In CHF millions", "freq": "M",
             "d": ["1996-12-01", "1997-01-01"], "v": [11903.9, 11904.0]},
            {"id": "snbbipo.X", "key": "x", "name": "One point", "d": ["1997-01-01"], "v": [1]}]})
        E = engine(fs)
        import adapters as A
        sys.modules.pop("adapters", None)
        import adapters as A2
        A.ADAPTERS["snb"] = A2.ADAPTERS["snb"]
        out = E.lambda_handler({"providers": ["snb"]})
        self.assertEqual(out["built"], ["snb"], out)
        r = {x[0]: x for x in fs.j("data/library/x/snb/list.json.gz")["rows"]}
        self.assertIn("lib:snb/snbbipo.GFG", r)
        self.assertNotIn("lib:snb/snbbipo.X", r)

    def test_cmc(self):
        fs = FakeS3()
        quotes = [{"timestamp": "2013-%02d-%02dT00:00:00.000Z" % (1 + i // 28, 1 + i % 28), "btc_dominance": 90 + i * 0.1,
                   "quote": {"USD": {"total_market_cap": 1e9 + i, "total_volume_24h": 0, "percent_change": 3}}} for i in range(30)]
        fs.o["data/warm/provider-bank/cmc/global-metrics-historical/latest.json.gz"] = gz({"data": {"quotes": quotes}})
        fs.o["data/warm/provider-bank/cmc/global-metrics/daily/2026-12-12.json.gz"] = gz({"data": {"last_updated": "2026-12-12T21:50:00Z", "btc_dominance": 58.1,
                                                                                                   "quote": {"USD": {"total_market_cap": 3e12}}}})
        fs.o["data/warm/provider-bank/cmc/fear-and-greed-historical/daily/2026-12-12.json.gz"] = gz({"data": [
            {"timestamp": str(1765497600 - 86400 * i), "value": 40 + i} for i in range(25)]})
        E = engine(fs)
        import adapters as A
        sys.modules.pop("adapters", None)
        import adapters as A2
        A.ADAPTERS["cmc"] = A2.ADAPTERS["cmc"]
        out = E.lambda_handler({"providers": ["cmc"]})
        self.assertEqual(out["built"], ["cmc"], out)
        r = {x[0]: x for x in fs.j("data/library/x/cmc/list.json.gz")["rows"]}
        self.assertIn("lib:cmc/global.total_market_cap", r)
        self.assertIn("lib:cmc/global.btc_dominance", r)
        self.assertIn("lib:cmc/fear-greed.value", r)
        self.assertNotIn("lib:cmc/global.total_volume_24h", r)      # all zero
        self.assertNotIn("lib:cmc/global.percent_change", r)
        self.assertEqual(r["lib:cmc/global.btc_dominance"][6][:10], "2026-12-12")

    def test_series_doc_providers(self):
        fs = FakeS3()
        fs.o["data/warm/defillama/series.json.gz"] = gz({"source": "DefiLlama public API", "series": [
            {"id": "tvl.total", "name": "Total value locked in DeFi, all chains", "unit": "US dollars", "cat": "tvl", "cat_name": "Value locked (TVL)",
             "obs": [["2021-01-01", 1.0], ["2021-01-02", 2.0]]}]})
        E = engine(fs)
        import adapters as A
        sys.modules.pop("adapters", None)
        import adapters as A2
        A.ADAPTERS["defillama"] = A2.ADAPTERS["defillama"]
        out = E.lambda_handler({"providers": ["defillama"]})
        self.assertEqual(out["built"], ["defillama"], out)
        r = {x[0]: x for x in fs.j("data/library/x/defillama/list.json.gz")["rows"]}
        self.assertIn("lib:defillama/tvl.total", r)

    def test_boe_curves_and_iadb(self):
        sys.modules.pop("adapters", None)
        import adapters as A
        self.assertEqual(A._boe_day("02 Jan 1997"), "1997-01-02")
        self.assertEqual(A._boe_label(6, True), "6m")
        self.assertEqual(A._boe_label(10, False), "10y")
        rows = [["years:", 0.5, 1, 10], [35065.0, 5.1, 5.2, "#VALUE!"], [35066.0, 5.0, 5.3, 6.0], ["bad"]]
        months, mats, data = A.boe_curve_sheet(rows)
        self.assertFalse(months)
        self.assertEqual(mats, {1: 0.5, 2: 1, 3: 10})
        self.assertEqual(data["1996-01-01"], {1: 5.1, 2: 5.2})
        self.assertEqual(data["1996-01-02"][3], 6.0)
        fs = FakeS3()
        fs.o["data/warm/boe-full/iadb/IUDSOIA.csv.gz"] = gzip.compress(b"DATE,IUDSOIA\n02 Jan 1997,6.1\n03 Jan 1997,6.2\n")
        E = engine(fs)
        sys.modules.pop("adapters", None)
        import adapters as A2
        ctx = E.Ctx()
        res = A2.ADAPTERS["boe"]["build"](ctx)
        ext = res["ext"]
        self.assertEqual(ext[0]["id"], "boe:IUDSOIA")
        self.assertEqual((ext[0]["first"], ext[0]["last"], ext[0]["n"]), ("1997-01-02", "1997-01-03", 2))
        self.assertIn("SONIA", ext[0]["name"])

    def test_nyfed_markets(self):
        fs = FakeS3()
        H = "data/warm/nyfed-markets/"
        fs.o[H + "hist/rates_sofr.json.gz"] = gz({"payload": {"refRates": [
            {"effectiveDate": "2026-12-09", "percentRate": 4.1, "percentPercentile99": 4.3, "volumeInBillions": 3000},
            {"effectiveDate": "2026-12-10", "percentRate": 4.15, "percentPercentile99": 4.23, "volumeInBillions": 3303}]}})
        fs.o[H + "hist/repo_ops.json.gz"] = gz({"payload": {"repo": {"operations": [
            {"operationDate": "2026-12-10", "operationType": "Reverse Repo", "totalAmtAccepted": 2.0e9, "totalAmtSubmitted": 2.0e9},
            {"operationDate": "2026-12-11", "operationType": "Reverse Repo", "totalAmtAccepted": 1.0e9, "totalAmtSubmitted": 1.0e9}]}}})
        fs.o[H + "pd-all.csv.gz"] = gzip.compress(b'"As Of Date","Time Series","Value (millions)"\n"2026-12-02","PDFTD-CS","5"\n'
                                                  b'"2026-11-25","PDFTD-CS","4"\n"2026-11-25","PDOLD","*"\n')
        fs.o[H + "pd-catalog.json.gz"] = gz({"timeseries": [{"keyid": "PDFTD-CS", "description": "CORPORATE SECURITIES: FAILS TO DELIVER."}]})
        E = engine(fs)
        sys.modules.pop("adapters", None)
        import adapters as A2
        res = A2.ADAPTERS["nyfed"]["build"](E.Ctx())
        by = {x["id"]: x for x in res["series"]}
        self.assertEqual(by["rates.sofr.p99"]["obs"], [["2026-12-09", 4.3], ["2026-12-10", 4.23]])
        self.assertEqual(by["ops.rrp.accepted"]["obs"], [["2026-12-10", 2.0], ["2026-12-11", 1.0]])
        self.assertEqual(by["pd.PDFTD-CS"]["obs"], [["2026-11-25", 4.0], ["2026-12-02", 5.0]])
        self.assertEqual(by["pd.PDFTD-CS"]["cat"], "pd-fails")
        self.assertNotIn("pd.PDOLD", by)
        ext = {x["id"]: x for x in res["ext"]}
        self.assertEqual((ext["nyfed:sofr"]["first"], ext["nyfed:sofr"]["n"]), ("2026-12-09", 2))

    def test_regional_fed_banks(self):
        fs = FakeS3()
        fs.o["data/providers/fred/catalog-manifest.json"] = json.dumps({"n_pages": 1}).encode()
        fs.o["data/warm/fred-catalog/series-meta/page-0000.json"] = json.dumps({"rows": [
            {"id": "STICKCPIM159SFRBATL", "title": "Sticky Price Consumer Price Index", "units": "Percent", "freq": "M", "obs_start": "1968-01-01"},
            {"id": "GDPNOW", "title": "GDPNow", "units": "Percent", "freq": "Q", "obs_start": "2011-07-01"},
            {"id": "EXPINF10YR", "title": "10-Year Expected Inflation", "units": "Percent", "freq": "M", "obs_start": "1982-01-01"},
            {"id": "CFNAI", "title": "Chicago Fed National Activity Index", "units": "Index", "freq": "M", "obs_start": "1967-03-01"},
            {"id": "UNRATE", "title": "Unemployment Rate", "units": "Percent", "freq": "M", "obs_start": "1948-01-01"}]}).encode()
        fs.o["data/library/_reviewed.json.gz"] = gz({"lists": {"regionalfed": {"rows": [
            ["regionalfed:cleveland-mcpi-monthly:MCPI", "Median CPI", "s", "Percent", "M", None, None, None, "cleveland-mcpi-monthly",
             "Federal Reserve Bank of Cleveland · cleveland-mcpi-monthly"]]}}})
        fs.o["data/warm/fred-canary/atlanta_gdpnow.csv.gz"] = gzip.compress(b"observation_date,GDPNOW\n2026-04-01,1.5\n2026-07-01,2.1\n2026-10-01,3.0\n")
        E = engine(fs)
        sys.modules.pop("adapters", None)
        import adapters as A2
        ctx = E.Ctx()
        cle = A2.ADAPTERS["clevelandfed"]["build"](ctx)
        ids = {x["id"]: x for x in cle["ext"]}
        self.assertEqual(set(ids), {"fred:EXPINF10YR", "regionalfed:cleveland-mcpi-monthly:MCPI"})
        self.assertEqual(ids["fred:EXPINF10YR"]["cat"], "prices")
        self.assertEqual(cle["series"], [])
        atl = A2.ADAPTERS["atlantafed"]["build"](ctx)
        self.assertEqual({x["id"] for x in atl["ext"]}, {"fred:STICKCPIM159SFRBATL", "fred:GDPNOW"})
        self.assertTrue(atl["series"] and atl["series"][0]["obs"][-1] == ["2026-10-01", 3.0])
        allr = A2.ADAPTERS["regionalfed"]["build"](ctx)
        ids = {x["id"]: x for x in allr["ext"]}
        self.assertNotIn("fred:UNRATE", ids)
        self.assertEqual(ids["fred:CFNAI"]["cat"], "chicago-activity")
        self.assertEqual(ids["fred:CFNAI"]["cat_name"], "Chicago Fed: Activity and nowcasts")
        self.assertEqual(len(ids), 5)
        for a in ("clevelandfed", "atlantafed", "chicagofed", "regionalfed"):
            self.assertTrue(A2.ADAPTERS[a]["name"])

    def test_cftc_cot(self):
        fs = FakeS3()
        hdr = "id,report_date_as_yyyy_mm_dd,cftc_contract_market_code,market_and_exchange_names,commodity_group_name,open_interest_all," \
              "m_money_positions_long_all,m_money_positions_short_all,m_money_positions_spread,swap_positions_long_all,swap__positions_short_all\n"
        body = hdr + "1,2026-12-01T00:00:00.000,067651,WTI-PHYSICAL - NYMEX,NATURAL RESOURCES,100,30,10,5,7,9\n" \
                     "2,2026-12-08T00:00:00.000,067651,WTI-PHYSICAL - NYMEX,NATURAL RESOURCES,110,25,20,6,8,8\n"
        fs.o["data/warm/cftc/history/disagg/2026.csv.gz"] = gzip.compress(body.encode())
        E = engine(fs)
        sys.modules.pop("adapters", None)
        import adapters as A2
        res = A2.ADAPTERS["cftc"]["build"](E.Ctx())
        by = {x["id"]: x for x in res["series"]}
        self.assertEqual(by["disagg.067651.mm.net"]["obs"], [["2026-12-01", 20.0], ["2026-12-08", 5.0]])
        self.assertEqual(by["disagg.067651.swap.short"]["obs"], [["2026-12-01", 9.0], ["2026-12-08", 8.0]])
        self.assertEqual(by["disagg.067651.oi"]["cat_name"], "Disaggregated, futures only: Natural Resources")
        self.assertNotIn("disagg.067651.prod.long", by)

    def test_census_tables(self):
        sys.modules.pop("adapters", None)
        import adapters as A
        rows = [["GOVTYPE", "AGG_DESC", "STATE", "GEO_ID", "AMOUNT", "AMOUNT_CV", "time"],
                ["001", "LF0001", None, "0100000US", "100", "0.1", "2017"], ["001", "LF0001", None, "0100000US", "110", "0.1", "2018"],
                ["001", "LF0002", None, "0100000US", "5", "0.2", "2017"], ["001", "LF0002", None, "0100000US", "6", "0.2", "2018"],
                ["002", "LF0001", None, "0100000US", "50", "0.1", "2017"], ["002", "LF0001", None, "0100000US", "55", "0.1", "2018"],
                ["002", "LF0009", None, "0100000US", "7", "0.1", "2018"]]
        var = {"AMOUNT": {"label": "Amount!!Thousands of dollars"}, "AGG_DESC": {"label": "Item", "values": {"LF0001": "Total revenue"}},
               "GOVTYPE": {"label": "Type", "values": {"001": "State and local", "002": "State"}}}
        out = A.census_table(rows, "govslocalfin", "State and Local Government Finances", "govslocalfin", var)
        by = {s["id"]: s for s in out}
        self.assertEqual(sorted(by), ["govslocalfin.001.LF0001.AMOUNT", "govslocalfin.001.LF0002.AMOUNT", "govslocalfin.002.LF0001.AMOUNT"])
        s = by["govslocalfin.002.LF0001.AMOUNT"]
        self.assertEqual(s["obs"], [["2017-01-01", 50.0], ["2018-01-01", 55.0]])
        self.assertTrue(s["name"].startswith("Amount Thousands of dollars: State · Total revenue · State and Local"), s["name"])
        self.assertEqual(by["govslocalfin.001.LF0002.AMOUNT"]["name"].split(" · ")[1], "LF0002")     # a code without a label stays a code
        self.assertEqual(A.census_table([["X", "time"], ["1", "2020"], ["2", "2020"]], "one", "One year", "x"), [])     # one year: no series

    def test_spreadsheet_providers(self):
        import io as _io
        import zipfile
        fs = FakeS3()
        P = "data/warm/nyfed-research/"
        fs.o[P + "sce/medialibrary_interactives_sce_sce_downloads_data_frbny-sce-data.xlsx"] = xlsx({
            "Disclaimer": [["(c) Federal Reserve Bank of New York"]],
            "Inflation expectations": [["Source:  Survey of Consumer Expectations"], ["Inflation expectations"], [],
                                       [None, "Median one-year ahead expected inflation rate", "Median three-year ahead expected inflation rate"],
                                       [201306.0, 3.09, 3.41], [201307.0, 3.16, 3.31], [201308.0, 3.2, 3.3], [201309.0, 3.1, 3.2]],
            "Credit availability": [["Source:  Survey of Consumer Expectations"], ["Change in credit availability"],
                                    [None, "Year ago", None, "Year ahead"], [None, "Much harder", "Somewhat harder", "Much harder"],
                                    [201306.0, 13.1, 29.4, 12.3], [201307.0, 11.5, 34.6, 7.2], [201308.0, 12.0, 30.0, 8.0], [201309.0, 12.5, 31.0, 9.0]]})
        fs.o[P + "hhdc/medialibrary_interactives_householdcredit_data_xls_hhd_c_report_2026q1.xlsx"] = xlsx({
            "Page 3 Data": [["Total Debt Balance and Its Composition"], ["Trillions of $"], [None, "Mortgage", "Total"],
                            ["25:Q4", 12.0, 18.0], ["26:Q1", 12.1, 18.1], ["26:Q2", 99.0, 99.0], ["26:Q3", 99.0, 99.0]]})
        fs.o[P + "hhdc/medialibrary_interactives_householdcredit_data_xls_hhd_c_report_2026q2.xlsx"] = xlsx({
            "Page 3 Data": [["Total Debt Balance and Its Composition"], ["Trillions of $"], [None, "Mortgage", "Total"],
                            ["25:Q4", 12.0, 18.0], ["26:Q1", 12.1, 18.1], ["26:Q2", 13.117, 18.8], ["26:Q3", 13.2, 18.9]],
            "Page 33 Data": [["Composition by state"], [None, "Mortgage", "Auto"], ["AZ", 53.4, 6.0], ["CA", 68.7, 5.3], ["FL", 42.4, 6.7], ["IL", 36.9, 5.1]]})
        fs.o[P + "hhdc/medialibrary_interactives_householdcredit_data_xls_student-loan-by-state.xlsx"] = xlsx({
            "average borrower bal by state": [["Table 2. average student debt balance"], [], ["state/area", 2016.0, 2017.0, 2018.0, 2019.0, "2020 (June)", 2020.0, 2021.0],
                                              ["Alaska", 27700.0, 28200.0, 31000.0, 32400.0, 33000.0, 33500.0, 33900.0],
                                              ["Alabama", 30500.0, 31800.0, 33800.0, 35600.0, 36800.0, 37100.0, 37500.0]]})
        fs.o[P + "haircuts/tri-party-repo_preNov25_history.xlsx"] = xlsx({
            "gcf_repo_total": [[], [None, None, None, "NEW YORK FED  ECONOMIC RESEARCH"], [], ["date", "collateral_type", "value"],
                               [20110510.0, "Gross Securities", 801.66], [20110510.0, "Net Cash Borrowed", 131.4],
                               [20110610.0, "Gross Securities", 802.0], [20110610.0, "Net Cash Borrowed", 132.0],
                               [20110711.0, "Gross Securities", 803.0], [20110711.0, "Net Cash Borrowed", 133.0]]})
        fs.o[P + "haircuts/tri-party-repo_data_current.xlsx"] = xlsx({
            "gcf_repo_total": [[], ["date", "collateral_type", "value"], [20241210.0, "Gross Securities", 900.0], [20241210.0, "Net Cash Borrowed", 366.4],
                               [20250110.0, "Gross Securities", 901.0], [20250110.0, "Net Cash Borrowed", 367.0],
                               [20250210.0, "Gross Securities", 902.0], [20250210.0, "Net Cash Borrowed", 368.0],
                               [20250310.0, "Gross Securities", 903.0], [20250310.0, "Net Cash Borrowed", 369.0]]})
        fs.o[P + "dfa/tsy_data_2024_q2.xls"] = b"\xd0\xcf\x11\xe0not read"
        fs.o[P + "sce/frbny-sce-public-microdata-latest.xlsx"] = b"PK not read"

        def eiopa_zip(day, eur10, us10, va):
            rows = [[], [None, "Main menu", "Euro", "United States"], [None, None, "EUR_%s_SW" % day, "USD_%s_SW" % day],
                    [None, "UFR", 3.3, 3.3]]
            spots = [[None, float(m), 0.02, 0.04] for m in range(1, 11)]
            spots[9] = [None, 10.0, eur10, us10]
            no_va = rows + [[None, "VA"]] + spots
            with_va = rows + [[None, "VA", va, 0.0]] + spots
            b = _io.BytesIO()
            with zipfile.ZipFile(b, "w") as z:
                z.writestr("EIOPA_RFR_%s_Term_Structures.xlsx" % day, xlsx({"Main_Menu": [[day]], "RFR_spot_no_VA": no_va, "RFR_spot_with_VA": with_va}))
                z.writestr("EIOPA_RFR_%s_PD_Cod.xlsx" % day, b"skip")
            return b.getvalue()
        fs.o["data/warm/eiopa/hist/a_en?filename=EIOPA_RFR_20260731.zip"] = eiopa_zip("20260731", 0.0285, 0.041, 14.0)
        fs.o["data/warm/eiopa/hist/b_en?filename=EIOPA_RFR_20260831.zip"] = eiopa_zip("20260831", 0.0290, 0.042, 15.0)
        fs.o["data/warm/eiopa/hist/c_en?filename=EIOPA_FSR_RFR_20260831.zip"] = eiopa_zip("20260815", 9.0, 9.0, 99.0)
        fs.o["data/warm/eiopa/rfr-latest.zip.gz"] = gzip.compress(eiopa_zip("20260930", 0.0295, 0.043, 16.0))
        E = engine(fs)
        import adapters as A
        sys.modules.pop("adapters", None)
        import adapters as A2
        for slug in ("nyfed-research", "eiopa"):
            A.ADAPTERS[slug] = A2.ADAPTERS[slug]
        out = E.lambda_handler({"providers": ["nyfed-research", "eiopa"], "no_chain": True})
        self.assertEqual(sorted(out["built"]), ["eiopa", "nyfed-research"], out)

        def rows(slug):
            return {r[0]: r for r in fs.j("data/library/x/%s/list.json.gz" % slug)["rows"]}
        ny = rows("nyfed-research")
        sce = ny["lib:nyfed-research/sce.Inflation-expectations.Median-one-year-ahead-expected-inflation-rate"]
        self.assertEqual(sce[5:8], ["2013-06-01", "2013-09-01", 4])
        self.assertIn("lib:nyfed-research/sce.Credit-availability.Change-in-credit-availability.Year-ahead.Much-harder", ny)
        hhd = ny["lib:nyfed-research/household-debt.Page-3-Data.Total-Debt-Balance-and-Its-Composition.Mortgage"]
        self.assertEqual((hhd[3], hhd[6], hhd[7]), ("Trillions of $", "2026-07-01", 4))     # the newest quarterly report only
        self.assertFalse([k for k in ny if "Page-33" in k])                                       # one-quarter snapshots are not series
        tri = ny["lib:nyfed-research/tri-party-repo.gcf-repo-total.Net-Cash-Borrowed.value"]
        self.assertEqual((tri[5], tri[6], tri[7]), ("2011-05-10", "2025-03-10", 7))            # history file and current file joined
        st = ny["lib:nyfed-research/student-loans.average-borrower-bal-by-state.Table-2-average-student-debt-balance.Alaska"]
        self.assertEqual(st[5], "2016-01-01")
        self.assertFalse([k for k in ny if "tsy" in k or "microdata" in k])
        cats = {c["name"] for c in json.loads(fs.o["data/library/x/index.json"])["providers"]["nyfed-research"]["categories"]}
        self.assertIn("Consumer expectations · Inflation expectations", cats)
        eio = rows("eiopa")
        us = eio["lib:eiopa/rfr.USD.10y"]
        self.assertEqual((us[1], us[3], us[5], us[6], us[7]), ("United States risk-free rate, 10-year spot (no volatility adjustment)", "Percent", "2026-07-31", "2026-09-30", 3))
        self.assertEqual(eio["lib:eiopa/va.EUR"][7], 3)
        sys.path.append(str(SYM))
        sys.modules.pop("provider_series", None)
        import provider_series as R

        def result(sid, prov, obs, name=None, unit=None, freq=None, source=None, extra=None):
            return {"id": sid, "provider": prov, "obs": obs, "name": name}
        self.assertEqual(R.fetch("lib:eiopa/rfr.USD.10y", fs, "b", result)["obs"], [["2026-07-31", 4.1], ["2026-08-31", 4.2], ["2026-09-30", 4.3]])
        self.assertEqual(R.fetch("lib:eiopa/va.EUR", fs, "b", result)["obs"][-1], ["2026-09-30", 16.0])

    def test_list_series_let_go_as_written(self):
        # 1.3.0: a list of series is drained as each becomes text (objects and text were both held whole: 3743 MB for snb)
        fs = FakeS3()
        E = engine(fs)
        lst = [{"id": "a%d" % i, "name": "A %d" % i, "freq": "D", "obs": [["2026-01-01", i], ["2026-01-02", i + 1]]} for i in range(5)]
        built = {"series": lst}
        rows, n, cats = E.write_provider("demo", built)
        self.assertEqual([r[0] for r in rows], ["lib:demo/a%d" % i for i in range(5)])
        self.assertEqual(lst, [])
        self.assertNotIn("series", built)

    def test_continues_when_time_runs_short(self):
        fs = FakeS3()
        files(fs)
        E = engine(fs)
        del CHAINS[:]
        E.left = lambda: 10
        out = E.lambda_handler({})
        self.assertTrue(out["pending"], out)
        self.assertEqual(CHAINS, [{"continued": True}])
        self.assertEqual(json.loads(fs.o["data/warm/provider-series/_state.json"]).get("lease_until"), 0)
        del CHAINS[:]
        E.lambda_handler({"no_chain": True})
        self.assertEqual(CHAINS, [])


if __name__ == "__main__":
    unittest.main(verbosity=1)
