"""justhodl-data-library: providers, categories, ordering and shard files on a recorded slice of the symbol directory.

The fixture is 2,677 documents taken from the symbol directory as it stood on 2026-12-12 (every provider's hub record,
the 40 most used documents of each provider and a random sample of the rest), the provider catalogue of that day and
the Eurostat series counts for the sampled datasets.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
import lambda_function as E  # noqa: E402
import lib_core as L  # noqa: E402

NOW = datetime(2026, 12, 12, 6, 30, tzinfo=timezone.utc)
FX = json.loads(gzip.decompress((HERE / "fixtures" / "library_20261212.json.gz").read_bytes()))
INDEX, FILES = E.run(now=NOW, dry=True, inputs=FX, log=lambda *a: None)


class Library(unittest.TestCase):
    def test_every_provider_listed(self):
        slugs = {p["slug"] for p in INDEX["providers"]}
        for s in ("fred", "ecb", "eurostat", "bls", "boj", "oecd", "imf", "bis", "worldbank", "statcan", "census",
                  "treasury", "boe", "nyfed", "instrument", "eia", "cftc", "gdelt"):
            self.assertIn(s, slugs)
        for p in FX["catalog"]["providers"]:
            self.assertIn(p["slug"], slugs)
        self.assertGreaterEqual(INDEX["totals"]["providers"], 110)

    def test_every_row_in_exactly_one_shard(self):
        ids = []
        for k, doc in FILES.items():
            if k.count("/") == 5:
                ids.extend(r[0] for r in doc["rows"])
        expected = {d[0] for d in FX["docs"] if not d[0].startswith("provider:")} | {"SPY"}
        expected |= {r[0] for rows in FX["reviewed"].values() for r in rows}
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(set(ids), expected)

    def test_heads_match_shards(self):
        for slug in ("fred", "ecb", "bls"):
            head = FILES["data/library/p/%s.json" % slug]
            for c in head["categories"]:
                n = sum(len(FILES["data/library/p/%s/%s/%d.json" % (slug, c["id"], p)]["rows"]) for p in range(c["pages"]))
                self.assertEqual(n, c["n"])

    def test_sp500_first(self):
        self.assertEqual(FILES["data/library/p/fred.json"]["featured"][0][0], "fred:SP500")
        inst = FILES["data/library/p/instrument.json"]
        self.assertEqual(inst["featured"][0][0], "SPY")
        lead = [r[0] for r in inst["featured"][1:6]]
        self.assertEqual(lead[0], "AAPL")

    def test_fred_categories(self):
        r = lambda t, key=None: L.fred_category(["fred:X", "fred", t, "series", 0, None, None, None, None, key, None, None])  # noqa: E731
        self.assertEqual(r("Personal Income in Hodgeman County, KS"), "regional")
        self.assertEqual(r("Value of Exports to Iraq from Oklahoma"), "regional")
        self.assertEqual(r("Orders: Manufacturing: Total Orders: Volume for Germany"), "intl")
        self.assertEqual(r("Producer Price Index by Commodity: Crushed Limestone"), "prices")
        self.assertEqual(r("anything", "Interest_Rates"), "rates")
        cats = [c["id"] for c in FILES["data/library/p/fred.json"]["categories"]]
        self.assertEqual(cats[0], "prices")
        self.assertEqual(cats[-1], "other")

    def test_ecb_names_and_copies_last(self):
        head = FILES["data/library/p/ecb.json"]
        self.assertEqual(head["categories"][-1]["id"] in ("copies", "other"), True)
        self.assertEqual(L.ecb_category("ECB.DISS:EXR_PUB"), "copies")
        self.assertEqual(L.ecb_category("EXR"), "exr")
        rows = FILES["data/library/p/ecb/exr/0.json"]["rows"]
        exr = [r for r in rows if r[0] == "ecb:EXR"][0]
        self.assertEqual(exr[1], "Exchange Rates")
        self.assertEqual(exr[7], 4000)

    def test_reviewed_rows_join(self):
        imf = FILES["data/library/p/imf.json"]
        self.assertTrue(any(c["id"] == "flow-ls" for c in imf["categories"]))

    def test_built_x_rows_and_fred_titles(self):
        store = {"data/library/x/index.json": {"providers": {"fhfa-hpi": {"status": "built"}, "te-mirror": {"status": "built"}, "gone": {"status": "error"}}},
                 "data/library/x/fhfa-hpi/list.json.gz": {"rows": [["lib:fhfa-hpi/US_SA", "US HPI", "s", "index", "monthly", "1991-01-31", "2026-09-30", 429, "national", "National"]]},
                 "data/library/x/te-mirror/list.json.gz": {"rows": [["fred:DGS10", "DGS10", "s", None, None, None, None, None, "fred-copies", "Kept copies of FRED series"]]}}
        old = E.get_json
        E.get_json = lambda s3, key: store.get(key)
        try:
            docs = [["fred:DGS10", "fred", "10-Year Treasury Constant Maturity Rate", "series"] + [None] * 8]
            got = E.built_x(None, lambda *a: None, docs)
        finally:
            E.get_json = old
        self.assertEqual(sorted(got), ["fhfa-hpi", "te-mirror"])
        self.assertEqual(got["te-mirror"][0][1], "10-Year Treasury Constant Maturity Rate")
        idx, prov = L.build([], {"providers": []}, {}, got, {})
        self.assertEqual(prov["fhfa-hpi"]["head"]["level"], "series")
        self.assertEqual(prov["fhfa-hpi"]["head"]["categories"][0]["name"], "National")

    def test_eia_rows_categories_and_pins(self):
        leaves = {"/petroleum/pri/spt": {"rank": 0, "category": "petroleum/pri", "category_name": "Petroleum · prices"},
                  "/aeo/2026": {"rank": 29, "category": "aeo/2026", "category_name": "Annual Energy Outlook 2026"}}
        lists = {"/aeo/2026": [["eia:aeo/2026:x", "Projection", "s", None, "A", "2024-01-01", "2050-01-01", 27]],
                 "/petroleum/pri/spt": [["eia:OLD", "A discontinued price", "s", "$/BBL", "W", "1990-01-01", "2001-01-01", 5],
                                        ["eia:RWTC", "WTI spot", "s", "$/BBL", "W", "1986-01-03", "2026-10-16", 2000]]}
        rows = L.eia_rows(leaves, lists)
        self.assertEqual([r[0] for r in rows], ["eia:RWTC", "eia:OLD", "eia:aeo/2026:x"])
        self.assertEqual(rows[0][8:], ["petroleum-pri", "Petroleum · prices"])
        index, providers = L.build([], {"providers": []}, {"priority": {"eia": ["petroleum-pri", "aeo-2026"]}}, {"eia": rows}, {})
        head = providers["eia"]["head"]
        self.assertEqual(head["level"], "series")
        self.assertEqual(head["series"], 3)
        self.assertEqual([c["id"] for c in head["categories"]], ["petroleum-pri", "aeo-2026"])
        self.assertEqual(head["featured"][0][0], "eia:RWTC")

    def test_shard_size(self):
        self.assertTrue(all(len(doc["rows"]) <= L.SHARD for k, doc in FILES.items() if k.count("/") == 5))
        docs = L.shard_docs("x", "c", [[str(i)] for i in range(2500)])
        self.assertEqual([len(d["rows"]) for _, d in docs], [1000, 1000, 500])
        self.assertEqual(docs[0][1]["pages"], 3)

    def test_eurostat_toc(self):
        text = 'title\tcode\ttype\n"Database by themes"\t"data"\t"folder"\n"    Economy and finance"\t"economy"\t"folder"\n' \
               '"        National accounts"\t"na10"\t"folder"\n"            GDP and main components"\t"NAMQ_10_GDP"\t"dataset"\n' \
               '"Tables by themes"\t"t"\t"folder"\n"    Population"\t"pop"\t"folder"\n"        Pop"\t"TPS00001"\t"table"\n'
        toc = E.parse_eurostat_toc(text)
        self.assertEqual(toc, {"NAMQ_10_GDP": "Economy and finance", "TPS00001": "Population"})

    def test_rows_are_safe_kinds(self):
        for k, doc in FILES.items():
            if k.count("/") == 5:
                self.assertTrue(all(r[2] in ("s", "d", "i") for r in doc["rows"]))

    def test_hub_providers_have_files_level(self):
        self.assertEqual(FILES["data/library/p/gdelt.json"]["level"], "files")
        self.assertEqual(FILES["data/library/p/fred.json"]["level"], "series")
        self.assertEqual(FILES["data/library/p/eurostat.json"]["level"], "datasets")



class KeepReviewed(unittest.TestCase):
    """A reviewed directory the proxy could not answer keeps its last full list (2026-12-13: CFTC went to 0 on a 429)."""
    def test_keep_and_restore(self):
        store = {}

        class S3:
            def get_object(self, Bucket, Key):
                if Key not in store:
                    raise KeyError(Key)
                return {"Body": __import__("io").BytesIO(store[Key])}

            def put_object(self, Bucket, Key, Body, **kw):
                store[Key] = Body
        s3, rows = S3(), [["cftc:a|1|x", "A", "s", None, "W", None, None, None, "c", "C"]]
        rv, rc = E.keep_reviewed(s3, {"cftc": list(rows)}, {"cftc": {"rows": 1, "total": 1, "complete": True}}, NOW, lambda *a: None)
        self.assertIn(E.REVIEWED_KEEP, store)
        self.assertEqual(rv["cftc"], rows)
        rv, rc = E.keep_reviewed(s3, {"cftc": []}, {"cftc": {"rows": 0, "total": None, "complete": False}}, NOW, lambda *a: None)
        self.assertEqual(rv["cftc"], rows)
        self.assertEqual(rc["cftc"]["kept_from"], NOW.isoformat(timespec="seconds"))
        self.assertEqual(rc["cftc"]["live_rows"], 0)

if __name__ == "__main__":
    unittest.main(verbosity=2)
