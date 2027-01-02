"""justhodl-search-library: index files, ranking, category letters and generations on a small made-up library.

The library here is a test shape only (a few providers and rows); it is never published. The real run reads
data/library/ from S3.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import os
import re
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
import headlines as H  # noqa: E402
import lambda_function as E  # noqa: E402
import search_core as C  # noqa: E402


def lib_fixture(extra_fred=0):
    rows = {
        ("instrument", "stocks", 0): [["SPY", "SPDR S&P 500 ETF", "i", None, "D", None, None, None],
                                      ["AAPL", "Apple Inc", "i", None, "D", None, None, None],
                                      ["AAPU", "Direxion Daily AAPL Bull 2X ETF", "i", None, "D", None, None, None]],
        ("fred", "rates", 0): [["fred:DGS10", "Market Yield on U.S. Treasury Securities at 10-Year", "s", "%", "D", "1962-01-02", "2026-12-11", 16000],
                               ["fred:UNRATE", "Unemployment Rate", "s", "%", "M", "1948-01-01", "2026-11-01", 935],
                               ["fred:DEXUSEU", "U.S. Dollars to Euro Spot Exchange Rate", "s", "USD", "D", "1999-01-04", "2026-12-05", 7000]]
        + [["fred:X%d" % k, "Filler series %d unemployment" % k, "s", None, "M", None, None, None] for k in range(extra_fred)],
        ("coinmetrics", "btc", 0): [["lib:coinmetrics/btc.PriceUSD", "Bitcoin - Price, USD", "s", "USD", "D", "2010-07-18", "2026-12-13", 5000]],
        ("tv", "etf", 0): [["NASDAQ:QQQ", "Invesco QQQ Trust", "i", None, None, None, None, None],
                           ["NASDAQ:AAPL", "Apple Inc", "i", None, None, None, None, None],
                           ["ECONOMICS:USCPI", "US CPI", "s", None, None, None, None, None]],
        ("ecb", "datasets", 0): [["ecb:EXR", "Exchange Rates", "d", None, None, None, None, 4000]],
    }
    provs = {}
    for (slug, cat, n), r in rows.items():
        provs.setdefault(slug, {}).setdefault(cat, 0)
        provs[slug][cat] = max(provs[slug][cat], n + 1)
    index = {"generated_at": "2026-12-14T06:40:00+00:00",
             "providers": [{"slug": s, "name": s.upper(), "group": "x"} for s in provs]}

    def read_page(slug, cat, n):
        if cat is None:
            return {"categories": [{"id": c, "pages": k} for c, k in provs[slug].items()]}
        return rows.get((slug, cat, n), [])
    return index, read_page, rows, provs


HEADS = [h for h in H.HEADLINES if h["id"] in ("^GSPC", "^TNX", "fred:UNRATE", "fred:DEXUSEU", "fred:CPIAUCSL", "BTC-USD", "GC=F")]


def dec(s):
    out, prev = [], -1
    for m in re.finditer(r"(\d+)([a-z])", s):
        prev += int(m.group(1)) + 1
        out.append((prev, m.group(2)))
    return out


class Index:
    """The same lookup the page does (jh-search-lib.js), over the built files."""

    def __init__(self, files, split):
        self.f, self.split = files, set(split)

    def term(self, q):
        if len(q) < 3:
            return dict(dec(self.f.get("top/%s.json" % q[0], {}).get(q, "")))
        k = q[:C.KEY]
        while k in self.split and len(q) > len(k):
            k = q[:len(k) + 1]
        sh = self.f.get("t/%s.json" % k, {})
        res = {}
        for t, v in sh.items():
            if t.startswith(q):
                res.update(dec(self.f["b/%s.json" % t] if v == 1 else v))
        return res

    def search(self, q, cat=None):
        sets = None
        for t in C.tokens(q):
            d = self.term(t)
            sets = d if sets is None else {n: c for n, c in sets.items() if n in d}
        hits = sorted((sets or {}).items())
        if cat:
            hits = [h for h in hits if h[1] == cat]
        return [self.doc(n) for n, _ in hits]

    def doc(self, n):
        ch = self.f["d/%d.json" % (n // C.CHUNK)]
        return ch["r"][n - ch["b"]]


class Build(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        index, rp, cls.rows, _ = lib_fixture()
        cls.docs, cls.skipped = C.collect(index, rp, HEADS)
        cls.files, cls.stats, cls.split = C.build(cls.docs)
        cls.ix = Index(cls.files, cls.split)

    def test_headlines_first_and_kept_only_when_library_has_them(self):
        ids = [d[1] for d in self.docs]
        self.assertEqual(ids[0], "^GSPC")
        self.assertIn("fred:UNRATE", ids[:len(HEADS)])
        self.assertNotIn("fred:CPIAUCSL", ids)                 # not in this library: left out
        self.assertIn("fred:CPIAUCSL", self.skipped["headline_not_in_library"])
        self.assertEqual(ids.count("fred:UNRATE"), 1)          # library row merged into the headline

    def test_headline_takes_library_dates(self):
        d = next(d for d in self.docs if d[1] == "fred:UNRATE")
        self.assertIn("2026-11-01", d[5])

    def test_tv_rows(self):
        ids = [d[1] for d in self.docs]
        self.assertIn("QQQ", ids)                              # exchange id becomes the chartable ticker
        self.assertEqual(ids.count("AAPL"), 1)                 # already an instrument
        self.assertNotIn("ECONOMICS:USCPI", ids)               # not chartable: left out
        self.assertEqual(self.skipped["tv_not_chartable"], 1)

    def test_categories(self):
        cat = {d[1]: d[3] for d in self.docs}
        self.assertEqual(cat["^GSPC"], "i")
        self.assertEqual(cat["^TNX"], "b")
        self.assertEqual(cat["fred:DGS10"], "b")
        self.assertEqual(cat["fred:DEXUSEU"], "x")
        self.assertEqual(cat["lib:coinmetrics/btc.PriceUSD"], "c")
        self.assertEqual(cat["ecb:EXR"], "d")
        self.assertEqual(cat["AAPU"], "s")
        self.assertEqual(cat["QQQ"], "f")

    def test_searches(self):
        self.assertEqual(self.ix.search("us10y")[0][0], "^TNX")
        self.assertEqual(self.ix.search("spx")[0][0], "^GSPC")
        self.assertEqual(self.ix.search("unemployment rate")[0][0], "fred:UNRATE")
        self.assertEqual(self.ix.search("eurusd")[0][0], "fred:DEXUSEU")
        self.assertEqual(self.ix.search("gold")[0][0], "GC=F")
        self.assertEqual(self.ix.search("bitcoin")[0][0], "BTC-USD")
        self.assertEqual(self.ix.search("aap")[0][0], "AAPL")
        self.assertEqual([r[0] for r in self.ix.search("bitcoin", "c")][:2], ["BTC-USD", "lib:coinmetrics/btc.PriceUSD"])
        self.assertEqual(self.ix.search("a", "d")[0][0] if self.ix.search("a", "d") else None, None)
        self.assertEqual(self.ix.search("exchange", "d")[0][0], "ecb:EXR")

    def test_files_and_manifest_counts(self):
        self.assertEqual(self.stats["docs"], len(self.docs))
        self.assertEqual(sum(self.stats["categories"].values()), len(self.docs))
        for k in self.files:
            self.assertRegex(k, r"^(d/\d+|t/[0-9a-z]+|b/[0-9a-z]+|top/[~0-9a-z])\.json$")
        self.assertEqual(set(self.files["top/~.json"]), {"~" + c for c, _ in C.CATS})
        top = dec(self.files["top/~.json"]["~c"])
        self.assertTrue(top and all(c == "c" for _, c in top))

    def test_big_tokens_and_split_shards(self):
        old_big, old_max = C.BIG, C.SHARD_MAX
        try:
            C.BIG, C.SHARD_MAX = 5, 60
            index, rp, _, _ = lib_fixture(extra_fred=60)
            docs, _ = C.collect(index, rp, HEADS)
            files, stats, split = C.build(docs)
            self.assertGreater(stats["big_tokens"], 0)
            self.assertTrue(split)
            ix = Index(files, split)
            hits = ix.search("unemployment")
            self.assertEqual(hits[0][0], "fred:UNRATE")
            self.assertEqual(len(hits), 61)
            self.assertEqual(len(ix.search("filler series 59")), 1)
        finally:
            C.BIG, C.SHARD_MAX = old_big, old_max

    def test_no_values_in_index(self):
        # the index says where a series lives; it never carries an observation
        for k, v in self.files.items():
            if k.startswith("d/"):
                for r in v["r"]:
                    self.assertEqual(len(r), 5)

    def test_headlines_well_formed(self):
        ids = [h["id"] for h in H.HEADLINES]
        self.assertEqual(len(ids), len(set(ids)))
        cats = {c for c, _ in C.CATS}
        for h in H.HEADLINES:
            self.assertIn(h["cat"], cats)
            self.assertTrue(h.get("check") or h.get("lib") or h.get("std") or h["cat"] == "c", h["id"])
        self.assertEqual(len([h for h in H.HEADLINES if h["cat"] == "c" and not h.get("std")]), len(H.CRYPTO_TAPE))

    def test_standard_names_lead_and_find_us10y(self):
        self.assertGreater(len(H.STANDARD), 700)
        self.assertEqual(H.HEADLINES[0]["id"], "SPX")                    # the S&P 500 first
        us = [h for h in H.STANDARD if h["id"] == "US10Y"][0]
        self.assertEqual(us["cat"], "b")
        self.assertIn("US10Y", us["alias"])
        ids = [h["id"] for h in H.HEADLINES]
        self.assertLess(ids.index("US10Y"), ids.index("^TNX"))         # the standard name before the Yahoo row
        self.assertIn("DXY", ids)
        self.assertIn("HYYTW", ids)

    def test_standard_copy_matches_symdir(self):
        here = os.path.dirname(os.path.abspath(H.__file__))
        a = Path(here, "std-names.json").read_bytes()
        b = Path(here, "..", "..", "justhodl-symdir", "source", "std-names.json").read_bytes()
        self.assertEqual(a, b, "run scripts/build_std_names.py")


class FakeS3:
    def __init__(self, objects):
        self.o = dict(objects)
        self.puts = 0

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise Exception("NoSuchKey")
        b = self.o[Key]

        class Body:
            def read(self_inner):
                return b
        return {"Body": Body()}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body if isinstance(Body, bytes) else Body.encode()
        self.puts += 1

    def list_objects_v2(self, Bucket, Prefix, Delimiter=None, ContinuationToken=None):
        keys = sorted(k for k in self.o if k.startswith(Prefix))
        if Delimiter:
            pre = sorted({Prefix + k[len(Prefix):].split(Delimiter)[0] + Delimiter for k in keys if Delimiter in k[len(Prefix):]})
            return {"CommonPrefixes": [{"Prefix": p} for p in pre]}
        return {"Contents": [{"Key": k} for k in keys]}

    def delete_objects(self, Bucket, Delete, **kw):
        raise AssertionError("the search library deletes nothing")


class Slots(unittest.TestCase):
    def test_never_the_live_one_nor_one_being_filled(self):
        now = datetime(2026, 12, 24, 7, 10, tzinfo=timezone.utc)
        self.assertEqual(E.free_slot(None, None, now), "a")
        self.assertEqual([E.free_slot(s, None, now) for s in "abc"], ["b", "c", "a"])
        busy = {"slot": "b", "at": "2026-12-24T07:06:00+00:00"}
        self.assertEqual(E.free_slot("a", busy, now), "c")          # another build started four minutes ago
        self.assertEqual(E.free_slot("a", dict(busy, at="2026-12-24T06:00:00+00:00"), now), "b")
        self.assertEqual(E.free_slot("a", {"slot": "b"}, now), "b")


class Run(unittest.TestCase):
    def test_generations(self):
        index, rp, rows, provs = lib_fixture()
        objs = {"data/library/index.json": json.dumps(index).encode()}
        for p in index["providers"]:
            objs["data/library/p/%s.json" % p["slug"]] = json.dumps(rp(p["slug"], None, None)).encode()
        for (slug, cat, n), r in rows.items():
            objs["data/library/p/%s/%s/%d.json" % (slug, cat, n)] = json.dumps({"rows": r}).encode()
        s3 = FakeS3(objs)
        old = (E._s3, E.bars_answer, E.H.HEADLINES)
        E._s3, E.bars_answer, E.H.HEADLINES = (lambda: s3), (lambda sym: sym != "GC=F"), HEADS
        try:
            with self.assertRaises(RuntimeError):          # a small library is refused: the live index is kept
                E.run(now=datetime(2026, 12, 14, 7, 10, tzinfo=timezone.utc), log=lambda *a: None)
            self.assertFalse([k for k in s3.o if k.startswith("data/search-lib/")])
            E.MIN_DOCS = 1
            ns = {"run": E.run}
            t1 = datetime(2026, 12, 14, 7, 10, tzinfo=timezone.utc)
            s1 = ns["run"](now=t1, log=lambda *a: None)
            m1 = json.loads(s3.o["data/search-lib/v2/manifest.json"])
            self.assertEqual(m1["gen"], "20261214T071000Z")
            self.assertIn("GC=F", m1["headlines_left_out"])
            self.assertEqual((m1["base"], m1["key"], m1["chunk"], m1["top"]), ("data/search-lib/v2/a/", C.KEY, C.CHUNK, "packed"))
            self.assertEqual(s1["written"], s1["files"])
            d0 = json.loads(gzip.decompress(s3.o[m1["base"] + "d/0.json"]))
            self.assertNotIn("GC=F", [r[0] for r in d0["r"]])
            self.assertEqual({c["id"] for c in m1["categories"]}, {c for c, _ in C.CATS})
            # same library next day: nothing new written, same generation
            s2 = ns["run"](now=datetime(2026, 12, 15, 7, 10, tzinfo=timezone.utc), log=lambda *a: None)
            self.assertEqual(s2["written"], 0)
            self.assertEqual(json.loads(s3.o["data/search-lib/v2/manifest.json"])["gen"], m1["gen"])
            # changed library: a new build in the next of three fixed places, the live one untouched until the manifest moves
            seen, before = [], dict(s3.o)
            for day in (16, 17, 18, 19):
                rows[("fred", "rates", 0)].append(["fred:NEW%d" % day, "A new series", "s", None, "M", None, None, None])
                s3.o["data/library/p/fred/rates/0.json"] = json.dumps({"rows": rows[("fred", "rates", 0)]}).encode()
                ns["run"](now=datetime(2026, 12, day, 7, 10, tzinfo=timezone.utc), log=lambda *a: None)
                m = json.loads(s3.o["data/search-lib/v2/manifest.json"])
                seen.append(m["base"][-2])
                d = json.loads(gzip.decompress(s3.o[m["base"] + "d/0.json"]))
                self.assertIn("fred:NEW%d" % day, [r[0] for r in d["r"]])
                if day == 16:
                    self.assertEqual(s3.o[m1["base"] + "d/0.json"], before[m1["base"] + "d/0.json"])
                if day == 18:
                    names = set(s3.o)
            self.assertEqual(seen, ["b", "c", "a", "b"])
            self.assertEqual(set(s3.o), names)             # no new file names once the three places are filled
        finally:
            E._s3, E.bars_answer, E.H.HEADLINES = old
            E.MIN_DOCS = 1_000_000


if __name__ == "__main__":
    res = unittest.main(exit=False, verbosity=1).result
    sys.exit(0 if res.wasSuccessful() else 1)
