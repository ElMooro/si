"""std_names: standard trader names (US10Y, DXY, SPX, ES1!, ICE BofA semi-annual YTW) -> ids the directory charts.

Khalid, 2026-12-17: "us10y is for us 10 year treasury. Fix and map everything so they can show on my watchlist".
"""
import json
import subprocess
import sys
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock

import std_names
from test_universal_provider_search import load_lambda, SYMDIR, FakeS3

ROOT = Path(__file__).resolve().parents[4]


def _series(sid, last, n=3):
    return {"id": sid, "n": n, "obs": [["2026-12-%02d" % d, 1.0 + d] for d in range(1, 1 + n - 1)] + [[last, 4.99]],
            "source": "src " + sid, "name": "raw " + sid}


class Table(unittest.TestCase):
    def test_norm(self):
        self.assertEqual(std_names.norm(" us10y "), "US10Y")
        self.assertEqual(std_names.norm("USGG10YR Index"), "USGG10YR")
        self.assertEqual(std_names.norm("$spx"), "SPX")
        self.assertEqual(std_names.norm("ice boa  semiworst"), "ICEBOASEMIWORST")

    def test_standard_names(self):
        cases = {"us10y": "ustpar:10Y", "US 10 year treasury": "ustpar:10Y", "dxy": "TVC:DXY", "spx": "TVC:SPX",
                 "ice boa semiworst": "fred:BAMLH0A0HYM2SYTW", "es1!": "ES=F", "/es": "ES=F", "de10y": None,
                 "cl1 comdty": "CL=F", "xauusd": "GC=F", "2s10s": "fred:T10Y2Y", "btc.d": "CRYPTOCAP:BTC.D",
                 "usdt.d": "CRYPTOCAP:STABLE.C.D", "eurusd": "FX:EURUSD"}
        for q, first in cases.items():
            ent = std_names.lookup(q)
            self.assertIsNotNone(ent, q)
            if first:
                self.assertEqual(ent[2][0], first, q)

    def test_real_listings_never_claimed(self):
        doc = json.loads((Path(std_names.__file__).parent / "std-names.json").read_text())
        for k in ("ES", "GOLD", "BTC", "DX", "CL", "SI", "DJT", "CNH", "MOVE", "DAX"):
            self.assertNotIn(k, doc["keys"], k)
            self.assertIsNone(std_names.lookup(k), k)

    def test_primary_only_for_nicknames(self):
        self.assertIsNotNone(std_names.primary("US10Y"))
        for own in ("^TNX", "ES=F", "EURUSD=X", "BTC-USD", "TVC:US10Y", "fred:DGS10"):
            self.assertIsNone(std_names.primary(own), own)
        self.assertIsNotNone(std_names.lookup("TVC:AU03Y"))      # fallback still finds exchange forms

    def test_sp500_is_first_entry(self):
        doc = json.loads((Path(std_names.__file__).parent / "std-names.json").read_text())
        self.assertEqual(doc["entries"][0][0], "S&P 500")
        self.assertEqual(doc["entries"][0][3], "SPX")

    def test_find_rows(self):
        rows = std_names.find("us10y")
        self.assertEqual(rows[0]["id"], "US10Y")
        self.assertEqual(rows[0]["name"], "US 10-year Treasury yield")
        self.assertEqual(std_names.find("gold")[0]["id"], "XAUUSD")
        self.assertEqual(std_names.find("a"), [])

    def test_serve_prefers_fresh_then_newest(self):
        ent = ("US 10-year Treasury yield", "yield", ["ustpar:10Y", "fred:DGS10", "^TNX"])
        lasts = {"ustpar:10Y": "2026-12-17", "fred:DGS10": "2026-12-16", "^TNX": "2026-12-15"}
        calls = []

        def fetch(c):
            calls.append(c)
            return _series(c, lasts[c])
        out, tried = std_names.serve("US10Y", ent, fetch, today=date(2026, 12, 18))
        self.assertEqual(calls, ["ustpar:10Y"])
        self.assertEqual(out["id"], "US10Y")
        self.assertEqual(out["via"], "ustpar:10Y")
        self.assertEqual(out["name"], "US 10-year Treasury yield")
        # stale first candidate: keep looking, keep the newest
        lasts.update({"ustpar:10Y": "2026-09-01", "fred:DGS10": "2026-10-01"})
        calls.clear()
        out, _ = std_names.serve("US10Y", ent, fetch, today=date(2026, 12, 18))
        self.assertEqual(calls, ["ustpar:10Y", "fred:DGS10", "^TNX"])
        self.assertEqual(out["via"], "^TNX")

    def test_serve_skips_failures_and_self(self):
        ent = ("WTI crude oil", "commodity", ["NYMEX:CL1!", "CL=F", "fred:DCOILWTICO"])

        def fetch(c):
            if c == "CL=F":
                raise ValueError("throttled")
            return _series(c, "2026-12-17")
        out, tried = std_names.serve("NYMEX:CL1!", ent, fetch, today=date(2026, 12, 18))
        self.assertEqual(out["via"], "fred:DCOILWTICO")
        self.assertEqual([t["id"] for t in tried], ["CL=F", "fred:DCOILWTICO"])
        out, tried = std_names.serve("X", ent, Mock(side_effect=ValueError("down")))
        self.assertIsNone(out)

    def test_generated_files_match_generator(self):
        gen = ROOT / "scripts/build_std_names.py"
        sys.path.insert(0, str(gen.parent))
        try:
            import importlib
            b = importlib.import_module("build_std_names")
            doc = b.build()
        finally:
            sys.path.pop(0)
        on_disk = json.loads((Path(std_names.__file__).parent / "std-names.json").read_text())
        self.assertEqual(doc, on_disk)
        js = (ROOT / "jh-std-names-data.js").read_text()
        self.assertIn("window.JH_STD_NAMES=" + json.dumps(doc, separators=(",", ":"), ensure_ascii=False) + ";", js)


class Lambda(unittest.TestCase):
    def setUp(self):
        self.m = load_lambda("std_names_integration", SYMDIR, FakeS3())
        self.m._cache_get = Mock(return_value=(None, None))
        self.m._cache_put = Mock()

    def test_bare_us10y_served_from_table(self):
        m = self.m
        real = m.fetch_series

        def fake(sid, nocache=False, _depth=0):
            if _depth == 1:
                if sid == "ustpar:10Y":
                    return _series(sid, date.today().isoformat())
                raise ValueError("no")
            return real(sid, nocache=nocache, _depth=_depth)
        m.fetch_series = fake
        out = m._fetch_series("us10y")
        self.assertEqual(out["id"], "US10Y")
        self.assertEqual(out["std_name"], "US 10-year Treasury yield")
        self.assertEqual(out["via"], "ustpar:10Y")

    def test_search_puts_standard_name_first(self):
        base = {"q": "us10y", "rows": [{"id": "ICEEUR:USP1!-TVC:US10Y", "symbol": "ICEEUR:USP1!-TVC:US10Y"},
                                       {"id": "^TNX", "symbol": "^TNX"}], "total": 2}
        out = self.m._with_std_rows("us10y", base, 40)
        self.assertEqual(out["rows"][0]["id"], "US10Y")
        self.assertTrue(out["rows"][0]["std"])
        self.assertEqual(out["rows"][0]["name"], "US 10-year Treasury yield")
        # a ticker the user is typing keeps its place ahead of names that only start with the text
        base = {"q": "nv", "rows": [{"id": "NVDA", "symbol": "NVDA"}], "total": 1}
        out = self.m._with_std_rows("nv", base, 40)
        self.assertEqual(out["rows"][0]["id"], "NVDA")
        self.assertEqual(self.m._with_std_rows("zzzzqq", {"rows": []}, 40), {"rows": []})


if __name__ == "__main__":
    unittest.main()
