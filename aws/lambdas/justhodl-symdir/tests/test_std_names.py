"""std_names: standard trader names (US10Y, DXY, SPX, ES1!, ICE BofA semi-annual YTW) -> ids the directory charts.

Khalid, 2026-12-17: "us10y is for us 10 year treasury. Fix and map everything so they can show on my watchlist".
"""
import json
import subprocess
import sys
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch

import std_names
from test_universal_provider_search import load_lambda, SYMDIR, FakeS3

ROOT = Path(__file__).resolve().parents[4]


def _series(sid, last, n=90, start=None):
    """n daily points ending on last (or starting on start)."""
    from datetime import timedelta
    if start:
        d0 = date.fromisoformat(start)
        days = [d0 + timedelta(days=i) for i in range(n)]
    else:
        d1 = date.fromisoformat(last)
        days = [d1 - timedelta(days=n - 1 - i) for i in range(n)]
    return {"id": sid, "n": n, "obs": [[d.isoformat(), 1.0 + i] for i, d in enumerate(days)],
            "first": days[0].isoformat(), "last": days[-1].isoformat(), "source": "src " + sid, "name": "raw " + sid}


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

    def test_young_bank_borrows_older_history(self):
        # the scanner bank starts Dec 16 (3 points) and is fresh; the TVC copy goes back to 1990 but stops Nov 1
        ent = ("Norway 10-year government bond yield", "yield",
               ["official-yields:no-10y-tv", "TVC:NO10Y", "fred:IRLTLT01NOM156N"])
        data = {"official-yields:no-10y-tv": _series("s", "2026-12-18", n=3),
                "TVC:NO10Y": _series("t", "2026-11-01", n=400),
                "fred:IRLTLT01NOM156N": _series("f", "2026-11-01", n=50)}
        calls = []

        def fetch(c):
            calls.append(c)
            return data[c]
        out, tried = std_names.serve("NO10Y", ent, fetch, today=date(2026, 12, 18))
        self.assertEqual(out["via"], "official-yields:no-10y-tv")
        self.assertEqual(out["last"], "2026-12-18")
        self.assertEqual(out["n"], 403)
        self.assertEqual(out["first"], out["obs"][0][0])
        self.assertEqual(out["obs"][-3][0], "2026-12-16")
        self.assertIn("earlier history from TVC:NO10Y", out["source"])
        self.assertEqual(calls, list(data))
        # an old enough pick reads nothing more
        data["official-yields:no-10y-tv"] = _series("s", "2026-12-18", n=200)
        calls.clear()
        out, _ = std_names.serve("NO10Y", ent, fetch, today=date(2026, 12, 18))
        self.assertEqual(calls, ["official-yields:no-10y-tv"])
        self.assertNotIn("earlier history", out["source"])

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


class Bloomberg(unittest.TestCase):
    """Khalid, 2026-12-18: "Use bloomberg and top institutional and hedge fund mapping methods"."""

    def setUp(self):
        std_names._FIGI_CACHE.clear()
        std_names._FIGI_BUDGET["left"] = 40
        self._fn = std_names._FIGI["fn"]
        std_names._FIGI["fn"] = Mock(side_effect=AssertionError("no network in tests"))

    def tearDown(self):
        std_names._FIGI["fn"] = self._fn

    def test_yellow_keys(self):
        self.assertEqual(std_names.keys_of("MOVE Index"), ["MOVEINDEX", "MOVE"])
        self.assertIn("MOVE", std_names.lookup("MOVE Index")[0])
        self.assertIsNone(std_names.lookup("MOVE"))                    # MOVE alone is the listed company
        self.assertEqual(std_names.lookup("TY1 Comdty")[2][0], "ZN=F")
        self.assertEqual(std_names.lookup("CO1 Comdty")[2][0], "BZ=F")
        self.assertEqual(std_names.lookup("C 1 Comdty")[2][0], "ZC=F")
        self.assertIsNone(std_names.lookup("Z1"))                      # the Fed's Z.1, never FTSE futures
        self.assertEqual(std_names.lookup("UX1 Index")[2][0], "VX=F")
        self.assertEqual(std_names.lookup("INJCJC Index")[2][0], "fred:ICSA")
        self.assertEqual(std_names.find("MOVE Index")[0]["key"], "MOVEINDEX")

    def test_equity_tickers(self):
        self.assertEqual(std_names.bbg_equity("AAPL US Equity")[1], "AAPL")
        self.assertEqual(std_names.bbg_equity("7203 JT Equity")[1], "7203.T")
        self.assertEqual(std_names.bbg_equity("700 HK Equity")[1], "0700.HK")
        self.assertEqual(std_names.bbg_equity("brk/b us equity")[1], "BRK-B")
        self.assertIsNone(std_names.bbg_equity("AAPL XX Equity"))
        self.assertEqual(std_names.lookup("AAPL US Equity"), ("AAPL (Bloomberg AAPL US Equity)", "equity", ["AAPL"]))
        self.assertEqual(std_names.primary("VOD LN Equity")[2], ["VOD.L"])
        self.assertEqual(std_names.find("AAPL US Equity")[0]["id"], "AAPL")

    def test_check_digits(self):
        self.assertTrue(std_names.cusip_ok("037833100"))
        self.assertFalse(std_names.cusip_ok("037833101"))
        self.assertTrue(std_names.isin_ok("US0378331005"))
        self.assertFalse(std_names.isin_ok("US0378331006"))
        self.assertTrue(std_names.figi_ok("BBG000B9XRY4"))
        self.assertFalse(std_names.figi_ok("BBG000B9XRYA"))

    def test_cusip_and_us_isin_offline(self):
        self.assertEqual(std_names.lookup("037833100")[2], ["AAPL"])
        self.assertEqual(std_names.lookup("US0378331005")[2], ["AAPL"])
        self.assertEqual(std_names.find("594918104")[0]["id"], "MSFT")
        std_names._FIGI["fn"].assert_not_called()
        self.assertIsNone(std_names.lookup("HQMCB10YR"))               # series ids never reach an outside lookup
        std_names._FIGI["fn"].assert_not_called()

    def test_figi_and_foreign_isin_through_openfigi(self):
        std_names._FIGI["fn"] = Mock(return_value=("VOD", "LN", "VODAFONE GROUP PLC"))
        self.assertEqual(std_names.lookup("GB00BH4HKS39")[2], ["VOD.L"])
        self.assertEqual(std_names.lookup("GB00BH4HKS39")[2], ["VOD.L"])
        self.assertEqual(std_names._FIGI["fn"].call_count, 1)          # cached
        std_names._FIGI["fn"] = Mock(return_value=("AAPL", "US", "APPLE INC"))
        self.assertEqual(std_names.lookup("BBG000B9XRY4")[2], ["AAPL"])
        std_names._FIGI["fn"] = Mock(side_effect=TimeoutError())
        self.assertIsNone(std_names.lookup("BBG000BPH459"))
        std_names._FIGI_BUDGET["left"] = 0
        std_names._FIGI["fn"] = Mock(return_value=("X", "US", "X"))
        self.assertIsNone(std_names.lookup("BBG000BPH459"))
        std_names._FIGI["fn"].assert_not_called()

    def test_ids_table_matches_check_digits(self):
        d = json.loads((Path(std_names.__file__).parent / "std-ids.json").read_text())
        self.assertGreater(d["n"], 5000)
        self.assertTrue(all(std_names.cusip_ok(c) for c in d["cusip"]))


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

    def test_own_id_is_read_from_its_source_not_the_table(self):
        # SZCOMP -> 399001.SZ, and 399001.SZ is itself a standard key: the inner read must chart the listing
        m = self.m
        m._bare_resolve = Mock(return_value=None)
        m._doc_lookup = Mock(return_value=None)
        m.r_equity = Mock(side_effect=lambda sid, rest, d: dict(_series(sid, date.today().isoformat()), id=sid))
        out = m.fetch_series("SZCOMP")
        self.assertEqual(out["id"], "SZCOMP")
        self.assertEqual(out["via"], "399001.SZ")
        m.r_equity.assert_called_once()
        self.assertEqual(m.r_equity.call_args[0][0], "399001.SZ")

    def test_stale_cached_pick_is_read_again(self):
        m = self.m
        old = dict(_series("US10Y", "2026-11-01"), std_version=std_names.VERSION)
        m._cache_get = Mock(return_value=(old, 2 * 3600))
        m._bare_resolve = Mock(return_value=None)
        m._doc_lookup = Mock(return_value=None)
        real = m.fetch_series
        fresh_calls = []

        def fake(sid, nocache=False, _depth=0):
            if _depth == 1:
                fresh_calls.append((sid, nocache))
                return _series(sid, date.today().isoformat())
            return real(sid, nocache=nocache, _depth=_depth)
        m.fetch_series = fake
        out = m._fetch_series("US10Y")
        self.assertFalse(out["cached"])
        self.assertEqual(out["last"], date.today().isoformat())
        # a fresh cached copy is kept
        m._cache_get = Mock(return_value=(dict(_series("US10Y", date.today().isoformat()), std_version=std_names.VERSION), 2 * 3600))
        self.assertTrue(m._fetch_series("US10Y")["cached"])
        # a fresh copy made by an older table is read again
        m._cache_get = Mock(return_value=(dict(_series("US10Y", date.today().isoformat()), std_version="std-names.v1"), 60))
        self.assertFalse(m._fetch_series("US10Y")["cached"])

    def test_stopped_coin_bank_gives_way_to_direct_lane(self):
        import free_lanes
        from datetime import datetime, timedelta, timezone
        m = self.m
        old_ts = int(datetime(2026, 12, 1, tzinfo=timezone.utc).timestamp())
        bars = [[old_ts - 86400 * i, 1, 1, 1, 1, 0] for i in range(10, -1, -1)]
        today = date.today()
        rows = [[(today - timedelta(days=9 - i)).isoformat(), 1, 2, 0.5, 1.5, 10] for i in range(10)]
        with patch.object(free_lanes, "direct_lane", Mock(return_value={"ohlc": rows, "source": "Yahoo daily history (ADA-USD)"})):
            out = m._fresher_direct("ADA-USD", "ADA-USD", None, bars)
            self.assertEqual(out["last"], today.isoformat())
            self.assertEqual(out["bank_last"], "2026-12-01")
            # a fresh bank, or an ordinary ticker, is left as it is
            fresh = [[int(datetime.now(timezone.utc).timestamp()), 1, 1, 1, 1, 0]]
            self.assertIsNone(m._fresher_direct("ADA-USD", "ADA-USD", None, fresh))
            self.assertIsNone(m._fresher_direct("AAPL", "AAPL", None, bars))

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
        out = self.m._with_std_rows("037833100", {"rows": []}, 40)
        self.assertEqual(out["rows"][0]["id"], "AAPL")
        self.assertEqual(out["rows"][0]["asset_class"], "equity")


if __name__ == "__main__":
    unittest.main()
