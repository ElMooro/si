"""mode=polygon-append, v1.4: a session the warehouse already holds is read from the warehouse (Massive's own whole-market
file or the stand-in built from FMP's, same key); Massive is asked only for a session that is not there; a refusal keeps
what the warehouse gave and never leaves a bank with a hole."""
import gzip
import importlib.util
import json
import sys
import types
import unittest
import urllib.error
from datetime import date
from pathlib import Path
from unittest.mock import patch

SOURCE = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
SHARED = Path(__file__).resolve().parents[3] / "shared"
sys.path.insert(0, str(SHARED))
SECRET = "S3CR3T-K3Y"
KEY = "data/warm/tv-bars/universe/US__AAPL.json.gz"
IDX = "data/warm/tv-bars/universe/_index.json"


class S3:
    def __init__(self):
        self.store = {}
        self.puts = []

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            class Missing(Exception):
                response = {"Error": {"Code": "NoSuchKey"}}
            raise Missing(Key)
        return {"Body": __import__("io").BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body
        self.puts.append(Key)


def load(s3):
    spec = importlib.util.spec_from_file_location("tvbars_warehouse_first_test", SOURCE)
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=lambda *a, **kw: s3)}):
        spec.loader.exec_module(module)
    module.s3 = s3
    return module


class WarehouseFirst(unittest.TestCase):
    """Sessions: Mon 23, Tue 24, Wed 25 November 2026, Thu 26 (Thanksgiving), Fri 27, Mon 30. The bank ends on the 23rd."""

    def setUp(self):
        self.s3 = S3()
        self.m = load(self.s3)
        m = self.m
        bar = [m.session_open_ts(date(2026, 11, 23)), 100.0, 101.0, 99.0, 100.5, 1000]
        doc = {"symbol": "AAPL", "tv_symbol": "US:AAPL", "bars": [bar], "bar_sources": ["tradingview-ws (session-auth, server-side)"],
               "market_history_quality": {"contract": "market-bank-custody.v1"}, "n": 1, "first_date": "2026-11-23", "last_date": "2026-11-23"}
        self.s3.store[KEY] = gzip.compress(json.dumps(doc).encode())
        self.s3.store[IDX] = json.dumps({"symbols": {"US:AAPL": {"key": KEY, "last": "2026-11-23"}}, "failures": {}}).encode()
        self.asked = []

    def whole_market(self, day, close, stand_in=False, names=5200):
        rows = [{"T": "AAPL", "o": close - 1, "h": close + 1, "l": close - 2, "c": close, "v": 5000, "vw": close, "n": 9, "t": 0}]
        rows += [{"T": "T%04d" % i, "o": 10.0, "h": 11.0, "l": 9.0, "c": 10.5, "v": 100} for i in range(names - 1)]
        doc = {"status": "OK", "adjusted": True, "resultsCount": len(rows), "results": rows}
        if stand_in:
            doc["stand_in"] = {"source": "fmp-eod-bulk"}
        self.s3.store[self.m.GROUPED_KEY % (day.year, day.isoformat())] = gzip.compress(json.dumps(doc).encode())

    def run_append(self, through, massive, key=SECRET):
        m = self.m

        def grouped(day, k):
            self.asked.append(day)
            assert k == SECRET
            return massive(day)
        secret = types.SimpleNamespace(managed_secret=lambda *a, **kw: key)
        with patch.dict(sys.modules, {"managed_secret": secret}), patch.object(m, "polygon_grouped", grouped), \
                patch.object(m, "last_completed_session", lambda *a, **kw: through), patch.object(m.time, "sleep", lambda *_: None):
            return m.polygon_append({}, None)

    def bank(self):
        return json.loads(gzip.decompress(self.s3.store[KEY]))

    def test_the_warehouse_is_read_first_and_massive_is_asked_only_for_the_session_that_is_not_there(self):
        m = self.m
        self.whole_market(date(2026, 11, 24), 110.0)
        self.whole_market(date(2026, 11, 25), 120.0, stand_in=True)
        out = self.run_append(date(2026, 11, 27), lambda day: {} if day == date(2026, 11, 26) else {"AAPL": [m.session_open_ts(day), 129.0, 131.0, 128.0, 130.0, 7000]})
        self.assertEqual(self.asked, [date(2026, 11, 26), date(2026, 11, 27)])       # the holiday is still Massive's to tell while it answers
        doc = self.bank()
        self.assertEqual([round(b[4]) for b in doc["bars"]], [100, 110, 120, 130])
        self.assertEqual(doc["bar_sources"][1:], [m.POLY_SRC, m.STAND_IN_SRC, m.POLY_SRC])
        self.assertEqual(out["from_warehouse"], ["2026-11-24", "2026-11-25"])
        self.assertEqual(out["from_stand_in"], ["2026-11-25"])
        self.assertEqual((out["calls"], out["massive_refused"], out["waiting_for_the_warehouse"], out["holidays_or_unavailable"]), (2, None, [], ["2026-11-26"]))
        self.assertEqual(json.loads(self.s3.store[IDX])["symbols"]["US:AAPL"]["last"], "2026-11-27")

    def test_a_refusal_keeps_what_the_warehouse_gave_and_says_nothing_of_the_key(self):
        self.whole_market(date(2026, 11, 24), 110.0, stand_in=True)

        def refused(day):
            try:
                raise urllib.error.HTTPError("https://api.polygon.io/x?apiKey=" + SECRET, 403, "Forbidden", {}, None)
            except Exception as e:
                self.m.stop_on_denial(e, "Polygon")
                raise
        out = self.run_append(date(2026, 11, 25), refused)
        self.assertEqual(self.asked, [date(2026, 11, 25)])
        self.assertEqual([round(b[4]) for b in self.bank()["bars"]], [100, 110])
        self.assertEqual((out["massive_refused"], out["waiting_for_the_warehouse"], out["appended_symbols"]), ("ProviderDenied", ["2026-11-25"], 1))
        self.assertNotIn(SECRET, json.dumps(out) + self.s3.store[IDX].decode())

    def test_a_missing_session_stops_the_append_before_it_so_no_bank_gets_a_hole(self):
        self.whole_market(date(2026, 11, 25), 120.0)                             # the 24th is not in the warehouse and Massive is gone
        out = self.run_append(date(2026, 11, 25), lambda day: (_ for _ in ()).throw(OSError("down")))
        self.assertEqual(self.asked, [date(2026, 11, 24)])
        self.assertEqual(len(self.bank()["bars"]), 1)                            # nothing written past the hole
        self.assertEqual((out["massive_refused"], out["waiting_for_the_warehouse"]), ("OSError", ["2026-11-24", "2026-11-25"]))
        self.assertNotIn(KEY, self.s3.puts)

    def test_a_day_the_stand_in_calls_no_session_is_passed_without_asking_and_no_key_still_reads_the_warehouse(self):
        self.s3.store[self.m.US_EOD_MANIFEST] = json.dumps({"no_session": ["2026-11-26"]}).encode()
        for day, close in ((date(2026, 11, 24), 110.0), (date(2026, 11, 25), 120.0), (date(2026, 11, 27), 130.0)):
            self.whole_market(day, close, stand_in=True)
        out = self.run_append(date(2026, 11, 27), lambda day: self.fail("Massive must not be asked"), key=None)
        self.assertEqual(self.asked, [])
        self.assertEqual([round(b[4]) for b in self.bank()["bars"]], [100, 110, 120, 130])
        self.assertEqual((out["calls"], out["massive_refused"], out["holidays_or_unavailable"]), (0, None, ["2026-11-26"]))
        self.assertEqual(out["from_stand_in"], ["2026-11-24", "2026-11-25", "2026-11-27"])

    def test_a_file_that_is_not_a_whole_market_is_not_read_as_a_session(self):
        self.whole_market(date(2026, 11, 24), 110.0, names=300)
        rows, src = self.m.warehouse_grouped(date(2026, 11, 24))
        self.assertTrue(rows is None and src is None)
        self.assertEqual(self.m.warehouse_grouped(date(2026, 11, 25)), (None, None))


if __name__ == "__main__":
    unittest.main()
