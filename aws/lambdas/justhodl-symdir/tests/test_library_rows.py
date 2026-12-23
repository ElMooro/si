"""A watchlist row wired to one of JustHodl's own library series is read from the library, not from the answer saved at its first opening."""
from pathlib import Path
from unittest.mock import patch
import sys
import unittest

from test_universal_provider_search import FakeS3, load_lambda

SRC = Path(__file__).resolve().parents[1] / "source"
sys.path.insert(0, str(SRC))
import free_lanes  # noqa: E402
import warehouse_routing  # noqa: E402

T = "ECONOMICS:MNMPRYY"


class LibraryRows(unittest.TestCase):
    def setUp(self):
        self.m = load_lambda("symdir_library_rows", SRC / "lambda_function.py", FakeS3())
        rows = lambda v, n: [["2025-%02d-01" % (i + 1), v, v, v, v, 0] for i in range(n)]
        self.saved = {"warehouse_empty": False, "warehouse_key": "data/series-cache/ab/x.json", "last_modified": None, "rows": rows(100.7, 10)}
        self.rows = rows

    def ask(self, entry, lane, key=None):
        saved = dict(self.saved, warehouse_key=key or self.saved["warehouse_key"])
        old = self.m._result(T, "tv", [(r[0], r[4]) for r in saved["rows"]], name="x", freq="M", source="saved")
        old["ohlc"] = saved["rows"]
        with patch.object(free_lanes, "_alias_entry", return_value=entry), patch.object(free_lanes, "alias_lane", return_value=lane) as al, \
                patch.object(warehouse_routing, "banked_ohlc", return_value=saved), patch.object(self.m, "_bars_result", return_value=old), \
                patch.object(self.m, "_series_cache_topup", side_effect=lambda out, sym: out):
            return self.m.r_tvsym(T, T, None), al

    def test_the_library_goes_before_the_saved_answer(self):
        lib = {"kind": "route", "target": "lib:ns-mongolia/B"}
        out, _ = self.ask(lib, {"ohlc": self.rows(9.8, 12), "source": "library"})
        self.assertEqual((out["ohlc"][-1][4], len(out["ohlc"])), (9.8, 12))

    def test_the_saved_answer_stands_when_the_library_is_silent_or_short(self):
        lib = {"kind": "route", "target": "lib:ns-mongolia/B"}
        for lane in (None, {"ohlc": []}, {"ohlc": self.rows(9.8, 7)}):
            self.assertEqual(self.ask(lib, lane)[0]["ohlc"][-1][4], 100.7)

    def test_other_rows_and_market_banks_are_left_alone(self):
        for entry, key in (({"kind": "route", "target": "fred:CPIAUCSL"}, None), ({"kind": "yahoo", "symbol": "GLD"}, None), (None, None),
                           ({"kind": "route", "target": "lib:ns-mongolia/B"}, "data/warm/tv-bars/universe/x.json.gz")):
            out, al = self.ask(entry, {"ohlc": self.rows(9.8, 12)}, key)
            self.assertEqual(out["ohlc"][-1][4], 100.7)
            al.assert_not_called()


if __name__ == "__main__":
    unittest.main()
