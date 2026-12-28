"""free-lanes 2.14.x: rows read from an index publisher's own history (Nasdaq Global Index Watch, Euronext) answer through the alias
lane with a label and a provider, and the publisher files are read the way they are written (no network)."""
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path[:0] = [str(Path(__file__).resolve().parents[1] / 'source'), str(Path(__file__).resolve().parents[4] / 'aws/shared')]
import free_lanes as F  # noqa: E402


class Resp:
    def __init__(self, b):
        self.b, self.status = b, 200

    def read(self):
        return self.b

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class Tests(unittest.TestCase):
    def test_entries_are_checked(self):
        with patch.object(F, "_alias_get", side_effect=lambda t: {
                "A:1": {"kind": "nasdaqgiw", "id": "B55PI"}, "A:2": {"kind": "nasdaqgiw", "id": "b55pi; x"},
                "A:3": {"kind": "euronext", "isin": "QS0011227186", "mic": "XPAR"}, "A:4": {"kind": "euronext", "isin": "QS0011227186", "mic": "PAR"}}[t]):
            self.assertTrue(F._alias_entry("A:1"))
            self.assertIsNone(F._alias_entry("A:2"))
            self.assertTrue(F._alias_entry("A:3"))
            self.assertIsNone(F._alias_entry("A:4"))

    def test_every_new_kind_answers_through_the_alias_lane(self):
        rows = [["2026-12-%02d" % i, 10.0 + i, 11.0 + i, 9.0 + i, 10.5 + i, 0] for i in range(1, 12)]
        for e in ({"kind": "nasdaqgiw", "id": "HX302010GI", "name": "OMX Helsinki"}, {"kind": "euronext", "isin": "QS0011227186", "mic": "XPAR", "name": "ALASG"}, {"kind": "okx", "inst": "CVX-USDT"}):
            with patch.object(F, "_alias_get", return_value=e), patch.object(F, "_alias_fetch", return_value=rows), \
                    patch.object(F, "_get", return_value=(None, None)), patch.object(F, "_put"):
                d = F.alias_lane(None, "b", "X:Y")
            self.assertEqual(len(d["ohlc"]), 11)
            self.assertIn(d["provider"], ("Nasdaq", "Euronext", "OKX"))

    def test_euronext_file_is_read_newest_first_until_two_empty_years(self):
        body = ('\ufeff"Historical Data"\n"From 2026-01-01 to 2026-12-31"\nQS0011227186\nDate;Open;High;Low;Last;Close;"Number of Shares";"Number of Trades";Turnover\n'
                '24/12/2026;0.00;1231.00;1229.00;1230.42;1230.42;0;0;1;\n23/12/2026;1228.00;1229.00;1227.00;1228.50;1228.50;0;0;1;\n').encode()
        calls = []

        def fake(u, timeout=40):
            calls.append(u)
            return 200, body if len(calls) == 1 else b'"Historical Data"\n'
        with patch.object(F, "_http", side_effect=fake):
            pts = F._euronext_points("QS0011227186", "XPAR")
        self.assertEqual(pts["2026-12-24"], (1230.42, 1231.0, 1229.0, 1230.42))
        self.assertEqual(pts["2026-12-23"][0], 1228.0)
        self.assertEqual(len(calls), 3)

    def test_giw_reads_value_high_low(self):
        page = json.dumps({"aaData": [{"TradeDate": "2026-12-23T00:00:00", "Value": 1485.7, "High": 1487.9, "Low": 1480.6},
                                      {"TradeDate": "2026-12-22T00:00:00", "Value": 1483.9, "High": None, "Low": 0}]}).encode()
        n = {"c": 0}

        def fake(req, timeout=60):
            n["c"] += 1
            return Resp(page if n["c"] == 1 else b'{"aaData": []}')
        with patch.object(F.urllib.request, "urlopen", side_effect=fake):
            pts = F._giw_points("B50PI")
        self.assertEqual(pts["2026-12-23"], (1485.7, 1487.9, 1480.6, 1485.7))
        self.assertEqual(pts["2026-12-22"], (1483.9, 1483.9, 1483.9, 1483.9))

    def test_okx_pages_back_and_drops_the_forming_day(self):
        new = [["1798416000000", "0.87", "0.88", "0.85", "0.85", "6395", "5533", "5533", "0"]] + \
              [[str(1798329600000 - i * 86400000), "0.9", "0.95", "0.86", "0.91", "100", "1", "1", "1"] for i in range(99)]
        old = [["1700000000000", "3.7", "3.9", "3.5", "3.71", "39368", "1", "1", "1"]]
        seen = []

        def fake(u, timeout=40):
            seen.append(u)
            return 200, json.dumps({"code": "0", "data": new if len(seen) == 1 else old}).encode()
        with patch.object(F, "_http", side_effect=fake):
            rows = F._okx_rows("CVX-USDT")
        self.assertEqual(len(rows), 100)
        self.assertEqual(rows[0][0], "2023-11-14")
        self.assertNotIn("2026-12-28", [r[0] for r in rows])
        self.assertIn("&after=", seen[1])
        with patch.object(F, "_alias_get", return_value={"kind": "okx", "inst": "CVX-USDT"}):
            self.assertTrue(F._alias_entry("OKEX:CVXUSDT"))
        with patch.object(F, "_alias_get", return_value={"kind": "okx", "inst": "cvx/usdt"}):
            self.assertIsNone(F._alias_entry("OKEX:CVXUSDT"))

    def test_whole_history_rows_go_before_a_saved_answer(self):
        for e, want in (({"kind": "euronext", "isin": "QS0011040902", "mic": "XPAR"}, True), ({"kind": "okx", "inst": "CVX-USDT"}, True),
                        ({"kind": "route", "target": "lib:ns-rba/X"}, True), ({"kind": "yahoo", "symbol": "^N100"}, False)):
            with patch.object(F, "_alias_get", return_value=e):
                self.assertIs(F.library_row("X:Y"), want)


if __name__ == "__main__":
    unittest.main()
