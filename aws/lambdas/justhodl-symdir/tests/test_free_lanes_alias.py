"""free_lanes 1.2 alias lane: only mapped ids; Yahoo through the proxy, World Bank and IMF DataMapper yearly."""
import json
import time
import unittest
from unittest.mock import patch

import free_lanes
from test_free_lanes_fred import FakeS3


class AliasLane(unittest.TestCase):
    def setUp(self):
        free_lanes._AM.update({"t": time.time(), "map": {
            "EURONEXT:N100": {"kind": "yahoo", "symbol": "^N100", "name": "Euronext 100"},
            "ECONOMICS:AFUR": {"kind": "worldbank", "ind": "SL.UEM.TOTL.NE.ZS", "iso3": "AFG"},
            "ECONOMICS:AEGDG": {"kind": "imfdm", "ind": "GGXWDG_NGDP", "iso3": "ARE", "through": "2024"},
            "FTSE:TW50": {"kind": "fmp", "symbol": "^TSE50"},
            "ECONOMICS:ALINTR": {"kind": "imf", "key": "MFS_IR:ALB.MFS166_RT_PT_A_PT.M", "name": "Albania Interest Rate"},
            "BAD:IMF": {"kind": "imf", "key": "MFS_IR:ALB.NOT_A_REVIEWED_KEY.M"},
            "BAD:ONE": {"kind": "yahoo", "symbol": "x/../y"},
            "BAD:TWO": {"kind": "worldbank", "ind": "SL.UEM", "iso3": "AF"}}})

    def test_only_valid_mapped_ids(self):
        self.assertTrue(free_lanes.handles("euronext:n100"))
        self.assertFalse(free_lanes.handles("BAD:ONE"))
        self.assertFalse(free_lanes.handles("BAD:TWO"))
        self.assertFalse(free_lanes.handles("EURONEXT:AEX"))

    def test_yahoo_bars_banked(self):
        bars = [{"time": 1765756800 + 86400 * i, "open": 10 + i, "high": 11 + i, "low": 9 + i, "close": 10.5 + i, "value": 5}
                for i in range(10)]
        s3 = FakeS3()
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps({"bars": bars}).encode())) as h:
            out = free_lanes.bars(s3, "b", "EURONEXT:N100")
            self.assertEqual(len(out["ohlc"]), 10)
            self.assertEqual(out["ohlc"][0], ["2025-12-15", 10.0, 11.0, 9.0, 10.5, 5.0])
            self.assertEqual(out["provider"], "Yahoo")
            self.assertEqual(out["name"], "Euronext 100")
            self.assertIn("symbol=%5EN100", h.call_args[0][0])
            free_lanes.bars(s3, "b", "EURONEXT:N100")
            self.assertEqual(h.call_count, 1)

    def test_worldbank_yearly(self):
        rows = [{"date": str(y), "value": 10.0 + y - 2010} for y in range(2010, 2024)] + [{"date": "2024", "value": None}]
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps([{"pages": 1}, rows]).encode())):
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:AFUR")
        self.assertEqual(out["ohlc"][-1], ["2023-01-01", 23.0, 23.0, 23.0, 23.0, 0])
        self.assertEqual(out["provider"], "World Bank")

    def test_imf_cut_at_last_actual_year(self):
        vals = {"values": {"GGXWDG_NGDP": {"ARE": {str(y): 30.0 + y - 2010 for y in range(2010, 2031)}}}}
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps(vals).encode())):
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:AEGDG")
        self.assertEqual(out["ohlc"][-1][0], "2024-01-01")

    def test_fmp_kind_reads_fmp_history(self):
        import fmp_lane
        rows = [["2026-12-%02d" % d, 1.0, 1.0, 1.0, 1.0, 0] for d in range(1, 11)]
        with patch.object(fmp_lane, "history", return_value=rows) as h:
            out = free_lanes.bars(FakeS3(), "b", "FTSE:TW50")
        h.assert_called_once_with("^TSE50")
        self.assertEqual(out["provider"], "FMP")
        self.assertEqual(len(out["ohlc"]), 10)

    def test_too_short_is_none(self):
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps({"bars": []}).encode())):
            self.assertIsNone(free_lanes.bars(FakeS3(), "b", "EURONEXT:N100"))


if __name__ == "__main__":
    unittest.main()


class AliasImf(AliasLane):
    def test_imf_kind_reviewed_keys_only(self):
        self.assertTrue(free_lanes.handles("ECONOMICS:ALINTR"))
        self.assertFalse(free_lanes.handles("BAD:IMF"))

    def test_imf_monthly_rows(self):
        import imf_series
        obs = [["2025-%02d-01" % m, 2.75 if m < 6 else 2.5] for m in range(1, 11)] + [["2025-11-01", None]]
        with patch.object(imf_series, "fetch", return_value={"obs": obs}) as f:
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:ALINTR")
        self.assertEqual(f.call_args[0][0], "imf:MFS_IR:ALB.MFS166_RT_PT_A_PT.M")
        self.assertEqual(len(out["ohlc"]), 10)
        self.assertEqual(out["ohlc"][-1][4], 2.5)
        self.assertEqual(out["provider"], "IMF")
        self.assertEqual(out["name"], "Albania Interest Rate")
