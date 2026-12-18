"""free_lanes 1.7 direct lane: a Yahoo-style id (^RUI, CL=F, FTSEMIB.MI) from FMP or the proxy's Yahoo feed."""
import json
import unittest
from unittest.mock import patch

import free_lanes
from test_free_lanes_fred import FakeS3

from datetime import date, datetime, timedelta, timezone

_T = date.today()
ROWS = [[(_T - timedelta(days=17 - d)).isoformat(), 1.0, 1.0, 1.0, 1.0 + d, 0] for d in range(1, 18)]
BARS = [{"time": 1765756800 + 86400 * i, "open": 10, "high": 11, "low": 9, "close": 10.5, "value": 5} for i in range(10)]


class DirectLane(unittest.TestCase):
    def test_index_code_fmp_first(self):
        import fmp_lane
        with patch.object(fmp_lane, "history", return_value=ROWS) as h, patch.object(free_lanes, "_http") as y:
            out = free_lanes.direct_lane(FakeS3(), "b", "^RUI")
        h.assert_called_once_with("^RUI")
        y.assert_not_called()
        self.assertEqual(out["provider"], "FMP")
        self.assertEqual(out["ohlc"][-1][0], ROWS[-1][0])

    def test_stopped_fmp_index_tries_yahoo(self):
        import fmp_lane
        old = [["2026-10-%02d" % d, 1.0, 1.0, 1.0, 1.0, 0] for d in range(1, 17)]
        t0 = int(datetime.combine(_T - timedelta(days=9), datetime.min.time(), tzinfo=timezone.utc).timestamp())
        fresh = [dict(b, time=t0 + 86400 * i) for i, b in enumerate(BARS)]
        with patch.object(fmp_lane, "history", return_value=old), \
                patch.object(free_lanes, "_http", return_value=(200, json.dumps({"bars": fresh}).encode())) as y:
            out = free_lanes.direct_lane(FakeS3(), "b", "^MERV")
        y.assert_called_once()
        self.assertEqual(out["provider"], "Yahoo")
        self.assertEqual(out["ohlc"][-1][0], _T.isoformat())
        # Yahoo older than FMP's copy: FMP's is kept
        with patch.object(fmp_lane, "history", return_value=old), \
                patch.object(free_lanes, "_http", return_value=(200, json.dumps({"bars": BARS}).encode())):
            out = free_lanes.direct_lane(FakeS3(), "b", "^MERV")
        self.assertEqual(out["provider"], "FMP")

    def test_index_falls_back_to_yahoo(self):
        import fmp_lane
        with patch.object(fmp_lane, "history", return_value=[]), \
                patch.object(free_lanes, "_http", return_value=(200, json.dumps({"bars": BARS}).encode())) as y:
            out = free_lanes.direct_lane(FakeS3(), "b", "FTSEMIB.MI")
        self.assertIn("symbol=FTSEMIB.MI", y.call_args[0][0])
        self.assertEqual(out["provider"], "Yahoo")

    def test_future_is_yahoo_only_and_banked(self):
        import fmp_lane
        s3 = FakeS3()
        with patch.object(fmp_lane, "history") as h, \
                patch.object(free_lanes, "_http", return_value=(200, json.dumps({"bars": BARS}).encode())) as y:
            out = free_lanes.direct_lane(s3, "b", "CL=F")
            free_lanes.direct_lane(s3, "b", "CL=F")
        h.assert_not_called()
        self.assertEqual(y.call_count, 1)
        self.assertEqual(len(out["ohlc"]), 10)

    def test_bad_symbol_refused(self):
        self.assertIsNone(free_lanes.direct_lane(FakeS3(), "b", "x/../y"))
        self.assertIsNone(free_lanes.direct_lane(FakeS3(), "b", ""))

    def test_nothing_is_none(self):
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps({"bars": []}).encode())):
            self.assertIsNone(free_lanes.direct_lane(FakeS3(), "b", "VX=F"))


if __name__ == "__main__":
    unittest.main()
