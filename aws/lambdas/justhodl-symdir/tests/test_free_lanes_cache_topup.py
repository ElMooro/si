"""r_tvsym tops up a stale data/series-cache/ copy from the free lanes / FMP lane (spot gold froze at 2026-12-11)."""
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock
import unittest

from test_universal_provider_search import FakeS3, load_lambda

SYMDIR = Path(__file__).resolve().parents[1] / "source/lambda_function.py"


def days(start, n):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


class CacheTopup(unittest.TestCase):
    def setUp(self):
        self.m = load_lambda("symdir_cache_topup", SYMDIR, FakeS3())
        self.m._now = lambda: datetime(2026, 12, 15, 18, tzinfo=timezone.utc)
        self.dates = days(date(2026, 10, 1), 52)               # ends 2026-12-11 (Friday)
        assert self.dates[-1] == "2026-12-11"
        self.cached = self.m._result("TVC:GOLD", "tv", [(d, 4000 + i) for i, d in enumerate(self.dates)], name="Gold", freq="D",
                                     source="warehouse:data/series-cache/db/x.json")
        self.cached["ohlc"] = [[d, 4000 + i, 4001 + i, 3999 + i, 4000 + i, None] for i, d in enumerate(self.dates)]

    def lane(self, scale=1.0, extra=("2026-12-14", "2026-12-15")):
        rows = [[d, (4000 + i) * scale] * 1 + [(4001 + i) * scale, (3999 + i) * scale, (4000 + i) * scale, 0] for i, d in enumerate(self.dates)]
        rows += [[d, 4100.0, 4110.0, 4090.0, 4105.0 + k, 0] for k, d in enumerate(extra)]
        return {"ohlc": rows, "source": "FMP daily history (XAUUSD)"}

    def test_stale_copy_topped_up_when_lanes_agree(self):
        self.m._fmp_lane_bars = Mock(return_value=self.lane())
        out = self.m._series_cache_topup(self.cached, "TVC:GOLD")
        self.assertEqual(out["last"], "2026-12-15")
        self.assertEqual(out["first"], self.dates[0])
        self.assertEqual(out["topped_up"]["rows"], 2)
        self.assertEqual(out["ohlc"][-1][4], 4106.0)
        self.assertIn("topped up from FMP daily history (XAUUSD) after 2026-12-11", out["source"])

    def test_disagreeing_lane_leaves_copy_alone(self):
        self.m._fmp_lane_bars = Mock(return_value=self.lane(scale=1.05))
        out = self.m._series_cache_topup(self.cached, "TVC:GOLD")
        self.assertIs(out, self.cached)

    def test_fresh_copy_never_asks_the_lanes(self):
        self.m._now = lambda: datetime(2026, 12, 14, 18, tzinfo=timezone.utc)   # Monday: Friday's bar is current
        self.m._fmp_lane_bars = Mock()
        self.assertIs(self.m._series_cache_topup(self.cached, "TVC:GOLD"), self.cached)
        self.m._fmp_lane_bars.assert_not_called()

    def test_no_lane_answer_serves_copy(self):
        self.m._fmp_lane_bars = Mock(return_value=None)
        self.assertIs(self.m._series_cache_topup(self.cached, "TVC:GOLD"), self.cached)


if __name__ == "__main__":
    unittest.main()
