"""An inflation series that has stopped is never shown as today's (boj-detail, snb-detail)."""
from datetime import datetime, timezone
from eurodollar_consumer_test_support import functions

DAY = datetime(2026, 12, 27, tzinfo=timezone.utc)


def run(fn, area):
    rows = {"rows": [{"area": "US", "cpi": 9.9, "cpi_month": "2026-11"}, {"area": area, "cpi": 2.1, "cpi_month": "2026-09"}]}
    ns = functions(fn, ("fresh_inflation",), {"datetime": datetime, "read_existing": lambda key: rows, "pct_change": lambda obs, days: 1.4})
    fresh = ns["fresh_inflation"]
    assert fresh([("2021-06-01", 101.3), ("2020-06-01", 101.7)], area, DAY) == (2.1, "2026-09", "data/central-banks.json")
    assert fresh([("2026-11-01", 110.0)], area, DAY) == (1.4, "2026-11", "FRED")
    assert fresh([], area, DAY)[0] == 2.1
    ns["read_existing"] = lambda key: None
    assert fresh([("2021-06-01", 101.3)], area, DAY) == (None, None, None)
