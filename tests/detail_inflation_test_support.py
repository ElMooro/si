"""An inflation series that has stopped is never shown as today's (boj-detail, snb-detail)."""
import gzip
import io
import json
from datetime import datetime, timezone
from eurodollar_consumer_test_support import functions

DAY = datetime(2026, 12, 27, tzinfo=timezone.utc)


def bureau(fn):
    """The Statistics Bureau's own yearly change, only while it is current."""
    def answer(obs):
        raw = gzip.compress(json.dumps({"series": [{"id": "other", "obs": [["2026-11-01", 9.0]]}, {"id": "0703010601010030000.M", "obs": obs}]}).encode())

        class Store:
            def get_object(self, Bucket, Key):
                assert Key == "data/warm/natstats/ns-japan/series.json.gz"
                return {"Body": io.BytesIO(raw)}
        return functions(fn, ("bureau_inflation",), {"datetime": datetime, "json": json, "gzip": gzip, "s3": Store(), "S3_BUCKET": "b"})["bureau_inflation"](DAY)
    assert answer([["2026-10-01", 2.9], ["2026-11-01", 2.5]]) == (2.5, "2026-11")
    assert answer([["2021-06-01", -0.4]]) is None and answer([["2027-02-01", 2.0]]) is None and answer([]) is None


def run(fn, area):
    rows = {"rows": [{"area": "US", "cpi": 9.9, "cpi_month": "2026-11"}, {"area": area, "cpi": 2.1, "cpi_month": "2026-09"}]}
    ns = functions(fn, ("fresh_inflation",), {"datetime": datetime, "read_existing": lambda key: rows, "pct_change": lambda obs, days: 1.4, "bureau_inflation": lambda now: None})
    fresh = ns["fresh_inflation"]
    assert fresh([("2021-06-01", 101.3), ("2020-06-01", 101.7)], area, DAY) == (2.1, "2026-09", "data/central-banks.json")
    assert fresh([("2026-11-01", 110.0)], area, DAY) == (1.4, "2026-11", "FRED")
    assert fresh([], area, DAY)[0] == 2.1
    if area == "JP":
        ns["bureau_inflation"] = lambda now: (2.5, "2026-11")
        assert fresh([], area, DAY) == (2.5, "2026-11", "Statistics Bureau of Japan")
        ns["bureau_inflation"] = lambda now: None
        bureau(fn)
    ns["read_existing"] = lambda key: None
    assert fresh([("2021-06-01", 101.3)], area, DAY) == (None, None, None)
