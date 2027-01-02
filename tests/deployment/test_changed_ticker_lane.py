"""2026-12-22: the series lane asks FMP for a listing under the ticker it trades by now (NYSE:BK -> BNY), so its history goes on."""
import gzip
import io
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "aws/lambdas/justhodl-symdir/source"))
import fmp_lane as F  # noqa: E402


class S3:
    def __init__(self, docs):
        self.docs, self.put = docs, {}

    def get_object(self, Bucket, Key):
        from datetime import datetime, timezone
        return {"Body": io.BytesIO(self.docs[Key]), "LastModified": datetime.now(timezone.utc)}

    def put_object(self, Bucket, Key, Body, **kw):
        self.put[Key] = json.loads(gzip.decompress(Body))


def _rows(n):
    return [["2026-01-%02d" % (i + 1), 1.0, 1.0, 1.0, 1.0, None] for i in range(n)]


def _with(asked, run, forget=False):
    """The lane with FMP answered here, put back as it was afterwards (this suite calls tests with no fixtures)."""
    was = F.history, F.key, dict(F._CHANGED)
    F.history, F.key = (lambda sym, pages=4: asked.append(sym) or _rows(20)), (lambda: "k")
    F._CHANGED.update({"at": 0.0, "map": {}})
    try:
        return run()
    finally:
        F.history, F.key = was[:2]
        F._CHANGED.update(was[2])


def test_the_new_ticker_is_asked_first_and_an_old_bank_is_replaced():
    old = gzip.compress(json.dumps({"fmp_symbol": "BK", "ohlc": _rows(9)}).encode())
    s3 = S3({F.CHANGES: json.dumps({"renamed": {"BK": {"to": "BNY"}, "ZZ": {"to": "BF.B"}}}).encode(), F._s3_key("NYSE:BK"): old})
    asked = []

    def run():
        out = F.bars(s3, "b", "NYSE:BK")
        assert asked == ["BNY"] and out["fmp_symbol"] == "BNY" and len(out["ohlc"]) == 20
        assert F.now_called(s3, "b", "NYSE:ZZ") == "BF-B" and F.now_called(s3, "b", "NASDAQ:AAPL") is None and F.now_called(s3, "b", "XETR:BK") is None
    _with(asked, run)


def test_without_the_list_nothing_changes():
    asked = []
    out = _with(asked, lambda: F.bars(S3({}), "b", "NYSE:BK"))
    assert out["fmp_symbol"] == "BK" and asked == ["BK"]


def test_a_new_ticker_that_starts_on_the_day_of_the_change_keeps_the_days_before():
    day = lambda m, d, c: ["2026-%02d-%02d" % (m, d), c, c, c, c, None]  # noqa: E731
    books = {"SKYD": [day(10, 6 + i, 10.0) for i in range(12)], "PSKY": [day(9, 10 + i, 9.8) for i in range(20)] + [day(10, 5, 9.8)]}
    s3 = S3({F.CHANGES: json.dumps({"renamed": {"PSKY": {"to": "SKYD", "on": "2026-10-06"}}}).encode()})

    def lane():
        F.history = lambda sym, pages=4: books[sym]
        return F.bars(s3, "b", "NASDAQ:PSKY")
    out = _with([], lane)
    assert out["fmp_symbol"] == "SKYD" and len(out["ohlc"]) == 33 and out["ohlc"][20][0] == "2026-10-05" and out["ohlc"][21][0] == "2026-10-06"
    books["PSKY"][-1] = day(10, 5, 30.0)
    assert len(_with([], lane)["ohlc"]) == 12, "a price that jumps is another company"
