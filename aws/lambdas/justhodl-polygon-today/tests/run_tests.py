"""Offline tests for justhodl-polygon-today: the forming-bar filter, the session stamp, the handler's skip rules and its
artifact (stubbed S3, stubbed snapshot, fixed clock). No network, no AWS."""
from datetime import datetime, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo
import gzip
import importlib.util
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "source")
sys.path[:0] = [SRC]
BEGUN = []
sys.modules["chain_guard"] = SimpleNamespace(begin=lambda event, context=None: BEGUN.append(event) or 0)
sys.modules["managed_secret"] = SimpleNamespace(managed_secret=lambda env_names, ssm_names=(), region="us-east-1": "fixture-key")
sys.modules["fmp_guard"] = SimpleNamespace(install=lambda: None)      # the shared door to FMP has its own tests (tests/deployment/test_fmp_guard.py)


class S3Stub:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objects[Key] = Body

    def doc(self, key):
        raw = self.objects[key]
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


_boto = SimpleNamespace(client=lambda *a, **k: S3Stub())
sys.modules["boto3"] = _boto
spec = importlib.util.spec_from_file_location("lf", os.path.join(SRC, "lambda_function.py"))
lf = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lf)
NY = ZoneInfo("America/New_York")


def ms(dt):
    return int(dt.timestamp() * 1000)


def snapshot_doc(now_ny):
    """A snapshot like Polygon's at 09:52 ET on 2026-11-10 (ops 6768): day blocks for the session, a few stale names."""
    upd = ms(now_ny) - 15 * 60 * 1000
    yesterday = ms(datetime(2026, 11, 9, 16, 0, tzinfo=NY))
    return {"status": "OK", "count": 6, "tickers": [
        {"ticker": "SPY", "updated": upd * 1_000_000, "day": {"o": 747.94, "h": 749.16, "l": 747.05, "c": 749.115, "v": 3594789.03, "vw": 748.4}, "prevDay": {"c": 752.69}},
        {"ticker": "AAPL", "updated": upd * 1_000_000, "day": {"o": 351.35, "h": 353.87, "l": 350, "c": 350.67, "v": 2670219, "vw": 351.1}, "prevDay": {"c": 350.69}},
        {"ticker": "STALE", "updated": yesterday * 1_000_000, "day": {"o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 100}, "prevDay": {"c": 1.4}},       # last touched yesterday
        {"ticker": "NOTRD", "updated": upd * 1_000_000, "day": {"o": 0, "h": 0, "l": 0, "c": 0, "v": 0}, "prevDay": {"c": 9.9}},                   # no print today
        {"ticker": "PRE", "updated": ms(datetime(2026, 11, 10, 8, 55, tzinfo=NY)) * 1_000_000, "day": {"o": 5, "h": 5, "l": 5, "c": 5, "v": 10}}, # pre-market only
        {"ticker": "bad", "updated": "x", "day": {"c": 1}},
    ]}


def test_forming_rows_keeps_only_this_session():
    now_ny = datetime(2026, 11, 10, 9, 52, tzinfo=NY)
    rows, newest, n_stale = lf.forming_rows(snapshot_doc(now_ny)["tickers"], now_ny.astimezone(timezone.utc))
    assert set(rows) == {"SPY", "AAPL"}, rows
    assert rows["SPY"][:6] == [747.94, 749.16, 747.05, 749.115, 3594789.0, 748.4] and rows["SPY"][6] == ms(now_ny) - 15 * 60 * 1000
    assert newest == ms(now_ny) - 15 * 60 * 1000 and n_stale == 2, (newest, n_stale)


def test_session_open_stamp_matches_the_bank_convention():
    assert lf.session_open_ts(datetime(2026, 11, 10).date()) == 1794321000            # 09:30 EST
    assert lf.session_open_ts(datetime(2026, 7, 1).date()) == int(datetime(2026, 7, 1, 9, 30, tzinfo=NY).timestamp())   # 09:30 EDT


def test_handler_writes_the_overlay_and_the_manifest():
    now_ny = datetime(2026, 11, 10, 9, 52, tzinfo=NY)
    lf.S3 = S3Stub()
    lf.snapshot = lambda key: (snapshot_doc(now_ny), "https://api.massive.com")
    out = lf.lambda_handler({"trigger": "test"}, None, now=now_ny.astimezone(timezone.utc))
    assert out["wrote"] is True and out["n"] == 2 and out["session"] == "2026-11-10" and out["sample_spy"][3] == 749.115, out
    body = lf.S3.doc(lf.OUT_KEY)
    assert body["session"] == "2026-11-10" and body["t"] == 1794321000 and body["delay_minutes"] == 15 and body["n"] == 2 and body["fields"][:4] == ["o", "h", "l", "c"]
    assert body["rows"]["AAPL"][3] == 350.67 and body["as_of"].startswith("2026-11-10T14:37")
    man = lf.S3.doc(lf.MANIFEST_KEY)
    assert man["n"] == 2 and man["n_tickers"] == 6 and man["n_stale"] == 2 and "SPY" in man["sample"] and man["key"] == lf.OUT_KEY
    assert BEGUN and BEGUN[-1] == {"trigger": "test"}


def test_handler_skips_outside_the_session_and_without_forming_bars():
    lf.S3 = S3Stub()
    calls = []
    lf.snapshot = lambda key: calls.append(key) or ({"status": "OK", "tickers": []}, "h")
    pre = lf.lambda_handler({}, None, now=datetime(2026, 11, 10, 9, 10, tzinfo=NY).astimezone(timezone.utc))
    assert pre["wrote"] is False and "before 09:30" in pre["why"] and not calls and not lf.S3.objects
    sat = lf.lambda_handler({}, None, now=datetime(2026, 11, 14, 11, 0, tzinfo=NY).astimezone(timezone.utc))
    assert sat["wrote"] is False and not calls
    empty = lf.lambda_handler({}, None, now=datetime(2026, 11, 10, 9, 40, tzinfo=NY).astimezone(timezone.utc))
    assert empty["wrote"] is False and "no forming day bar" in empty["why"] and calls == ["fixture-key"] and not lf.S3.objects


DIRECTORY = "Nasdaq Traded|Symbol|Security Name|Listing Exchange|Market Category|ETF|Round Lot Size|Test Issue|Financial Status|CQS Symbol|NASDAQ Symbol|NextShares\n" + "".join(
    "Y|%s|x|N| |N|100|%s| |%s|%s|N\n" % (sym, test, cqs, sym) for sym, cqs, test in (("SPY", "SPY", "N"), ("AAPL", "", "N"), ("BRK.B", "BRK.B", "N"), ("ZTEST", "ZTEST", "Y"))) + "".join(
    "Y|N%04d|x|Q|Q|N|100|N|N||N%04d|N\n" % (i, i) for i in range(3100)) + "File Creation Time: 1201202616:00|||||||||||\n"


def quotes(now_ny):
    stamp = int(now_ny.timestamp()) - 60
    q = [{"symbol": "SPY", "price": 749.10, "open": 747.94, "dayHigh": 749.05, "dayLow": 747.05, "volume": 3594789, "previousClose": 752.69, "timestamp": stamp},   # the range trails the last price by a tick
         {"symbol": "BRK-B", "price": 501.5, "open": 500.0, "dayHigh": 502.0, "dayLow": 499.5, "volume": 1200, "timestamp": stamp - 30},
         {"symbol": "AAPL", "price": 350.67, "open": 351.35, "dayHigh": 353.87, "dayLow": 350.0, "volume": 2670219, "timestamp": stamp},
         {"symbol": "STALE", "price": 1.5, "open": 1.0, "dayHigh": 2.0, "dayLow": 0.5, "volume": 100, "timestamp": int(datetime(2026, 11, 9, 16, 0, tzinfo=NY).timestamp())},
         {"symbol": "NOTUS.L", "price": 9.0, "open": 9.0, "dayHigh": 9.0, "dayLow": 9.0, "volume": 5, "timestamp": stamp},      # not listed in the United States
         {"symbol": "ZTEST", "price": 9.0, "open": 9.0, "dayHigh": 9.0, "dayLow": 9.0, "volume": 5, "timestamp": stamp},        # a test issue
         {"symbol": "bad", "price": "x"}]
    return q + [{"symbol": "N%04d" % i, "price": 10.5, "open": 10.0, "dayHigh": 11.0, "dayLow": 9.0, "volume": 100 + i, "timestamp": stamp} for i in range(3100)]


class S3Read(S3Stub):
    def get_object(self, Bucket, Key):
        import io
        return {"Body": io.BytesIO(self.objects[Key])}


def refused(key):
    raise RuntimeError("https://api.massive.com: HTTP Error 403: Forbidden apiKey=fixture-key")


def test_when_massive_refuses_the_forming_bars_come_from_fmp_quotes_in_the_warehouse_spelling():
    now_ny = datetime(2026, 12, 1, 11, 30, tzinfo=NY)
    lf.S3 = S3Read()
    lf.S3.objects[lf.UNIVERSE_KEY] = gzip.compress(DIRECTORY.encode())
    asked = []
    real_snapshot, real_quotes = lf.snapshot, lf.fmp_quotes
    lf.snapshot, lf.fmp_quotes = refused, lambda key: (asked.append(key) or quotes(now_ny), ["NASDAQ", "NYSE", "AMEX"])
    try:
        out = lf.lambda_handler({}, None, now=now_ny.astimezone(timezone.utc))
    finally:
        lf.snapshot, lf.fmp_quotes = real_snapshot, real_quotes
    assert out["wrote"] is True and out["stand_in"] is True and out["massive"] == "RuntimeError" and out["n"] == 3103 and asked == ["fixture-key"], out
    assert "fixture-key" not in json.dumps(out) and "apiKey" not in json.dumps(out)
    body = lf.S3.doc(lf.OUT_KEY)
    assert body["version"] == lf.VERSION and body["session"] == "2026-12-01" and body["stand_in"]["source"] == "fmp-batch-exchange-quote" and body["stand_in"]["why"] == "RuntimeError"
    assert body["rows"]["SPY"] == [747.94, 749.1, 747.05, 749.1, 3594789.0, None, (int(now_ny.timestamp()) - 60) * 1000]      # the high is never under the last price
    assert "BRK.B" in body["rows"] and "BRK-B" not in body["rows"] and "STALE" not in body["rows"] and "NOTUS.L" not in body["rows"] and "ZTEST" not in body["rows"]
    assert body["delay_minutes"] == 1 and body["as_of"].startswith("2026-12-01T16:29") and body["fields"][5] == "vw"
    man = lf.S3.doc(lf.MANIFEST_KEY)
    assert man["stand_in"]["exchanges"] == ["NASDAQ", "NYSE", "AMEX"] and man["host"] == "fmp:batch-exchange-quote" and man["n"] == 3103
    # five minutes later the files are not downloaded again; at fifteen they are
    from datetime import timedelta
    lf.snapshot, lf.fmp_quotes = refused, lambda key: ([], [])
    try:
        soon = lf.lambda_handler({}, None, now=now_ny.astimezone(timezone.utc) + timedelta(minutes=5))
        later = lf.lambda_handler({}, None, now=now_ny.astimezone(timezone.utc) + timedelta(minutes=15))
    finally:
        lf.snapshot, lf.fmp_quotes = real_snapshot, real_quotes
    assert soon["wrote"] is False and "every 15 minutes" in soon["why"] and soon["massive"] == "RuntimeError", soon
    assert "every 15 minutes" not in later["why"], later


def test_quotes_that_do_not_make_a_session_are_not_written_and_massive_stays_first():
    now_ny = datetime(2026, 12, 1, 11, 30, tzinfo=NY)
    lf.S3 = S3Read()
    lf.S3.objects[lf.UNIVERSE_KEY] = gzip.compress(DIRECTORY.encode())
    real_snapshot, real_quotes = lf.snapshot, lf.fmp_quotes
    lf.snapshot, lf.fmp_quotes = refused, lambda key: (quotes(now_ny)[:50], ["NASDAQ"])
    try:
        out = lf.lambda_handler({}, None, now=now_ny.astimezone(timezone.utc))
        assert out["wrote"] is False and "do not make a session" in out["why"] and lf.OUT_KEY not in lf.S3.objects and "fixture-key" not in json.dumps(out), out
        lf.snapshot, lf.fmp_quotes = (lambda key: (snapshot_doc(now_ny), "https://api.massive.com")), lambda key: (_ for _ in ()).throw(AssertionError("FMP is not asked while Massive answers"))
        out = lf.lambda_handler({}, None, now=now_ny.astimezone(timezone.utc))
        assert out["wrote"] is True and "stand_in" not in out and "stand_in" not in lf.S3.doc(lf.OUT_KEY) and lf.S3.doc(lf.MANIFEST_KEY)["stand_in"] is None
    finally:
        lf.snapshot, lf.fmp_quotes = real_snapshot, real_quotes
    assert lf.norm("HPEpC") == "HPE-PC" and lf.norm("brk/b") == "BRK-B" and lf.universe() != {} and lf.stand_in_rows([{"symbol": "SPY"}], {"SPY": "SPY"}, now_ny.astimezone(timezone.utc))[0] == {}


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
    print("justhodl-polygon-today tests: all green")
