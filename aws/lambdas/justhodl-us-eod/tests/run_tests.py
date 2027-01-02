"""justhodl-us-eod offline tests: the symbol directory, FMP's whole-market file, the session in the warehouse's
envelope, what is refused, and whole runs - beside Massive's file, in its place when it is missing, never over it.
No network, no AWS.  The files here are made up, in the exact shape of the providers' own.

Run: python3 aws/lambdas/justhodl-us-eod/tests/run_tests.py
"""
from datetime import datetime, timezone
import gzip
import io
import json
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))


class FakeS3:
    def __init__(self):
        self.store, self.puts, self.meta = {}, [], {}

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key])}

    def head_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body
        self.puts.append(Key)
        self.meta[Key] = kw.get("Metadata") or {}


sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: FakeS3()))
sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda env, ssm=(): "KEY-NEVER-PRINTED")
sys.modules["fmp_guard"] = types.SimpleNamespace(install=lambda: None)      # the shared door to FMP has its own tests (tests/deployment/test_fmp_guard.py)

import ue_build as B          # noqa: E402
import lambda_function as L   # noqa: E402

DIRECTORY = "\n".join([
    "Nasdaq Traded|Symbol|Security Name|Listing Exchange|Market Category|ETF|Round Lot Size|Test Issue|Financial Status|CQS Symbol|NASDAQ Symbol|NextShares",
    "Y|AAPL|Apple Inc. - Common Stock|Q|Q|N|100|N|N||AAPL|N",
    "Y|BRK.B|Berkshire Hathaway Inc. Class B|N| |N|100|N||BRK.B|BRK.B|N",
    "Y|HPE$C|Hewlett Packard Enterprise Preferred C|N| |N|100|N||HPEpC|HPE-C|N",
    "Y|SPY|SPDR S&P 500 ETF Trust|P| |Y|100|N||SPY|SPY|N",
    "Y|ZTEST|A test issue|Q|G|N|100|Y|N||ZTEST|N",
    "File Creation Time: 1129202621:32|||||||||||",
])


def names(n):
    return ["T%04d" % i for i in range(n)]


def directory_of(tickers):
    head = DIRECTORY.splitlines()
    return "\n".join(head[:5] + ["Y|%s|Made-up Co|Q|Q|N|100|N|N||%s|N" % (t, t) for t in tickers] + head[5:])


def bulk_of(date, tickers, close=10.0, volume=1000, extra=()):
    rows = ["symbol,date,open,low,high,close,adjClose,volume"]
    for i, t in enumerate(tickers):
        c = close + i * 0.01
        rows.append("%s,%s,%.2f,%.2f,%.2f,%.2f,%.2f,%d" % (t, date, c - 0.1, c - 0.2, c + 0.3, c, c, volume + i))
    rows += list(extra)
    return "\n".join(rows)


def massive_of(date, tickers, close=10.0, volume=1000):
    t = B.close_stamp(date)
    res = [{"T": x, "v": volume + i + 0.5, "vw": close, "o": close + i * 0.01 - 0.1, "c": close + i * 0.01, "h": close + i * 0.01 + 0.3, "l": close + i * 0.01 - 0.2, "t": t, "n": 5} for i, x in enumerate(tickers)]
    return {"adjusted": True, "resultsCount": len(res), "results": res, "status": "OK", "request_id": "made-up"}


class World:
    """A bucket and the two providers, for one run."""

    def __init__(self, files, directory=None, by_name=None, status=200):
        self.s3, self.asked, self.files, self.by_name, self.status = FakeS3(), [], files, by_name or {}, status
        self.directory = directory
        L.s3 = self.s3
        L.http = self.http
        L.time.sleep = lambda s: self.asked.append("slept %d" % round(s))

    def http(self, url, timeout=90):
        assert "KEY-NEVER-PRINTED" in url or "nasdaqtrader" in url
        if "nasdaqtrader" in url:
            self.asked.append("directory")
            return (200, self.directory.encode(), 10) if self.directory else (503, b"", 0)
        if "eod-bulk" in url:
            d = url.split("date=")[1][:10]
            self.asked.append("bulk " + d)
            if self.status != 200 or d not in self.files:
                return (self.status if self.status != 200 else 404), b"", 0
            return 200, self.files[d].encode(), len(self.files[d]) // 5
        if "historical-price-eod" in url:
            k = url.split("symbol=")[1].split("&")[0]
            since, d = url.split("from=")[1][:10], url.split("to=")[1][:10]
            assert since < d, "a span of one day is answered empty by the provider: the week before is asked"
            self.asked.append("name " + k)
            row = self.by_name.get(k)
            return 200, json.dumps([dict(row, date=d), dict(row, date=since, close=1.0, open=1.0, high=1.0, low=1.0)] if row else []).encode(), 50
        raise AssertionError("an address the engine has no business asking")

    def put(self, key, obj):
        self.s3.store[key] = gzip.compress(json.dumps(obj).encode())

    def doc(self, key):
        return json.loads(gzip.decompress(self.s3.store[key]))


def small(fn):
    """Run with the floor of a session lowered to the size of these made-up files."""
    def run():
        keep = B.MIN_ROWS
        B.MIN_ROWS = 40
        try:
            fn()
        finally:
            B.MIN_ROWS = keep
    run.__name__ = fn.__name__
    return run


def test_one_spelling_for_a_ticker_across_vendors_and_the_stamp_of_a_session():
    assert B.norm("BRK.B") == B.norm("BRK-B") == B.norm("BRK/B") == "BRK-B"
    assert B.norm("HPEpC") == "HPE-PC" and B.norm("aapl") == "AAPL"
    assert B.close_stamp("2026-11-27") == 1795813200000          # Massive's own stamp on that session's rows: 16:00 New York
    assert B.close_stamp("2026-07-15") == 1784145600000          # and in summer time


def test_the_symbol_directory_gives_the_tickers_in_the_warehouses_spelling():
    uni, etf = B.universe_from_directory(DIRECTORY)
    assert uni == {"AAPL": "AAPL", "BRK-B": "BRK.B", "HPE-PC": "HPEpC", "SPY": "SPY"}       # the test issue and the footer are not tickers
    assert etf == {"SPY"}
    assert B.universe_from_directory("<!DOCTYPE html><html>") == ({}, set())
    assert B.universe_from_sessions([{"results": [{"T": "BRK.B"}, {"T": "ET"}]}]) == {"BRK-B": "BRK.B", "ET": "ET"}


def test_fmps_file_is_read_for_one_date_and_a_row_that_does_not_hold_together_is_left_out():
    text = "\n".join(["symbol,date,open,low,high,close,adjClose,volume", "AAPL,2026-11-24,348.06,345.88,354.4,354.07,354.07,41270446",
                      "BRK-B,2026-11-24,574.0,571.34,579.79,577.21,577.21,4044504", "7203.T,2026-11-24,2900,2880,2920,2910,2910,100",
                      "OLD,2026-11-21,5,4,6,5,5,10", "BAD1,2026-11-24,5,6,4,5,5,10", "BAD2,2026-11-24,0,0,0,0,0,0", "BAD3,2026-11-24,5,4,6,,5,10"])
    rows, counts = B.parse_bulk(text, "2026-11-24")
    assert set(rows) == {"AAPL", "BRK-B", "7203-T"} and rows["AAPL"] == (348.06, 354.4, 345.88, 354.07, 41270446.0)
    assert counts == {"lines": 7, "dated": 6, "other_dates": 1, "broken": 3}
    assert B.parse_bulk("a,b\n1,2", "2026-11-24")[0] == {}


def test_the_session_is_in_massives_envelope_without_the_two_fields_fmp_does_not_carry():
    uni, _ = B.universe_from_directory(DIRECTORY)
    rows = {"AAPL": (348.06, 354.4, 345.88, 354.07, 41270446.0), "BRK-B": (574.0, 579.79, 571.34, 577.21, 4044504.0), "7203-T": (1, 1, 1, 1, 1)}
    doc = B.session(rows, uni, "2026-11-24", "2026-11-25T02:44:00+00:00", "the directory", by_name={"SPY": (715.15, 720.93, 712.14, 718.78, 64343213.0)})
    assert [r["T"] for r in doc["results"]] == ["AAPL", "BRK.B", "SPY"]          # the warehouse's spelling, a foreign listing left out
    assert doc["results"][1] == {"T": "BRK.B", "v": 4044504.0, "o": 574.0, "c": 577.21, "h": 579.79, "l": 571.34, "t": B.close_stamp("2026-11-24")}
    assert doc["resultsCount"] == doc["count"] == doc["queryCount"] == 3 and doc["status"] == "OK" and doc["adjusted"] is True
    s = doc["stand_in"]
    assert s["not_carried"] == ["vw", "n"] and s["asked_by_name"] == 1 and s["names"] == 3 and s["session"] == "2026-11-24" and "not Massive's own" in s["note"]
    assert all("vw" not in r and "n" not in r for r in doc["results"])


@small
def test_what_is_not_a_session_is_refused():
    t = names(50)
    uni = {x: x for x in t}
    rows, _ = B.parse_bulk(bulk_of("2026-11-24", t), "2026-11-24")
    good = B.session(rows, uni, "2026-11-24", "now", "u")
    assert B.check(good, 50) == []
    assert "fewer than" in B.check(B.session({k: rows[k] for k in t[:30]}, uni, "2026-11-24", "now", "u"))[0]
    assert "against 100 the session before" in B.check(good, 100)[0]
    quiet, _ = B.parse_bulk(bulk_of("2026-11-24", t, volume=-49), "2026-11-24")      # most names did not trade
    assert "six names in ten" in " ".join(B.check(B.session({k: (v[0], v[1], v[2], v[3], max(0.0, v[4])) for k, v in quiet.items()}, uni, "2026-11-24", "now", "u"), 50))
    before = B.session(rows, uni, "2026-11-23", "now", "u")                           # the same figures a day later
    assert "repeat the session before" in " ".join(B.check(good, 50, before))
    assert B.copy_share(good, massive_of("2026-11-23", t, close=11.0)) == 0.0


@small
def test_beside_massives_file_the_session_is_kept_and_measured_and_massives_is_untouched():
    t = names(60)
    w = World({"2026-11-24": bulk_of("2026-11-24", t[:58])}, directory=directory_of(t), by_name={"T0058": {"open": 10.5, "high": 10.9, "low": 10.4, "close": 10.58, "volume": 1058}})
    w.put(L.MASSIVE % ("2026", "2026-11-23"), massive_of("2026-11-23", t, close=9.0, volume=200000))
    w.put(L.MASSIVE % ("2026", "2026-11-24"), massive_of("2026-11-24", t))
    theirs = w.s3.store[L.MASSIVE % ("2026", "2026-11-24")]
    out = L.lambda_handler({"dates": ["2026-11-24"]}, None)
    rec = out["sessions"]["2026-11-24"]
    assert rec["names"] == 59 and rec["asked_by_name"] == 2 and rec["answered_by_name"] == 1       # two names the file lacked were asked by name, one answered
    assert rec["by_name"] == {"answered": 1, "no row of that session": 1}
    assert [a for a in w.asked if a.startswith("name")] == ["name T0059", "name T0058"]                 # one at a time, the most traded first
    c = rec["compared"]
    assert c["both"] == 59 and c["theirs"] == 60 and c["close_within_0_1_pct"] == 100.0 and c["ohlc_within_0_2_pct"] == 100.0 and c["same_stamp"] is True
    assert c["missing_most_traded"] == ["T0059"] and 0.99 < c["volume_ratio_median"] < 1.0
    assert w.s3.store[L.MASSIVE % ("2026", "2026-11-24")] == theirs and "stands_in" not in rec           # Massive's file is as it was
    own = w.doc(L.OWN % ("2026", "2026-11-24"))
    assert own["resultsCount"] == 59 and own["stand_in"]["session"] == "2026-11-24"
    assert L.KEEP % ("2026", "2026-11-24") in w.s3.store and L.UNIVERSE in w.s3.store                  # FMP's file and the directory, as they came
    man = json.loads(gzip.decompress(w.s3.store[L.MANIFEST]))
    assert man["stands_in_for"] == [] and man["sessions"]["2026-11-24"]["compared"]["both"] == 59 and man["not_carried"] == ["vw", "n"]


@small
def test_where_massives_file_is_missing_the_session_is_written_in_its_place_and_never_over_a_file_that_is_there():
    t = names(60)
    w = World({"2026-11-24": bulk_of("2026-11-24", t)}, directory=directory_of(t))
    w.put(L.MASSIVE % ("2026", "2026-11-23"), massive_of("2026-11-23", t, close=9.0))
    out = L.lambda_handler({"dates": ["2026-11-24"]}, None)
    rec = out["sessions"]["2026-11-24"]
    key = L.MASSIVE % ("2026", "2026-11-24")
    assert rec.get("stands_in") and out["stands_in_for"] == ["2026-11-24"] and "compared" not in rec
    doc = w.doc(key)
    assert doc["resultsCount"] == 60 and doc["stand_in"]["source"].startswith("FMP") and w.s3.meta[key]["stand-in"] == "fmp-eod-bulk"
    assert doc == w.doc(L.OWN % ("2026", "2026-11-24"))
    assert [r for r in doc["results"] if r["T"] == "T0003"][0] == {"T": "T0003", "v": 1003.0, "o": 9.93, "c": 10.03, "h": 10.33, "l": 9.83, "t": B.close_stamp("2026-11-24")}
    # the per-ticker fold reads it as it reads Massive's: T and t there, the two missing fields simply absent
    assert all(r.get("T") and r.get("t") is not None and r.get("vw") is None and r.get("n") is None for r in doc["results"])
    # {"fill": false} keeps out of Massive's folder
    w2 = World({"2026-11-24": bulk_of("2026-11-24", t)}, directory=directory_of(t))
    w2.put(L.MASSIVE % ("2026", "2026-11-23"), massive_of("2026-11-23", t, close=9.0))
    out2 = L.lambda_handler({"dates": ["2026-11-24"], "fill": False}, None)
    assert key not in w2.s3.store and L.OWN % ("2026", "2026-11-24") in w2.s3.store and out2["stands_in_for"] == []


@small
def test_a_holiday_a_file_that_did_not_come_and_a_dry_run():
    t = names(60)
    # a holiday: FMP's file of that date holds other markets only
    w = World({"2026-11-26": bulk_of("2026-11-26", ["7203.T", "VOD.L"])}, directory=directory_of(t))
    w.put(L.MASSIVE % ("2026", "2026-11-25"), massive_of("2026-11-25", t))
    out = L.lambda_handler({"dates": ["2026-11-26"]}, None)
    assert "no_session" in out["sessions"]["2026-11-26"] and L.MASSIVE % ("2026", "2026-11-26") not in w.s3.store and L.OWN % ("2026", "2026-11-26") not in w.s3.store
    # FMP did not answer: nothing is written for that session
    w = World({}, directory=directory_of(t), status=429)
    out = L.lambda_handler({"dates": ["2026-11-24"]}, None)
    assert out["sessions"]["2026-11-24"]["not_read"].endswith("HTTP 429") and not [k for k in w.s3.puts if "grouped" in k]
    # the directory did not answer and none is kept: the tickers of the session before are the universe
    w = World({"2026-11-24": bulk_of("2026-11-24", t)})
    w.put(L.MASSIVE % ("2026", "2026-11-23"), massive_of("2026-11-23", t, close=9.0))
    out = L.lambda_handler({"dates": ["2026-11-24"]}, None)
    assert out["sessions"]["2026-11-24"]["names"] == 60 and "2026-11-23" in out["sessions"]["2026-11-24"]["universe"]
    # a dry run builds and compares and writes nothing at all
    w = World({"2026-11-24": bulk_of("2026-11-24", t)}, directory=directory_of(t))
    w.put(L.MASSIVE % ("2026", "2026-11-23"), massive_of("2026-11-23", t, close=9.0))
    n = len(w.s3.store)
    out = L.lambda_handler({"dates": ["2026-11-24"], "dry_run": True}, None)
    assert out["sessions"]["2026-11-24"]["names"] == 60 and len(w.s3.store) == n and w.s3.puts == []


@small
def test_the_daily_run_asks_once_a_session_a_minute_apart_and_a_settled_session_is_not_asked_again():
    t = names(60)
    now = datetime(2026, 11, 25, 2, 44, tzinfo=timezone.utc)                 # Tuesday evening in New York: Tuesday's session closed 5 h 44 min ago
    assert L.due(now) == ["2026-11-24", "2026-11-23", "2026-11-20", "2026-11-19"]
    assert L.due(datetime(2026, 11, 24, 23, 0, tzinfo=timezone.utc))[0] == "2026-11-23"      # two hours after the close is too soon
    files = {d: bulk_of(d, t, close=10.0 + i) for i, d in enumerate(["2026-11-24", "2026-11-23", "2026-11-20", "2026-11-19"])}
    w = World(files, directory=directory_of(t))
    for i, d in enumerate(["2026-11-24", "2026-11-23", "2026-11-20", "2026-11-19", "2026-11-18"]):
        w.put(L.MASSIVE % ("2026", d), massive_of(d, t, close=10.0 + i))

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now
    L.datetime = Clock
    try:
        out = L.lambda_handler({}, None)
        assert [a for a in w.asked if a.startswith("bulk") or a.startswith("slept")] == ["bulk 2026-11-24", "slept 61", "bulk 2026-11-23", "slept 61", "bulk 2026-11-20"]
        assert "waiting" in out["sessions"]["2026-11-19"] and out["fmp"]["whole_market_files_asked"] == 3
        assert all(out["sessions"][d]["compared"]["close_within_0_1_pct"] == 100.0 for d in ("2026-11-24", "2026-11-23", "2026-11-20"))
        w.asked.clear()
        out = L.lambda_handler({}, None)                                     # the next run: only the one left over
        assert [a for a in w.asked if a.startswith("bulk")] == ["bulk 2026-11-19"]
        assert out["sessions"]["2026-11-24"]["skipped"] and out["stands_in_for"] == []
    finally:
        L.datetime = datetime


def test_the_key_is_never_in_what_the_engine_prints_or_returns_and_it_starts_no_engine():
    src = open(os.path.join(HERE, "..", "source", "lambda_function.py"), encoding="utf-8").read()
    assert "print(url" not in src and "str(exc)" not in src and "lambda_client" not in src and ".invoke(" not in src
    assert src.count("apikey=%s") == 2 and "polygon.io" not in src and "massive.com" not in src        # it asks FMP and the directory, never Massive


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in tests:
        fn()
    print("%d tests passed" % len(tests))
