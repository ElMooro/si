"""justhodl-exchange-bars offline tests: the provider's rows -> the bank's document, what is asked, what is refused, whole runs.
No network, no AWS.  The rows here are made up, in the exact shape of the provider's own.

Run: python3 aws/lambdas/justhodl-exchange-bars/tests/run_tests.py
"""
from datetime import date, datetime, timedelta, timezone
import gzip
import io
import json
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))


class FakeS3:
    def __init__(self):
        self.store, self.puts = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body
        self.puts.append(Key)


FAKE = FakeS3()
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: FAKE))
sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda env, ssm=(): "KEY-NEVER-PRINTED")

import xb_build as B                    # noqa: E402
import lambda_function as L             # noqa: E402
import massive_standin as MS            # noqa: E402

L.s3 = FAKE
L.time.sleep = lambda s: None
NOW = datetime(2026, 12, 2, 0, 20, tzinfo=timezone.utc)


def provider(symbol, lo, hi, base=100.0):
    a, b = date.fromisoformat(lo), date.fromisoformat(hi)
    out = []
    d = b
    while d >= a:
        if d >= date(2020, 1, 1):
            k = (d - date(2020, 1, 1)).days
            out.append({"symbol": symbol, "date": d.isoformat(), "open": base + k, "high": base + k + 2, "low": base + k - 1, "close": base + k + 1,
                        "volume": 10 + k, "change": 1, "changePercent": 1, "vwap": base + k})
        d -= timedelta(days=1)
    return out


class World:
    def __init__(self, now, refuse=()):
        self.now, self.asked, self.refuse = now, [], set(refuse)

    def ask(self, symbol, lo, hi, key):
        assert key == "KEY-NEVER-PRINTED"
        self.asked.append((symbol, lo, hi))
        if symbol in self.refuse:
            return None, "HTTP 402"
        return provider(symbol, lo, hi), None

    def use(self, clear=True):
        if clear:
            FAKE.store.clear()
        FAKE.puts.clear()
        L.ask = self.ask
        world = self

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return world.now
        L.datetime = Clock
        return self


def doc_at(key):
    raw = FAKE.store[key]
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def test_rows_are_taken_as_they_came_and_a_bad_row_is_left_out():
    got = B.rows_of([{"symbol": "BTCUSD", "date": "2026-12-01", "open": 1, "high": 2, "low": 1, "close": 2, "volume": 5, "vwap": 9},
                     {"symbol": "BTCUSD", "date": "2026-11-30 00:00:00", "close": "3"}, {"symbol": "ETHUSD", "date": "2026-11-29", "close": 4},
                     {"symbol": "BTCUSD", "date": "bad", "close": 4}, {"symbol": "BTCUSD", "date": "2026-11-28", "close": 0}, "x"], "BTCUSD")
    assert got == {"2026-12-01": {"date": "2026-12-01", "open": 1.0, "high": 2.0, "low": 1.0, "close": 2.0, "volume": 5.0}, "2026-11-30": {"date": "2026-11-30", "close": 3.0}}
    assert B.rows_of({"historical": [{"date": "2026-12-01", "close": 2}]}, "X") == {"2026-12-01": {"date": "2026-12-01", "close": 2.0}}
    assert B.rows_of(None, "X") == {} and B.rows_of({"Error Message": "x"}, "X") == {}


def test_the_first_run_asks_the_whole_history_and_a_later_run_only_the_last_days():
    w = B.windows(None, "2026-12-02")
    assert w[0] == ("2021-12-29", "2026-12-02") and w[-1][0] == "2015-01-01" and len(w) == 3
    assert all(a[0] == (date.fromisoformat(b[1]) + timedelta(days=1)).isoformat() for a, b in zip(w, w[1:])), "no day asked twice, none left out"
    assert B.windows("2026-11-30", "2026-12-02") == [("2026-11-24", "2026-12-02")]


def test_the_day_still_running_is_not_kept_and_a_correction_is_taken():
    kept = [{"date": "2026-11-30", "close": 5.0}, {"date": "2026-11-29", "close": 4.0}]
    doc, added, changed = B.merge(kept, {"2026-12-02": {"date": "2026-12-02", "close": 9.0}, "2026-12-01": {"date": "2026-12-01", "close": 6.0},
                                         "2026-11-30": {"date": "2026-11-30", "close": 5.5}}, "2026-12-02")
    assert [r["date"] for r in doc] == ["2026-12-01", "2026-11-30", "2026-11-29"] and (added, changed) == (1, 1) and doc[1]["close"] == 5.5


def test_what_is_not_a_history_is_refused():
    days = [{"date": (date(2026, 1, 1) + timedelta(days=k)).isoformat(), "close": 100.0 + k} for k in range(40)]
    assert B.check(days, None) is None
    assert "not a history" in B.check(days[:5], None)
    assert "fewer days" in B.check(days[:35], days)
    slip = [dict(r) for r in days]
    slip[-1]["close"] = 13900.0
    assert "times the day before" in B.check(slip, days[:-1]) and B.check(slip, slip) is None, "only what a run brings is judged"


def test_a_first_run_fills_what_the_price_bank_lacks_and_leaves_the_rest_to_it():
    w = World(NOW).use()
    FAKE.store[L.PRICE_BANK + "ADAUSD.json.gz"] = gzip.compress(json.dumps([{"date": "2026-12-01", "close": 1.0}]).encode())
    FAKE.store[L.PRICE_BANK + "LINKUSD.json.gz"] = gzip.compress(json.dumps([{"date": "2026-10-01", "close": 1.0}]).encode())       # stale there: ours to keep
    try:
        out = L.lambda_handler({"symbols": ["BTCUSD", "ADAUSD", "LINKUSD", "AUDJPY"]}, None)
        assert out["symbols"]["ADAUSD"] == {"left_to_the_price_bank": "2026-12-01"} and ("ADAUSD", ) not in [a[:1] for a in w.asked]
        for s in ("BTCUSD", "LINKUSD", "AUDJPY"):
            rec = out["symbols"][s]
            assert rec["written"] and rec["newest"] == "2026-12-01" and rec["first"] == "2020-01-01" and rec["days"] == rec["added"] == 2527, rec
        doc = doc_at(L.ROOT + "BTCUSD.json.gz")
        assert doc[0]["date"] == "2026-12-01" and set(doc[0]) == {"date", "open", "high", "low", "close", "volume"} and len(doc) == 2527
        assert sorted(k for k in FAKE.puts) == sorted([L.ROOT + "AUDJPY.json.gz", L.ROOT + "BTCUSD.json.gz", L.ROOT + "LINKUSD.json.gz", L.MANIFEST])
        man = doc_at(L.MANIFEST)
        assert man["symbols"]["BTCUSD"]["newest"] == "2026-12-01" and "KEY-NEVER-PRINTED" not in json.dumps(man) and out["fmp_requests"] == 9
    finally:
        L.datetime = datetime


def test_the_next_day_asks_one_short_span_and_an_unchanged_symbol_is_not_written_again():
    w = World(NOW).use()
    try:
        L.lambda_handler({"symbols": ["BTCUSD"]}, None)
        w.asked.clear()
        FAKE.puts.clear()
        again = L.lambda_handler({"symbols": ["BTCUSD"]}, None)                 # the same day: nothing new
        assert w.asked == [("BTCUSD", "2026-11-25", "2026-12-02")] and again["symbols"]["BTCUSD"]["added"] == 0 and FAKE.puts == [L.MANIFEST]
        w.now = NOW + timedelta(days=1)
        w.asked.clear()
        nxt = L.lambda_handler({"symbols": ["BTCUSD"]}, None)
        assert w.asked == [("BTCUSD", "2026-11-25", "2026-12-03")] and nxt["symbols"]["BTCUSD"]["added"] == 1 and nxt["symbols"]["BTCUSD"]["newest"] == "2026-12-02"
    finally:
        L.datetime = datetime


def test_a_dry_run_writes_nothing_and_a_refusal_keeps_what_is_there():
    w = World(NOW).use()
    try:
        out = L.lambda_handler({"dry_run": True, "symbols": ["BTCUSD"]}, None)
        assert out["dry_run"] and out["symbols"]["BTCUSD"]["days"] == 2527 and FAKE.puts == []
        L.lambda_handler({"symbols": ["BTCUSD"]}, None)
        before = FAKE.store[L.ROOT + "BTCUSD.json.gz"]
        w2 = World(NOW + timedelta(days=1), refuse={"BTCUSD"}).use(clear=False)
        out = L.lambda_handler({"symbols": ["BTCUSD"]}, None)
        assert out["symbols"]["BTCUSD"] == {"not_read": "HTTP 402"} and FAKE.store[L.ROOT + "BTCUSD.json.gz"] == before and w2.asked
    finally:
        L.datetime = datetime


def test_the_stand_in_reads_this_folder_for_a_coin_and_a_cross():
    World(NOW).use()
    try:
        L.lambda_handler({"symbols": ["BTCUSD", "AUDJPY"]}, None)
    finally:
        L.datetime = datetime
    MS._S3 = FAKE
    MS._series_cache.clear()
    at = datetime(2026, 12, 2, 14, 0, tzinfo=timezone.utc)
    d = json.loads(MS.stand_in("https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/range/1/day/2026-11-28/2026-12-01?adjusted=true&apiKey=K", at))
    assert [datetime.fromtimestamp(r["t"] / 1000, timezone.utc).strftime("%m-%d %H") for r in d["results"]] == ["11-28 00", "11-29 00", "11-30 00", "12-01 00"]
    d = json.loads(MS.stand_in("https://api.massive.com/v2/aggs/ticker/C:AUDJPY/range/1/day/2026-11-27/2026-12-01?adjusted=true&sort=asc&limit=50000", at))
    assert len(d["results"]) == 4, "Friday, Sunday, Monday, Tuesday: no Saturday bar for a pair"
    assert MS.EXCHANGE_ROOT == L.ROOT


def test_it_asks_fmp_only_never_prints_the_address_and_starts_no_engine():
    src = open(os.path.join(HERE, "..", "source", "lambda_function.py"), encoding="utf-8").read()
    pure = open(os.path.join(HERE, "..", "source", "xb_build.py"), encoding="utf-8").read()
    assert "polygon.io" not in src and "massive.com" not in src and src.count("apikey=%s") == 1 and src.count("print(") == 1
    assert "print(url" not in src and "str(exc)" not in src and 'managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))' in src
    for word in ("lambda_client", ".invoke(", "put_events", "sqs", "sns"):
        assert word not in src, word
    for word in ("urllib", "boto3", "socket", "http"):
        assert word not in pure, "the builder is pure: " + word
    assert "\x40" not in src and "\x40" not in pure


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in tests:
        fn()
    print("%d tests passed" % len(tests))
