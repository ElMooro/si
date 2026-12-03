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

    def list_objects_v2(self, Bucket, Prefix, MaxKeys=1000, ContinuationToken=None):
        keys = sorted(k for k in self.store if k.startswith(Prefix))
        start = int(ContinuationToken or 0)
        out = {"Contents": [{"Key": k} for k in keys[start:start + 3]]}                # three a page: the paging is walked
        if start + 3 < len(keys):
            out["NextContinuationToken"] = str(start + 3)
        return out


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


# ----------------------------------------------------------------------------------------------- 1.1.0: the coin market
def massive_day(day, coins):
    """Massive's whole-market coin file of one day, as the Polygon bank keeps it: T, c, v (coins) and the day's last millisecond."""
    y, m, d = (int(p) for p in day.split("-"))
    stamp = int(datetime(y, m, d, tzinfo=timezone.utc).timestamp() * 1000) + 86399999
    k = (date.fromisoformat(day) - date(2020, 1, 1)).days
    return {"adjusted": True, "status": "OK", "resultsCount": len(coins),
            "results": [{"T": "X:" + s, "o": 100.0 + k, "h": 102.0 + k, "l": 99.0 + k, "c": 101.0 + k, "v": float(v), "vw": 100.5 + k, "t": stamp, "n": 9} for s, v in coins]}


def keep_massive_days(days, coins):
    for day in days:
        FAKE.store[L.MASSIVE_DAYS + "%s/%s.json.gz" % (day[:4], day)] = gzip.compress(json.dumps(massive_day(day, coins)).encode())


MARKET = [("BTCUSD", 20000), ("ZECUSD", 9000), ("HYPEUSD", 7000), ("TINYUSD", 5), ("EURUSD_BAD", 1), ("ETHEUR", 50000)]


def test_the_coins_are_massives_own_the_most_traded_first():
    files = [massive_day("2026-11-30", MARKET), massive_day("2026-12-01", [("NEARUSD", 8000), ("BTCUSD", 30000)]), None, {"results": [{"T": "C:EURUSD", "c": 1.1, "v": 9e9}, {"T": "X:ZEROUSD", "c": 0, "v": 9}]}]
    assert B.universe(files) == ["BTCUSD", "ZECUSD", "NEARUSD", "HYPEUSD", "TINYUSD"], "a pair, a coin against another money, an unsafe name and a coin without a close are not the market"
    assert B.first_day("BTCUSD", "2026-12-02") == "2015-01-01" and B.first_day("ZECUSD", "2026-12-02") == "2021-12-29"
    assert B.windows(None, "2026-12-02", B.first_day("ZECUSD", "2026-12-02")) == [("2021-12-29", "2026-12-02")], "a coin's first fill is one request"


def test_a_coins_volume_factor_is_the_median_of_the_days_both_hold():
    days = ["2026-11-%02d" % d for d in range(20, 28)]
    # worldwide: 1,000,000 dollars at a close of 10 = 100,000 coins a day; Massive's venues: 4,000 coins, one wild day
    rows = {"AAAUSD": {d: {"date": d, "close": 10.0, "volume": 1_000_000.0} for d in days},
            "FEWUSD": {d: {"date": d, "close": 1.0, "volume": 500.0} for d in days[:3]},
            "ZEROUSD": {d: {"date": d, "close": 2.0, "volume": 0.0} for d in days}}
    files = {d: {"results": [{"T": "X:AAAUSD", "v": 4000.0, "c": 10.0}, {"T": "X:FEWUSD", "v": 5.0}, {"T": "X:ZEROUSD", "v": 7.0}, {"T": "C:EURUSD", "v": 9.0}, "junk"]} for d in days}
    files[days[3]]["results"][0] = {"T": "X:AAAUSD", "v": 400000.0, "c": 10.0}
    theirs = B.massive_volumes(files)
    assert theirs[days[0]] == {"AAAUSD": 4000.0, "FEWUSD": 5.0, "ZEROUSD": 7.0} and B.massive_volumes({"x": None, "y": {"results": []}}) == {}
    got = B.volume_scale(rows, theirs, before={"FEWUSD": {"k": 0.5, "days": 9, "from": "2026-10-01", "through": "2026-10-20"}, "GONEUSD": {"k": 0.2, "days": 6}, "BAD": {"k": None}})
    assert got["AAAUSD"] == {"k": 0.04, "days": 8, "from": days[0], "through": days[-1]}, "the median: one wild day does not move it"
    assert got["FEWUSD"]["k"] == 0.5 and got["FEWUSD"]["through"] == "2026-10-20", "three common days are not a measure: the factor it had stands"
    assert got["GONEUSD"]["k"] == 0.2 and "ZEROUSD" not in got and "BAD" not in got
    assert B.volume_scale({"HUGEUSD": {d: {"date": d, "close": 1.0, "volume": 1.0} for d in days}}, {d: {"HUGEUSD": 100.0} for d in days}) == {}, "a hundred times the world is a broken figure"


def test_the_table_carries_a_market_factor_and_the_day_file_uses_both():
    coins = {"C%02dUSD" % i: {"k": 0.01 * (i + 1), "days": 20, "from": "2026-11-01", "through": "2026-11-28"} for i in range(25)}
    table = B.scale_table(coins, None, "2026-12-03T00:20:00+00:00")
    assert table["schema"] == "coin-volume-scale.v1" and table["market"] == {"k": 0.13, "coins": 25} and list(table["coins"]) == sorted(coins)
    few = B.scale_table({"AUSD": {"k": 0.5, "days": 9}}, {"market": {"k": 0.03, "coins": 300}}, "t")
    assert few["market"] == {"k": 0.03, "coins": 300}, "too few coins to speak for the market: the market factor it had stands"
    assert B.factor(table, "C00USD") == 0.01 and B.factor(table, "NEWUSD") == 0.13 and B.factor(None, "C00USD") is None and B.factor({"coins": {"X": {"k": 99}}}, "X") is None
    kept = {"C00USD": {"2026-12-01": {"date": "2026-12-01", "close": 10.0, "volume": 1_000_000.0}}, "NEWUSD": {"2026-12-01": {"date": "2026-12-01", "close": 2.0, "volume": 1000.0}}}
    doc, n = B.day_file("2026-12-01", kept, ["C00USD", "NEWUSD"], table)
    by = {r["T"]: r for r in doc["results"]}
    assert n == 2 and by["X:C00USD"]["v"] == 1000.0 and by["X:NEWUSD"]["v"] == 65.0 and "volume factor" in doc["sources"][0]
    plain, _ = B.day_file("2026-12-01", kept, ["C00USD"])
    assert plain["results"][0]["v"] == 100000.0 and "volume factor" not in plain["sources"][0], "without a table the day file is what it was"


def test_the_engine_measures_while_massives_files_are_fresh_and_lets_the_factors_stand_after():
    import lambda_function as L
    src = open(L.__file__, encoding="utf-8").read()
    assert 'SCALE = SHELF + "_index/coin-volume-scale.json.gz"' in src and "B.SCALE_FRESH_DAYS" in src and '"standing"' in src
    assert "fresh_table[\"coins\"] != (was.get(\"coins\") or {})" in src, "the table is written only when a factor changed"
    assert B.SCALE_FILES == 28 and B.SCALE_MIN_DAYS == 5 and B.SCALE_LOOKBACK_DAYS >= B.SCALE_FILES + 7


def test_a_day_row_is_massives_shape_and_its_volume_is_coins():
    row = B.day_row("BTCUSD", {"date": "2026-12-01", "open": 59542.0, "high": 61414.0, "low": 59228.4, "close": 59565.43, "volume": 11711813184.0})
    assert row["T"] == "X:BTCUSD" and (row["o"], row["h"], row["l"], row["c"]) == (59542.0, 61414.0, 59228.4, 59565.43)
    assert abs(row["v"] * row["c"] - 11711813184.0) < 1.0, "FMP's volume is the dollars traded: the coins are dollars / close"
    assert datetime.fromtimestamp(row["t"] / 1000, timezone.utc).isoformat(timespec="milliseconds") == "2026-12-01T23:59:59.999+00:00"
    assert B.day_row("X", {"date": "2026-12-01", "close": 0}) is None and "v" not in B.day_row("X", {"date": "2026-12-01", "close": 2.0})
    days = [{"date": "2026-12-01", "close": 5.0}, {"date": "2026-11-30", "close": 4.0}, {"date": "2026-11-29", "close": 0.3}, {"date": "2026-11-28", "close": 0.3}]
    assert B.clean_tail(days) == (days[:2], "2026-11-30") and B.clean_tail(days[2:]) == (days[2:], None)
    assert B.missing_run(["12-01", "11-30", "11-29"], {"11-29"}) == 2 and B.missing_run(["12-01"], {"12-01"}) == 0
    assert B.enough(20, 30) and not B.enough(19, 30) and not B.enough(100, 300)


def test_the_daily_run_keeps_the_whole_market_and_builds_the_day_file_beside_massives():
    w = World(NOW).use()
    keep_massive_days(["2026-11-29", "2026-11-30", "2026-12-01"], [(s, v) for s, v in MARKET] + [("COIN%02dUSD" % i, 100 - i) for i in range(30)])
    try:
        out = L.lambda_handler({}, None)
        market = out["coin_market"]
        assert market["coins"] == 9 + 3 + 30 and market["read_from"] == ["2026-11-29", "2026-11-30", "2026-12-01"], market["coins"]
        assert out["symbols"]["ZECUSD"]["first"] == "2021-12-29" and out["symbols"]["BTCUSD"]["first"] == "2020-01-01" and out["symbols"]["AUDJPY"]["written"]
        assert ("ZECUSD", "2021-12-29", "2026-12-02") in w.asked and len([a for a in w.asked if a[0] == "ZECUSD"]) == 1
        day = market["day_file"]
        assert day["massive_file_missing_days_running"] == 0 and day["built_beside_massive"] == ["2026-12-01", "2026-11-30"] and day["written_in_massives_place"] == []
        assert day["beside_massive"]["day"] == "2026-12-01" and day["beside_massive"]["on_both"] == 34 and day["beside_massive"]["coins_built"] == 42
        built = doc_at(L.BUILT % ("2026", "2026-12-01"))
        assert [r["T"] for r in built["results"]][:2] == ["X:ADAUSD", "X:AVAXUSD"] and not any(r["T"].startswith("X:AUD") for r in built["results"]), "a cross is not a coin"
        assert not any(k.startswith(L.SHELF + "grouped-crypto/") for k in FAKE.store), "while Massive files the day, nothing is put in its place"
        assert doc_at(L.MANIFEST)["coin_market"]["day_file"]["built_beside_massive"] == ["2026-12-01", "2026-11-30"]
    finally:
        L.datetime = datetime


def test_once_massive_has_missed_two_days_the_built_file_answers_in_its_place():
    w = World(NOW).use()
    coins = [(s, v) for s, v in MARKET] + [("COIN%02dUSD" % i, 100 - i) for i in range(30)]
    keep_massive_days(["2026-11-28", "2026-11-29", "2026-11-30"], coins)                      # one day missing: wait
    try:
        out = L.lambda_handler({}, None)
        day = out["coin_market"]["day_file"]
        assert day["massive_file_missing_days_running"] == 1 and day["written_in_massives_place"] == [] and "2026-12-01" in day["waiting"]
        assert not any(k.startswith(L.SHELF + "grouped-crypto/") for k in FAKE.store)
        w.now = NOW + timedelta(days=1)                                                       # two days missing: the built files take the place
        out = L.lambda_handler({}, None)
        day = out["coin_market"]["day_file"]
        assert day["massive_file_missing_days_running"] == 2 and day["written_in_massives_place"] == ["2026-12-02", "2026-12-01"], day
        MS._S3 = FAKE
        MS._object_cache.clear()
        at = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
        ours = json.loads(MS.stand_in("https://api.polygon.io/v2/aggs/grouped/locale/global/market/crypto/2026-12-02?adjusted=true&apiKey=K", at))
        assert ours["stand_in"]["source"] == "shelf grouped-crypto" and {"X:BTCUSD", "X:ZECUSD"} <= {r["T"] for r in ours["results"]} and ours["resultsCount"] == 42
        zec = next(r for r in ours["results"] if r["T"] == "X:ZECUSD")
        assert zec["c"] > 0 and abs(zec["v"] * zec["c"] - (10 + (date(2026, 12, 2) - date(2020, 1, 1)).days)) < 1e-3
        theirs = json.loads(MS.stand_in("https://api.polygon.io/v2/aggs/grouped/locale/global/market/crypto/2026-11-30?adjusted=true&apiKey=K", at))
        assert theirs["stand_in"]["source"] == "polygon-bank grouped-crypto" and theirs["results"][0]["n"] == 9, "a day Massive filed is answered with Massive's own file"
    finally:
        L.datetime = datetime


def test_a_coin_fmp_has_no_history_of_is_not_asked_every_day():
    w = World(NOW).use()
    keep_massive_days(["2026-11-30", "2026-12-01"], [("BTCUSD", 9), ("GONEUSD", 5)])
    real = w.ask
    w.ask = lambda symbol, lo, hi, key: ([], None) if symbol == "GONEUSD" else real(symbol, lo, hi, key)
    L.ask = w.ask
    try:
        out = L.lambda_handler({}, None)
        assert out["symbols"]["GONEUSD"] == {"no_history_since": "2026-12-02"} and L.ROOT + "GONEUSD.json.gz" not in FAKE.store
        w.asked.clear()
        w.now = NOW + timedelta(days=3)
        out = L.lambda_handler({}, None)
        assert out["symbols"]["GONEUSD"] == {"no_history_since": "2026-12-02"} and out["fmp_requests"] == 12, "twelve named symbols asked; the coin without a history is left for a week"
        w.now = NOW + timedelta(days=7)
        calls = []
        L.ask = lambda symbol, lo, hi, key: (calls.append(symbol), ([], None) if symbol == "GONEUSD" else real(symbol, lo, hi, key))[1]
        L.lambda_handler({}, None)
        assert "GONEUSD" in calls
    finally:
        L.datetime = datetime


def test_a_dry_run_of_the_market_writes_nothing_and_can_be_kept_small():
    World(NOW).use()
    keep_massive_days(["2026-12-01"], [("BTCUSD", 9)] + [("COIN%02dUSD" % i, 100 - i) for i in range(30)])
    before = dict(FAKE.store)
    try:
        out = L.lambda_handler({"dry_run": True, "limit": 5}, None)
        assert out["coin_market"]["coins"] == 9 + 5 and FAKE.store == before and FAKE.puts == [], "the five most traded of the market beside the nine named"
        assert "COIN04USD" in out["symbols"] and "COIN05USD" not in out["symbols"]
        day = out["coin_market"]["day_file"]
        assert day["not_the_market"] == {"2026-12-01": 14, "2026-11-30": 14} and day["built_beside_massive"] == [], "fourteen coins are under the floor of twenty"
    finally:
        L.datetime = datetime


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
