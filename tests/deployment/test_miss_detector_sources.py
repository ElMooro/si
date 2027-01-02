"""justhodl-miss-detector reads a whole-market day from the fleet's own stores, never from Polygon.

Massive (Polygon) is cancelled.  From 2026-12-15 every night logged "nothing held for /v2/aggs/grouped/..." and then the
engine's own call to api.polygon.io got HTTP 403 - printed with the key in the address - and the night was skipped: at
01:00 UTC the warehouse does not hold the session that closed five hours earlier (justhodl-us-eod writes it 02:44 UTC).
1.1.0 reads the warehouse through massive_standin.stand_in(), then us-eod's own build, then the Sharadar bank (Khalid's
paid backup), then the session's forming bar once it is past the close.
"""
import gzip
import io
import json
import os
import re
import sys
import types

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-miss-detector', 'source')
SHARED = os.path.join(ROOT, 'aws', 'shared')
if SHARED not in sys.path:
    sys.path.append(SHARED)


def _load_sources():
    # loaded by file, not by putting the engine's folder on sys.path (other tests import their own lambda_function)
    import importlib.util
    spec = importlib.util.spec_from_file_location('md_sources', os.path.join(SRC, 'md_sources.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    sys.modules['md_sources'] = mod
    return mod


M = _load_sources()


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


class FakeS3:
    def __init__(self, objects):
        self.objects = dict(objects)
        self.put = {}

    def get_object(self, Bucket, Key):
        if Key in self.put:
            return {"Body": io.BytesIO(self.put[Key])}
        if Key not in self.objects:
            raise KeyError(Key)
        raw = self.objects[Key]
        body = raw if isinstance(raw, bytes) else json.dumps(raw).encode()
        return {"Body": io.BytesIO(gzip.compress(body) if Key.endswith('.gz') else body)}

    def put_object(self, Bucket, Key, Body, **_):
        self.put[Key] = Body

    class exceptions:
        NoSuchKey = KeyError


def grouped(n, close=10.0, bump=None):
    rows = [{"T": "T%05d" % i, "o": close, "h": close, "l": close, "c": close, "v": 500000} for i in range(n)]
    for t, c in (bump or {}).items():
        rows.append({"T": t, "o": c, "h": c, "l": c, "c": c, "v": 900000})
    return {"status": "OK", "resultsCount": len(rows), "results": rows}


def no_standin(url):
    return None


def test_warehouse_first_through_the_shared_reader():
    seen = []

    def stand_in(url):
        seen.append(url)
        return json.dumps(grouped(4000)).encode()
    bars, source, _ = M.whole_market_day("2026-12-15", FakeS3({}), "b", stand_in=stand_in)
    assert source == "warehouse" and len(bars) == 4000
    assert seen == ["https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/2026-12-15?adjusted=true"]
    assert "apiKey" not in seen[0]


def test_a_recorded_holiday_has_no_bars_and_is_not_read_elsewhere():
    empty = json.dumps({"status": "OK", "queryCount": 0, "resultsCount": 0, "stand_in": {"source": "no session"}}).encode()
    s3 = FakeS3({M.TODAY_KEY: {"session": "2026-12-25", "as_of": "2026-12-25T22:00:00+00:00", "rows": {"X": [1, 1, 1, 1, 1]}}})
    bars, source, note = M.whole_market_day("2026-12-25", s3, "b", stand_in=lambda u: empty, log=lambda *_: None)
    assert bars == [] and source is None and note == "no session"


def test_us_eod_then_sharadar_then_the_forming_bar():
    day = "2026-12-15"
    s3 = FakeS3({M.US_EOD_KEY % ("2026", day): grouped(5000)})
    assert M.whole_market_day(day, s3, "b", stand_in=no_standin)[1] == "us-eod"

    sep = {"T%05d" % i: [20, 21, 19, 20, 1000, 20, 40] for i in range(3500)}      # a 2-for-1 split since: as traded = x2
    s3 = FakeS3({M.SHARADAR_KEYS[0] % ("2026", day): sep})
    bars, source, _ = M.whole_market_day(day, s3, "b", stand_in=no_standin)
    assert source == "sharadar" and bars[0]["c"] == 40 and bars[0]["v"] == 500

    rows = {"T%05d" % i: [9, 11, 8, 10, 600000, None, 0] for i in range(3200)}
    late = FakeS3({M.TODAY_KEY: {"session": day, "as_of": "2026-12-15T21:55:00+00:00", "rows": rows}})
    bars, source, note = M.whole_market_day(day, late, "b", stand_in=no_standin)
    assert source == "forming" and len(bars) == 3200 and "forming bar" in note
    early = FakeS3({M.TODAY_KEY: {"session": day, "as_of": "2026-12-15T20:30:00+00:00", "rows": rows}})
    assert M.whole_market_day(day, early, "b", stand_in=no_standin, log=lambda *_: None)[1] is None, "before the close is not a session"
    other = FakeS3({M.TODAY_KEY: {"session": "2026-12-16", "as_of": "2026-12-16T21:55:00+00:00", "rows": rows}})
    assert M.whole_market_day(day, other, "b", stand_in=no_standin, log=lambda *_: None)[1] is None


def test_a_partial_file_is_not_a_session_and_prefer_reads_the_same_source_first():
    day = "2026-12-14"
    s3 = FakeS3({M.US_EOD_KEY % ("2026", day): grouped(100), M.SHARADAR_KEYS[0] % ("2026", day): {"T%05d" % i: [5, 5, 5, 5, 9, 5, 5] for i in range(3100)}})
    assert M.whole_market_day(day, s3, "b", stand_in=no_standin)[1] == "sharadar"
    both = FakeS3({M.US_EOD_KEY % ("2026", day): grouped(5000), M.SHARADAR_KEYS[0] % ("2026", day): {"T%05d" % i: [5, 5, 5, 5, 9, 5, 5] for i in range(3100)}})
    assert M.whole_market_day(day, both, "b", stand_in=no_standin, prefer="sharadar")[1] == "sharadar"
    assert M.whole_market_day(day, both, "b", stand_in=no_standin)[1] == "us-eod"


class Patch:
    """Plain setattr / sys.modules patching with undo (the deploy gate runs these tests without pytest fixtures)."""
    def __init__(self):
        self.undo = []

    def setattr(self, obj, name, value):
        old = getattr(obj, name)
        self.undo.append(lambda: setattr(obj, name, old))
        setattr(obj, name, value)

    def setitem(self, d, key, value):
        had, old = key in d, d.get(key)
        self.undo.append(lambda: d.__setitem__(key, old) if had else d.pop(key, None))
        d[key] = value

    def setenv(self, key, value):
        self.setitem(os.environ, key, value)

    def close(self):
        while self.undo:
            self.undo.pop()()


def _engine(monkeypatch):
    monkeypatch.setitem(sys.modules, 'managed_secret', types.SimpleNamespace(managed_secret=lambda *a, **k: ""))
    monkeypatch.setitem(sys.modules, 'system_events', types.SimpleNamespace(publish=lambda *a, **k: None))
    monkeypatch.setenv('SENTRY_LITE_DISABLE', '1')
    monkeypatch.setitem(sys.modules, 'md_sources', M)
    import importlib.util
    spec = importlib.util.spec_from_file_location('miss_detector_lf', os.path.join(SRC, 'lambda_function.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_night_run_writes_the_day_and_the_summary_from_the_forming_bar():
    monkeypatch = Patch()
    try:
        _night_run(monkeypatch)
    finally:
        monkeypatch.close()


def _night_run(monkeypatch):
    lf = _engine(monkeypatch)
    prev = grouped(4000, close=10.0, bump={"MOVR": 10.0, "DROP": 50.0})
    rows = {r["T"]: [r["o"], r["h"], r["l"], r["c"], r["v"], None, 0] for r in prev["results"]}
    rows["MOVR"] = [10, 13, 10, 12.5, 900000, None, 0]        # +25%
    rows["DROP"] = [50, 50, 40, 40.0, 900000, None, 0]        # -20%
    s3 = FakeS3({
        "data/warm/polygon-full/grouped/2026/2026-12-14.json.gz": prev,
        M.TODAY_KEY: {"session": "2026-12-15", "as_of": "2026-12-15T21:55:00+00:00", "rows": rows},
        "data/universe.json": {"stocks": [{"ticker": "MOVR"}]},
    })

    def stand_in(url):
        key = "data/warm/polygon-full/grouped/2026/%s.json.gz" % url.split("/")[-1].split("?")[0]
        return json.dumps(s3.objects[key]).encode() if key in s3.objects else None
    import massive_standin
    monkeypatch.setattr(massive_standin, "stand_in", stand_in)

    class Table:
        def scan(self, **_):
            return {"Items": []}
    monkeypatch.setattr(lf.boto3, "client", lambda *a, **k: s3)
    monkeypatch.setattr(lf.boto3, "resource", lambda *a, **k: types.SimpleNamespace(Table=lambda name: Table()))
    from datetime import datetime, timezone

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 16, 1, 0, 5, tzinfo=timezone.utc)
    monkeypatch.setattr(lf, "datetime", Clock)
    out = lf.handler({}, None)
    body = json.loads(out["body"])
    assert body["ok"] and body["session_date"] == "2026-12-15" and body["source"] == "forming" and body["version"] == lf.VERSION
    day = json.loads(s3.put["data/misses/2026-12-15.json"])
    assert {m["ticker"] for m in day["misses"]} == {"MOVR", "DROP"}
    assert {m["ticker"]: m["category"] for m in day["misses"]} == {"MOVR": "wrong_signal_type", "DROP": "out_of_universe"}
    assert day["sources"]["session"]["source"] == "forming" and day["sources"]["previous"]["source"] == "warehouse"
    summary = json.loads(s3.put["data/miss-summary.json"])
    assert summary["latest_session"]["date"] == "2026-12-15" and summary["totals"] == {"wrong_signal_type": 1, "out_of_universe": 1}

    # a re-run of a named session
    out = lf.handler({"date": "2026-12-15"}, None)
    assert json.loads(out["body"])["sessions_written"] == ["2026-12-15"]


def test_no_polygon_call_and_no_key_in_any_log_line():
    src = text('aws', 'lambdas', 'justhodl-miss-detector', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-miss-detector', 'source', 'md_sources.py')
    assert 'api.polygon.io' not in src and 'apiKey' not in src and 'POLY_KEY' not in src and 'http_get' not in src
    assert 'polygon_bankfirst' not in src, 'nothing left for the shim to catch'
    assert set(re.findall(r'https://([a-z0-9.\-]+)', src)) == {'api.telegram.org'}
    assert 'urlopen' not in pure and 'boto3' not in pure and 'apiKey' not in pure
    assert re.search(r'^VERSION = "1\.1\.0"', src, re.M)
    # the bot token is in Telegram's address: its error is printed by kind and code only
    assert 'print(f"[miss] telegram fail: {e}")' not in src
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-miss-detector', 'config.json'))
    assert cfg['schedule']['cron'] == 'cron(0 1 * * ? *)', 'a code deploy does not retime the binding'
