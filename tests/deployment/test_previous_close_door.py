"""The portfolio snapshot's previous close has a second origin, and it is filed under its own name.

source/previous_close_door.py asks Massive first through the engine's own fetch_polygon_latest.  Only when Massive
refuses the account (HTTP 401 / 402 / 403) is the close read from the warehouse - and then endpoint_origin names the
bucket and endpoint_path the price-bank object, never Massive.  These tests run the door against the engine's real
parse_previous_close (lifted out of its source) and the real stand-in over a pretend bucket.
"""
import ast
import base64
import gzip
import hashlib
import importlib.util
import io
import json
import math
import os
import re
import sys
import time
import types
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "aws", "shared"))
import massive_standin as ms          # noqa: E402

ENGINE = os.path.join(ROOT, "aws", "lambdas", "justhodl-portfolio-snapshot")
DOOR = os.path.join(ENGINE, "source", "previous_close_door.py")
KEYS = {"price", "open", "high", "low", "volume", "as_of_unix_ms", "price_basis", "price_timestamp_basis", "currency", "source_evidence"}


class S3:
    def __init__(self):
        self.store, self.gets = {}, []

    def get_object(self, Bucket, Key):
        self.gets.append(Key)
        if Key not in self.store:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.store[Key]), "LastModified": datetime.now(timezone.utc) - timedelta(hours=6)}


def new_york_today():
    now = datetime.now(timezone.utc)
    return (now - ms._new_york_offset(now)).date()


def last_session():
    day = new_york_today() - timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day.isoformat()


def day_file(s3, day, bars):
    s3.store[ms.GROUPED_KEY % (day[:4], day)] = gzip.compress(json.dumps({"status": "OK", "results": [
        {"T": t, "o": o, "h": h, "l": lo, "c": c, "v": v, "t": 0} for t, (o, h, lo, c, v) in bars.items()]}).encode())


def warehouse(bars=None, day=None):
    s3 = S3()
    ms._S3 = s3
    for cache in (ms._series_cache, ms._doc_cache, ms._object_cache, ms._news_cache, ms._market_cache):
        cache.clear()
    ms._switch.update(at=0.0, mode="auto")
    day_file(s3, day or last_session(), bars if bars is not None else {"AAPL": (107.0, 110.0, 106.0, 108.5, 1007), "BRK.B": (500.0, 505.0, 499.0, 501.0, 300),
                                                                         "ODD": (5, 4, 6, 5, 5)})
    return s3


def provider_quote(symbol, reason=None, status=None, price=None):
    trace = {"schema_version": "previous-close-source.v1", "requested_symbol": symbol, "requested_adjusted": True, "endpoint_origin": "https://api.polygon.io",
             "endpoint_path": "/v2/aggs/ticker/" + symbol + "/prev", "started_at": "t0", "completed_at": "t1", "body_complete": price is not None,
             "status": "MEASURED_PREVIOUS_CLOSE" if price is not None else "UNAVAILABLE", "reason_code": reason, "request_attempted": True,
             "currency_verified": False, "instrument_binding_verified": False, "execution_quote": False}
    if status is not None:
        trace["http_status"] = status
    return {"price": price, "open": None, "high": None, "low": None, "volume": None, "as_of_unix_ms": None, "price_basis": "SPLIT_ADJUSTED_PREVIOUS_DAY_CLOSE",
            "price_timestamp_basis": "AGGREGATE_WINDOW_START_UTC_MS", "currency": None, "source_evidence": trace}


def load(provider):
    """The door over a module holding the engine's REAL parse_previous_close, its symbol rule and its byte bound."""
    tree = ast.parse(open(os.path.join(ENGINE, "source", "lambda_function.py"), encoding="utf-8").read())
    wanted = [n for n in tree.body
              if (isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in ("parse_previous_close", "accounting_symbol", "PreviousCloseUnavailable"))
              or (isinstance(n, ast.Assign) and any(getattr(t, "id", None) == "PREVIOUS_CLOSE_MAX_BYTES" for t in n.targets))]
    assert len(wanted) == 4, [getattr(n, "name", "assign") for n in wanted]
    engine = types.ModuleType("lambda_function")
    engine.__dict__.update(json=json, math=math, re=re)
    exec(compile(ast.Module(body=wanted, type_ignores=[]), "lambda_function.py", "exec"), engine.__dict__)
    engine.fetch_polygon_latest = provider
    engine.lambda_handler = lambda event, context: ("the engine's own handler", event)
    kept = sys.modules.get("lambda_function")
    sys.modules["lambda_function"] = engine
    try:
        spec = importlib.util.spec_from_file_location("previous_close_door_under_test", DOOR)
        door = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(door)
    finally:
        if kept is None:
            sys.modules.pop("lambda_function", None)
        else:
            sys.modules["lambda_function"] = kept
    return door, engine


def test_what_massive_sends_is_filed_as_massives_and_the_warehouse_is_not_read():
    s3 = warehouse()
    sent = provider_quote("AAPL", price=250.0)
    door, engine = load(lambda symbol, collection_deadline=None: sent)
    assert engine.fetch_polygon_latest is door.fetch_previous_close, "batch_fetch_prices looks this name up when it runs"
    assert door.fetch_previous_close("AAPL") is sent and s3.gets == []
    assert door.lambda_handler({"x": 1}, None) == ("the engine's own handler", {"x": 1})


def test_after_a_refusal_the_close_comes_from_the_warehouse_under_the_warehouses_name():
    for status in (401, 402, 403):
        s3 = warehouse()
        door, engine = load(lambda symbol, collection_deadline=None: provider_quote(symbol, "HTTP_ERROR", status))
        q = door.fetch_previous_close("AAPL", collection_deadline=time.monotonic() + 30)
        t = q["source_evidence"]
        assert set(q) == KEYS and q["price"] == 108.5 and q["open"] == 107.0 and q["high"] == 110.0 and q["low"] == 106.0 and q["volume"] == 1007
        assert q["price_basis"] == "SPLIT_ADJUSTED_PREVIOUS_DAY_CLOSE" and q["price_timestamp_basis"] == "AGGREGATE_WINDOW_START_UTC_MS" and q["currency"] is None
        day = last_session()
        assert q["as_of_unix_ms"] == ms._midnight_ms(day, "stock") + 4 * 3600 * 1000, "the session's day at 04:00 New York, where Massive stamps a previous close"
        assert t["endpoint_origin"] == "s3://justhodl-dashboard-live" and t["endpoint_path"] == "/data/warm/polygon-full/grouped/%s/%s.json.gz" % (day[:4], day)
        assert "polygon" not in t["endpoint_origin"] and t["origin_kind"] == "WAREHOUSE_AFTER_PROVIDER_REFUSAL"
        assert t["provider_origin"] == "https://api.polygon.io" and t["provider_http_status"] == status and "http_status" not in t
        # after a weekend the door first looks for Sunday's and Saturday's file, which do not exist (found on a Sunday,
        # 2026-12-06: this line compared the first object asked for, and failed on Sundays and Mondays only)
        days_read = [k for k in s3.gets if k.startswith(ms.GROUPED_KEY.split("%")[0])]
        assert days_read[-1] == t["endpoint_path"][1:] and all(k > days_read[-1] for k in days_read[:-1]), "the object the evidence names is the one that was read"
        assert not any(k.startswith(ms.FMP_ROOT) for k in s3.gets)
        raw = base64.b64decode(t["body"])
        body = json.loads(raw)
        assert body["warehouse"] == {"object": t["endpoint_path"][1:], "session": day, "row_of": "AAPL", "split_history": "not on the shelf"}, "the body says where it came from"
        assert body["ticker"] == "AAPL" and body["results"][0]["c"] == q["price"] and body["results"][0]["T"] == "AAPL" and body["adjusted"] is True
        # the rules the page's reader (jh-portfolio-quotes.js) and the engine's collector apply to any filed close
        assert t["schema_version"] == "previous-close-source.v1" and t["requested_symbol"] == "AAPL" and t["status"] == "MEASURED_PREVIOUS_CLOSE" and t["reason_code"] is None
        assert t["body_complete"] is True and t["body_bytes"] == len(raw) <= engine.PREVIOUS_CLOSE_MAX_BYTES and t["body_sha256"] == hashlib.sha256(raw).hexdigest()
        assert t["body_encoding"] == "base64" and len(t["body"]) == 4 * ((t["body_bytes"] + 2) // 3) and re.fullmatch(r"[A-Za-z0-9+/]*={0,2}", t["body"])
        assert t["request_attempted"] is True and t["execution_quote"] is False and t["currency_verified"] is False
        assert engine.parse_previous_close(raw, "AAPL")["price"] == q["price"], "the engine's own bar rules accepted it"


def test_a_share_class_and_a_split_history_on_the_shelf():
    s3 = warehouse()
    s3.store[ms.SHELF_ROOT + "splits/BRK.B.json.gz"] = gzip.compress(json.dumps({"ticker": "BRK.B", "complete": True, "results": [
        {"execution_date": "2010-01-21", "split_from": 1, "split_to": 50}]}).encode())
    door, _engine = load(lambda symbol, collection_deadline=None: provider_quote(symbol, "HTTP_ERROR", 403))
    q = door.fetch_previous_close("BRK.B")
    assert q["price"] == 501.0 and q["source_evidence"]["requested_symbol"] == "BRK.B"
    body = json.loads(base64.b64decode(q["source_evidence"]["body"]))
    assert body["ticker"] == "BRK.B" and body["warehouse"]["split_history"] == "on the shelf, none after the session"


def test_what_the_warehouse_cannot_vouch_for_leaves_massives_refusal_as_it_was():
    refused = {}

    def provider(symbol, collection_deadline=None):
        refused[symbol] = provider_quote(symbol, "HTTP_ERROR", 403)
        return refused[symbol]

    s3 = warehouse()
    door, _engine = load(provider)
    assert door.fetch_previous_close("NOPE") is refused["NOPE"] and refused["NOPE"]["price"] is None, "a missing price, never a guessed one"
    assert door.fetch_previous_close("X:BTCUSD") is refused["X:BTCUSD"], "only a stock's close has this origin"
    assert door.fetch_previous_close("ODD") is refused["ODD"], "a bar the engine's own rules refuse is not filed"
    assert door.fetch_previous_close("AAPL", collection_deadline=time.monotonic() - 1) is refused["AAPL"], "past the collection deadline nothing more is read"
    s3.store[ms.SHELF_ROOT + "splits/AAPL.json.gz"] = gzip.compress(json.dumps({"ticker": "AAPL", "complete": True, "results": [
        {"execution_date": new_york_today().isoformat(), "split_from": 1, "split_to": 4}]}).encode())
    ms._object_cache.clear()
    assert door.fetch_previous_close("AAPL") is refused["AAPL"], "a split taking effect after the session: the file's close is not vouched for"
    old = (new_york_today() - timedelta(days=7)).isoformat()
    warehouse(day=old)
    assert door.fetch_previous_close("AAPL") is refused["AAPL"], "a day file a week old is not the previous close"
    warehouse(bars={})
    assert door.fetch_previous_close("AAPL") is refused["AAPL"], "no whole-market file: no answer"


def test_any_other_failure_is_massives_alone():
    s3 = warehouse()
    for reason, status in (("HTTP_ERROR", 429), ("HTTP_ERROR", 500), ("HTTP_ERROR", 404), ("HTTP_ERROR", None), ("TRANSPORT_OR_SOURCE_UNAVAILABLE", None),
                           ("RESPONSE_URL_MISMATCH", None), ("PROVIDER_UNCONFIGURED", None), ("COLLECTION_ACCEPTANCE_DEADLINE", 403)):
        sent = provider_quote("AAPL", reason, status)
        door, _engine = load(lambda symbol, collection_deadline=None, sent=sent: sent)
        assert door.fetch_previous_close("AAPL") is sent, (reason, status)
    assert s3.gets == [], "busy, broken or unreachable is not a closed account: the warehouse is not asked"


def test_the_engine_keeps_its_release_gate_and_its_own_file():
    cfg = json.load(open(os.path.join(ENGINE, "config.json"), encoding="utf-8"))
    assert cfg["handler"] == "previous_close_door.lambda_handler" and cfg["update_handler"] is True
    assert cfg["function_name"] == "justhodl-portfolio-snapshot" and cfg["release_validation"] == {"schema_version": "audit-accounting-1.0", "mode": "offline_snapshot_v1"}
    src = open(DOOR, encoding="utf-8").read()
    assert "\x40" not in src and "engine.fetch_polygon_latest = fetch_previous_close" in src and src.count("print(") == 1 and "type(exc).__name__" in src
    assert "urlopen" not in src and "apiKey" not in src and "boto3" not in src, "the door asks nobody itself"
    own = open(os.path.join(ENGINE, "source", "lambda_function.py"), encoding="utf-8").read()
    assert "previous_close_door" not in own and "massive_standin" not in own and "future=executor.submit(fetch_polygon_latest,symbol,collection_deadline=deadline)" in own
    for name in os.listdir(os.path.join(ENGINE, "tests")):
        if name.endswith(".py"):
            assert "previous_close_door" not in open(os.path.join(ENGINE, "tests", name), encoding="utf-8").read(), "the release gate counts the engine's own tests: none is added"


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in tests:
        fn()
    print("%d tests passed" % len(tests))
