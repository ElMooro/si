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


def sessions(n=8):
    out, day = [], datetime.now(timezone.utc).date() - timedelta(days=1)
    while len(out) < n:
        if day.weekday() < 5:
            out.append(day.isoformat())
        day -= timedelta(days=1)
    return list(reversed(out))


def warehouse(symbols):
    s3 = S3()
    ms._S3 = s3
    for cache in (ms._series_cache, ms._doc_cache, ms._object_cache, ms._news_cache):
        cache.clear()
    ms._switch.update(at=0.0, mode="auto")
    for sym in symbols:
        rows = [{"symbol": sym, "date": d, "open": 100.0 + i, "high": 103.0 + i, "low": 99.0 + i, "close": 101.5 + i, "volume": 1000 + i} for i, d in enumerate(sessions())]
        s3.store[ms.FMP_ROOT + ms._key_name(sym)] = gzip.compress(json.dumps(list(reversed(rows))).encode())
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
    s3 = warehouse(["AAPL"])
    sent = provider_quote("AAPL", price=250.0)
    door, engine = load(lambda symbol, collection_deadline=None: sent)
    assert engine.fetch_polygon_latest is door.fetch_previous_close, "batch_fetch_prices looks this name up when it runs"
    assert door.fetch_previous_close("AAPL") is sent and s3.gets == []
    assert door.lambda_handler({"x": 1}, None) == ("the engine's own handler", {"x": 1})


def test_after_a_refusal_the_close_comes_from_the_warehouse_under_the_warehouses_name():
    for status in (401, 402, 403):
        s3 = warehouse(["AAPL"])
        door, engine = load(lambda symbol, collection_deadline=None: provider_quote(symbol, "HTTP_ERROR", status))
        q = door.fetch_previous_close("AAPL", collection_deadline=time.monotonic() + 30)
        t = q["source_evidence"]
        assert set(q) == KEYS and q["price"] == 101.5 + 7 and q["open"] == 107.0 and q["high"] == 110.0 and q["low"] == 106.0 and q["volume"] == 1007
        assert q["price_basis"] == "SPLIT_ADJUSTED_PREVIOUS_DAY_CLOSE" and q["price_timestamp_basis"] == "AGGREGATE_WINDOW_START_UTC_MS" and q["currency"] is None
        assert q["as_of_unix_ms"] == ms._midnight_ms(sessions()[-1], "stock"), "the bar's own day, stamped the way Massive stamps it"
        assert t["endpoint_origin"] == "s3://justhodl-dashboard-live" and t["endpoint_path"] == "/data/warm/fmp/historical-price-eod-full/AAPL.json.gz"
        assert "polygon" not in t["endpoint_origin"] and t["origin_kind"] == "WAREHOUSE_AFTER_PROVIDER_REFUSAL"
        assert t["provider_origin"] == "https://api.polygon.io" and t["provider_http_status"] == status and "http_status" not in t
        assert s3.gets == [ms.FMP_ROOT + "AAPL.json.gz"], "the object the evidence names is the one that was read"
        raw = base64.b64decode(t["body"])
        body = json.loads(raw)
        assert body["stand_in"]["source"] == "fmp-price-bank" and body["ticker"] == "AAPL" and body["results"][0]["c"] == q["price"], "the body says where it came from"
        # the rules the page's reader (jh-portfolio-quotes.js) and the engine's collector apply to any filed close
        assert t["schema_version"] == "previous-close-source.v1" and t["requested_symbol"] == "AAPL" and t["status"] == "MEASURED_PREVIOUS_CLOSE" and t["reason_code"] is None
        assert t["body_complete"] is True and t["body_bytes"] == len(raw) <= engine.PREVIOUS_CLOSE_MAX_BYTES and t["body_sha256"] == hashlib.sha256(raw).hexdigest()
        assert t["body_encoding"] == "base64" and len(t["body"]) == 4 * ((t["body_bytes"] + 2) // 3) and re.fullmatch(r"[A-Za-z0-9+/]*={0,2}", t["body"])
        assert t["request_attempted"] is True and t["execution_quote"] is False and t["currency_verified"] is False
        assert engine.parse_previous_close(raw, "AAPL")["price"] == q["price"], "the engine's own bar rules accepted it"


def test_a_share_class_is_read_from_its_own_object():
    s3 = warehouse(["BRK-B"])
    door, _engine = load(lambda symbol, collection_deadline=None: provider_quote(symbol, "HTTP_ERROR", 403))
    q = door.fetch_previous_close("BRK.B")
    assert q["price"] == 108.5 and q["source_evidence"]["endpoint_path"].endswith("/BRK-B.json.gz") and q["source_evidence"]["requested_symbol"] == "BRK.B"
    assert json.loads(base64.b64decode(q["source_evidence"]["body"]))["ticker"] == "BRK.B"


def test_no_answer_in_the_warehouse_leaves_massives_refusal_as_it_was():
    s3 = warehouse(["AAPL"])
    refused = {}

    def provider(symbol, collection_deadline=None):
        refused[symbol] = provider_quote(symbol, "HTTP_ERROR", 403)
        return refused[symbol]

    door, _engine = load(provider)
    assert door.fetch_previous_close("NOPE") is refused["NOPE"] and refused["NOPE"]["price"] is None, "a missing price, never a guessed one"
    assert door.fetch_previous_close("X:BTCUSD") is refused["X:BTCUSD"], "only a stock's close has this origin"
    s3.store[ms.FMP_ROOT + "OLD.json.gz"] = gzip.compress(json.dumps([{"date": "2026-01-05", "open": 1, "high": 2, "low": 1, "close": 2, "volume": 5}]).encode())
    assert door.fetch_previous_close("OLD") is refused["OLD"], "a series that stopped is not yesterday's close"
    s3.store[ms.FMP_ROOT + "ODD.json.gz"] = gzip.compress(json.dumps([{"date": sessions()[-1], "open": 5, "high": 4, "low": 6, "close": 5, "volume": 5}]).encode())
    assert door.fetch_previous_close("ODD") is refused["ODD"], "a bar the engine's own rules refuse is not filed"
    assert door.fetch_previous_close("AAPL", collection_deadline=time.monotonic() - 1) is refused["AAPL"], "past the collection deadline nothing more is read"


def test_any_other_failure_is_massives_alone():
    s3 = warehouse(["AAPL"])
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
