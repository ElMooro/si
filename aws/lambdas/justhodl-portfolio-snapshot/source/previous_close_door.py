"""The entry point of the portfolio snapshot: the previous close has a second origin, filed under its own name.

Massive is asked first, exactly as lambda_function.fetch_polygon_latest asks it, and what Massive sends is filed as
Massive's.  Only when Massive refuses the account (HTTP 401 / 402 / 403 - a closed or downgraded subscription) is the
previous close read from the warehouse, and then the evidence says so:

    endpoint_origin   s3://<the warehouse bucket>          (never https://api.polygon.io)
    endpoint_path     /<the whole-market day file of the newest session before New York's today>
    body              the previous-close document built from this ticker's row of that one file, in the envelope
                      Massive's own previous close has; its "warehouse" block names the object and the session
    origin_kind       WAREHOUSE_AFTER_PROVIDER_REFUSAL, with the provider's origin and the HTTP status it answered

Why the whole-market file and not a ticker's own price-bank file: the day file is written once a night for every US
stock and fund, while a ticker's own file is refreshed when its turn comes (ops 7177: seven of sixteen large names
were a session behind in the afternoon) - and a close that is a day old is not the previous close.

Not vouched for, so not filed: a ticker the file does not hold; a file more than five days old; a bar the engine's
own parse_previous_close refuses; a ticker with a split taking effect after that session (the file's close may or
may not carry it).  In each case, and if anything here fails, Massive's own refusal is filed unchanged - a missing
price, never a guessed one.  The schema stays previous-close-source.v1: every field keeps its meaning.

The engine's own file is held by other lanes' release gates and is not edited: this module replaces the one name
batch_fetch_prices looks up (fetch_polygon_latest) and hands the event to the engine's handler.
To take it out: config.json's handler back to lambda_function.lambda_handler.
"""
import base64
import hashlib
import json
import threading
import time
from datetime import datetime, timedelta, timezone

import lambda_function as engine

REFUSALS = (401, 402, 403)
PROVIDER_ORIGIN = "https://api.polygon.io"
STAMP_HOUR = 4                             # Massive stamps a previous close at 04:00 New York of its session (ops 7177)
_provider_previous_close = engine.fetch_polygon_latest
_one_at_a_time = threading.Lock()          # the stand-in's small caches are not made for ten threads


def warehouse_previous_close(symbol, collection_deadline, refused_status):
    """The engine's quote shape with the warehouse named as the origin, or None when the warehouse cannot vouch for one."""
    import massive_standin
    started_at = datetime.now(timezone.utc).isoformat()
    if collection_deadline is not None and time.monotonic() >= collection_deadline:
        return None
    source = massive_standin.source_of(symbol)
    if not source or source[0] != "stock":
        return None
    now = datetime.now(timezone.utc)
    today = (now - massive_standin._new_york_offset(now)).date()
    with _one_at_a_time:
        rows, day = massive_standin._session_before(today.isoformat())       # the newest whole-market file before New York's today
        splits, _written = massive_standin._object("%ssplits/%s.json.gz" % (massive_standin.SHELF_ROOT, symbol))
    if not day or (today - timedelta(days=1) - datetime.strptime(day, "%Y-%m-%d").date()).days > massive_standin.STALE_DAYS:
        return None
    row = rows.get(symbol)
    if row is None:
        return None
    if isinstance(splits, dict) and isinstance(splits.get("results"), list):
        if any(day < str(x.get("execution_date"))[:10] <= today.isoformat() for x in splits["results"] if isinstance(x, dict)):
            return None
    key = massive_standin.GROUPED_KEY % (day[:4], day)
    bar = {"T": symbol, "v": row[4], "o": row[0], "c": row[3], "h": row[1], "l": row[2],
           "t": massive_standin._midnight_ms(day, "stock") + STAMP_HOUR * 3600 * 1000}
    document = {"ticker": symbol, "queryCount": 1, "resultsCount": 1, "adjusted": True, "results": [bar], "status": "OK",
                "request_id": "warehouse-" + hashlib.sha256(("%s|%s" % (symbol, day)).encode()).hexdigest()[:16], "count": 1,
                "warehouse": {"object": key, "session": day, "row_of": symbol,
                              "split_history": "on the shelf, none after the session" if isinstance(splits, dict) else "not on the shelf"}}
    raw = json.dumps(document, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(raw) > engine.PREVIOUS_CLOSE_MAX_BYTES:
        return None
    parsed = engine.parse_previous_close(raw, symbol)
    if collection_deadline is not None and time.monotonic() >= collection_deadline:
        return None
    evidence = {"schema_version": "previous-close-source.v1", "requested_symbol": symbol, "requested_adjusted": True,
                "endpoint_origin": "s3://" + massive_standin.BUCKET, "endpoint_path": "/" + key,
                "started_at": started_at, "completed_at": datetime.now(timezone.utc).isoformat(),
                "body_complete": True, "body_bytes": len(raw), "body_sha256": hashlib.sha256(raw).hexdigest(),
                "body_encoding": "base64", "body": base64.b64encode(raw).decode("ascii"),
                "status": "MEASURED_PREVIOUS_CLOSE", "reason_code": None, "request_attempted": True,
                "currency_verified": False, "instrument_binding_verified": False, "execution_quote": False,
                "origin_kind": "WAREHOUSE_AFTER_PROVIDER_REFUSAL", "provider_origin": PROVIDER_ORIGIN,
                "provider_http_status": refused_status}
    output = {"price": None, "open": None, "high": None, "low": None, "volume": None, "as_of_unix_ms": None,
              "price_basis": "SPLIT_ADJUSTED_PREVIOUS_DAY_CLOSE", "price_timestamp_basis": "AGGREGATE_WINDOW_START_UTC_MS",
              "currency": None, "source_evidence": evidence}
    output.update(parsed)
    return output


def fetch_previous_close(symbol, collection_deadline=None):
    """Massive's answer or Massive's failure, as the engine files it; the warehouse's close only after a refusal."""
    quote = _provider_previous_close(symbol, collection_deadline=collection_deadline)
    try:
        trace = quote["source_evidence"]
        if trace.get("reason_code") == "HTTP_ERROR" and trace.get("http_status") in REFUSALS:
            own = warehouse_previous_close(symbol, collection_deadline, trace["http_status"])
            if own is not None:
                return own
    except Exception as exc:  # noqa: BLE001 - whatever happens here, Massive's own refusal stands
        print("[previous-close-door] %s: the warehouse did not answer (%s)" % (symbol, type(exc).__name__))
    return quote


engine.fetch_polygon_latest = fetch_previous_close


def lambda_handler(event, context):
    return engine.lambda_handler(event, context)
