"""The entry point of the portfolio snapshot: the previous close has a second origin, filed under its own name.

Massive is asked first, exactly as lambda_function.fetch_polygon_latest asks it, and what Massive sends is filed as
Massive's.  Only when Massive refuses the account (HTTP 401 / 402 / 403 - a closed or downgraded subscription) is the
previous close read from the warehouse, and then the evidence says so:

    endpoint_origin   s3://<the warehouse bucket>          (never https://api.polygon.io)
    endpoint_path     /<the price-bank object the close was read from>
    body              the previous-close document built from that object alone (aws/shared/massive_standin.py's
                      own rule and envelope; its "stand_in" block names the source and the day), with its bytes and sha256
    origin_kind       WAREHOUSE_AFTER_PROVIDER_REFUSAL, with the provider's origin and the HTTP status it answered

The document goes through the engine's own parse_previous_close, so the same bar rules decide whether it is a price.
If the warehouse has no answer, or anything here fails, Massive's own refusal is filed unchanged - a missing price,
never a guessed one.  The schema stays previous-close-source.v1: every field keeps its meaning.

The engine's own file is held by other lanes' release gates and is not edited: this module replaces the one name
batch_fetch_prices looks up (fetch_polygon_latest) and hands the event to the engine's handler.
To take it out: config.json's handler back to lambda_function.lambda_handler.
"""
import base64
import hashlib
import threading
import time
from datetime import datetime, timezone

import lambda_function as engine

REFUSALS = (401, 402, 403)
PROVIDER_ORIGIN = "https://api.polygon.io"
_provider_previous_close = engine.fetch_polygon_latest
_one_at_a_time = threading.Lock()          # the stand-in's small caches are not made for ten threads


def warehouse_previous_close(symbol, collection_deadline, refused_status):
    """The engine's quote shape with the warehouse named as the origin, or None when the warehouse cannot answer."""
    import massive_standin
    started_at = datetime.now(timezone.utc).isoformat()
    if collection_deadline is not None and time.monotonic() >= collection_deadline:
        return None
    source = massive_standin.source_of(symbol)
    if not source or source[0] != "stock":
        return None
    with _one_at_a_time:
        rows = massive_standin._series("stock", source[1])       # the price bank's own rows of this one object
    if not rows:
        return None
    # the stand-in's own rule for a previous close (rehearsed against Massive's), without today's forming bar: the
    # bar filed here was read from the object endpoint_path names and from nowhere else
    before = massive_standin._day_before_new_yorks(datetime.now(timezone.utc))
    done = [r for r in rows if r[0] <= before.isoformat()]
    if not done or (before - datetime.strptime(done[-1][0], "%Y-%m-%d").date()).days > massive_standin.STALE_DAYS:
        return None
    raw = massive_standin._bars_body(symbol, done[-1:], "fmp-price-bank", "stock", with_ticker=True)
    if not isinstance(raw, bytes) or not raw or len(raw) > engine.PREVIOUS_CLOSE_MAX_BYTES:
        return None
    parsed = engine.parse_previous_close(raw, symbol)
    if collection_deadline is not None and time.monotonic() >= collection_deadline:
        return None
    evidence = {"schema_version": "previous-close-source.v1", "requested_symbol": symbol, "requested_adjusted": True,
                "endpoint_origin": "s3://" + massive_standin.BUCKET,
                "endpoint_path": "/" + massive_standin.FMP_ROOT + massive_standin._key_name(source[1]),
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
