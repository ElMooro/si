"""justhodl-dollar-desk - the Dollar desk's own engine: every currency against the dollar and against gold.

Once a day, after the price bank has written the day's closes, it reads the bank (and nothing else) and writes
  data/dollar-desk.json            one row per currency, each country pointing at its currency: moves over seven windows
                                   against the dollar and against gold, and a state for each (pumping ... dumping)
  data/dollar-desk/<CCY>.json      that currency's own history (three years of days, every month-end the bank holds);
                                   written only when it changed
  data/dollar-desk/state.json      the hash of every currency document, so an unchanged one is not written again
  data/dollar-desk/fred-state.json the FRED series of the desk's cards as last read from the site's resolver (1.1.0)
Since 1.1.0 the desk document also carries (dw_dollar): fred (every card of the Dollar desk, with the card's own figures),
baskets (what each dollar index is made of) and shortage (the dollar-shortage measures, the Federal Reserve's swap lines
by central bank, Treasuries held by country).  That part can fail whole without touching the currencies.
The page is dollar-indexes.html (the chart's Dollar button): the map on top, the Dollar indexes desk under it.

Events:  {}                 the daily run
         {"dry_run": true}  build everything, write nothing, return the summary (no series is asked for: what was
                            read before is used; add "ask": true to ask as a real run would)
Khalid 2026-11-29: "track how is every country worldwide doing against the dollar and gold which one is pumping, which
are dumping, which are holding steady, same for gold. this is should be under my dollar dxy icon and engine".
Khalid 2026-11-29, later: "map should show dollar shortage and also all the different dollar index and data in fred
should show up on the map".
"""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
from datetime import datetime, timezone
import hashlib
import json
import os
import time

import boto3

import dw_desk as D
import dw_dollar as X
import dw_warehouse as W

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DESK_KEY = "data/dollar-desk.json"
CURRENCY_ROOT = "data/dollar-desk/"
STATE_KEY = "data/dollar-desk/state.json"
MIN_CURRENCIES = 90            # fewer than this and the bank was not read whole: nothing is published
CACHE = "public, max-age=300"

s3 = boto3.client("s3")


def _put(key, obj):
    body = json.dumps(obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=CACHE)
    return len(body)


def _hash(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")).hexdigest()


def _state():
    try:
        got = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=STATE_KEY)["Body"].read())
        return got.get("hashes") or {}
    except Exception:                                       # noqa: BLE001 - no state yet: every document is written
        return {}


def summary(desk):
    states = desk["counts"]["states"]
    return {"version": desk["version"], "as_of": desk["as_of"], "currencies": desk["counts"]["currencies"], "countries_with_a_quote": desk["counts"]["countries_with_a_quote"],
            "countries": desk["counts"]["countries"], "blank": desk["counts"]["countries_blank"], "left_out": len(desk["left_out"]),
            "monthly": desk["counts"].get("countries_monthly", 0), "monthly_newest": (desk.get("monthly") or {}).get("bank_newest"),
            "against_dollar": states["usd"]["currencies"], "against_gold": states["gold"]["currencies"],
            "gold": desk["gold"]["spot"]["last"], "dxy": (desk["dollar"].get("dxy") or {}).get("last")}


def lambda_handler(event, context):
    event = event or {}
    started = time.time()
    now = datetime.now(timezone.utc)
    store = W.Store(s3, S3_BUCKET)
    built = D.build(store, now, log=print)
    desk, docs = built["desk"], built["currencies"]
    if desk["counts"]["currencies"] < MIN_CURRENCIES:
        raise RuntimeError("only %d currencies could be read (%d needed): nothing is published" % (desk["counts"]["currencies"], MIN_CURRENCIES))
    dollar_state, extra = None, {}
    try:                                                    # the indexes and the shortage: never at the currencies' expense
        left = (context.get_remaining_time_in_millis() / 1000.0) if context is not None and hasattr(context, "get_remaining_time_in_millis") else 240.0
        dollar_state, extra = X.extend(desk, store, now, asking=(not event.get("dry_run")) or bool(event.get("ask")), budget_seconds=max(15.0, min(170.0, left - 70.0)), log=print)
    except Exception as exc:                                # noqa: BLE001
        extra = {"failed": type(exc).__name__}
        desk.setdefault("notes", []).append("The dollar indexes and the dollar-shortage part could not be built this run (%s); the currencies are not affected." % type(exc).__name__)
    desk["reads"] = store.reads
    desk["elapsed_seconds"] = round(time.time() - started, 1)
    desk["currency_documents"] = len(docs)
    out = summary(desk)
    out["dollar"] = extra
    if event.get("dry_run"):
        out["dry_run"] = True
        out["bytes"] = {"desk": len(json.dumps(desk, separators=(",", ":"), ensure_ascii=False)), "currencies": sum(len(json.dumps(d, separators=(",", ":"), ensure_ascii=False)) for d in docs.values())}
        print("DRY RUN, nothing written: %s" % json.dumps(out))
        return out
    before, hashes, written = _state(), {}, 0
    for ccy in sorted(docs):
        hashes[ccy] = _hash(docs[ccy])
        if before.get(ccy) != hashes[ccy]:
            _put(CURRENCY_ROOT + ccy + ".json", docs[ccy])
            written += 1
    _put(STATE_KEY, {"generated_at": desk["generated_at"], "version": desk["version"], "hashes": hashes})
    if dollar_state is not None:                            # only when a series was asked for: what was read is kept for tomorrow
        _put(X.STATE_KEY, dollar_state)
    desk["currency_documents_written"] = written
    size = _put(DESK_KEY, desk)
    out.update({"desk_bytes": size, "currency_documents": len(docs), "currency_documents_written": written, "elapsed_seconds": round(time.time() - started, 1)})
    print("DONE %s" % json.dumps(out))
    return out
