"""justhodl-stock-signals 1.0.0 -- what every JustHodl engine says about one stock, in one small file per stock.

Carried across from chart-pro (Khalid, 2026-12-15: "You should analyze and audit chart-pro bcs you will find a lot of things
that would improve my system exponentially"). chart-pro joins about 20 engine files in the browser (some 40 MB) to show a
stock's engine signals; this engine does that join once a day after the valuation and dislocation engines publish, and writes
  data/stock-signals.json            index: every stock with a reading, lists (S&P 500 first, leaders, then market value),
                                     source health (ok / empty / stale / missing) including chart-pro's feeds that went dark
  data/stock-signals/t/<T>.json      one card per stock: signals with tone, fair value / analyst / setup price lines,
                                     dated marks (Congress buys, insider buys) and upcoming earnings / catalysts
Reads only files the fleet already publishes. No paid service, no AI text (best-setups' AI "thesis" is left out).
"""
from __future__ import annotations

import gzip
import hashlib
import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import ss_core as C

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
INDEX_KEY = "data/stock-signals.json"
CARD_PREFIX = "data/stock-signals/t/"
STATE_KEY = "data/stock-signals/_state.json"

# key -> (S3 key, reader, days after which the reading counts as stale)
SOURCES = {
    "opportunities": ("data/opportunities.json", C.read_valuation, 4),
    "analyst_consensus": ("data/analyst-consensus.json", C.read_analysts, 4),
    "political_intel": ("data/political-intel.json", C.read_congress, 7),
    "insider_clusters": ("data/insider-clusters.json", C.read_insiders, 4),
    "dislocations": ("data/dislocations.json", C.read_dislocations, 4),
    "deep_value_overlap": ("data/deep-value-overlap.json", C.read_deep_value, 7),
    "best_setups": ("data/best-setups.json", C.read_setups, 4),
    "predictions": ("data/predictions-snapshots/latest.json", C.read_predictions, 7),
}
CAL_KEYS = {"catalyst_calendar": "data/catalyst-calendar.json", "earnings": "data/earnings.json"}
ORDER_KEYS = {"stock_order": "data/stock-order.json", "sp500": "data/sp500.json"}
# chart-pro also reads these per-stock lists; they are checked and named when they publish nothing, never filled in
WATCH_ONLY = {
    "theme_cascade": ("data/theme-cascade.json", ["alert_tier", "watch_tier", "medium_tier", "laggards_hot_themes"]),
    "polygon_options_flow": ("data/polygon-options-flow.json", ["all_results", "notable_flow", "bullish_call_flow"]),
    "retail_sentiment": ("data/retail-sentiment.json", ["top_30_by_mentions", "stocktwits_trending", "ranked"]),
    "trade_tickets": ("data/trade-tickets.json", ["tickets"]),
    "executive_intel": ("data/executive-intel.json", ["by_ticker", "top_conviction_buys"]),
    "capital_flow": ("data/capital-flow.json", ["by_ticker", "accumulating", "distributing"]),
    "backlog": ("data/backlog.json", ["accelerating", "cheap_vs_backlog"]),
    "finra_short": ("data/finra-short.json", ["squeeze_candidates", "high_short_volume", "board"]),
}


def s3c():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=32, retries={"max_attempts": 4, "mode": "standard"}))


def get_json(s3, key):
    try:
        o = s3.get_object(Bucket=BUCKET, Key=key)
        b = o["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b), o.get("LastModified")
    except Exception as e:  # noqa: BLE001
        print("read failed", key, str(e)[:160])
        return None, None


def put_json(s3, key, doc, cache="max-age=600"):
    body = json.dumps(doc, separators=(",", ":"), default=str).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache)
    return len(body)


def list_size(doc, fields):
    """How many rows a feed publishes in the per-stock lists chart-pro reads from it."""
    if not isinstance(doc, dict):
        return 0
    return sum(len(doc.get(f)) for f in fields if isinstance(doc.get(f), (list, dict)))


def health(doc, modified, n_read, stale_days, now):
    if doc is None:
        return {"status": "missing"}
    as_of = C.as_of_of(doc) or (modified.isoformat() if modified else None)
    when = None
    try:
        when = datetime.fromisoformat(str(as_of).replace("Z", "+00:00"))
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
    except Exception:  # noqa: BLE001
        when = modified
    age = round((now - when).total_seconds() / 86400, 1) if when else None
    st = "empty" if not n_read else "stale" if age is not None and age > stale_days else "ok"
    return {"status": st, "as_of": as_of, "age_days": age, "n": n_read}


def sp500_set(doc):
    if not isinstance(doc, dict):
        return set()
    for m in ((doc.get("index") or {}).get("members"), doc.get("members")):
        if isinstance(m, dict):
            return {C.norm(t) for t in m if C.norm(t)}
        if isinstance(m, list):
            return {C.norm(x.get("ticker") if isinstance(x, dict) else x) for x in m} - {None}
    return set()


def build(docs, now):
    """docs: name -> (doc, last_modified). Returns (cards, index)."""
    as_of = now.isoformat(timespec="seconds")
    book = C.Book()
    sources = {}
    for name, (key, reader, stale) in SOURCES.items():
        doc, mod = docs.get(name, (None, None))
        n = 0
        if doc is not None:
            try:
                n = reader(book, doc, name)
            except Exception as e:  # noqa: BLE001
                print("reader failed", name, str(e)[:200])
        sources[name] = dict(health(doc, mod, n, stale, now), file=key)
    today = now.date().isoformat()
    cal, cmod = docs.get("catalyst_calendar", (None, None))
    ear, emod = docs.get("earnings", (None, None))
    n_up = C.read_upcoming(book, cal, ear, today)
    sources["catalyst_calendar"] = dict(health(cal, cmod, len((cal or {}).get("events") or []), 3, now), file=CAL_KEYS["catalyst_calendar"])
    sources["earnings"] = dict(health(ear, emod, len((ear or {}).get("upcoming") or []), 3, now), file=CAL_KEYS["earnings"])
    for name, (key, fields) in WATCH_ONLY.items():
        doc, mod = docs.get(name, (None, None))
        h = health(doc, mod, list_size(doc, fields), 7, now)
        if isinstance(doc, dict) and isinstance(doc.get("status"), str):
            h["feed_status"] = doc["status"][:60]
        sources[name] = dict(h, file=key, fields=fields, counted=False)
    order, _ = docs.get("stock_order", (None, None))
    leaders = [C.norm(t) for t in ((order or {}).get("leaders") or []) if C.norm(t)]
    caps = {C.norm(t): C.num(v) for t, v in ((order or {}).get("caps_musd") or {}).items() if C.norm(t)}
    sp, _ = docs.get("sp500", (None, None))
    sp500 = sp500_set(sp)
    cards = C.finish(book, sp500, leaders, caps, as_of)
    for t, rec in cards.items():
        for s in rec["signals"]:
            src = sources.get(s.get("src") or "")
            if src and src.get("as_of"):
                s["src_as_of"] = src["as_of"]
    idx = C.index_doc(cards, sources, sp500, leaders, caps, as_of)
    idx["n_upcoming"] = n_up
    return cards, idx


def lambda_handler(event=None, context=None):
    s3 = s3c()
    now = datetime.now(timezone.utc)
    keys = {n: k for n, (k, _, _) in SOURCES.items()}
    keys.update(CAL_KEYS)
    keys.update(ORDER_KEYS)
    keys.update({n: k for n, (k, _) in WATCH_ONLY.items()})
    with ThreadPoolExecutor(max_workers=12) as ex:
        got = dict(zip(keys, ex.map(lambda k: get_json(s3, k), keys.values())))
    cards, idx = build(got, now)
    if not cards:
        print("no stock had a reading", json.dumps(idx["sources"])[:800])
        return {"ok": False, "sources": idx["sources"]}
    state, _ = get_json(s3, STATE_KEY)
    old = (state or {}).get("md5") or {}
    new = {}
    todo = []
    for t, rec in cards.items():
        body = dict(rec)
        body.pop("as_of", None)
        h = hashlib.md5(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()
        new[t] = h
        if old.get(t) != h:
            todo.append(t)
    with ThreadPoolExecutor(max_workers=24) as ex:
        list(ex.map(lambda t: put_json(s3, CARD_PREFIX + t + ".json", cards[t]), todo))
    gone = [t for t in old if t not in new]
    # a stock that lost every reading gets an empty card, so pages never show yesterday's signals as today's
    for t in gone:
        put_json(s3, CARD_PREFIX + t + ".json", {"t": t, "as_of": idx["as_of"], "v": C.VERSION, "signals": [], "lines": [], "marks": [],
                                                 "upcoming": [], "count": {"bull": 0, "bear": 0, "info": 0}, "note": "No engine reads this stock today."})
    idx["written"] = {"cards": len(todo), "cleared": len(gone)}
    n = put_json(s3, INDEX_KEY, idx)
    put_json(s3, STATE_KEY, {"as_of": idx["as_of"], "md5": new}, cache="no-cache")
    out = {"ok": True, "stocks": len(cards), "written": len(todo), "cleared": len(gone), "index_bytes": n,
           "not_counted": idx["not_counted"], "lists": {k: v["n"] for k, v in idx["lists"].items()}}
    print(json.dumps(out))
    return out
