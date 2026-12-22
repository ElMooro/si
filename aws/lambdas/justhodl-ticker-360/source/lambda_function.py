"""
justhodl-ticker-360 — Cross-engine enrichment producer.

Builds the pre-computed "full picture" index: for every ticker covered by
2+ data domains, the confluence summary plus each domain's per-ticker slice.

Reads (via shared ticker_360 hub): all SOURCES domains.
Writes: data/ticker-360.json — {generated_at, universe_size, tickers: {...}} (207 MB: too big for any page; engines read it)
        data/ticker-360/summary.json and data/ticker-360/t/<first two characters>.json — what a page reads

v1.2: market-wide domains (macro-regime, dollar, futures, fx, gold-rotation,
flow-confluence, cboe-options) enrich every ticker.

Any engine or frontend page reads ONE key for the composed picture instead
of hand-wiring N sources. The hub (ticker_360.enrich) remains available for
on-demand per-ticker views.

Fail-soft: a dead domain is marked unavailable, never fails the run.
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone

import boto3

import ticker_360
from ticker_360_batch import iter_enriched
from research_network_store import publish_network

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = "data/ticker-360.json"
VERSION = "1.4"
PAGE_ROOT = "data/ticker-360/"

s3 = boto3.client("s3", "us-east-1")

MIN_COVERAGE = 1  # index every ticker with 1+ domain; consumers filter by coverage_count


def _compact_td(td):
    """Trim a ticker_data slice to a compact, JSON-safe summary."""
    if td is None:
        return None
    if not isinstance(td, dict):
        return {"value": str(td)[:200]}
    out = {}
    for k, v in td.items():
        if k.startswith("_"):
            continue
        if isinstance(v, (str, int, float, bool)) or v is None:
            out[k] = v
        elif isinstance(v, (list, tuple)) and len(v) <= 8:
            out[k] = [str(x)[:120] if not isinstance(x, (str, int, float, bool)) else x
                      for x in v]
        elif isinstance(v, dict) and len(v) <= 12:
            out[k] = {kk: (vv if isinstance(vv, (str, int, float, bool)) or vv is None
                           else str(vv)[:120]) for kk, vv in v.items()}
        if len(out) >= 25:
            break
    return out


def shard_of(ticker):
    """The page file a ticker sits in: its first two letters or digits (A -> A_, BRK-B -> BR)."""
    t = "".join(c if ("A" <= c <= "Z" or "0" <= c <= "9") else "_" for c in str(ticker).upper())
    return (t + "__")[:2]


def page_files(payload):
    """(summary, {shard: document}) for pages: engines-data.html used to load the whole 207 MB index just to print two
    numbers, and a phone's browser died on it (2026-12-22)."""
    head = {k: v for k, v in payload.items() if k != "tickers"}
    counts, sound, shards = 0, bool(payload["tickers"]), {}
    for t, row in payload["tickers"].items():
        n = row.get("coverage_count")
        if isinstance(n, bool) or not isinstance(n, int) or n < 0 or len(row.get("domains") or {}) != n:
            sound = False
        else:
            counts += n
        shards.setdefault(shard_of(t), {})[t] = row
    summary = dict(head, mean_reported_domains=round(counts / len(payload["tickers"]), 4) if sound else None,
                   shards={k: len(v) for k, v in sorted(shards.items())}, shard_path=PAGE_ROOT + "t/<shard>.json")
    return summary, {k: dict(head, shard=k, tickers=v) for k, v in shards.items()}


def write_page_files(payload):
    from concurrent.futures import ThreadPoolExecutor
    summary, shards = page_files(payload)

    def put(key, doc):
        s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(doc, separators=(",", ":"), ensure_ascii=False, allow_nan=False, default=str).encode(),
                      ContentType="application/json", CacheControl="max-age=300")
    with ThreadPoolExecutor(max_workers=8) as pool:
        for f in [pool.submit(put, PAGE_ROOT + "t/%s.json" % k, d) for k, d in shards.items()]:
            f.result()
    put(PAGE_ROOT + "summary.json", summary)          # last, so that a summary never names a file that is not there yet
    return len(shards)


def lambda_handler(event, context):
    t0 = time.time()
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    cache: dict = {}
    tickers = ticker_360.universe(s3, cache=cache)
    indexed = {}
    for t, view in iter_enriched(tickers, s3, cache=cache):
        conf = view.get("confluence", {})
        if conf.get("coverage_count", 0) < MIN_COVERAGE:
            continue
        doms = {}
        for d, dv in view.get("domains", {}).items():
            if not dv.get("available"):
                continue
            td = dv.get("ticker_data")
            if td is None and not dv.get("ticker_covered"):
                continue
            doms[d] = {"as_of": dv.get("as_of"),
                       "generated_at": dv.get("generated_at"),
                       "reported_as_of": dv.get("reported_as_of"),
                       "source_key": dv.get("source_key"),
                       "configured_source_key": dv.get("configured_source_key"),
                       "fallback_source_used": dv.get("fallback_source_used", False),
                       "context_status": dv.get("context_status"),
                       "research_context": dv.get("research_context"),
                       "observation_freshness_verified": False,
                       "independent_investment_votes": 0,
                       "calls_eligible": False, "sizing_eligible": False,
                       "execution_eligible": False, "forecast_qualified": False,
                       "data": _compact_td(td)}
        indexed[t] = {"coverage_count": conf.get("coverage_count"),
                      "coverage_pct": conf.get("coverage_pct"),
                      "domains": doms}
    payload = {"contract": "ticker-360.v1", "version": VERSION,
               "generated_at": now,
               "universe_size": len(tickers),
               "indexed_tickers": len(indexed),
               "min_coverage": MIN_COVERAGE,
               "coverage_basis": "reported_domain_inventory_not_independent_votes",
               "independent_investment_votes": 0,
               "calls_eligible": False, "sizing_eligible": False,
               "execution_eligible": False, "forecast_qualified": False,
               "observation_freshness_verified": False,
               "domains": sorted(ticker_360.SOURCES),
               "tickers": indexed,
               "elapsed_s": round(time.time() - t0, 1)}
    body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False, default=str)
    s3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=body.encode(),
                  ContentType="application/json",
                  CacheControl="max-age=300")
    n_bytes = len(body)
    del body                                           # the shards are built from the payload; free the big text first
    n_shards = write_page_files(payload)
    # Keep the legacy index available if the richer publication fails. Its own
    # immutable shards and conditional pointer prevent a partial network view.
    network = publish_network(s3, BUCKET, context=context)
    return {"ok": True, "out": OUT_KEY, "universe": len(tickers),
            "indexed": len(indexed), "bytes": n_bytes, "page_files": n_shards,
            "research_publication_id": network["publication_id"],
            "research_entities": network["entity_count"]}
