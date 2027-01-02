"""justhodl-cftc-full-datasets — the warehouse's CFTC bank. v2.0.0 (2026-11-28).

Two things, once a day after the CFTC's publication hour:

1. (E6 v1, ops 4449, unchanged) the newest 5,000 report-rows of the legacy
   futures-only (6dca-aqww) and disaggregated futures-only (72hh-3qpy)
   reports from the official CFTC Socrata API (publicreporting.cftc.gov)
   -> data/warm/cftc/{dataset}.json.gz + latest-summary. 5,000 rows are
   13 to 17 weeks across all markets (not "~2y", as this header once said).
   F4 snapshots; explicit failures.

2. (v2.0.0, cftc_bank.py) the deep history E6 left to "E10": every
   futures-only report - traders in financial futures, disaggregated,
   legacy - whole, by year, since each began (2006, 2006, 1986), under
   data/warm/cftc/history/ with a manifest. The COT desk reads it and asks
   the CFTC nothing. Event {"history": false} skips it; {"reports": [...]}
   and {"years": [...]} narrow it; with {"dry_run": true} this second part
   pulls and checks but writes nothing (part 1 writes as always)."""
import gzip
import json
import os
import urllib.request
from datetime import datetime, timezone

import boto3

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
s3 = boto3.client("s3", region_name="us-east-1")
try:
    from raw_snapshot import snapshot
except Exception:
    snapshot = None

BASE = "https://publicreporting.cftc.gov/resource/"
DATASETS = {
    "legacy_futures": {
        "id": "6dca-aqww",
        "fields": ["market_and_exchange_names", "report_date_as_yyyy_mm_dd",
                   "open_interest_all", "noncomm_positions_long_all",
                   "noncomm_positions_short_all",
                   "comm_positions_long_all", "comm_positions_short_all"]},
    "disaggregated_futures": {
        "id": "72hh-3qpy",
        "fields": ["market_and_exchange_names", "report_date_as_yyyy_mm_dd",
                   "open_interest_all", "m_money_positions_long_all",
                   "m_money_positions_short_all",
                   "prod_merc_positions_long_all",
                   "prod_merc_positions_short_all"]},
}


def lambda_handler(event, context):
    now = datetime.now(timezone.utc)
    summary = {"as_of": now.isoformat(timespec="seconds"), "datasets": {}}
    for name, cfg in DATASETS.items():
        # ops 4450: disaggregated (72hh-3qpy) 400'd on $select — its column
        # names differ from legacy. Discover-don't-assume: pull the FULL
        # schema (no projection); fields list kept only as documentation.
        url = (f"{BASE}{cfg['id']}.json"
               "?$order=report_date_as_yyyy_mm_dd%20DESC&$limit=5000")
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": "JustHodl research admin@justhodl.ai"})
            with urllib.request.urlopen(req, timeout=60) as r:
                raw = r.read()
            raw_key = snapshot("cftc", url, raw) if snapshot else None
            rows = json.loads(raw)
            dates = sorted({x.get("report_date_as_yyyy_mm_dd", "")[:10]
                            for x in rows if x})
            s3.put_object(
                Bucket=BUCKET, Key=f"data/warm/cftc/{name}.json.gz",
                Body=gzip.compress(json.dumps(
                    {"dataset": name, "socrata_id": cfg["id"],
                     "source_url": url, "raw_snapshot_key": raw_key,
                     "n_rows": len(rows),
                     "span_note": "newest 5000 rows; deep backfill = E10",
                     "rows": rows}).encode()),
                ContentType="application/gzip")
            summary["datasets"][name] = {
                "n_rows": len(rows),
                "latest_report": dates[-1] if dates else None,
                "oldest_in_pull": dates[0] if dates else None,
                "n_report_dates": len(dates)}
        except Exception as e:
            summary["datasets"][name] = {
                "data_unavailable": True,
                "reason": f"{type(e).__name__}: {str(e)[:80]}"}
    history = None
    if not (isinstance(event, dict) and event.get("history") is False):
        try:
            import cftc_bank
            history = cftc_bank.run(s3, BUCKET, now, event, context)
        except Exception as e:  # the first bank's files stand; the kind only
            history = {"data_unavailable": True, "reason": type(e).__name__}
        summary["history"] = history
    s3.put_object(Bucket=BUCKET, Key="data/warm/cftc/latest-summary.json",
                  Body=json.dumps(summary).encode(),
                  ContentType="application/json", CacheControl="no-cache")
    res = {"ok": True,
           "loaded": {k: v.get("n_rows") for k, v in
                      summary["datasets"].items() if v.get("n_rows")},
           "failed": [k for k, v in summary["datasets"].items()
                      if v.get("data_unavailable")],
           "history": history}
    print(json.dumps(res))
    return {"statusCode": 200, "body": json.dumps(res)}
