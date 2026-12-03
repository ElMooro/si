#!/usr/bin/env python3
"""ops 7207 - READ-ONLY: which engines are alive, for the triage Khalid asked for on 2026-12-03 ("Only repair the ones
we need with data and use that arent duplicate to other engines in my system. The ones that are duplicate retire, the
ones that have unique data and use ... fix and improve and give me direct link to access them").

For the sixteen failing or silent engines and for every engine that might already cover the same ground:
  * its live schedules (from the engine directory), its runs and failed runs over three days (CloudWatch counts);
  * every document it writes (engine list in the bucket): when written, size, and what the freshness report says;
  * for the main document: its top-level fields and how many rows its largest table holds (shape only, no values).

Nothing is written; no function is invoked.
"""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7207_triage_liveness"
BUCKET = "justhodl-dashboard-live"
GROUPS = {
    "off-exchange / dark pools": ["justhodl-dark-pool", "justhodl-dark-pool-weekly", "justhodl-finra-short", "justhodl-short-pressure", "justhodl-regsho", "justhodl-finra-full"],
    "share counts / buybacks": ["justhodl-share-flows", "justhodl-buyback-engine", "justhodl-capital-return", "justhodl-cannibals", "justhodl-buyback-yield-ranking", "justhodl-buyback-scanner"],
    "estimate revisions": ["justhodl-estimate-revisions", "justhodl-eps-revision-velocity", "justhodl-earnings-whisper", "justhodl-starmine", "justhodl-earnings-pead"],
    "track record": ["justhodl-research-backtest", "justhodl-track-record", "justhodl-signal-backtest", "justhodl-backtest-harness", "justhodl-signal-scorecard", "justhodl-outcome-checker", "justhodl-equity-research"],
    "lead-lag discovery": ["justhodl-causality-scanner", "justhodl-edge-discovery", "justhodl-leadlag-graph", "justhodl-apac-leadlag"],
    "analogs": ["justhodl-positioning-analog", "justhodl-historical-analogs", "justhodl-episode-reference", "justhodl-institutional-footprint"],
    "signal bookkeeping": ["justhodl-signal-genealogy", "justhodl-signal-fabric", "justhodl-best-setups", "justhodl-signal-board", "justhodl-signal-portfolio", "justhodl-methodology-scout", "justhodl-shadow-lab"],
    "catalogs": ["justhodl-feed-catalog", "justhodl-feed-registry", "justhodl-data-census", "justhodl-engine-registry", "justhodl-provider-catalog", "justhodl-lambda-inventory", "justhodl-fleet-monitor"],
    "on-chain / crypto derivatives": ["justhodl-cryptoquant", "justhodl-cq-feed", "justhodl-onchain-ratios", "justhodl-crypto-exchange-flows", "justhodl-exchange-flows", "justhodl-crypto-funding", "justhodl-hyperliquid-perps", "justhodl-crypto-basis", "justhodl-crypto-intel"],
    "catalysts / tickets": ["justhodl-catalyst-clusters", "justhodl-catalyst-calendar", "justhodl-catalyst-chain", "justhodl-catalyst-classifier", "justhodl-prepump-summary", "justhodl-pump-radar-brief", "justhodl-pump-positioning",
                            "justhodl-ticket-ai-rationale", "justhodl-trade-tickets", "justhodl-trade-ticket-monitor", "justhodl-prepump-alerts-router"],
    "filings": ["justhodl-sec-10kq", "justhodl-sec-filing-diff", "justhodl-edgar-full-index", "justhodl-sec-8k", "justhodl-xbrl-fundamentals", "justhodl-sec-ratios"],
    "china": ["justhodl-china-liquidity", "justhodl-asia-leads", "justhodl-global-tide"],
    "sizing": ["justhodl-position-sizer", "justhodl-risk-sizer", "justhodl-portfolio-sizer"],
}
PRIVATE = {"justhodl-position-sizer", "justhodl-risk-sizer", "justhodl-portfolio-sizer", "justhodl-ticket-ai-rationale", "justhodl-trade-tickets", "justhodl-trade-ticket-monitor"}


def shape(doc):
    """Top-level field names and the size of the largest table: nothing of the values."""
    if isinstance(doc, list):
        return "list of %d" % len(doc)
    if not isinstance(doc, dict):
        return type(doc).__name__
    parts = []
    for k, v in list(doc.items())[:40]:
        n = len(v) if isinstance(v, (list, dict)) else None
        parts.append("%s%s" % (re.sub(r"[^A-Za-z0-9_.-]", "?", str(k))[:28], "" if n is None else "[%d]" % n))
    return ("%d fields: %s" % (len(doc), ", ".join(parts)))[:520]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfg = Config(retries={"max_attempts": 8, "mode": "adaptive"}, max_pool_connections=16)
    s3 = boto3.client("s3", region_name="us-east-1", config=cfg)
    cw = boto3.client("cloudwatch", region_name="us-east-1", config=cfg)
    now = datetime.now(timezone.utc)
    names = sorted({e for g in GROUPS.values() for e in g})
    with report(NAME) as r:
        r.heading("ops 7207 - triage: which engines are alive and what they hold (read-only)")
        directory = json.loads(s3.get_object(Bucket=BUCKET, Key="data/engine-registry.json")["Body"].read()).get("engines") or {}
        manifest = json.loads(s3.get_object(Bucket=BUCKET, Key="data/engine-manifest.json")["Body"].read())
        writes = {e.get("engine"): e.get("keys") or [] for e in manifest.get("engines") or []}
        fresh = {x["key"]: x for x in json.loads(s3.get_object(Bucket=BUCKET, Key="data/_freshness-monitor.json")["Body"].read()).get("results") or []}

        end = now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        queries, who = [], {}
        for i, fn in enumerate(names):
            for tag, metric in (("r", "Invocations"), ("e", "Errors")):
                who["%s%d" % (tag, i)] = (fn, tag)
                queries.append({"Id": "%s%d" % (tag, i), "ReturnData": True, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": metric,
                                "Dimensions": [{"Name": "FunctionName", "Value": fn}]}, "Period": 86400, "Stat": "Sum"}})
        runs = defaultdict(lambda: [0, 0])
        for at in range(0, len(queries), 500):
            token = None
            while True:
                kw = {"MetricDataQueries": queries[at:at + 500], "StartTime": end - timedelta(hours=72), "EndTime": end}
                if token:
                    kw["NextToken"] = token
                got = cw.get_metric_data(**kw)
                for row in got.get("MetricDataResults", []):
                    fn, tag = who[row["Id"]]
                    runs[fn][0 if tag == "r" else 1] += int(round(sum(row.get("Values") or [])))
                token = got.get("NextToken")
                if not token:
                    break

        for group, engines in GROUPS.items():
            r.section(group)
            for fn in engines:
                rec = directory.get(fn)
                if rec is None:
                    r.log("%s: NOT DEPLOYED (no such function)" % fn)
                    continue
                on = [x.get("expr") or "(%s)" % x.get("name") for x in rec.get("schedules") or [] if x.get("state") == "ENABLED"]
                off = [x.get("name") for x in rec.get("schedules") or [] if x.get("state") != "ENABLED"]
                n, bad = runs[fn]
                r.log("%s | schedule %s%s | 3 days: %d runs, %d failed | %s s, %s MB | code of %s" % (
                    fn, "; ".join(on) or "NONE", (" (off: %d)" % len(off)) if off else "", n, bad, rec.get("timeout_s"), rec.get("memory_mb"), str(rec.get("last_modified"))[:10]))
                keys = [k for k in writes.get(fn, []) if "*" not in k and "migration" not in k][:9]
                main_done = False
                for k in keys:
                    try:
                        h = s3.head_object(Bucket=BUCKET, Key=k)
                    except Exception:
                        r.log("      %s: ABSENT" % k)
                        continue
                    age = (now - h["LastModified"]).total_seconds() / 3600
                    row = fresh.get(k) or {}
                    line = "      %s: written %.0f h ago (%.1f d), %s B, monitor says %s" % (k, age, age / 24, format(h["ContentLength"], ","), row.get("status"))
                    stem = k.split("/")[-1].replace(".json", "")
                    is_main = not main_done and k.startswith("data/") and k.count("/") == 1 and (stem in fn or fn.replace("justhodl-", "") in stem)
                    if is_main and fn not in PRIVATE and h["ContentLength"] <= 12 * 1024 * 1024:
                        try:
                            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
                            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                            line += " | " + shape(doc)
                            main_done = True
                        except Exception as e:  # noqa: BLE001
                            line += " | unread %s" % type(e).__name__
                    r.log(line[:900])
        r.ok("read complete")


if __name__ == "__main__":
    main()
