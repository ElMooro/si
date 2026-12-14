#!/usr/bin/env python3
"""ops 7940 - READ ONLY: the SEC filing family as it stands live (Khalid 2026-12-14 05:02 UTC: "make sure we are
extracting all the important information from [10-K/10-Q, 13F, 8-K, 13D ...] ... consolidate engines").

1. every SEC-family document: last written, size, top-level shape;
2. the SEC data-set bank (sec-datasets): what each set holds, newest period, and the member files and column names
   of the newest insiders (Forms 3/4/5), Form D, BDC and N-CEN archives - none of which any engine reads into a table;
3. the stakes, 13F-harvest, EDGAR full-index and sec-bulk banks;
4. each family engine's triggers (EventBridge rules + Scheduler) and 7-day invocations / errors.
Nothing is written. Ends green.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import csv
import gzip
import io
import json
import sys
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7940_sec_family_census"
BUCKET = "justhodl-dashboard-live"

DOCS = """data/insider-trades.json data/insider-trades-full.json data/insider-clusters.json data/insider-buys-enriched.json
data/insider-radar.json data/insider-aggregate.json data/insider-sell-cluster.json data/insider-industry-cluster.json
data/insider-buyback-confluence.json data/fast-filings.json data/ownership-feed.json data/activist-13d.json
data/activist-radar.json data/activist-filings.json data/institutional-positions.json data/smart-money-13f.json
data/13f-price-divergence.json data/13f-positions.json data/13f-book.json data/institutions.json data/fund-owners.json
data/10kq-filings.json data/8k-filings.json data/8k-filings-enriched.json data/8k-by-ticker.json data/talent-migration.json
data/buyback-scanner.json data/buyback-engine.json data/equity-ftd.json data/fails-to-deliver.json data/sec-filing-diff.json
data/sec-filings-intel.json data/edgar-authority.json data/fundamentals-history.json data/share-flows-desk.json
data/sec-fund-holdings.json data/sec-money-funds.json data/lockup-expiration.json data/xbrl-fundamentals-index.json
data/smart-money-footprints.json data/fundamentals.json data/fundamental-census.json""".split()

ENGINES = """justhodl-insider-trades justhodl-edgar-insiders justhodl-insider-cluster-scanner justhodl-insider-buys-enriched
justhodl-insider-radar justhodl-insider-aggregate justhodl-insider-sell-cluster justhodl-insider-industry-cluster
justhodl-insider-buyback-confluence justhodl-fast-filings justhodl-ownership-feed justhodl-stakes-harvest
justhodl-activist-13d justhodl-activist-radar justhodl-activist-filings-scanner justhodl-sec-13f justhodl-smart-money-13f
justhodl-13f-price-divergence justhodl-13f-positions justhodl-13f-book justhodl-13f-harvest justhodl-13f-clone-alpha
justhodl-institutions justhodl-fund-owners justhodl-sec-10kq justhodl-sec-8k justhodl-sec-8k-enrich justhodl-talent-migration
justhodl-buyback-scanner justhodl-buyback-engine justhodl-equity-ftd justhodl-fails-to-deliver justhodl-sec-ftd-history
justhodl-sec-filing-diff justhodl-sec-filings-intel justhodl-edgar-authority justhodl-edgar-full-index justhodl-sec-bulk
justhodl-xbrl-fundamentals justhodl-fundamentals-history justhodl-sec-ratios justhodl-share-flows-desk justhodl-sec-datasets
justhodl-lockup-expiration justhodl-fundamentals-engine justhodl-fundamental-census justhodl-fundamental-graphs""".split()


def body(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if b[:2] == b"\x1f\x8b":
        b = gzip.decompress(b)
    return b


def shape(v, depth=0):
    if isinstance(v, dict):
        if depth >= 1:
            return "{%d}" % len(v)
        return {k: shape(x, depth + 1) for k, x in list(v.items())[:40]}
    if isinstance(v, list):
        return "[%d]" % len(v)
    s = str(v)
    return s[:60]


def zip_members(r, s3, key, sample_rows=0):
    import tempfile
    with tempfile.NamedTemporaryFile(suffix=".zip") as fh:
        s3.download_fileobj(BUCKET, key, fh)
        fh.flush()
        with zipfile.ZipFile(fh.name) as zf:
            for info in zf.infolist():
                line = "%s %d bytes" % (info.filename, info.file_size)
                if info.filename.lower().endswith((".tsv", ".txt", ".csv")) and info.file_size > 0:
                    with zf.open(info) as m:
                        txt = io.TextIOWrapper(m, encoding="utf-8", errors="replace")
                        head = txt.readline().rstrip("\n")
                        n = 0
                        samples = []
                        for row in txt:
                            n += 1
                            if n <= sample_rows:
                                samples.append(row.rstrip("\n")[:300])
                        line += " rows=%d cols=%s" % (n, head[:900])
                        for s in samples:
                            line += "\n      sample: " + s
                r.ok("  " + line)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")
    lam = boto3.client("lambda")
    ev = boto3.client("events")
    sch = boto3.client("scheduler")
    cw = boto3.client("cloudwatch")
    with report(NAME) as r:
        r.heading("1. documents")
        for key in DOCS:
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                age = (datetime.now(timezone.utc) - h["LastModified"]).total_seconds() / 3600
                line = "DOC|%s|%.1fh|%d" % (key, age, h["ContentLength"])
                if h["ContentLength"] < 40e6:
                    try:
                        d = json.loads(body(s3, key))
                        line += "|" + json.dumps(shape(d))[:1500]
                    except Exception as e:  # noqa: BLE001
                        line += "|unreadable %s" % e
                r.ok(line)
            except Exception as e:  # noqa: BLE001
                r.warn("DOC|%s|ABSENT %s" % (key, str(e)[:80]))

        r.heading("2. SEC data-set bank")
        try:
            man = json.loads(body(s3, "data/warm/sec-datasets/manifest.json"))
            r.ok("manifest totals %s" % json.dumps(man.get("totals"))[:800])
            for name, entry in (man.get("sets") or {}).items():
                files = {n: f for n, f in (entry.get("files") or {}).items() if "#" not in n}
                banked = sorted([(n, f) for n, f in files.items() if f.get("key")], key=lambda x: x[1].get("period") or "", reverse=True)
                r.ok("SET %s: advertised %d, banked %d, newest %s, oldest %s, bytes %.1f GB, derived %d" % (
                    name, len(files), len(banked), banked[0][0] if banked else None, banked[-1][0] if banked else None,
                    sum((f.get("bytes") or 0) for _, f in banked) / 1e9, sum(1 for _, f in banked if f.get("derived"))))
                if banked:
                    r.ok("   newest record %s" % json.dumps({k: v for k, v in banked[0][1].items() if k != "derived"})[:400])
                if name in ("insiders", "formd", "bdc", "ncen") and banked:
                    try:
                        zip_members(r, s3, banked[0][1]["key"], sample_rows=2 if name != "insiders" else 1)
                    except Exception as e:  # noqa: BLE001
                        r.warn("   zip %s: %s" % (banked[0][1]["key"], str(e)[:200]))
        except Exception as e:  # noqa: BLE001
            r.warn("manifest: %s" % e)

        r.heading("3. other banks")
        for key in ["data/warm/stakes-harvest/manifest.json", "data/warm/13f-harvest/manifest.json",
                    "data/warm/edgar-filings/latest-summary.json", "data/_state/sec-bulk.json", "data/warm/sec-midas/manifest.json"]:
            try:
                r.ok("%s %s" % (key, json.dumps(shape(json.loads(body(s3, key))))[:1500]))
            except Exception as e:  # noqa: BLE001
                r.warn("%s %s" % (key, str(e)[:120]))
        for pre in ["data/warm/sec-bulk/", "data/warm/edgar-filings/", "data/warm/stakes-harvest/", "sec-datasets/raw/insiders/"]:
            try:
                resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=pre, MaxKeys=60)
                r.ok("LIST %s %s" % (pre, [(o["Key"][len(pre):], o["Size"], o["LastModified"].strftime("%Y-%m-%d")) for o in resp.get("Contents", [])][:60]))
            except Exception as e:  # noqa: BLE001
                r.warn("LIST %s %s" % (pre, e))
        try:
            now = datetime.now(timezone.utc)
            q = (now.month - 1) // 3 + 1
            idx = json.loads(body(s3, "data/warm/edgar-filings/%d/QTR%d.json.gz" % (now.year, q)))
            rows = idx.get("filings") if isinstance(idx, dict) else idx
            r.ok("full-index %d QTR%d: type %s, top keys %s" % (now.year, q, type(idx).__name__, list(idx)[:12] if isinstance(idx, dict) else None))
            if isinstance(rows, list):
                from collections import Counter
                c = Counter((x.get("form") or x.get("form_type") or (x[2] if isinstance(x, list) else "?")) for x in rows)
                r.ok("forms this quarter (top 60): %s" % c.most_common(60))
                r.ok("sample rows %s" % json.dumps(rows[:3])[:600])
        except Exception as e:  # noqa: BLE001
            r.warn("full-index: %s" % str(e)[:200])

        r.heading("4. engines")
        start = datetime.now(timezone.utc) - timedelta(days=7)
        sched_by_fn = {}
        try:
            pag = sch.get_paginator("list_schedules")
            for page in pag.paginate():
                for s in page["Schedules"]:
                    arn = (s.get("Target") or {}).get("Arn", "")
                    sched_by_fn.setdefault(arn.split(":")[-1], []).append("%s:%s" % (s["Name"], s.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("scheduler list: %s" % e)
        for fn in ENGINES:
            try:
                cfg = lam.get_function_configuration(FunctionName=fn)
                arn = cfg["FunctionArn"]
                rules = []
                for rn in ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames", []):
                    d = ev.describe_rule(Name=rn)
                    rules.append("%s:%s:%s" % (rn, d.get("State"), d.get("ScheduleExpression")))

                def total(metric):
                    m = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                 StartTime=start, EndTime=datetime.now(timezone.utc), Period=86400 * 7, Statistics=["Sum"])
                    return int(sum(p["Sum"] for p in m["Datapoints"]))
                durm = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Duration", Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                StartTime=start, EndTime=datetime.now(timezone.utc), Period=86400 * 7, Statistics=["Average", "Maximum"])
                dur = durm["Datapoints"][0] if durm["Datapoints"] else {}
                r.ok("ENG|%s|mem %s|to %s|rules %s|sched %s|inv7 %d|err7 %d|dur avg %.0fs max %.0fs|url %s|res %s" % (
                    fn, cfg.get("MemorySize"), cfg.get("Timeout"), rules, sched_by_fn.get(fn, []), total("Invocations"), total("Errors"),
                    (dur.get("Average") or 0) / 1000, (dur.get("Maximum") or 0) / 1000, "-",
                    lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")))
            except Exception as e:  # noqa: BLE001
                r.warn("ENG|%s|%s" % (fn, str(e)[:160]))


if __name__ == "__main__":
    main()
    sys.exit(0)
