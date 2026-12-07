#!/usr/bin/env python3
"""ops 7294 - read only, re-runnable: which engines can take the borrow bank and the Taiwan bank, and are they alive.

Khalid, 2026-12-07 00:32 CT: "Now add them to the corresponding engines also add a tab for each on chart.html".

Audit before building. For every candidate document: when it was last written, its size, its top-level fields
(names only). For every candidate function: runs and errors over the last three days (CloudWatch counts). The two
banks' own shapes: field names and counts, no row of the closed borrow table. Nothing is written; no function is
run; no key is read.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7294_borrow_and_taiwan_consumers_audit"
BUCKET = "justhodl-dashboard-live"
ISIN, FIGI = re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), re.compile(r"\bBBG[A-Z0-9]{9}\b")

BORROW_SIDE = ["justhodl-fails-to-deliver", "justhodl-short-book", "justhodl-short-pressure", "justhodl-short-interest", "justhodl-squeeze-fuel",
               "justhodl-squeeze-pretrigger", "justhodl-microcap-float-squeeze", "justhodl-volatility-squeeze-hunter", "justhodl-equity-ftd", "justhodl-finra-short"]
TAIWAN_SIDE = ["justhodl-asia-leads", "justhodl-boom-stage", "justhodl-industry-boom", "justhodl-supply-chain-linkage", "justhodl-supply-chain-graph",
               "justhodl-ai-infra-stack", "justhodl-bottleneck-boom", "justhodl-taiwan-moea", "justhodl-theme-classifier", "justhodl-revenue-acceleration",
               "justhodl-capex-pulse", "justhodl-ai-rerating-radar", "justhodl-apac-flows", "justhodl-apac-leadlag", "justhodl-boom-radar", "justhodl-canary-grid",
               "justhodl-import-canary", "justhodl-supply-inflection-scanner", "justhodl-catalyst-calendar", "justhodl-theme-rotation-engine",
               "justhodl-theme-detector", "justhodl-chokepoint", "justhodl-canary-warroom", "justhodl-global-markets", "justhodl-asia-trade-full"]
DOCS = ["data/short-book.json", "data/short-pressure.json", "data/short-interest.json", "data/short-interest-tickers.json", "data/squeeze-pretrigger.json",
        "data/microcap-float-squeeze.json", "data/volatility-squeeze.json", "data/equity-ftd.json", "data/finra-short.json", "data/fails-to-deliver.json",
        "data/asia-leads.json", "data/boom-stage.json", "data/industry-boom.json", "data/supply-chain-linkage.json", "data/supply-chain-graph.json",
        "data/ai-infra-stack.json", "data/bottleneck-boom.json", "data/taiwan-moea.json", "data/themes-detected.json", "data/revenue-acceleration.json",
        "data/capex-pulse.json", "data/ai-rerating-radar.json", "data/apac-flows.json", "data/apac-leadlag.json", "data/boom-radar.json", "data/canary-grid.json",
        "data/import-canary.json", "data/supply-inflection.json", "data/catalyst-calendar.json", "data/chokepoint.json", "data/canary-warroom.json",
        "data/borrow-desk.json", "data/taiwan-revenue.json"]


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return ISIN.sub("<isin>", FIGI.sub("<figi>", text)).replace("\n", " ")


def shape(value, depth=0):
    """Field names and sizes only: never a value."""
    if isinstance(value, dict):
        keys = list(value)
        if depth >= 1 or len(keys) > 40:
            return "{%d fields: %s%s}" % (len(keys), ", ".join(str(k)[:24] for k in keys[:14]), ", ..." if len(keys) > 14 else "")
        return "{" + ", ".join("%s: %s" % (str(k)[:28], shape(v, depth + 1)) for k, v in value.items()) + "}"
    if isinstance(value, list):
        inner = shape(value[0], depth + 1) if value else ""
        return "[%d x %s]" % (len(value), inner[:200])
    return type(value).__name__


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    bad = []
    with report(NAME) as r:
        r.heading("ops 7294 - who can take the two banks, and is it alive, %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        def runs(fn):
            out = {}
            for metric in ("Invocations", "Errors"):
                try:
                    got = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                   StartTime=now - timedelta(days=3), EndTime=now, Period=86400 * 3, Statistics=["Sum"])
                    out[metric] = int(sum(p["Sum"] for p in got.get("Datapoints", [])))
                except Exception as exc:  # noqa: BLE001
                    out[metric] = "? %s" % type(exc).__name__
            return out

        r.section("functions: runs and errors in the last three days")
        for side, names in (("borrow side", BORROW_SIDE), ("Taiwan side", TAIWAN_SIDE)):
            r.log("%s:" % side)
            for fn in names:
                m = runs(fn)
                r.log("   %-38s runs %-5s errors %s" % (fn, m["Invocations"], m["Errors"]))

        r.section("documents: last written, size, fields (names only)")
        for key in DOCS:
            try:
                head = s3.head_object(Bucket=BUCKET, Key=key)
            except Exception as exc:  # noqa: BLE001
                r.log("   %-40s NOT THERE (%s)" % (key, type(exc).__name__))
                continue
            age = (now - head["LastModified"]).total_seconds() / 3600.0
            line = "   %-40s %7.1f h old  %9s bytes" % (key, age, format(head["ContentLength"], ","))
            if head["ContentLength"] <= 6_000_000:
                try:
                    doc = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
                    line += "  " + shape(doc)[:620]
                except Exception as exc:  # noqa: BLE001
                    line += "  unreadable: %s" % type(exc).__name__
            r.log(clean(line))

        r.section("the borrow bank's newest table (closed): shape only")
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="borrow-bank/us/latest.json.gz")["Body"].read()
            doc = json.loads(gzip.decompress(raw))
            rows = doc.get("rows")
            r.log(clean("fields: %s" % {k: (type(v).__name__ if not isinstance(v, (str, int, float)) or k in ("rows",) else v) for k, v in doc.items() if k != "rows"}))
            r.log("rows: %s holding %d entries; columns %s" % (type(rows).__name__, len(rows or ()), doc.get("columns")))
            (r.ok if rows and len(rows) >= 15000 else r.fail)("the table holds %d tickers" % len(rows or ()))
        except Exception as exc:  # noqa: BLE001
            bad.append("bank")
            r.fail("the borrow bank's table was not read: %s" % clean(exc)[:200])

        r.section("the Taiwan reading: shape, and what an engine could take from it")
        try:
            tw = json.loads(s3.get_object(Bucket=BUCKET, Key="data/taiwan-revenue.json")["Body"].read())
            r.log(clean("top: %s" % shape(tw)[:1500]))
            chain = tw.get("chain") or {}
            r.log(clean("chain.pulse: %s" % json.dumps(chain.get("pulse"))[:700]))
            r.log(clean("chain.all: %s" % json.dumps(chain.get("all"))[:500]))
            groups = chain.get("groups") or []
            r.log(clean("chain.groups[0]: %s" % json.dumps(groups[0] if groups else None)[:500]))
            companies = chain.get("companies") or []
            first = dict(companies[0]) if companies else {}
            for k, v in list(first.items()):
                if isinstance(v, list) and len(v) > 6:
                    first[k] = "[%d values]" % len(v)
            r.log(clean("chain.companies: %d; first (long lists cut): %s" % (len(companies), json.dumps(first, ensure_ascii=True)[:700])))
            r.log(clean("in_progress: %s" % shape(tw.get("in_progress"))[:500]))
            r.log(clean("market: %s" % shape(tw.get("market"))[:400]))
            (r.ok if len(companies) >= 40 else r.fail)("%d chain companies in the reading" % len(companies))
        except Exception as exc:  # noqa: BLE001
            bad.append("taiwan")
            r.fail("the Taiwan reading was not read: %s" % clean(exc)[:200])

        r.section("verdict")
        (r.fail if bad else r.ok)("failed: %s" % bad if bad else "audit read; nothing written, no function run")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
