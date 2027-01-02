#!/usr/bin/env python3
"""ops 7254 - read only, re-runnable: the SEC fails archive's bank and the desk engine at their own scheduled runs.

The bank (justhodl-sec-ftd-history) runs 13:40 UTC, the desk engine (justhodl-fails-to-deliver 1.3.0) 14:10 UTC.
This op reads what each left: its runs of the last 30 hours from its own log (time, duration, any failure line), the
bank's state and table, the desk's record since 2004, and whether the freshness monitor holds any of them overdue.
Nothing is written; no engine is run.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7254_ftd_history_own_runs"
BUCKET = "justhodl-dashboard-live"
ENGINES = ("justhodl-sec-ftd-history", "justhodl-fails-to-deliver")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7254 - the fails archive's bank and the desk engine at their own runs (read only)")
        r.section("1. their runs of the last 30 hours")
        for fn in ENGINES:
            runs, bad = [], []
            try:
                pages = logs.get_paginator("filter_log_events").paginate(
                    logGroupName="/aws/lambda/" + fn, startTime=int((now - timedelta(hours=30)).timestamp() * 1000),
                    filterPattern='?"REPORT RequestId" ?ERROR ?Traceback ?failed ?"Task timed out" ?"sec-ftd-history"', PaginationConfig={"MaxItems": 300})
                for page in pages:
                    for e in page.get("events") or []:
                        m = e.get("message") or ""
                        at = datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M:%S")
                        if m.startswith("REPORT RequestId"):
                            d = re.search(r"Duration: ([\d.]+) ms", m)
                            mem = re.search(r"Max Memory Used: (\d+) MB", m)
                            runs.append("%s %.0f s %s MB" % (at, float(d.group(1)) / 1000 if d else -1, mem.group(1) if mem else "?"))
                        elif "[sec-ftd-history] {" in m:
                            r.log("    %s %s" % (at, clean(m)[:420]))
                        elif re.search(r"ERROR|Traceback|failed|timed out", m):
                            bad.append("%s %s" % (at, clean(m)[:220]))
                r.log("%s: runs %s" % (fn, runs or "none"))
                check(not bad, "%s: no failure line%s" % (fn, "" if not bad else " - " + " | ".join(bad[:4])))
            except Exception as e:  # noqa: BLE001
                check(False, "%s: its log was not read: %s" % (fn, type(e).__name__))

        r.section("2. what the bank holds")
        state = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/sec-ftd-history/_state.json")["Body"].read())
        table = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/warm/sec-ftd-history/joined.json.gz")["Body"].read()))
        newest = sorted(state["files"].items(), key=lambda kv: tuple(kv[1]["period"]))[-3:]
        r.log("state updated %s: %s of %s advertised banked, partial %s, superseded %s; newest files %s" % (
            state.get("updated_at"), state.get("banked"), state.get("advertised"), state.get("partial"), state.get("superseded"), [(k, v["first"], v["last"], v["banked_at"][:16]) for k, v in newest]))
        age = (now - datetime.fromisoformat(table["generated_at"].replace("Z", "+00:00"))).total_seconds() / 3600
        check(table.get("complete") and state.get("banked") == state.get("advertised") and not state.get("partial") and age < 26,
              "the table: %s dates to %s, %s archives, complete, stamped %.1f hours ago" % (format(len(table["dates"]), ","), table["last"], table["files"], age))

        r.section("3. what the desk publishes of it")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver/market-history.json")["Body"].read())
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver.json")["Body"].read())
        age = (now - datetime.fromisoformat(doc["generated_at"])).total_seconds() / 3600
        check(doc["last"] == table["last"] and len(doc["dates"]) == len(table["dates"]) and doc["generated_at"] == desk["generated_at"] and desk["market_history"]["ok"] and age < 26,
              "the record: %s dates to %s, written %.1f hours ago by the run that wrote the desk (engine %s); level %s; late %s" % (
                  format(len(doc["dates"]), ","), doc["last"], age, doc.get("version"), doc["headline"]["level"], doc["quality"]["late"]))
        n = doc["now"]["n10k"]
        r.log("newest date %s: %s failing 10,000 shares or more; the month's level %s = %sx normal, rank %s, %s; above normal: %s" % (
            n["date"], format(n["value"], ","), n["avg"], n["x"], n["rank"], n["level"], [(a["name"], a["level"]) for a in doc["headline"]["above_normal"]] or "none"))

        r.section("4. the freshness monitor")
        try:
            mon = json.loads(s3.get_object(Bucket=BUCKET, Key="data/_freshness-monitor.json")["Body"].read())
            text = json.dumps(mon)
            rows = [x for x in re.findall(r'\{[^{}]*"(?:data/warm/sec-ftd-history|data/fails-to-deliver|sec-ftd)[^{}]*\}', text)]
            r.log("monitor report generated %s; rows naming these documents: %d" % (str(mon.get("generated_at"))[:19], len(rows)))
            for row in rows[:12]:
                r.log("    %s" % clean(row)[:300])
        except Exception as e:  # noqa: BLE001
            r.log("the monitor's report was not read: %s" % type(e).__name__)
        r.kv(failures=len(fails), last=doc["last"], level=doc["headline"]["level"])


if __name__ == "__main__":
    main()
