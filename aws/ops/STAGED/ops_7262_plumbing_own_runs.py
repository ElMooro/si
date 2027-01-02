#!/usr/bin/env python3
"""ops 7262 - read only, re-runnable: the plumbing sources bank, the plumbing gauges and the OFR bank at their own runs.

The OFR bank runs about 02:29 UTC, the plumbing sources bank 13:25 UTC, the plumbing gauges 13:50 UTC. This op reads
what each left: its runs of the last 30 hours from its own log (time, duration, any failure line), the banks' state,
the gauges' document (age, counts, late inputs) and whether the freshness monitor holds any of it overdue.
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
NAME = "ops_7262_plumbing_own_runs"
BUCKET = "justhodl-dashboard-live"
ENGINES = ("justhodl-ofr-stfm", "justhodl-plumbing-sources", "justhodl-plumbing-gauges")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{48,}\b"), "<long token>"),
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
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7262 - the plumbing engines at their own runs (read only)")
        r.section("1. their runs of the last 30 hours")
        for fn in ENGINES:
            runs, bad = [], []
            try:
                pages = logs.get_paginator("filter_log_events").paginate(
                    logGroupName="/aws/lambda/" + fn, startTime=int((now - timedelta(hours=30)).timestamp() * 1000),
                    filterPattern='?"REPORT RequestId" ?ERROR ?Traceback ?"Task timed out" ?"[plumbing-sources]" ?"[plumbing-gauges]"', PaginationConfig={"MaxItems": 300})
                for page in pages:
                    for e in page.get("events") or []:
                        m = e.get("message") or ""
                        at = datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M:%S")
                        if m.startswith("REPORT RequestId"):
                            d = re.search(r"Duration: ([\d.]+) ms", m)
                            mem = re.search(r"Max Memory Used: (\d+) MB", m)
                            runs.append("%s %.0f s %s MB" % (at, float(d.group(1)) / 1000 if d else -1, mem.group(1) if mem else "?"))
                        elif m.startswith("[plumbing-"):
                            r.log("    %s %s" % (at, clean(m)[:520]))
                        elif re.search(r"ERROR|Traceback|timed out", m):
                            bad.append("%s %s" % (at, clean(m)[:200]))
                r.log("%s: runs %s" % (fn, runs or "none"))
                check(not bad, "%s: no failure line%s" % (fn, "" if not bad else " - " + " | ".join(bad[:4])))
            except Exception as e:  # noqa: BLE001
                check(False, "%s: its log was not read: %s" % (fn, type(e).__name__))

        r.section("2. what the banks hold")
        state = read("data/warm/plumbing-sources/_state.json")
        for name, row in (state.get("sources") or {}).items():
            asked = (now - datetime.fromisoformat(row["asked_at"].replace("Z", "+00:00"))).total_seconds() / 3600
            check(row.get("ok") and asked < 26, "%s: %s readings to %s; asked %.1f hours ago; figures last changed %s%s" % (
                name, row.get("n"), row.get("last"), asked, row.get("changed_at"), "" if row.get("ok") else " - " + str(row.get("error"))))
        hf = read("data/warm/ofr-hfm/state.json")
        rf = hf.get("refresh") or {}
        age = (now - datetime.fromisoformat(str(rf.get("at")).replace("Z", "+00:00"))).total_seconds() / 3600 if rf.get("at") else 999
        check(len(hf.get("series") or {}) >= 480 and age < 26 and not rf.get("failed") and all(not d.get("error") for d in (rf.get("datasets") or {}).values()),
              "the hedge fund monitor: %d series kept level; refreshed %.1f hours ago; datasets %s; newest %s" % (len(hf.get("series") or {}), age, json.dumps(rf.get("datasets")), rf.get("newest")))

        r.section("3. the gauges' document")
        doc = read("data/plumbing-gauges.json")
        h = doc["headline"]
        age = (now - datetime.fromisoformat(doc["generated_at"].replace("Z", "+00:00"))).total_seconds() / 3600
        # 13 gauges at engine 1.0.0, 23 since 1.1.0 (the ten added 2026-12-06 20:24 UTC): the count is held to the engine that wrote it
        want = 23 if str(doc.get("version")) >= "1.1.0" else 13
        check(doc["n"] == want and not doc.get("left_out") and not doc.get("inputs_missing") and age < 26,
              "%d gauges of %d, written %.1f hours ago (engine %s); left out %s; inputs missing %s; counts %s" % (
                  doc["n"], want, age, doc.get("version"), len(doc.get("left_out") or []), len(doc.get("inputs_missing") or []), json.dumps(h["counts"])))
        check(not h["late"], "no gauge reads an input older than its publisher's rhythm allows%s" % ("" if not h["late"] else ": late " + ", ".join(h["late"])))
        for g in doc["gauges"]:
            n = g["now"]
            r.log("    %-14s %s: %s %s | %s%s | %d days old" % (g["id"], n["date"], n["value"], g["unit"], n["level"].upper(), "" if n["x"] is None else " %sx normal" % n["x"], n["age_days"]))
        r.log("above normal: %s" % ([(a["name"], a["level"]) for a in h["above_normal"]] or "none"))

        r.section("4. the freshness monitor")
        try:
            text = json.dumps(read("data/_freshness-monitor.json"))
            rows = re.findall(r'\{[^{}]*"(?:data/plumbing-gauges|data/warm/plumbing-sources)[^{}]*\}', text)
            r.log("rows naming these documents: %d" % len(rows))
            for row in rows[:8]:
                r.log("    %s" % clean(row)[:300])
        except Exception as e:  # noqa: BLE001
            r.log("the monitor's report was not read: %s" % type(e).__name__)
        r.kv(failures=len(fails), gauges=doc["n"], worst=h["worst"])


if __name__ == "__main__":
    main()
