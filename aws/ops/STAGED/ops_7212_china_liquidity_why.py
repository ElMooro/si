#!/usr/bin/env python3
"""ops 7212 - READ ONLY: why justhodl-china-liquidity has refused to publish for three weeks
("Undeclared provider request").

The engine logs a safe failure context (stage, how many requests it had recorded, the hash of the last one) and
keeps a small record of every request it made. This op reads the last runs' failure context from its log, then the
request records of the latest run in order - host, path, the series or page asked for, the outcome - to see where the
run stops: at its cap of 64 requests, or at a request its own declared list does not allow.

Nothing is written; no function is invoked; no provider is asked. Keys, addresses and long tokens are masked.
"""
from pathlib import Path
import json
import re
import sys
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7212_china_liquidity_why"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-china-liquidity"
PRIVATE = "audit-private/20260909-originals/china-liquidity-research/"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{28,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("ops 7212 - why the China liquidity engine refuses to publish (read only)")
        r.section("A. the engine and its documents")
        cfg = lam.get_function_configuration(FunctionName=FN)
        env = (cfg.get("Environment") or {}).get("Variables") or {}
        r.log("code last changed %s; timeout %ss; memory %s MB; environment variable NAMES: %s" % (
            str(cfg.get("LastModified"))[:19], cfg.get("Timeout"), cfg.get("MemorySize"), sorted(env)))
        r.log("NBS_TSF_MONTHLY set: %s%s" % (bool(env.get("NBS_TSF_MONTHLY")), (" (%s)" % clean(env.get("NBS_TSF_MONTHLY"))) if env.get("NBS_TSF_MONTHLY") else ""))
        for key in ("data/china-liquidity.json", "data/china-liquidity-history.json", "pboc/afre-flow-cache.json"):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                r.log("%-40s written %s, %s B" % (key, h["LastModified"].isoformat()[:19], format(h["ContentLength"], ",")))
            except Exception as e:  # noqa: BLE001
                r.log("%-40s %s" % (key, type(e).__name__))

        r.section("B. the last runs' own failure context")
        streams = logs.describe_log_streams(logGroupName="/aws/lambda/" + FN, orderBy="LastEventTime", descending=True, limit=4).get("logStreams", [])
        events = []
        for s in streams:
            events += logs.get_log_events(logGroupName="/aws/lambda/" + FN, logStreamName=s["logStreamName"], limit=400, startFromHead=False).get("events", [])
        events.sort(key=lambda e: e["timestamp"])
        contexts, starts = [], []
        for e in events:
            msg = e.get("message") or ""
            at = datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc)
            if msg.startswith("START "):
                starts.append(at)
            if "failure context:" in msg:
                try:
                    contexts.append((at, json.loads(msg.split("failure context:", 1)[1])))
                except Exception:  # noqa: BLE001
                    pass
        r.log("%d runs in the last log streams; %d with a failure context" % (len(starts), len(contexts)))
        for at, c in contexts[-4:]:
            r.log("%s  stage %s | %s: %s | requests recorded %s | staged outputs %s" % (
                at.isoformat()[:19], c.get("stage"), c.get("exception_class"), clean(c.get("reason")), c.get("retained_attempts"), c.get("staged_outputs")))
        other = [clean(e["message"])[:200] for e in events if "[china-liq]" in (e.get("message") or "") or "[tg]" in (e.get("message") or "")]
        for line in other[-10:]:
            r.log("  engine: " + line)
        if not contexts:
            r.warn("no failure context found in the log")
            return
        last_at, last = contexts[-1]
        begun = max([s for s in starts if s <= last_at] or [last_at - timedelta(minutes=3)])

        r.section("C. the requests of the latest run, in order")
        rows, seen = [], 0
        pager = s3.get_paginator("list_objects_v2")
        for page in pager.paginate(Bucket=BUCKET, Prefix=PRIVATE):
            for o in page.get("Contents", []):
                seen += 1
                if o["Size"] <= 6000 and begun - timedelta(seconds=5) <= o["LastModified"] <= last_at + timedelta(seconds=30):
                    try:
                        doc = json.loads(s3.get_object(Bucket=BUCKET, Key=o["Key"])["Body"].read())
                    except Exception:  # noqa: BLE001
                        continue
                    if isinstance(doc, dict) and isinstance(doc.get("request"), dict):
                        rows.append(doc)
        rows.sort(key=lambda d: str(d.get("requested_at")))
        r.log("%s records kept under the engine's private folder; %d request records from the run that began %s" % (format(seen, ","), len(rows), begun.isoformat()[:19]))
        hosts = {}
        for i, d in enumerate(rows, 1):
            q = d["request"]
            p = q.get("parameters") or {}
            what = p.get("series_id") or p.get("u") or ""
            endpoint = str(q.get("endpoint") or "")
            hosts[q.get("source_host")] = hosts.get(q.get("source_host"), 0) + 1
            http = d.get("http_status") or d.get("code")
            r.log("  %2d. %s  %-52s %-44s -> %s%s" % (
                i, str(d.get("requested_at"))[11:19], clean(endpoint.replace("https://", ""))[:52], clean(what)[:44],
                d.get("status"), (" %s" % http) if http else ""))
        r.log("requests by source: %s" % dict(sorted(hosts.items(), key=lambda t: -t[1])))
        if rows:
            r.log("fields of a request record: %s" % sorted(rows[-1]))
            lastrow = rows[-1]
            r.log("the last request recorded: %s %s -> %s" % (clean(str(lastrow["request"].get("endpoint")).replace("https://", "")), clean((lastrow["request"].get("parameters") or {}).get("series_id") or (lastrow["request"].get("parameters") or {}).get("u") or ""), lastrow.get("status")))
        r.kv(runs_seen=len(starts), failure_contexts=len(contexts), requests_in_last_run=len(rows), recorded_per_context=last.get("retained_attempts"), cap=64)
        if last.get("retained_attempts") is not None and last.get("retained_attempts") >= 64:
            r.ok("the run stops at its own cap of 64 requests")
        else:
            r.ok("the run stops at request %s - below the cap: the next request is one its declared list does not allow" % ((last.get("retained_attempts") or 0) + 1))


if __name__ == "__main__":
    main()
