"""Coordinator call of Dec 30 2026 (his standing hand-off for JustHodl engineering): mark the saved records built while the company
census was frozen on early-August figures (fixed Dec 30). Adds ONE text field to each record and changes no number or grade:
  - data/sp500-history.json: field "basis_note" on every day from 2026-08-17 to 2026-12-29 (the engine rewrites only today's day,
    so the field stays).
  - data/fortress/history/<session>.json.gz and data/katlin/history/<session>.json.gz, sessions 2026-08-04 to 2026-12-29:
    top-level field "basis_note" (the engines read only session / picks / spy).
Backups first, under backups/basis-notes-15094/. UNDO: run this file's undo() (set MODE = "undo"), which deletes the field again.
Also read only: why justhodl-asymmetric-scorer has not run since Aug 4 (function, triggers, last logs, its input and outputs)."""
from pathlib import Path
import gzip
import json
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

MODE = "apply"   # "apply" | "undo"
B = "justhodl-dashboard-live"
BK = "backups/basis-notes-15094/"
NOTE = ("Built while the company census was frozen on early-August 2026 figures (found and fixed Dec 30 2026). "
        "Kept exactly as calculated then.")
SP_FROM, SP_TO = "2026-08-17", "2026-12-29"
PK_FROM, PK_TO = "2026-08-04", "2026-12-29"


def load(s3, key):
    o = s3.get_object(Bucket=B, Key=key)
    raw = o["Body"].read()
    gz = raw[:2] == b"\x1f\x8b"
    return json.loads(gzip.decompress(raw) if gz else raw), gz, o, raw


def save(s3, key, doc, gz, o):
    body = json.dumps(doc, separators=(",", ":")).encode()
    if gz:
        body = gzip.compress(body)
    kw = {"ContentType": o.get("ContentType") or "application/json"}
    for a, b in (("CacheControl", "CacheControl"), ("ContentEncoding", "ContentEncoding")):
        if o.get(a):
            kw[b] = o[a]
    s3.put_object(Bucket=B, Key=key, Body=body, **kw)


with report("ops_15094_august_basis_notes") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    bad = 0

    # 1. S&P 500 daily valuation history
    key = "data/sp500-history.json"
    h, gz, o, raw = load(s3, key)
    days = [d for d in sorted(h) if SP_FROM <= d <= SP_TO]
    if MODE == "apply":
        s3.put_object(Bucket=B, Key=BK + "sp500-history.json.gz", Body=gzip.compress(raw if not gz else gzip.decompress(raw)))
        before = {d: {k: v for k, v in h[d].items() if k != "basis_note"} for d in h}
        for d in days:
            h[d]["basis_note"] = NOTE
    else:
        before = {d: {k: v for k, v in h[d].items() if k != "basis_note"} for d in h}
        for d in h:
            h[d].pop("basis_note", None)
    save(s3, key, h, gz, o)
    h2, _, _, _ = load(s3, key)
    same = all({k: v for k, v in h2[d].items() if k != "basis_note"} == before[d] for d in h)
    n2 = sum(1 for d in h2 if "basis_note" in h2[d])
    r.log("sp500 history: %d days, %d carry the note (%s to %s), numbers unchanged: %s" % (len(h2), n2, SP_FROM, SP_TO, same))
    bad += 0 if same and (n2 == (len(days) if MODE == "apply" else 0)) else 1

    # 2. fortress and katlin pick snapshots
    for pref in ("data/fortress/history/", "data/katlin/history/"):
        keys = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=pref):
            keys += [x["Key"] for x in page.get("Contents") or [] if x["Key"].endswith(".json.gz")]
        hit = [k for k in keys if PK_FROM <= k.rsplit("/", 1)[1][:10] <= PK_TO]
        done = unchanged = 0
        for k in hit:
            doc, kgz, ko, kraw = load(s3, k)
            if MODE == "apply":
                if doc.get("basis_note") == NOTE:
                    done += 1
                    unchanged += 1
                    continue
                s3.put_object(Bucket=B, Key=BK + k, Body=kraw)
                picks0 = json.dumps(doc.get("picks"), sort_keys=True)
                doc["basis_note"] = NOTE
            else:
                if "basis_note" not in doc:
                    continue
                picks0 = json.dumps(doc.get("picks"), sort_keys=True)
                doc.pop("basis_note", None)
            save(s3, k, doc, kgz, ko)
            back, _, _, _ = load(s3, k)
            if json.dumps(back.get("picks"), sort_keys=True) == picks0 and back.get("session", "x") == doc.get("session", "x"):
                unchanged += 1
            done += 1
        r.log("%s %d snapshots, %d in %s..%s, %d %s, picks unchanged in %d" % (
            pref, len(keys), len(hit), PK_FROM, PK_TO, done, "noted" if MODE == "apply" else "cleared", unchanged))
        bad += 0 if unchanged == done else 1

    # 3. asymmetric-scorer, read only
    fn = "justhodl-asymmetric-scorer"
    lam = boto3.client("lambda", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    try:
        c = lam.get_function_configuration(FunctionName=fn)
        r.log("function: state %s, last modified %s, runtime %s, memory %s, timeout %s, handler %s" % (
            c.get("State"), c.get("LastModified"), c.get("Runtime"), c.get("MemorySize"), c.get("Timeout"), c.get("Handler")))
        try:
            rc = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
            r.log("reserved concurrency: %s (0 = held by the spend governor; NOT touched)" % rc)
        except Exception as e:  # noqa: BLE001
            r.log("concurrency not read (%s)" % type(e).__name__)
        tags = lam.list_tags(Resource=c["FunctionArn"]).get("Tags") or {}
        r.log("tags: %s" % {k: v for k, v in tags.items() if "key" not in k.lower() and "secret" not in k.lower()})
        arn = c["FunctionArn"]
        try:
            rules = ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames") or []
            for rn in rules:
                d = ev.describe_rule(Name=rn)
                r.log("EventBridge rule %s: %s %s" % (rn, d.get("State"), d.get("ScheduleExpression") or d.get("EventPattern", "")[:80]))
            if not rules:
                r.log("no EventBridge rule targets it")
        except Exception as e:  # noqa: BLE001
            r.log("rules not read (%s)" % type(e).__name__)
        found = []
        for page in sch.get_paginator("list_schedules").paginate():
            for x in page.get("Schedules") or []:
                if x.get("Target", {}).get("Arn", "").endswith(":" + fn):
                    found.append((x["Name"], x.get("State")))
        r.log("EventBridge Scheduler schedules targeting it: %s" % (found or "none"))
        try:
            m = lam.list_event_source_mappings(FunctionName=fn).get("EventSourceMappings") or []
            r.log("event source mappings: %d" % len(m))
        except Exception:  # noqa: BLE001
            pass
    except lam.exceptions.ResourceNotFoundException:
        r.log("function does not exist in the account")
    try:
        st = logs.describe_log_streams(logGroupName="/aws/lambda/" + fn, orderBy="LastEventTime", descending=True, limit=3)["logStreams"]
        for s in st:
            t = datetime.fromtimestamp(s.get("lastEventTimestamp", 0) / 1000, tz=timezone.utc)
            r.log("log stream last event %s" % t.isoformat()[:16])
        if st:
            evs = logs.get_log_events(logGroupName="/aws/lambda/" + fn, logStreamName=st[0]["logStreamName"], limit=40, startFromHead=False)["events"]
            for e in evs[-25:]:
                msg = e["message"].strip().replace("\n", " ")[:200]
                if "token" in msg.lower() or "bot" in msg.lower():
                    msg = "[line with a token word left out]"
                r.log("  log: %s" % msg)
    except Exception as e:  # noqa: BLE001
        r.log("logs not read (%s)" % type(e).__name__)
    for k in ("screener/data.json", "data/asymmetric-scorer.json", "opportunities/asymmetric-equity.json"):
        try:
            hd = s3.head_object(Bucket=B, Key=k)
            r.log("%s last written %s (%d bytes)" % (k, hd["LastModified"].isoformat()[:16], hd["ContentLength"]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (k, type(e).__name__))
    for k in ("config/schedule-manifest.json", "config/fanout-manifest.json", "config/retired-engines.json", "config/engine-retire-plan.json"):
        try:
            txt = s3.get_object(Bucket=B, Key=k)["Body"].read().decode()
            r.log("bucket %s mentions asymmetric-scorer: %s" % (k, "justhodl-asymmetric-scorer" in txt))
        except Exception as e:  # noqa: BLE001
            r.log("bucket %s: %s" % (k, type(e).__name__))
    if bad:
        r.fail("%d checks failed" % bad)
        sys.exit(1)
    r.ok("notes %s; asymmetric-scorer read" % MODE)
