#!/usr/bin/env python3
"""ops 7353 - READ-ONLY: whole-fleet engine census for the engine audit Khalid asked for on 2026-12-11 ("audit my entire
system and give me a list of the engines that needs to be improved ... what needs to be done and what data needs to be
added to improve them").

For every Lambda function in the engine directory (data/engine-registry.json):
  * schedules on / off (expressions), memory, time limit, code date;
  * seven days of CloudWatch counts: runs, failed runs, throttles, total run time (for GB-seconds);
  * for engines with failed runs: the exception class and a scrubbed first line of the newest error (public engines only);
For every document an engine writes (engine list in the bucket, wildcard-free keys):
  * age, size and what the freshness report says;
  * for documents up to 6 MB (public engines only): top-level field count, rows in the largest table, the share of empty
    values in its first 50 rows, and whether status / error / fallback / sample words appear in the top level (names and
    short status words only, no values).

Lines starting ENG| and DOC| and ERR| are machine-readable (pipe-separated) for the audit write-up.
Nothing is written to AWS; no function is invoked.
"""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7353_engine_audit_census"
BUCKET = "justhodl-dashboard-live"
PRIVATE_HINT = ("position-sizer", "risk-sizer", "portfolio-sizer", "ticket", "my-portfolio", "portfolio-snapshot",
                "portfolio-risk", "trade-journal", "paper-book", "account", "auth", "stripe", "telegram", "secret", "key")
FLAG_WORDS = ("fallback", "synthetic", "demo", "mock", "placeholder", "sample", "stale", "degraded", "error", "partial",
              "unavailable", "empty", "frozen", "estimated", "proxy")
MAX_DOC = 6 * 1024 * 1024


def clean(s, n=140):
    s = re.sub(r"https?://\S+", "<url>", str(s))
    s = re.sub(r"[A-Za-z0-9_\-]{24,}", "<tok>", s)
    s = re.sub(r"[|\n\r\t]", " ", s)
    return s[:n]


def private(fn):
    return any(h in fn for h in PRIVATE_HINT)


def largest_table(doc, depth=0):
    """(path, rows, list) of the largest list of dicts within two levels."""
    best = ("", 0, None)
    if depth > 2:
        return best
    if isinstance(doc, list):
        if doc and isinstance(doc[0], dict):
            best = ("[]", len(doc), doc)
        return best
    if isinstance(doc, dict):
        for k, v in doc.items():
            if isinstance(v, list) and v and isinstance(v[0], dict) and len(v) > best[1]:
                best = (str(k)[:30], len(v), v)
            elif isinstance(v, dict) and depth < 2:
                if len(v) > best[1] and all(isinstance(x, dict) for x in list(v.values())[:5]) and len(v) >= 5:
                    best = (str(k)[:30] + "{}", len(v), list(v.values()))
                sub = largest_table(v, depth + 1)
                if sub[1] > best[1]:
                    best = (str(k)[:20] + "." + sub[0], sub[1], sub[2])
    return best


def empty_share(rows):
    n = e = 0
    for row in rows[:50]:
        if not isinstance(row, dict):
            continue
        for v in row.values():
            n += 1
            if v is None or v == "" or v == [] or v == {} or (isinstance(v, float) and v != v):
                e += 1
    return (e / n) if n else None


def doc_flags(doc):
    flags = set()
    status = ""
    if isinstance(doc, dict):
        for k, v in doc.items():
            lk = str(k).lower()
            for w in FLAG_WORDS:
                if w in lk and v not in (None, False, 0, "", [], {}):
                    flags.add("key:" + w)
            if lk in ("status", "state", "health", "mode", "verdict", "quality", "data_status", "source_status") and isinstance(v, str):
                status = clean(v, 24)
                for w in FLAG_WORDS:
                    if w in v.lower():
                        flags.add("status:" + w)
            if lk in ("error", "errors") and v:
                flags.add("has_error")
    return status, sorted(flags)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfg = Config(retries={"max_attempts": 8, "mode": "adaptive"}, max_pool_connections=32)
    s3 = boto3.client("s3", region_name="us-east-1", config=cfg)
    cw = boto3.client("cloudwatch", region_name="us-east-1", config=cfg)
    logs = boto3.client("logs", region_name="us-east-1", config=cfg)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("ops 7353 - engine audit census (read-only)")
        reg = json.loads(s3.get_object(Bucket=BUCKET, Key="data/engine-registry.json")["Body"].read())
        directory = reg.get("engines") or {}
        manifest = json.loads(s3.get_object(Bucket=BUCKET, Key="data/engine-manifest.json")["Body"].read())
        writes = {e.get("engine"): e.get("keys") or [] for e in manifest.get("engines") or []}
        fm = json.loads(s3.get_object(Bucket=BUCKET, Key="data/_freshness-monitor.json")["Body"].read())
        fresh = {x["key"]: x for x in fm.get("results") or [] if isinstance(x, dict) and x.get("key")}
        r.log("directory %d functions (generated %s), manifest %d engines, freshness rows %d (generated %s)" % (
            len(directory), str(reg.get("generated_at") or reg.get("generated"))[:19], len(writes), len(fresh),
            str(fm.get("generated_at") or fm.get("generated"))[:19]))
        statuses = defaultdict(int)
        for x in fresh.values():
            statuses[str(x.get("status"))] += 1
        r.log("freshness status counts: %s" % dict(sorted(statuses.items())))

        names = sorted(directory)
        end = now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        metrics = (("r", "Invocations", "Sum"), ("e", "Errors", "Sum"), ("t", "Throttles", "Sum"), ("d", "Duration", "Sum"))
        queries, who = [], {}
        for i, fn in enumerate(names):
            for tag, metric, stat in metrics:
                who["%s%d" % (tag, i)] = (fn, tag)
                queries.append({"Id": "%s%d" % (tag, i), "ReturnData": True, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda",
                                "MetricName": metric, "Dimensions": [{"Name": "FunctionName", "Value": fn}]}, "Period": 86400, "Stat": stat}})
        agg = defaultdict(lambda: {"r": 0.0, "e": 0.0, "t": 0.0, "d": 0.0})
        for at in range(0, len(queries), 500):
            token = None
            while True:
                kw = {"MetricDataQueries": queries[at:at + 500], "StartTime": end - timedelta(days=7), "EndTime": end}
                if token:
                    kw["NextToken"] = token
                got = cw.get_metric_data(**kw)
                for row in got.get("MetricDataResults", []):
                    fn, tag = who[row["Id"]]
                    agg[fn][tag] += sum(row.get("Values") or [])
                token = got.get("NextToken")
                if not token:
                    break

        r.section("engines (ENG|name|sched_on|sched_off|exprs|mem_mb|timeout_s|code_date|runs7|errors7|throttles7|gb_s7|n_docs)")
        for fn in names:
            rec = directory[fn] or {}
            on = [x.get("expr") or x.get("name") for x in rec.get("schedules") or [] if x.get("state") == "ENABLED"]
            off = [x for x in rec.get("schedules") or [] if x.get("state") != "ENABLED"]
            a = agg[fn]
            mem = rec.get("memory_mb") or 0
            gbs = a["d"] / 1000.0 * (mem / 1024.0)
            r.log("ENG|%s|%d|%d|%s|%s|%s|%s|%d|%d|%d|%.0f|%d" % (fn, len(on), len(off), clean(";".join(str(x) for x in on), 120),
                  mem, rec.get("timeout_s"), str(rec.get("last_modified"))[:10], a["r"], a["e"], a["t"], gbs, len(writes.get(fn, []))))

        r.section("newest error per failing public engine (ERR|name|class|first line)")
        failing = [fn for fn in names if agg[fn]["e"] > 0 and not private(fn)]

        def last_error(fn):
            try:
                got = logs.filter_log_events(logGroupName="/aws/lambda/%s" % fn, startTime=int((now - timedelta(days=7)).timestamp() * 1000),
                                             filterPattern="?Traceback ?ERROR ?Error ?Exception ?Task timed out", limit=30)
                ev = got.get("events") or []
                if not ev:
                    return fn, "none-found", ""
                msgs = [e.get("message", "") for e in ev]
                pick = ""
                for m in reversed(msgs):
                    mm = re.search(r"([A-Z][A-Za-z]+(Error|Exception|Exceeded|Refused))[:\s]+(.*)", m)
                    if mm:
                        return fn, mm.group(1), clean(mm.group(3))
                    if "timed out" in m:
                        pick = "Task timed out"
                return fn, "timeout" if pick else "other", clean(pick or msgs[-1])
            except Exception as e:  # noqa: BLE001
                return fn, "unread", type(e).__name__
        with ThreadPoolExecutor(8) as ex:
            for fn, cls, line in ex.map(last_error, failing):
                r.log("ERR|%s|%s|%s" % (fn, cls, line))
        r.log("failing engines (7 d): %d public, %d private (counts only)" % (len(failing), sum(1 for fn in names if agg[fn]["e"] > 0 and private(fn))))

        r.section("documents (DOC|engine|key|age_h|bytes|monitor|fields|table|rows|empty_share|status|flags)")
        jobs = []
        for fn in sorted(writes):
            for k in writes[fn]:
                if "*" in k or "{" in k or "migration" in k:
                    continue
                jobs.append((fn, k))

        def look(job):
            fn, k = job
            try:
                h = s3.head_object(Bucket=BUCKET, Key=k)
            except Exception:
                return "DOC|%s|%s|ABSENT|||%s|||||" % (fn, k, (fresh.get(k) or {}).get("status"))
            age = (now - h["LastModified"]).total_seconds() / 3600
            mon = (fresh.get(k) or {}).get("status")
            extra = "|||||"
            if not private(fn) and h["ContentLength"] <= MAX_DOC and k.endswith((".json", ".json.gz")):
                try:
                    raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
                    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                    path, rows, tab = largest_table(doc)
                    es = empty_share(tab) if tab else None
                    status, flags = doc_flags(doc)
                    extra = "%s|%s|%d|%s|%s|%s" % (len(doc) if isinstance(doc, (dict, list)) else 0, clean(path, 40), rows,
                                                   "" if es is None else "%.2f" % es, status, ",".join(flags))
                except Exception as e:  # noqa: BLE001
                    extra = "||0||unread:%s|" % type(e).__name__
            return "DOC|%s|%s|%.1f|%d|%s|%s" % (fn, k, age, h["ContentLength"], mon, extra)
        with ThreadPoolExecutor(24) as ex:
            for line in ex.map(look, jobs):
                r.log(line)
        r.ok("census complete: %d engines, %d documents" % (len(names), len(jobs)))


if __name__ == "__main__":
    main()
