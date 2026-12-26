"""ops 18406 (read only) - failing-engines task, Dec 26 brief: (1) ka-metrics run outcomes since Dec 25 10:15 UTC
(its limit went 300 -> 600 s then), (2) symdir's error lines and dead letters in the last 30 hours, (3) whether the
BIS currency bank ran at 21:37 UTC Dec 25 and wrote its files. Nothing is invoked or changed. Query strings are cut."""
from pathlib import Path
import re
import sys
import time
from collections import Counter

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
BUCKET = "justhodl-dashboard-live"
CUT = re.compile(r"(https?://[^\s?'\"]+)\?[^\s'\"]*")


def events(logs, fn, start, pattern, pages=8):
    out, tok = [], None
    for _ in range(pages):
        kw = {"logGroupName": "/aws/lambda/" + fn, "startTime": start, "limit": 1000, "filterPattern": pattern}
        if tok:
            kw["nextToken"] = tok
        r = logs.filter_log_events(**kw)
        out += r.get("events") or []
        tok = r.get("nextToken")
        if not tok:
            break
    return out


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    now = int(time.time() * 1000)
    with report("ops_18406_dec26_ka_symdir_bis_probe") as r:
        r.heading("ops 18406 - KA metrics, symdir dead letters, BIS bank")
        r.section("KA metrics since Dec 25 10:15 UTC")
        c = lam.get_function_configuration(FunctionName="justhodl-ka-metrics")
        r.kv(timeout=c.get("Timeout"), modified=c.get("LastModified"))
        start = int(time.mktime(time.strptime("2026-12-25 10:15", "%Y-%m-%d %H:%M")) * 1000) - time.timezone * 1000
        ev = events(logs, "justhodl-ka-metrics", start - 72 * 3600 * 1000, '?REPORT ?"Task timed out" ?ERROR')
        for e in ev:
            t = time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000))
            m = e["message"]
            if m.startswith("REPORT"):
                d = re.search(r"Duration: ([\d.]+) ms", m)
                r.log("%s REPORT %ss%s" % (t, round(float(d.group(1)) / 1000) if d else "?", "  (after limit change)" if e["timestamp"] >= start else ""))
            else:
                r.log("%s %s" % (t, CUT.sub(r"\1?...", m.strip()).replace("\n", " | ")[:300]))
        r.section("symdir errors, last 30 hours")
        c = lam.get_function_configuration(FunctionName="justhodl-symdir")
        r.kv(timeout=c.get("Timeout"), memory=c.get("MemorySize"), modified=c.get("LastModified"))
        ev = events(logs, "justhodl-symdir", now - 30 * 3600 * 1000, '?ERROR ?"Task timed out" ?Traceback ?"Runtime.Exit" ?"out of memory"', pages=5)
        sigs = Counter()
        first = {}
        for e in ev:
            msg = CUT.sub(r"\1?...", e["message"].strip()).replace("\n", " | ")
            sig = re.sub(r"[0-9a-f]{8}-[0-9a-f-]{27}", "<id>", re.sub(r"\d+", "#", msg))[:160]
            sigs[sig] += 1
            first.setdefault(sig, (e["timestamp"], msg[:400]))
        r.kv(error_lines=len(ev), kinds=len(sigs))
        for sig, n in sigs.most_common(10):
            ts, msg = first[sig]
            r.log("x%d first %s: %s" % (n, time.strftime("%m-%d %H:%M", time.gmtime(ts / 1000)), msg))
        try:
            sqs = boto3.client("sqs", region_name="us-east-1")
            url = sqs.get_queue_url(QueueName="justhodl-dlq-default")["QueueUrl"]
            at = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]
            r.kv(dlq_depth=at.get("ApproximateNumberOfMessages"))
        except Exception as e:
            r.warn("dlq: %s" % type(e).__name__)
        r.section("BIS currency bank")
        ev = events(logs, "justhodl-bis-xru", now - 30 * 3600 * 1000, '?REPORT ?ERROR ?bis ?BIS', pages=2)
        for e in ev[-10:]:
            r.log("%s %s" % (time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)), CUT.sub(r"\1?...", e["message"].strip()).replace("\n", " | ")[:260]))
        for key in ("data/warm/bis/xru/latest-summary.json", "data/warm/bis/xru/monthly.json.gz", "data/warm/bis/xru/WS_XRU_M.csv.gz"):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                r.kv(key=key, written=h["LastModified"].isoformat())
            except Exception as e:
                r.kv(key=key, written=type(e).__name__)


if __name__ == "__main__":
    main()
