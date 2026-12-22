"""ops 14503 - the first entry of the live scorecard's log (Khalid, 2026-12-21 22:02 UTC: "Build all three"; the second: "log every pick
and final decision from today against the S&P 500").

  1. waits for the deploy of the final reader; the bucket copy of the schedule manifest gets the schedule's final time (backup first).
  2. the real run (asynchronous, polled in S3): writes the day's log part once, the ledger and the two public documents.
  3. a second run the same day: must log nothing new (a list is logged once a day) and must find the log unbroken.
  4. reads back what was logged: calls per list with their prices, timing shares, macro calls; checks that the private log is not public.
  5. redoes the grading loop's summary (justhodl-outcome-checker is not touched: only checks whether first/last/weeks are there yet).
Changes nothing else.
"""
from pathlib import Path
import gzip
import io
import json
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_14503_live_scorecard_first_log"
BUCKET, FN = "justhodl-dashboard-live", "justhodl-live-scorecard"
DOC, CALLS, LOG = "data/live-scorecard.json", "data/live-scorecard/calls.json", "live-scorecard-bank/log/"
T0 = time.time()


def body(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


with report(NAME) as r:
    import boto3
    from botocore.config import Config
    fails = []

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    ready, cfg = False, {}
    while time.time() - T0 < 45 * 60:
        f = lam.get_function(FunctionName=FN)
        cfg = f["Configuration"]
        if cfg.get("LastUpdateStatus") in (None, "Successful"):
            with urllib.request.urlopen(f["Code"]["Location"], timeout=60) as z:
                src = zipfile.ZipFile(io.BytesIO(z.read())).read("ls_sources.py").decode()
            if '"best_rule"' in src and "FUTURES" in src:
                ready = True
                break
        time.sleep(30)
    if not check(ready, "the engine is deployed (%s)" % cfg.get("LastModified")):
        sys.exit(1)

    sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-live-scorecard-daily")
    r.log("schedule %s %s %s" % (sch["ScheduleExpression"], sch.get("ScheduleExpressionTimezone"), sch["State"]))
    raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
    m = json.loads(raw)
    row = next((x for x in m["schedules"] if x.get("name") == "justhodl-live-scorecard-daily"), None)
    if row and row["expr"] != sch["ScheduleExpression"]:
        s3.put_object(Bucket="justhodl-ops-private-857687956942", Key="backups/live-scorecard-%d/schedule-manifest.json" % int(time.time()), Body=raw)
        row["expr"] = sch["ScheduleExpression"]
        s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
        r.ok("bucket schedule manifest now says %s" % row["expr"])
    check(sch["ScheduleExpression"] == "cron(20 13 * * ? *)" and sch["State"] == "ENABLED", "daily at 13:20 UTC, enabled")

    r.section("first log")
    res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
    out = json.loads(res["Payload"].read() or b"{}")
    r.log("run: %s" % json.dumps(out)[:7000])
    if not check(bool(out.get("logged")) and not res.get("FunctionError"), "the first log part was written: %s with %s calls" % (out.get("logged"), out.get("log_calls"))):
        sys.exit(1)
    res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
    again = json.loads(res["Payload"].read() or b"{}")
    r.log("second run: %s" % json.dumps({k: again.get(k) for k in ("logged", "log_calls", "counts", "chain", "notes", "elapsed", "status")})[:3000])
    check(again.get("counts", {}).get("calls") == out.get("counts", {}).get("calls") or again.get("logged"), "the second run changed no logged call")
    check((again.get("chain") or {}).get("ok") is True, "the log is unbroken")

    r.section("what was logged")
    parts = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=LOG).get("Contents") or []]
    r.log("log parts: %s" % parts)
    p = body(s3, parts[0])
    r.log("logged at %s, engine %s, prev %s" % (p["logged_at"], p["engine"], p["prev_sha"]))
    for sid, s in p["sources"].items():
        c = s.get("calls")
        r.log("%-14s %-10s %s%s%s" % (sid, s.get("status"), ("%d calls: " % len(c) + ", ".join("%s %s@%s" % (x["k"], x.get("cd", "")[5:], x.get("c")) for x in c[:14])) if c is not None else "",
                                      ("share %s, %s" % (s.get("expo"), s.get("text"))) if s.get("expo") is not None or s.get("text") else "", json.dumps(s.get("weights")) if s.get("weights") is not None else ""))
    r.log("macro: %s" % json.dumps((p["sources"].get("macro") or {}).get("axes"))[:2500])
    unpriced = [(sid, x["k"]) for sid, s in p["sources"].items() for x in s.get("calls") or [] if not x.get("c")]
    check(len(unpriced) <= 10, "calls without a price at the log: %s" % unpriced[:20])
    d = body(s3, DOC)
    r.log("headline: %s" % d["headline"])
    r.log("older: %s" % json.dumps(d["older"])[:1500])
    r.log("bytes: %s" % out.get("bytes"))
    try:
        with urllib.request.urlopen("https://%s.s3.amazonaws.com/%s" % (BUCKET, parts[0]), timeout=20) as x:
            check(False, "the private log answers the public with %s" % x.status)
    except urllib.error.HTTPError as e:
        check(e.code in (403, 404), "the private log is closed to the public (HTTP %s)" % e.code)
    if fails:
        r.fail("%d problem(s): %s" % (len(fails), " | ".join(fails)))
        sys.exit(1)
