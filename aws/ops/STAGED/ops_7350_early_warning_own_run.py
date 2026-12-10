#!/usr/bin/env python3
"""ops 7350 - READ ONLY: the early-warning engine's own scheduled run (04:30 UTC), including the GDACS disasters reading.

Run after 04:45 UTC on 2026-12-11 or any later day. It reads the bucket and the engine's logs; it never runs the engine
and never asks a source.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7350_early_warning_own_run"
BUCKET, FN = "justhodl-dashboard-live", "justhodl-early-warning"
OUT, STATE = "data/early-warning.json", "data/warm/early-warning/_state.json"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?<![\d.])\d{12}(?![\d.])", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def stranger(key):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7350 - the early-warning engine's own run (read only)")
        now = datetime.now(timezone.utc)
        today_run = now.replace(hour=4, minute=30, second=0, microsecond=0)
        if now < today_run + timedelta(minutes=10):
            today_run -= timedelta(days=1)
        state = json.loads(s3.get_object(Bucket=BUCKET, Key=STATE)["Body"].read())
        at = datetime.strptime(state["at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        check(today_run <= at < today_run + timedelta(minutes=20), "the engine's last run was its own scheduled one: %s (expected just after %s)" % (state["at"], today_run.strftime("%Y-%m-%d %H:%M UTC")))
        r.log("run: %s requests, %s s; problems %s" % (state.get("requests"), state.get("seconds"), clean(json.dumps(state.get("problems")))[:500]))
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read())
        secs = doc.get("sections") or {}
        for name, sec in sorted(secs.items()):
            r.log("   %s %s: %s (as of %s)" % ("ok " if sec.get("ok") else "NOT", name, clean(sec.get("headline") or sec.get("problem"))[:300], sec.get("as_of")))
        check((secs.get("disasters") or {}).get("ok") is True, "the GDACS disasters reading worked inside its visiting hours")
        waiting = sorted(n for n, s in secs.items() if s.get("waiting"))
        r.log("switched off until a key exists: %s" % (waiting or "none"))
        check(sum(1 for s in secs.values() if s.get("ok")) == len(secs) - len(waiting), "every reading that is switched on is ok (%d of %d)" % (len(secs) - len(waiting), len(secs)))
        check(stranger("data/early-warning/disasters.json") == 200, "a stranger can read data/early-warning/disasters.json: 200")
        for f in (doc.get("flags") or [])[:20]:
            r.log("   flag %s [%s] %s" % (f.get("level"), f.get("section"), clean(f.get("text"))[:240]))
        try:
            start = int(today_run.timestamp() * 1000)
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=start, endTime=start + 3600 * 1000, filterPattern='"[early-warning] {"').get("events", [])
            r.log("logs: %d summary line(s) in the hour after the scheduled time" % len(ev))
            for e in ev[-2:]:
                r.log("   %s" % clean(e.get("message"))[:600])
            errs = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=start, endTime=start + 3600 * 1000, filterPattern="?Traceback ?ERROR ?Task timed out").get("events", [])
            check(not errs, "no errors or time-outs in that hour (%d)" % len(errs))
        except Exception as e:  # noqa: BLE001
            r.warn("the logs could not be read: %s" % type(e).__name__)
        r.section("Verdict")
        r.kv(status="RED" if fails else "GREEN")
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("the early-warning engine's own run read every source that is switched on")


if __name__ == "__main__":
    main()
