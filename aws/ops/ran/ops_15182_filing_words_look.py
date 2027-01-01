"""Read only: what the filing words engine's last run left (ops 15181's call waited past 940 s): its state, the calls bank's totals and
how many calls carry the new count, and the engine's last log lines. Prints counts only."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

with report("ops_15182_filing_words_look") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")

    def get(key):
        raw = s3.get_object(Bucket="justhodl-dashboard-live", Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    st = get("data/filing-words/_state.json")
    r.log("state: %s" % json.dumps({k: st.get(k) for k in ("version", "at", "calls", "elapsed_seconds")})[:600])
    b = get("filing-words-bank/v1/calls.json.gz")
    seen = b.get("seen") or {}
    n = sum(len(v) for v in seen.values())
    v2 = sum(1 for v in seen.values() for c in v.values() if int(c.get("v") or 1) >= 2)
    r.log("calls bank: at %s, bytes %.3f GB, days %s, calls %d, read again %d" % (b.get("at"), (b.get("bytes") or 0) / 1e9, b.get("days"), n, v2))
    g = "/aws/lambda/justhodl-filing-words"
    streams = logs.describe_log_streams(logGroupName=g, orderBy="LastEventTime", descending=True, limit=3)["logStreams"]
    for s in streams[:2]:
        ev = logs.get_log_events(logGroupName=g, logStreamName=s["logStreamName"], limit=40, startFromHead=False)["events"]
        for e in ev[-12:]:
            m = e["message"].strip()
            if m.startswith(("START", "END")):
                continue
            r.log("%s %s" % (time.strftime("%H:%M:%S", time.gmtime(e["timestamp"] / 1000)), m[:300]))
    r.ok("looked")
