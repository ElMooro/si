#!/usr/bin/env python3
"""ops 7247 - APPLY ONCE: one run of justhodl-sector-tilt by hand, to publish the day its own run missed.

What ops 7245 found: the engine's daily run of 2026-12-03 18:06 UTC stopped in its "compile" phase - the step that
replays the sector packet and requires the replay to equal it. That morning's deploy (04:01 UTC) had changed the
code the replay runs, and the packet on hand was still the one written the evening before by the old code. The
sector engine wrote a new packet at 18:38 UTC; from then on the same run goes through (ops 7245, twice, with every
write kept in memory). The published document is therefore a day old until the engine's next own run (18:06 UTC).

This op invokes the engine once, with an empty event (its ordinary scheduled path: no provider is asked, nothing is
sent), and reads the result. It does nothing if the published document is already of today or newer than the
packet. Disclosed to Khalid as a hand run.
"""
from pathlib import Path
import json
import re
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7247_sector_tilt_one_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-sector-tilt"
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
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=180, retries={"max_attempts": 0}))
    with report(NAME) as r:
        r.heading("ops 7247 - one run of the sector tilt engine by hand")
        before = json.loads(s3.get_object(Bucket=BUCKET, Key="data/sector-tilt.json")["Body"].read())
        packet = json.loads(s3.get_object(Bucket=BUCKET, Key="data/sector-rotation.json")["Body"].read())
        r.log("before: the tilt document generated %s; the sector packet generated %s" % (str(before.get("generated_at"))[:19], str(packet.get("generated_at"))[:19]))
        if str(before.get("generated_at"))[:19] >= str(packet.get("generated_at"))[:19]:
            r.ok("the tilt document is already newer than the sector packet: nothing run")
            r.kv(invoked=0)
            return
        started = datetime.now(timezone.utc)
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        took = (datetime.now(timezone.utc) - started).total_seconds()
        raw = res["Payload"].read()
        if res.get("FunctionError"):
            r.fail("the run failed after %.1f s: %s" % (took, clean(raw[:300].decode("utf-8", "replace"))))
            r.kv(invoked=1)
            return
        out = json.loads(raw)
        body = json.loads(out.get("body") or "{}")
        r.log("the run: %.1f s, status code %s; status %s, phase %s, generated %s, quality %s; providers asked %s, notices sent %s" % (
            took, out.get("statusCode"), body.get("status"), body.get("phase"), str(body.get("generated_at"))[:19], clean(json.dumps((body.get("quality") or {}).get("status"))),
            body.get("provider_requests"), body.get("notifications_sent")))
        after = json.loads(s3.get_object(Bucket=BUCKET, Key="data/sector-tilt.json")["Body"].read())
        good = body.get("status") == "complete" and str(after.get("generated_at"))[:10] == started.strftime("%Y-%m-%d")
        (r.ok if good else r.fail)("the published tilt document is now generated %s (was %s)" % (str(after.get("generated_at"))[:19], str(before.get("generated_at"))[:19]))
        r.kv(invoked=1, seconds=round(took, 1), status=body.get("status"))


if __name__ == "__main__":
    main()
