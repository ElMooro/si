#!/usr/bin/env python3
"""ops 8048 - lift the spend governor's trigger-cap hold on the chart series service (justhodl-symdir).

Khalid 2026-12-15 23:50 UTC answered "Lift it" to the question whether to lift the hold set at 23:19 UTC
(breach#20261215#justhodl-symdir#justhodl-tv-bars#daily_called, after the watchlist recount pushed symdir -> tv-bars
calls past 20,000 a day; ops 8047). This op: reads the governor ledger, calls release_cap for every function held under
that same breach (symdir, and tv-bars if it was held too), reads reserved concurrency back, then calls the function URL's
/health and /series?id=FRED:WALCL once each. Safe to rerun: with nothing held it only reads.
"""
from pathlib import Path
import json
import sys
import time
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

GOVERNOR = "justhodl-spend-governor"
STATE_BUCKET = "justhodl-ops-private-857687956942"
BREACH = "breach#20261215#justhodl-symdir#justhodl-tv-bars#daily_called"
REASON = "Khalid 2026-12-15 23:50 UTC: Lift it (watchlist recount over the daily call limit; recount will be paced)"


def gov(lam, payload):
    for _ in range(8):
        try:
            resp = lam.invoke(FunctionName=GOVERNOR, InvocationType="RequestResponse", Payload=json.dumps(payload).encode())
            return json.loads(resp["Payload"].read() or b"{}")
        except lam.exceptions.TooManyRequestsException:
            time.sleep(30)
    raise RuntimeError("governor busy")


def main():
    with report("ops_8048_symdir_release_cap") as r:
        r.heading("ops 8048 - lift the trigger-cap hold on justhodl-symdir")
        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")
        st = json.loads(s3.get_object(Bucket=STATE_BUCKET, Key="spend-governor/state.json")["Body"].read())
        led = st.get("ledger") or {}
        held = sorted(v.get("id") or k.split(":", 1)[1] for k, v in led.items() if v.get("trigger_breach") == BREACH and v.get("status") == "applied")
        r.log("held under %s: %s" % (BREACH, held))
        for k, v in led.items():
            r.log("ledger %s stage=%s status=%s breach=%s" % (k, v.get("stage"), v.get("status"), v.get("trigger_breach")))
        out = {}
        for fn in held:
            before = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
            res = gov(lam, {"action": "release_cap", "function": fn, "confirm": fn, "reason": REASON})
            after = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
            r.log("release_cap %s: reserved %s -> %s; governor said %s" % (fn, before, after, json.dumps(res)[:500]))
            out[fn] = after
        time.sleep(5)
        base = json.loads(urllib.request.urlopen("https://justhodl-dashboard-live.s3.amazonaws.com/data/symdir/endpoint.json", timeout=20).read())["url"].rstrip("/")
        ok = 0
        for path in ("/health", "/series?id=FRED%3AWALCL"):
            try:
                with urllib.request.urlopen(urllib.request.Request(base + path, headers={"User-Agent": "jh-ops-8048"}), timeout=60) as resp:
                    body = resp.read()
                    r.log("direct %s -> %s, %d bytes" % (path, resp.status, len(body)))
                    ok += resp.status == 200
            except urllib.error.HTTPError as e:
                r.log("direct %s -> HTTP %s %s" % (path, e.code, e.read(200)))
        r.kv(released=json.dumps(out), direct_ok=ok)


if __name__ == "__main__":
    main()
