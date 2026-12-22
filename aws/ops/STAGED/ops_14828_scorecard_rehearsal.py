#!/usr/bin/env python3
"""ops 14828 - today's scorecard run rehearsed on the installed engine, writing nothing: does it finish, and does it mark the calls
that the bad readings of Dec 20 and 21 produced"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=600, retries={"max_attempts": 1}))
    with report("ops_14828_scorecard_rehearsal") as r:
        r.heading("ops 14828 - the scorecard's next run, rehearsed")
        a = lam.invoke(FunctionName="justhodl-live-scorecard", Payload=json.dumps({"dry": True, "sample": 1}).encode())
        out = json.loads(a["Payload"].read() or b"{}")
        if a.get("FunctionError"):
            r.fail("the engine stopped: %s" % json.dumps(out)[:600])
            return 1
        for k in ("day", "logged", "log_calls", "counts", "chain", "headline", "as_of", "status", "notes", "elapsed"):
            r.log("%s: %s" % (k, json.dumps(out.get(k))[:700]))
        r.log("prices not found: %s" % json.dumps((out.get("coverage") or {}).get("problems"))[:500])
        if not out.get("logged"):
            r.fail("nothing would be logged")
            return 1
        r.ok("the run finishes and would log %s calls" % out.get("log_calls"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
