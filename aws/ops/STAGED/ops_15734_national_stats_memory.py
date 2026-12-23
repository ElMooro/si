#!/usr/bin/env python3
"""ops 15734 (second use) - which publisher takes the memory: the log of the run that was killed, then the big ones read again one at a time."""
import base64
import json
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
from ops_report import report  # noqa: E402

FN = "justhodl-national-stats"


def main():
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))
    with report("ops_15734_national_stats_memory") as r:
        try:
            t = int((time.time() - 3 * 3600) * 1000)
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=t, filterPattern='"bec784c3-9e3f-41df-95c6-e767ce1e250b"').get("events") or []
            for e in ev[:3]:
                r.log("%s %s" % (e["logStreamName"], e["message"][:160]))
            if ev:
                for e in logs.get_log_events(logGroupName="/aws/lambda/" + FN, logStreamName=ev[0]["logStreamName"], startFromHead=True, limit=80)["events"]:
                    r.log(e["message"].strip()[:260])
        except Exception as x:  # noqa: BLE001
            r.log("log not readable: %s" % str(x)[:200])
        t0 = time.time()
        for slug in ("ns-germany-bundesbank", "ns-un-accounts", "ns-ilo", "ns-world-gem", "ns-uk-ons", "ns-imf-gdp", "ns-imf-prices", "ns-imf-money", "ns-imf-trade"):
            if time.time() - t0 > 1000:
                r.log("%s left out, time" % slug)
                continue
            x = lam.invoke(FunctionName=FN, LogType="Tail", Payload=json.dumps({"only": [slug], "force": True}).encode())
            tail = base64.b64decode(x.get("LogResult") or "").decode("utf-8", "replace")
            r.log("%s %s | %s" % (slug, x["Payload"].read()[:160], tail[tail.find("REPORT"):][50:210].replace("\t", " ")))
        r.ok("done")


if __name__ == "__main__":
    main()
