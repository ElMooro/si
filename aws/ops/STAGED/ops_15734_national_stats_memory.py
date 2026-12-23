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
        t0 = time.time()
        heavy = ["ns-germany-bundesbank", "ns-new-zealand", "ns-latin-america", "ns-mongolia", "ns-imf-prices", "ns-imf-money", "ns-imf-trade", "ns-imf-gdp",
                 "ns-un-accounts", "ns-ilo", "ns-africa", "ns-world-gem", "ns-uk-ons"]                 # the call that was killed under 1.2.2
        x = lam.invoke(FunctionName=FN, LogType="Tail", Payload=json.dumps({"only": heavy, "force": True}).encode())
        tail = base64.b64decode(x.get("LogResult") or "").decode("utf-8", "replace")
        out = x["Payload"].read()[:200]
        r.log("%.0fs %s | %s" % (time.time() - t0, out, tail[tail.find("REPORT"):][50:210].replace("\t", " ")))
        for line in tail.splitlines():
            if "memory now" in line:
                r.log(line[-120:])
        r.ok("done")


if __name__ == "__main__":
    main()
