#!/usr/bin/env python3
"""ops 16406 - justhodl-world-curves run once from the repository's own code on the runner, while its deployment waits in the
queue (Khalid Dec 23 19:31 UTC, yield curves worldwide).  Same code, same outputs as the engine: data/world-curves.json, the
history files and the private bank.  Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-world-curves/source"):
    sys.path.insert(0, str(ROOT / p))
NAME = "ops_16406_world_curves_from_repo"


def main():
    import boto3
    from ops_report import report
    import lambda_function as F
    spec = importlib.util.spec_from_file_location("first", next((ROOT / "aws/ops/STAGED").glob("ops_16405_*.py")))
    first = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(first)
    with report(NAME) as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        first.seed_australia(s3, r)
        out = F.run({}, datetime.now(timezone.utc), log=lambda *a: r.log(" ".join(map(str, a))[:3500]))
        r.log(json.dumps({k: v for k, v in out.items() if k != "build_notes"}, default=str)[:3500])
        d = F.get_json(s3, F.DOC)
        for x in d["build_notes"]:
            r.log("build: " + x)
        for x in d["lines"]:
            r.log("%s | %s | %s on %s %s | since %s daily %s | 1Y %s 1M %s | low %s high %s | %s | %s %s" % (x["id"], x["s"], x["v"], x["date"], x["freq"], x["from"], x["daily_from"], x["moves"]["1Y"], x["moves"]["1M"], x["low"], x["high"], x["state"], json.dumps(x.get("fx")), "STALE" if x["stale"] else ""))
        r.log(json.dumps(d["tests"])[:7000])
        for x in d["carry"]:
            r.log("carry %s" % json.dumps(x))
        r.log("curves %s" % [[c["cc"], len(c["now"]), len(c["ago"])] for c in d["curves"]])
        r.ok("written %s" % d["count"])


if __name__ == "__main__":
    main()
