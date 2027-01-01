"""ops 18623 - READ-ONLY: how many of the engines in the FMP update carry it already."""
from datetime import datetime, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))


def main():
    import boto3
    from ops_report import report
    with report("ops_18623_rollout_count") as r:
        r.heading("ops 18623 - rollout")
        want = {p.name for p in (ROOT / "aws/lambdas").iterdir() if any("fmp_guard" in q.read_text("utf-8", "replace") or "fmp_bankfirst" in q.read_text("utf-8", "replace") for q in p.glob("source/*.py"))}
        t0 = datetime(2027, 1, 1, 3, 40, tzinfo=timezone.utc)
        fns = {f["FunctionName"]: datetime.strptime(f["LastModified"][:19] + "+0000", "%Y-%m-%dT%H:%M:%S%z") for p in boto3.client("lambda", region_name="us-east-1").get_paginator("list_functions").paginate() for f in p["Functions"]}
        have = sorted((t, n) for n, t in fns.items() if n in want and t >= t0)
        r.log("carry it: %d of %d; first %s, newest %s %s" % (len(have), len(want & set(fns)), str(have[0][0])[11:16] if have else None, str(have[-1][0])[11:16] if have else None, have[-1][1] if have else None))
        r.ok("read")


if __name__ == "__main__":
    raise SystemExit(main())
