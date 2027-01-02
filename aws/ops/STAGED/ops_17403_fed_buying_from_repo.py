#!/usr/bin/env python3
"""ops 17403 - justhodl-fed-buying run once from the repository's own code on the runner, while its deployment waits in the queue
(Khalid Dec 24 14:21 UTC, the Fed's buying of US Treasuries).  Same code, same outputs as the engine; then its figures are compared
with the New York Fed's own answers, asked again (ops 17402's checks).  Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-fed-buying/source"):
    sys.path.insert(0, str(ROOT / p))
NAME = "ops_17403_fed_buying_from_repo"


def main():
    import boto3
    from ops_report import report
    import lambda_function as F
    spec = importlib.util.spec_from_file_location("first", next((ROOT / "aws/ops/STAGED").glob("ops_17402_*.py")))
    first = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(first)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:3000])
            if not ok:
                fails.append(text)
            return ok
        s3 = boto3.client("s3", region_name="us-east-1")
        out = F.run({}, datetime.now(timezone.utc), log=lambda *a: r.log(" ".join(map(str, a))[:3500]))
        r.log(json.dumps(out, default=str)[:3000])
        first.compare(r, check, lambda k: F.get_json(s3, k))
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
