#!/usr/bin/env python3
"""ops 14829 - which engines are held at zero right now (read only)"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402


def main():
    import boto3
    from concurrent.futures import ThreadPoolExecutor
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_14829_held_engines") as r:
        r.heading("ops 14829 - engines held at zero")
        names = [f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]

        def held(n):
            try:
                return n if lam.get_function_concurrency(FunctionName=n).get("ReservedConcurrentExecutions") == 0 else None
            except Exception as e:  # noqa: BLE001
                return "%s?%s" % (n, type(e).__name__)
        with ThreadPoolExecutor(4) as ex:
            out = [x for x in ex.map(held, names) if x]
        r.log("%d engines, held: %s" % (len(names), out))
        r.log("price lookup held: %s" % ("justhodl-tv-bars" in out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
