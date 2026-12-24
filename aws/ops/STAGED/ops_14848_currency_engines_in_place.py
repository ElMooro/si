#!/usr/bin/env python3
"""ops 14848 - put the five engines of commits 4b1bc4262 and 4ff03534d in place now: the deploy queue is over an hour deep and three
of them run tonight. Same code as main; the queue puts the same files there again later. Runs nothing, changes no setting and no hold."""
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
FNS = ["justhodl-tv-bars", "justhodl-systematic-flows", "justhodl-carry-trade", "justhodl-buy-check", "justhodl-live-scorecard"]


def main():
    from ops_report import report
    import io
    import urllib.request
    import zipfile
    import boto3
    import _lambda_deploy_helpers as H
    with report("ops_14848_currency_engines_in_place") as r:
        lam = boto3.client("lambda", region_name="us-east-1")
        for fn in FNS:
            before = lam.get_function_configuration(FunctionName=fn)
            H._retry_on_conflict(lam.update_function_code, FunctionName=fn, ZipFile=H.build_zip(ROOT / "aws" / "lambdas" / fn / "source"),
                                 Architectures=before.get("Architectures") or ["x86_64"])
            for _ in range(30):
                c = lam.get_function_configuration(FunctionName=fn)
                if c.get("LastUpdateStatus") != "InProgress":
                    break
                time.sleep(2)
            code = urllib.request.urlopen(lam.get_function(FunctionName=fn)["Code"]["Location"], timeout=60).read()
            names = set(zipfile.ZipFile(io.BytesIO(code)).namelist())
            held = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
            r.log("%s: %s, holds daily_bars.py %s and yahoo_currency.py %s, handler %s, reserved %s" % (
                fn, c.get("LastUpdateStatus"), "daily_bars.py" in names, "yahoo_currency.py" in names, c["Handler"] == before["Handler"], held))


if __name__ == "__main__":
    main()
