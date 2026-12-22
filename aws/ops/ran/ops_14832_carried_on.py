#!/usr/bin/env python3
"""ops 14832 - after the install: the crisis score run once on today's S&P 500, and the watchlist's 10-year read back past Dec 15.
The held engine stays held."""
from pathlib import Path
import json
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    from _run_chain import run
    from ops_report import report
    s3, lam = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1")
    with report("ops_14832_carried_on") as r:
        r.heading("ops 14832 - histories carried on")

        def head(k):
            d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read())
            return {x: d.get(x) for x in ("generated_at", "as_of", "score", "band")}
        r.log("before: %s" % head("data/crisis-score.json"))
        bad, doc = run(r, [[("justhodl-crisis-scorecard", {}, "data/crisis-score.json")]], code_after="2026-12-22T09:55:00+00:00")
        r.log("after: %s" % head("data/crisis-score.json"))
        H = {"User-Agent": "Mozilla/5.0 (JustHodl ops probe)", "Origin": "https://justhodl.ai"}
        for i in ("TVC:US10Y", "US:^TNX", "US:^TYX", "US:^MOVE", "US10Y"):
            u = "https://justhodl-data-proxy.raafouis.workers.dev/series?id=" + urllib.parse.quote(i, safe="")
            try:
                j = json.loads(urllib.request.urlopen(urllib.request.Request(u, headers=H), timeout=60).read())
                o = j.get("obs") or [[None, None]]
                r.log("%s: last %s | %s" % (i, o[-1], str(j.get("source"))[-90:]))
                if str(o[-1][0]) < "2026-12-21":
                    bad.append(i)
            except Exception as e:  # noqa: BLE001
                bad.append(i)
                r.warn("%s: %s" % (i, str(e)[:120]))
        r.log("price lookup still held at: %s" % lam.get_function_concurrency(FunctionName="justhodl-tv-bars").get("ReservedConcurrentExecutions"))
        if bad:
            r.fail("to look at: %s" % ", ".join(map(str, bad)))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
