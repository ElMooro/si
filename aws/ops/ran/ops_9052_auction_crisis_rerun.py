#!/usr/bin/env python3
"""ops 9052 - rerun of 9051 after one blank fiscaldata announcement (Oct 20 6-week bill, never auctioned per TreasuryDirect) kept the supply comparison blank; such rows are now dropped and counted. data/auction-crisis.json reads UNAVAILABLE because fiscaldata's auctions_query has no
auction after 2026-10-22 (ops 9050). The detector now adds TreasuryDirect's same-day results after
fiscaldata's last result (td_supplement.py). Deploys justhodl-auction-crisis-detector, runs it once
and checks the public file.
"""
from pathlib import Path
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))

NAME = "ops_9052_auction_crisis_rerun"
FN = "justhodl-auction-crisis-detector"
URL = "https://justhodl-dashboard-live.s3.amazonaws.com/data/auction-crisis.json"


def wait_ready(lam, fn):
    c = {}
    for _ in range(60):
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") != "InProgress":
            break
        time.sleep(5)
    return c


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    with report(NAME) as r:
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300))
        r.section("1. deploy")
        try:
            z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
            wait_ready(lam, FN)
            lam.update_function_code(FunctionName=FN, ZipFile=z)
            c = wait_ready(lam, FN)
            r.ok("%s code %d bytes, %s" % (FN, c.get("CodeSize", 0), c.get("LastUpdateStatus")))
        except Exception as e:  # noqa: BLE001
            r.fail("deploy %s: %s" % (type(e).__name__, str(e)[:300]))
            return
        r.section("2. run once")
        try:
            out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            body = out["Payload"].read().decode()[:800]
            (r.fail if out.get("FunctionError") else r.ok)("invoke: %s" % body)
        except Exception as e:  # noqa: BLE001
            r.fail("invoke %s: %s" % (type(e).__name__, str(e)[:300]))
        r.section("3. public file")
        try:
            req = urllib.request.Request(URL + "?t=%d" % time.time(), headers={"Cache-Control": "no-cache"})
            d = json.loads(urllib.request.urlopen(req, timeout=60).read())
            f = d.get("freshness") or {}
            r.log("generated %s regime %s composite %s n_recent_14d %s" % (
                d.get("generated_at"), d.get("regime"), d.get("composite_score"), d.get("n_recent_auctions_14d")))
            r.log("freshness latest %s supplement %s" % (f.get("latest_auction_date"), json.dumps(f.get("treasurydirect_supplement"))))
            r.log("quality %s" % json.dumps(d.get("quality"))[:300])
            for a in (d.get("recent_auctions") or [])[:6]:
                r.log("  %s %s %s btc %s high %s pd %s ind %s score %s" % (
                    a.get("auction_date"), a.get("security_term"), a.get("instrument_kind"), a.get("btc"), a.get("high_rate"),
                    None if a.get("primary_dealer_pct") is None else round(a["primary_dealer_pct"], 1),
                    None if a.get("indirect_pct") is None else round(a["indirect_pct"], 1), a.get("crisis_score") or a.get("score")))
            r.log("interpretation %s" % str(d.get("interpretation"))[:300])
            if (f.get("latest_auction_date") or "") >= "2026-12-10" and d.get("regime") != "UNAVAILABLE":
                r.ok("current auctions scored")
            else:
                r.fail("still not current")
        except Exception as e:  # noqa: BLE001
            r.fail("read %s: %s" % (type(e).__name__, str(e)[:300]))


if __name__ == "__main__":
    main()
