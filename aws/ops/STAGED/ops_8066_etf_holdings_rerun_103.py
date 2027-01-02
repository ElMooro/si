"""ops 8066 - disclosed hand run of justhodl-etf-holdings 1.0.3 (Khalid, 2026-12-15: "Add ETF holdings") once its deploy
lands, then reads back the boards and the stocks 1.0.1 got wrong (POOL, FIVE: cuts larger than all funds hold; JPM: a cash
line's quantity under the stock's key). Asynchronous invoke inside a 45 minute budget, so the report is always written."""
import gzip
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"
PUSHED = datetime(2026, 12, 16, 1, 19, 40, tzinfo=timezone.utc)
T0 = time.time()


def get(s3, key):
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    return json.loads(body)


def modified(s3, key):
    try:
        return s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp()
    except Exception:  # noqa: BLE001
        return None


with report("ops_8066_etf_holdings_rerun_103") as r:
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    ready = False
    while time.time() - T0 < 25 * 60:
        cfg = lam.get_function(FunctionName="justhodl-etf-holdings")["Configuration"]
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            r.log("deployed %s" % cfg["LastModified"])
            ready = True
            break
        time.sleep(30)
    if not ready:
        r.fail("1.0.3 not deployed within 25 minutes")
    else:
        time.sleep(20)
        start = time.time()
        lam.invoke(FunctionName="justhodl-etf-holdings", InvocationType="Event", Payload=b"{}")
        done = False
        while time.time() - T0 < 44 * 60:
            m = modified(s3, "data/etf-holdings.json")
            if m and m > start:
                done = True
                break
            time.sleep(20)
        if not done:
            r.fail("headline not written within the budget")
        else:
            head = get(s3, "data/etf-holdings.json")
            r.log("headline: version %s, %s s; funds %s stocks %s lines %s with_changes %s boards %s" % (
                head.get("version"), head.get("run_seconds"), head["funds"], head["stocks"], head["lines"], head["with_changes"], head.get("boards_window")))
            for b in ("active_bought", "active_sold", "all_bought", "all_sold"):
                r.log("%s: %s" % (b, json.dumps([[x[0], x[3], x[4], x[6], x[10]] for x in head[b]["rows"][:12]])[:900]))
            r.log("active new: %s" % json.dumps(head["active_new"][:10])[:800])
            r.log("busiest active stock funds: %s" % json.dumps([[x[0], x[3], x[9], x[10]] for x in head["active_funds"][:8]])[:800])
            bad = []
            for t in ("POOL", "FIVE", "JPM", "NVDA", "AAPL"):
                s = get(s3, "data/etf-holdings/s/%s.json" % t)
                r.log("%s: funds %s held %s net %s active net %s" % (t, s["funds"], s["val"], s["net"], s["a_net"]))
                for x in (s["net"], s["a_net"]):
                    if x is not None and s["val"] and abs(x) > s["val"]:
                        bad.append(t)
            for t in ("SPY", "AOR", "IVW", "ARKK"):
                f = get(s3, "data/etf-holdings/f/%s.json" % t)
                c = (f.get("changes") or {}).get("last") or {}
                r.log("%s: since %s scale %s n %s odd %s kinds %s bought %s sold %s" % (t, c.get("since"), c.get("scale"), c.get("n"), c.get("odd"), c.get("kinds"), c.get("bought_usd"), c.get("sold_usd")))
            # no stock on any board may show funds buying or selling more than all funds hold
            for b in ("active_bought", "active_sold", "all_bought", "all_sold"):
                for x in head[b]["rows"]:
                    for v in (x[6], x[10]):
                        if v is not None and x[4] and abs(v) > x[4]:
                            bad.append("%s on %s" % (x[0], b))
            r.kv(version=head.get("version"), bad=len(bad))
            if bad:
                r.fail("decisions larger than what all funds hold: %s" % bad[:20])
            else:
                r.ok("no stock shows funds buying or selling more than all funds hold")
