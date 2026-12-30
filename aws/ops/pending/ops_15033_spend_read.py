""" - read-only: this month's AWS spending and the spend governor's stage, before the next Bloomberg builds
(coordinator Dec 30: his limit is $400 a month; until Jan 1 build only what adds little or no AWS cost)."""
from pathlib import Path
import json
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-ops-private-857687956942"

with report("ops_15033_spend_read") as r:
    s3 = boto3.client("s3", region_name="us-east-1")
    try:
        st = json.loads(s3.get_object(Bucket=B, Key="spend-governor/state.json")["Body"].read())
    except Exception as e:  # noqa: BLE001
        r.fail("state not read: %s" % str(e)[:160])
        sys.exit(1)
    r.log("KEYS %s" % sorted(st.keys()))
    for k in ("stage", "month", "mtd", "forecast", "projected", "ce", "cap", "limit", "updated_at", "last_run"):
        if k in st:
            v = st[k]
            r.log("%s = %s" % (k, json.dumps(v)[:800]))
    try:
        c = json.loads(s3.get_object(Bucket=B, Key="spend-governor/control.json")["Body"].read())
        r.log("CONTROL keys %s; mode %s; caps %s" % (sorted(c.keys()), c.get("mode"), json.dumps({k: c.get(k) for k in c if "cap" in k.lower() or "month" in k.lower()})[:600]))
    except Exception as e:  # noqa: BLE001
        r.log("control not read: %s" % str(e)[:120])
    try:
        ce = boto3.client("ce", region_name="us-east-1")
        import datetime as dt
        t = dt.date.today()
        res = ce.get_cost_and_usage(TimePeriod={"Start": t.replace(day=1).isoformat(), "End": t.isoformat()}, Granularity="MONTHLY", Metrics=["UnblendedCost"])
        r.log("COST EXPLORER month to date: %s" % json.dumps(res["ResultsByTime"])[:400])
        f = ce.get_cost_forecast(TimePeriod={"Start": t.isoformat(), "End": (t.replace(day=28) + dt.timedelta(days=4)).replace(day=1).isoformat()}, Metric="UNBLENDED_COST", Granularity="MONTHLY")
        r.log("COST EXPLORER rest of month forecast: %s" % json.dumps(f.get("Total"))[:200])
    except Exception as e:  # noqa: BLE001
        r.log("cost explorer: %s" % str(e)[:160])
    r.ok("spend read")
