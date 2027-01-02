"""ops 18611 - read-only: where the monthly limit lives today (guard, AWS alerts, alarms), this month's cost, and what is held.  Before the move to $600
(Khalid, 2026-12-30: "Raise it to $600")."""
from pathlib import Path
import datetime as dt
import json
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
R, ACC, P, GOV, STOP = "us-east-1", "857687956942", "justhodl-ops-private-857687956942", "justhodl-spend-governor", "justhodl-spend-backstop"

with report("ops_18611_limit_read") as r:
    s3, b, lam, cw, ce = (boto3.client(n, region_name=R) for n in ("s3", "budgets", "lambda", "cloudwatch", "ce"))
    doc = lambda k: json.loads(s3.get_object(Bucket=P, Key="spend-governor/" + k)["Body"].read())
    st, ctl = doc("state.json"), doc("control.json")
    last = st.get("last") or {}
    r.log("stage %s step %s since %s updated %s" % (st.get("stage"), st.get("brake_step"), st.get("stage_since"), st.get("updated_at")))
    r.log("thresholds %s" % json.dumps(last.get("thresholds"), default=str)[:900])
    r.log("overrides %s | thresholds set %s | written %s" % (json.dumps(ctl.get("cap_overrides")), json.dumps(ctl.get("thresholds")), ctl.get("written_by")))
    by = {}
    for e in (st.get("ledger") or {}).values():
        by.setdefault(e.get("stage"), []).append(e.get("id"))
    r.log("held %s" % json.dumps({k: (len(v), v[:12]) for k, v in by.items()}))
    m = (st.get("meter") or {}).get("mtd") or {}
    r.log("engines nearest their $50: %s" % json.dumps(sorted(((round(v, 2), k) for k, v in m.items()), reverse=True)[:5]))
    for x in b.describe_budgets(AccountId=ACC)["Budgets"]:
        n = b.describe_notifications_for_budget(AccountId=ACC, BudgetName=x["BudgetName"]).get("Notifications", [])
        sp = x.get("CalculatedSpend") or {}
        r.log("budget %s %s %s actual %s forecast %s notices %s" % (x["BudgetName"], x["TimeUnit"], x["BudgetLimit"]["Amount"], (sp.get("ActualSpend") or {}).get("Amount"), (sp.get("ForecastedSpend") or {}).get("Amount"), [(i["NotificationType"], i["Threshold"], i.get("ThresholdType")) for i in n]))
    for fn in (GOV, STOP):
        c = lam.get_function_configuration(FunctionName=fn)
        r.log("%s env %s | %s" % (fn, {k: v for k, v in (c.get("Environment", {}).get("Variables") or {}).items() if "BUDGET" in k or "400" in str(v)}, c.get("Description")))
    al = [a for pg in cw.get_paginator("describe_alarms").paginate() for a in pg["MetricAlarms"]]
    r.log("alarms on the bill or naming 400: %s" % [(a["AlarmName"], a.get("Threshold")) for a in al if a.get("Namespace") == "AWS/Billing" or "400" in a["AlarmName"] or "$400" in (a.get("AlarmDescription") or "")])
    t = dt.datetime.now(dt.timezone.utc).date()
    q = ce.get_cost_and_usage(TimePeriod={"Start": t.replace(day=1).isoformat(), "End": (t + dt.timedelta(days=1)).isoformat()}, Granularity="DAILY", Metrics=["UnblendedCost"])["ResultsByTime"]
    days = {i["TimePeriod"]["Start"][8:]: round(float(i["Total"]["UnblendedCost"]["Amount"]), 2) for i in q}
    r.log("by day %s total %.2f" % (days, sum(days.values())))
    f = ce.get_cost_forecast(TimePeriod={"Start": t.isoformat(), "End": "2027-01-01"}, Metric="UNBLENDED_COST", Granularity="MONTHLY")
    r.log("AWS forecast for the rest %s" % f["Total"]["Amount"])
    r.ok("read")
