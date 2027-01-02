"""ops 17236 - READ-ONLY, for the $400 month (Khalid, 2026-12-25: "Cut the justhodl aws cost and lock spending under $400"): the December bill by service and usage
type per day, every engine's metered cost per day, the budgets and the guard's control file. Two Cost Explorer calls ($0.02). Nothing is changed. Sealed."""
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
PRIVATE, ACCOUNT = "justhodl-ops-private-857687956942", "857687956942"


def main():
    import boto3
    from ops_report import report
    import sealed_report
    s3, ce, OUT = boto3.client("s3", region_name="us-east-1"), boto3.client("ce", region_name="us-east-1"), {}

    def do(k, f):
        try:
            OUT[k] = f()
        except Exception as e:  # noqa: BLE001
            OUT[k] = "%s: %s" % (type(e).__name__, str(e)[:240])

    def bill():
        out, tok = defaultdict(dict), None
        while True:
            kw = {"NextPageToken": tok} if tok else {}
            r = ce.get_cost_and_usage(TimePeriod={"Start": "2026-12-01", "End": (date.today() + timedelta(days=1)).isoformat()}, Granularity="DAILY", Metrics=["UnblendedCost", "UsageQuantity"],
                                      GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}, {"Type": "DIMENSION", "Key": "USAGE_TYPE"}], **kw)
            for d in r["ResultsByTime"]:
                for g in d["Groups"]:
                    v = float(g["Metrics"]["UnblendedCost"]["Amount"])
                    if v >= 0.004:
                        out[" | ".join(g["Keys"])][d["TimePeriod"]["Start"]] = [round(v, 3), float(g["Metrics"]["UsageQuantity"]["Amount"])]
            tok = r.get("NextPageToken")
            if not tok:
                return out

    def priv(k):
        return json.loads(s3.get_object(Bucket=PRIVATE, Key="spend-governor/" + k)["Body"].read())
    with report("ops_17236_december_bill") as r:
        r.heading("ops 17236 - the December bill, engine by engine (read only)")
        do("bill", bill)
        do("control", lambda: priv("control.json"))
        do("meter", lambda: {k: v for k, v in priv("state.json")["meter"].items() if k in ("mtd", "daily", "at", "month")})
        do("last", lambda: {k: priv("state.json").get(k) for k in ("last", "stage", "ledger", "s3_live")})
        do("budgets", lambda: [{k: b.get(k) for k in ("BudgetName", "BudgetLimit", "TimeUnit", "CalculatedSpend", "CostFilters")} for b in boto3.client("budgets", region_name="us-east-1").describe_budgets(AccountId=ACCOUNT)["Budgets"]])
        do("budget_notices", lambda: {b["BudgetName"]: boto3.client("budgets", region_name="us-east-1").describe_notifications_for_budget(AccountId=ACCOUNT, BudgetName=b["BudgetName"])["Notifications"] for b in boto3.client("budgets", region_name="us-east-1").describe_budgets(AccountId=ACCOUNT)["Budgets"]})
        for k, v in OUT.items():
            r.log("%s: %s" % (k, "read" if not isinstance(v, str) else v[:160]))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())
