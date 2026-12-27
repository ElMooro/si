"""ops 18905: read only. What a small always-on server for the coding practice would cost, and whether this account may start one.
Reads quotas, spot price history, AWS's own price list, disk prices, the month's bill and what the seal says. Starts nothing, changes nothing.
(Khalid, 2026-12-27: "What about you have it run on my aws nonstop")"""
import datetime as dt, json, pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import boto3
from ops_report import report

ACCT, R = "857687956942", "us-east-1"
TYPES = ["g4dn.xlarge", "g5.xlarge", "g6.xlarge", "g5g.xlarge", "c7g.xlarge", "c7g.2xlarge", "c8g.xlarge", "c8g.2xlarge", "c7a.2xlarge", "t4g.xlarge"]


def attempt(r, what, f):
    try:
        return f()
    except Exception as e:
        r.log("%s: not readable (%s)" % (what, str(e)[:240]))


def main():
    with report("ops_18905_nonstop_server_prices") as r:
        q, ec2, pr, iam, ce = (boto3.client(n, region_name=R) for n in ("service-quotas", "ec2", "pricing", "iam", "ce"))
        r.heading("May this account start one?")
        for code, name in (("L-DB2E81BA", "graphics servers, steady (virtual CPUs)"), ("L-3819A6DF", "graphics servers, spot (virtual CPUs)"), ("L-1216C47A", "ordinary servers, steady"), ("L-34B43A08", "ordinary servers, spot")):
            v = attempt(r, name, lambda: q.get_service_quota(ServiceCode="ec2", QuotaCode=code)["Quota"]["Value"])
            r.log("%s: %s" % (name, v))
        for who in ("user/github-actions",):
            s = attempt(r, "rights", lambda: iam.simulate_principal_policy(PolicySourceArn="arn:aws:iam::%s:%s" % (ACCT, who), ActionNames=["ec2:RunInstances", "ec2:RequestSpotInstances", "ec2:CreateLaunchTemplate", "ecs:RunTask", "ec2:TerminateInstances"])["EvaluationResults"])
            for x in s or []:
                r.log("%s %s: %s by %s" % (who, x["EvalActionName"], x["EvalDecision"], [m["SourcePolicyId"] for m in x.get("MatchedStatements", [])]))
        for t in ("g4dn.xlarge", "c8g.2xlarge"):
            def dry():
                am = boto3.client("ssm", region_name=R).get_parameter(Name="/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-" + ("arm64" if "g." in t and t[0] == "c" else "x86_64"))["Parameter"]["Value"]
                return ec2.run_instances(ImageId=am, InstanceType=t, MinCount=1, MaxCount=1, DryRun=True)
            attempt(r, "asked with the dry-run flag only, %s" % t, dry)
        r.heading("Prices")
        since = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=30)
        for t in TYPES:
            def spot():
                rows = [x for p in ec2.get_paginator("describe_spot_price_history").paginate(InstanceTypes=[t], ProductDescriptions=["Linux/UNIX"], StartTime=since) for x in p["SpotPriceHistory"]]
                z = {}
                for x in sorted(rows, key=lambda x: x["Timestamp"]):
                    z.setdefault(x["AvailabilityZone"], []).append(float(x["SpotPrice"]))
                return {a: (v[-1], min(v), max(v)) for a, v in z.items()}
            def steady():
                f = [{"Type": "TERM_MATCH", "Field": k, "Value": v} for k, v in {"instanceType": t, "regionCode": R, "operatingSystem": "Linux", "preInstalledSw": "NA", "tenancy": "Shared", "capacitystatus": "Used"}.items()]
                d = json.loads(pr.get_products(ServiceCode="AmazonEC2", Filters=f)["PriceList"][0])
                return float(next(iter(next(iter(d["terms"]["OnDemand"].values()))["priceDimensions"].values()))["pricePerUnit"]["USD"])
            s, o = attempt(r, t + " spot", spot), attempt(r, t + " steady", steady)
            r.log("%s: steady $%s an hour ($%s a month); spot by zone, now / low / high of 30 days: %s; cheapest now $%s a month" % (t, o, o and round(o * 730, 1), s, s and round(min(v[0] for v in s.values()) * 730, 1)))
        r.log("disk gp3: %s" % attempt(r, "disk", lambda: [next(iter(next(iter(json.loads(x)["terms"]["OnDemand"].values()))["priceDimensions"].values()))["pricePerUnit"]["USD"] for x in pr.get_products(ServiceCode="AmazonEC2", Filters=[{"Type": "TERM_MATCH", "Field": "volumeApiName", "Value": "gp3"}, {"Type": "TERM_MATCH", "Field": "regionCode", "Value": R}, {"Type": "TERM_MATCH", "Field": "productFamily", "Value": "Storage"}])["PriceList"]]))
        r.heading("The month")
        d0 = dt.date.today()
        def days():
            x = ce.get_cost_and_usage(TimePeriod={"Start": (d0 - dt.timedelta(days=10)).isoformat(), "End": d0.isoformat()}, Granularity="DAILY", Metrics=["NetUnblendedCost"])["ResultsByTime"]
            return [(y["TimePeriod"]["Start"], round(float(y["Total"]["NetUnblendedCost"]["Amount"]), 2)) for y in x]
        r.log("last days: %s" % attempt(r, "bill", days))
        r.ok("read only; nothing started")


if __name__ == "__main__":
    main()
