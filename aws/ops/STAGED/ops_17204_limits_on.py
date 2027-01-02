"""ops 17204 (Khalid 2026-12-24 13:54 UTC: "strengthen its security and operations so no anomaly would ever drive my monthly spending above
the $600 max budget") - limits put on, each one tightening, each with its value before kept in the private bucket:

  1. engine addresses that had no ceiling get one (twice the busiest minute of the last 14 days, at least 5, at most 20 copies)
  2. the four guard functions the brakes never touch get small ceilings of their own
  3. spare capacity is parked on the governor's idle canary, so the whole fleet can start about 200 unreserved copies at once instead
     of 650 (busiest minute in four weeks: under 40)
  4. the log-ingestion alarm looks every 15 minutes at the same rate and also reaches the governor (v1.8.0 holds the engine that floods)
  5. the support plan's fee is kept free under the cap (control.json)
  6. old, unused buckets stop answering the public
  7. provider keys that were kept as plain text are kept encrypted, same names, same values
Undo: python3 aws/ops/STAGED/ops_17204_limits_on.py --undo (reads the file it wrote).  Numbers and names are sealed.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
PRIVATE, BEFORE = "justhodl-ops-private-857687956942", "spend-governor/ops17204-before.json"
CONTROL, CANARY, GOV_TOPIC = "spend-governor/control.json", "justhodl-spend-governor-canary", "arn:aws:sns:us-east-1:857687956942:justhodl-spend-governor"
LOGS = "justhodl-logs-ingestion-2gb-hour"
GUARDS = {"justhodl-guardrail-notify": 2, "justhodl-supabase-keepalive": 1, "justhodl-dr-snapshot": 1}
TARGET_POOL = 200
ACC = "-857687956942"
OLD = ["ai-assistant-downloads", "daily-liquidity-reports", "financial-intelligence" + ACC, "financial-intelligence-platform" + ACC, "justhodl-bloomberg-terminal",
       "khalid-charts" + ACC, "macro-data-lake", "openbb-dashboard-public", "openbb-platform" + ACC]
PLAIN = ["/justhodl/finra/client_id", "/justhodl/finra/client_secret", "/justhodl/fred/api-key"]
SHUT = {"BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": True, "RestrictPublicBuckets": True}


def cl(name):
    import boto3
    from botocore.config import Config
    return boto3.client(name, region_name="us-east-1", config=Config(retries={"max_attempts": 10, "mode": "adaptive"}, read_timeout=60, max_pool_connections=16))


def code(e):
    return getattr(e, "response", {}).get("Error", {}).get("Code") or type(e).__name__


def main():
    from ops_report import report
    import sealed_report
    lam, cw, s3, ssm = cl("lambda"), cl("cloudwatch"), cl("s3"), cl("ssm")
    with report("ops_17204_limits_on") as r:
        r.heading("ops 17204 - limits on (tightening only, values before kept)")
        try:
            before = json.loads(s3.get_object(Bucket=PRIVATE, Key=BEFORE)["Body"].read())
        except Exception:  # noqa: BLE001 - the first run
            before = {"at": datetime.now(timezone.utc).isoformat(), "reserved": {}, "alarm": None, "control": None, "public": {}, "plain": []}

        def keep():
            s3.put_object(Bucket=PRIVATE, Key=BEFORE, Body=json.dumps(before, default=str, indent=1).encode(), ServerSideEncryption="AES256")

        res = {"set": {}, "fail": []}
        reserved = lambda fn: lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")  # noqa: E731
        fns = [f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]

        def url_open(fn):
            try:
                return fn, lam.get_function_url_config(FunctionName=fn).get("AuthType") == "NONE", reserved(fn)
            except Exception as e:  # noqa: BLE001
                return fn, False if code(e) == "ResourceNotFoundException" else None, None
        with cf.ThreadPoolExecutor(12) as ex:
            rows = list(ex.map(url_open, fns))
        todo = [fn for fn, o, res_now in rows if o and res_now is None]
        now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        peak = {}
        names = todo + list(GUARDS)
        for i in range(0, len(names), 400):
            q = [{"Id": "c%d" % j, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": "ConcurrentExecutions", "Dimensions": [{"Name": "FunctionName", "Value": fn}]},
                                                 "Period": 3600, "Stat": "Maximum"}} for j, fn in enumerate(names[i:i + 400])]
            for x in cw.get_metric_data(MetricDataQueries=q, StartTime=now - timedelta(days=14), EndTime=now)["MetricDataResults"]:
                peak[names[i:i + 400][int(x["Id"][1:])]] = max(x["Values"] or [0])
        want = {fn: int(min(20, max(5, 2 * peak.get(fn, 0)))) for fn in todo}
        for fn, n in GUARDS.items():
            if reserved(fn) is None:
                want[fn] = int(max(n, peak.get(fn, 0)))
        for fn in want:
            before["reserved"].setdefault(fn, None)
        keep()
        for fn, n in sorted(want.items()):
            try:
                lam.put_function_concurrency(FunctionName=fn, ReservedConcurrentExecutions=n)
                res["set"][fn] = [peak.get(fn), n]
            except Exception as e:  # noqa: BLE001
                res["fail"].append([fn, code(e)])
        r.log("engine addresses and guards given a ceiling: %d" % len(res["set"]))
        # 3. park what the fleet never uses
        acct = lam.get_account_settings()["AccountLimit"]
        cur = reserved(CANARY) or 0
        park = cur + acct["UnreservedConcurrentExecutions"] - TARGET_POOL
        if cur == 0 and reserved(CANARY) == 0:
            r.warn("the canary is held right now; nothing parked")
        elif park > cur:
            before["reserved"].setdefault(CANARY, reserved(CANARY))
            keep()
            lam.put_function_concurrency(FunctionName=CANARY, ReservedConcurrentExecutions=park)
        acct = lam.get_account_settings()["AccountLimit"]
        res["pool"] = acct
        r.log("copies the fleet can start without a reservation: %d (was %d)" % (acct["UnreservedConcurrentExecutions"], 654))
        # 4. the log alarm
        a = cw.describe_alarms(AlarmNames=[LOGS])["MetricAlarms"][0]
        before["alarm"] = before["alarm"] or a
        keep()
        fields = ("AlarmName", "AlarmDescription", "ActionsEnabled", "OKActions", "AlarmActions", "InsufficientDataActions", "MetricName", "Namespace", "Statistic", "ExtendedStatistic",
                  "Dimensions", "Period", "Unit", "EvaluationPeriods", "DatapointsToAlarm", "Threshold", "ComparisonOperator", "TreatMissingData", "Metrics")
        new = {k: a[k] for k in fields if k in a}
        new["AlarmActions"] = sorted(set(a.get("AlarmActions") or []) | {GOV_TOPIC})
        if not a.get("Metrics") and a["Period"] == 3600:
            new.update(Period=900, Threshold=a["Threshold"] / 4.0)
        cw.put_metric_alarm(**new)
        a = cw.describe_alarms(AlarmNames=[LOGS])["MetricAlarms"][0]
        r.log("log alarm: every %s s, reaches the governor: %s" % (a.get("Period"), GOV_TOPIC in a["AlarmActions"]))
        # 5. control.json
        c = json.loads(s3.get_object(Bucket=PRIVATE, Key=CONTROL)["Body"].read())
        before["control"] = before["control"] or c
        keep()
        if (c.get("thresholds") or {}).get("support_month_usd") != 29.0:
            c = dict(c, thresholds=dict(c.get("thresholds") or {}, support_month_usd=29.0), written_at=datetime.now(timezone.utc).isoformat(), written_by="ops 17204")
            s3.put_object(Bucket=PRIVATE, Key=CONTROL, Body=json.dumps(c, indent=1, sort_keys=True).encode(), ContentType="application/json", ServerSideEncryption="AES256")
        r.log("the support plan's fee is kept free under the cap")
        # 6. old buckets
        done = []
        for b in OLD:
            try:
                try:
                    was = s3.get_public_access_block(Bucket=b)["PublicAccessBlockConfiguration"]
                except Exception as e:  # noqa: BLE001
                    if code(e) != "NoSuchPublicAccessBlockConfiguration":
                        raise
                    was = None
                before["public"].setdefault(b, was)
                keep()
                s3.put_public_access_block(Bucket=b, PublicAccessBlockConfiguration=SHUT)
                done.append(b)
            except Exception as e:  # noqa: BLE001
                res["fail"].append([b, code(e)])
        res["closed"] = done
        r.log("old unused buckets closed to the public: %d of %d" % (len(done), len(OLD)))
        # 7. plain text parameters -> encrypted, same value, read back
        n = 0
        for p in PLAIN:
            try:
                x = ssm.get_parameter(Name=p, WithDecryption=True)["Parameter"]
                if x["Type"] == "String":
                    before["plain"].append(p)
                    keep()
                    ssm.put_parameter(Name=p, Value=x["Value"], Type="SecureString", Overwrite=True)
                    y = ssm.get_parameter(Name=p, WithDecryption=True)["Parameter"]
                    assert y["Value"] == x["Value"] and y["Type"] == "SecureString", "read back differs"
                    n += 1
            except Exception as e:  # noqa: BLE001
                res["fail"].append([p, code(e)])
        r.log("provider keys now kept encrypted: %d" % n)
        for f in res["fail"]:
            r.warn("one step refused: %s" % f[1])
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(res, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("limits on; values before are in the private bucket")


def undo():
    lam, cw, s3, ssm = cl("lambda"), cl("cloudwatch"), cl("s3"), cl("ssm")
    b = json.loads(s3.get_object(Bucket=PRIVATE, Key=BEFORE)["Body"].read())
    for fn, n in b["reserved"].items():
        lam.delete_function_concurrency(FunctionName=fn) if n is None else lam.put_function_concurrency(FunctionName=fn, ReservedConcurrentExecutions=n)
    for name, was in b["public"].items():
        s3.put_public_access_block(Bucket=name, PublicAccessBlockConfiguration=was) if was else s3.delete_public_access_block(Bucket=name)
    s3.put_object(Bucket=PRIVATE, Key=CONTROL, Body=json.dumps(b["control"], indent=1, sort_keys=True).encode(), ContentType="application/json", ServerSideEncryption="AES256")
    a = b["alarm"]
    cw.put_metric_alarm(**{k: a[k] for k in ("AlarmName", "ActionsEnabled", "AlarmActions", "MetricName", "Namespace", "Statistic", "Dimensions", "Period", "EvaluationPeriods", "Threshold",
                                             "ComparisonOperator", "TreatMissingData") if k in a})
    for p in b["plain"]:
        ssm.put_parameter(Name=p, Value=ssm.get_parameter(Name=p, WithDecryption=True)["Parameter"]["Value"], Type="String", Overwrite=True)


if __name__ == "__main__":
    undo() if "--undo" in sys.argv else main()
