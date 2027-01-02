"""ops 10713 (watchlist task; his Dec 21 01:05 UTC "Add the sign-in"): lock nasdaq-datalink-agent's public function URL.
nasdaq-datalink.html now reads data/nasdaq-datalink.json, a copy the agent writes once a day (mode "publish").
Steps: daily Scheduler schedule (12:30 UTC, input {"mode":"publish"}), one publish run, then the function URL goes to
AWS_IAM and the public invoke statement is removed, so only signed AWS callers (his own engines/ops) can call it.
Checks: the URL refuses an unsigned call, the saved copy is served on justhodl.ai, the page points at it."""
import json
import pathlib
import sys
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
FN = "nasdaq-datalink-agent"
SCHED = "justhodl-nasdaq-datalink-agent-daily"
ACCOUNT = "857687956942"
BUCKET = "justhodl-dashboard-live"
KEY = "data/nasdaq-datalink.json"


def http(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": "justhodl-ops/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return None, repr(e).encode()[:300]


def main():
    import boto3
    from ops_report import report
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    sch = boto3.client("scheduler", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_10713_nasdaq_agent_lock") as r:
        base = "arn:aws:lambda:us-east-1:%s:function:%s" % (ACCOUNT, FN)
        try:
            lam.get_alias(FunctionName=FN, Name="live")
            target = base + ":live"
        except Exception:  # noqa: BLE001
            target = base
        r.log("schedule target: %s" % target.rsplit(":", 1)[-1])
        # 1. publish once with the new code; stop before touching the URL if the code is old
        out = lam.invoke(FunctionName=target, Payload=json.dumps({"mode": "publish"}).encode())
        body = json.loads(out["Payload"].read() or b"{}")
        r.log("publish run: %s" % json.dumps({k: body.get(k) for k in ("published", "status", "metrics_ok", "metrics_err")}))
        if body.get("published") != KEY:
            r.fail("agent did not publish the saved copy (old code still live?); URL left as it was")
            return
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
        r.log("saved copy: agent=%s status=%s datasets=%d generated_at=%s" % (
            doc.get("agent"), doc.get("status"), sum(len(v) for v in doc.get("categories", {}).values()), doc.get("generated_at")))
        # 2. daily schedule
        spec = dict(Name=SCHED, GroupName="default", ScheduleExpression="cron(30 12 * * ? *)", ScheduleExpressionTimezone="UTC",
                    State="ENABLED", FlexibleTimeWindow={"Mode": "OFF"},
                    Description="NASDAQ Data Link page snapshot, daily 12:30 UTC (data/nasdaq-datalink.json); function URL is AWS_IAM",
                    Target={"Arn": target, "RoleArn": "arn:aws:iam::%s:role/justhodl-scheduler-role" % ACCOUNT,
                            "Input": json.dumps({"mode": "publish"}),
                            "RetryPolicy": {"MaximumRetryAttempts": 0, "MaximumEventAgeInSeconds": 3600}})
        try:
            sch.get_schedule(Name=SCHED)
            sch.update_schedule(**spec)
            r.ok("schedule updated: %s" % SCHED)
        except sch.exceptions.ResourceNotFoundException:
            sch.create_schedule(**spec)
            r.ok("schedule created: %s" % SCHED)
        # 3. lock the URL(s)
        urls = lam.list_function_url_configs(FunctionName=FN).get("FunctionUrlConfigs") or []
        for u in urls:
            arn = u["FunctionArn"]
            qual = arn.split(":")[7] if arn.count(":") >= 7 else None
            kw = {"FunctionName": FN, "AuthType": "AWS_IAM"}
            if qual:
                kw["Qualifier"] = qual
            lam.update_function_url_config(**kw)
            r.ok("function URL auth -> AWS_IAM (qualifier %s)" % (qual or "none"))
        for qual in (None, "live"):
            try:
                kw = {"FunctionName": FN}
                if qual:
                    kw["Qualifier"] = qual
                pol = json.loads(lam.get_policy(**kw)["Policy"])
            except Exception:  # noqa: BLE001
                continue
            for st in pol.get("Statement") or []:
                cond = json.dumps(st.get("Condition") or {})
                if st.get("Principal") in ("*", {"AWS": "*"}) and ("FunctionUrlAuthType" in cond or st.get("Action") == "lambda:InvokeFunctionUrl"):
                    kw2 = dict(kw, StatementId=st["Sid"])
                    lam.remove_permission(**kw2)
                    r.ok("removed public statement %s (qualifier %s)" % (st["Sid"], qual or "none"))
        time.sleep(20)
        # 4. checks
        for u in urls:
            code, _ = http(u["FunctionUrl"])
            r.log("unsigned call to the old address -> HTTP %s" % code)
            (r.ok if code == 403 else r.fail)("public address refuses unsigned calls" if code == 403 else "public address still answers")
        code, raw = http("https://justhodl.ai/data/nasdaq-datalink.json?ops=10713")
        try:
            served = json.loads(raw)
            r.log("justhodl.ai/data/nasdaq-datalink.json -> HTTP %s, agent=%s status=%s" % (code, served.get("agent"), served.get("status")))
        except Exception:  # noqa: BLE001
            r.log("justhodl.ai saved copy -> HTTP %s (not JSON)" % code)
        code, raw = http("https://justhodl.ai/nasdaq-datalink.html?ops=10713")
        page_ok = code == 200 and b'"/data/nasdaq-datalink.json"' in raw
        r.log("page -> HTTP %s, reads saved copy: %s" % (code, page_ok))
        r.ok("done")


if __name__ == "__main__":
    main()
