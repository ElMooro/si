"""ops 16604 (Nasdaq data task, Khalid Dec 24 00:10 UTC): put main's justhodl-sharadar-bank 2.0.0 in place (the fleet deploy
queue is hours long; the queued deploy later finds the same code), run it once and read its public status. Counts only."""
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FN = "justhodl-sharadar-bank"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_16604_sharadar_bank_live") as r:
        src = (ROOT / "aws/lambdas" / FN / "source/lambda_function.py").read_text()
        if 'VERSION = "2.0.1"' not in src:
            r.fail("main does not carry 2.0.1")
            sys.exit(1)
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        lam.update_function_code(FunctionName=FN, ZipFile=z)
        c = {}
        for _ in range(60):
            time.sleep(4)
            c = lam.get_function_configuration(FunctionName=FN)
            if c.get("LastUpdateStatus") == "Successful":
                break
        r.kv(update=c.get("LastUpdateStatus"), bytes=len(z), memory=c.get("MemorySize"), timeout=c.get("Timeout"))
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, Payload=b"{}")
        body = out["Payload"].read().decode()[:1200]
        r.kv(seconds=round(time.time() - t0), error=out.get("FunctionError"))
        if out.get("FunctionError"):
            r.fail(body)
            sys.exit(1)
        d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/sharadar.json")["Body"].read())
        r.log("access %s, stocks %s, funds %s, valuations %s" % (d["access"], d["stocks_last_day"], d["funds_last_day"], d["valuations_last_day"]))
        r.log("counts %s" % json.dumps(d["counts"]))
        r.log("errors %s" % json.dumps(d["errors"]))
        n = (d.get("history") or {}).get("sp500") or {}
        r.log("S&P 500 changes kept %s of %s, first %s" % (d["counts"]["sp500"]["changes"], n.get("changes"), d["counts"]["sp500"]["first_change"]))
        sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-sharadar-bank-daily")
        r.kv(schedule=sch["ScheduleExpression"], state=sch["State"])
        ok = d["access"] == "paid" and d["version"].startswith("2.0.1") and not d["errors"] and d["counts"]["sp500"]["changes"] >= 1995
        (r.ok if ok else r.fail)("daily bank %s" % ("live" if ok else "needs a look"))
        if not ok:
            sys.exit(1)


if __name__ == "__main__":
    main()
