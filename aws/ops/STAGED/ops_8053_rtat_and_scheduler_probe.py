"""ops 8053 - read-only probe before the retail tracker engine and the self-started Sharadar load.

1. Nasdaq Data Link: does the key in Parameter Store open NDAQ/RTAT and NDAQ/RTAT10 metadata (and Sharadar prices)?
   Prints HTTP status, the error code and the column names only. Never prints the key or any figure.
2. IAM: may lambda-execution-role create and delete EventBridge Scheduler one-time schedules and pass
   justhodl-scheduler-role (needed for the engine to start its own one-time load runs)?
"""
from pathlib import Path
import json
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))


def call(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "justhodl-probe/1.0"}), timeout=40) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read().decode())
        except Exception:  # noqa: BLE001
            body = {}
        return e.code, body
    except Exception as e:  # noqa: BLE001
        return None, {"error": {"message": str(e)[:120]}}


def main():
    import boto3
    from ops_report import report
    import sharadar_bank as B
    with report("ops_8053_rtat_and_scheduler_probe") as r:
        k = B.key()
        r.kv(key_present=bool(k), sharadar_access=B.access())
        for t in ("NDAQ/RTAT", "NDAQ/RTAT10"):
            for with_key in (False, True):
                url = "https://data.nasdaq.com/api/v3/datatables/%s/metadata.json" % t
                if with_key:
                    url += "?api_key=" + k
                st, body = call(url)
                cols = [c.get("name") for c in ((body.get("datatable") or {}).get("columns") or [])]
                err = (body.get("quandl_error") or body.get("error") or {})
                r.log("%s metadata key=%s -> %s %s %s cols=%s" % (t, with_key, st, err.get("code", ""),
                                                              str(err.get("message", ""))[:100], cols))
            st, body = call("https://data.nasdaq.com/api/v3/datatables/%s.json?qopts.per_page=1&api_key=%s" % (t, k))
            err = (body.get("quandl_error") or body.get("error") or {})
            n = len(((body.get("datatable") or {}).get("data") or []))
            r.log("%s one-row read -> %s %s %s rows=%d" % (t, st, err.get("code", ""), str(err.get("message", ""))[:100], n))
        iam = boto3.client("iam")
        acct = boto3.client("sts").get_caller_identity()["Account"]
        role = "arn:aws:iam::%s:role/lambda-execution-role" % acct
        res = iam.simulate_principal_policy(
            PolicySourceArn=role,
            ActionNames=["scheduler:CreateSchedule", "scheduler:DeleteSchedule", "scheduler:GetSchedule"],
            ResourceArns=["arn:aws:scheduler:us-east-1:%s:schedule/default/justhodl-sharadar-load-1" % acct])
        for e in res["EvaluationResults"]:
            r.log("%s -> %s" % (e["EvalActionName"], e["EvalDecision"]))
        res = iam.simulate_principal_policy(PolicySourceArn=role, ActionNames=["iam:PassRole"],
                                            ResourceArns=["arn:aws:iam::%s:role/justhodl-scheduler-role" % acct])
        for e in res["EvaluationResults"]:
            r.log("%s scheduler-role -> %s" % (e["EvalActionName"], e["EvalDecision"]))
        r.ok("probe finished")


if __name__ == "__main__":
    main()
