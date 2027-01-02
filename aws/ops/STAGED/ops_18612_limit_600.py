"""ops 18612 - the monthly limit goes from $400 to $600 (Khalid, 2026-12-30: "Raise it to $600").

  1. AWS Budget JustHodl-Monthly-Hard-Cap-600: a copy of the -400 one, same notices, same subscribers.
  2. Governor 1.9.1 reads it (code and setting; the code before is kept in the private bucket).  Its other settings (control.json) are not touched: checked before and after.
  3. The governor looks once: limit $600 from the budget, whatever the lower limit had paused comes back, the holds made by hand or by the other guards stay.
  4. Only then the -400 budget goes.  The daily $20 notice stays.
UNDO: swap OLD and NEW and the two amounts; the zip before is spend-governor/backups/before-18612/."""
from pathlib import Path
import json
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
import _lambda_deploy_helpers as H  # noqa: E402
REGION, ACCOUNT, PRIVATE = "us-east-1", "857687956942", "justhodl-ops-private-857687956942"
GOV, STOP, OLD, NEW, LIMIT = "justhodl-spend-governor", "justhodl-spend-backstop", "JustHodl-Monthly-Hard-Cap-400", "JustHodl-Monthly-Hard-Cap-600", 600.0


def main():
    import boto3
    from botocore.config import Config
    s3, b, lam = (boto3.client(n, region_name=REGION, config=Config(read_timeout=900, retries={"max_attempts": 0 if n == "lambda" else 6})) for n in ("s3", "budgets", "lambda"))
    bad = []

    def doc(k):
        return json.loads(s3.get_object(Bucket=PRIVATE, Key="spend-governor/" + k)["Body"].read())

    def ask(fn, body):
        for _ in range(20):
            try:
                x = lam.invoke(FunctionName=fn, Payload=json.dumps(dict(body, source="ops")).encode())
                d = json.loads(x["Payload"].read() or b"{}")
                return dict(d, _error=x["FunctionError"]) if x.get("FunctionError") else d
            except lam.exceptions.TooManyRequestsException:
                time.sleep(20)
        return {"_error": "busy"}

    def ready(fn):
        for _ in range(60):
            c = lam.get_function_configuration(FunctionName=fn)
            if c.get("LastUpdateStatus") != "InProgress" and c.get("State") in (None, "Active"):
                break
            time.sleep(3)
        return c

    def notices(name):
        out = {}
        for n in b.describe_notifications_for_budget(AccountId=ACCOUNT, BudgetName=name).get("Notifications", []):
            n = {k: n[k] for k in ("NotificationType", "ComparisonOperator", "Threshold", "ThresholdType") if k in n}
            out[(n["NotificationType"], float(n["Threshold"]))] = (n, b.describe_subscribers_for_notification(AccountId=ACCOUNT, BudgetName=name, Notification=n)["Subscribers"])
        return out

    def held(stages=None):
        return sorted((e["id"], e["stage"]) for e in doc("state.json")["ledger"].values() if not stages or e["stage"] in stages)
    with report("ops_18612_limit_600") as r:
        r.heading("ops 18612 - the monthly limit goes to $600")

        def check(ok, text):
            (r.ok if ok else r.fail)(text)
            if not ok:
                bad.append(text)
            return ok
        t = subprocess.run([sys.executable, str(ROOT / "aws/lambdas" / GOV / "tests/run_tests.py")], capture_output=True, text=True, timeout=600)
        if not check(t.returncode == 0, "the guard's tests pass on this machine"):
            return 1
        ctl0, kept0 = doc("control.json"), [x for x in held() if x[1] not in ("BRAKE", "FREEZE")]
        names = [x["BudgetName"] for x in b.describe_budgets(AccountId=ACCOUNT)["Budgets"]]
        if OLD in names:
            old = b.describe_budget(AccountId=ACCOUNT, BudgetName=OLD)["Budget"]
            if NEW not in names:
                b.create_budget(AccountId=ACCOUNT, Budget=dict({k: old[k] for k in ("CostFilters", "CostTypes", "TimeUnit", "BudgetType", "TimePeriod") if old.get(k)},
                                                              BudgetName=NEW, BudgetLimit={"Amount": "%d" % LIMIT, "Unit": "USD"}))
            want, have = notices(OLD), notices(NEW)
            for k, (n, subs) in want.items():
                if k not in have:
                    b.create_notification(AccountId=ACCOUNT, BudgetName=NEW, Notification=n, Subscribers=subs)
            have = notices(NEW)
            same = {k: sorted((x["SubscriptionType"], x["Address"]) for x in v[1]) for k, v in want.items()} == {k: sorted((x["SubscriptionType"], x["Address"]) for x in v[1]) for k, v in have.items()}
            if not check(same and want, "AWS's $600 warning has the same %d notices to the same addresses as the $400 one" % len(have)):
                return 1
        lim = float(b.describe_budget(AccountId=ACCOUNT, BudgetName=NEW)["Budget"]["BudgetLimit"]["Amount"])
        if not check(lim == LIMIT, "AWS's monthly warning reads $%.0f" % lim):
            return 1
        while time.gmtime().tm_min in range(5, 11):                                                      # clear of the hourly look
            time.sleep(15)
        code = urllib.request.urlopen(lam.get_function(FunctionName=GOV)["Code"]["Location"], timeout=60).read()
        s3.put_object(Bucket=PRIVATE, Key="spend-governor/backups/before-18612/%s.zip" % GOV, Body=code, ServerSideEncryption="AES256")
        lam.update_function_code(FunctionName=GOV, ZipFile=H.build_zip(ROOT / "aws/lambdas" / GOV / "source"))
        env = ready(GOV)["Environment"]["Variables"]
        lam.update_function_configuration(FunctionName=GOV, Environment={"Variables": dict(env, BUDGET_NAME=NEW)},
                                          Description=json.loads((ROOT / "aws/lambdas" / GOV / "config.json").read_text())["description"][:256])
        ready(GOV)
        t = ask(GOV, {"action": "tick"})
        th = t.get("thresholds") or {}
        check(t.get("stage") == "NORMAL" and th.get("cap") == LIMIT and th.get("cap_source") == "budget", "a full look: limit $%s from %s, stage %s %s" % (th.get("cap"), th.get("cap_source"), t.get("stage"), t.get("_error") or ""))
        r.log("month so far $%s; pause steps %s, all stop at $%s; the guard's own month end $%s before the support fee" % (th.get("mtd"), th.get("steps"), th.get("freeze_at"), th.get("projected_eom")))
        for step in (1, 2, 3):
            p = ask(GOV, {"action": "plan", "stage": "BRAKE", "step": step})
            r.log("step %d would pause %s engines (read only)" % (step, (p.get("would_act_on") or {}).get("lambda")))
        for a in ("selftest", "anomaly_selftest", "storm_selftest"):
            x = ask(GOV, {"action": a})
            check(x.get("ok") is True, "%s on the test engine: %s" % (a, "held and released" if x.get("ok") else json.dumps(x)[:300]))
        k = ask(STOP, {"action": "look"})
        check(k.get("ok") is True, "the second guard looks: %s" % "; ".join(k.get("notes") or [k.get("_error") or "?"]))
        ctl1 = doc("control.json")
        check(all(ctl0.get(x) == ctl1.get(x) for x in ("thresholds", "mode", "engine_caps", "cap_overrides", "fuse_interval_h")), "every other setting of the guard is as it was: %s" % json.dumps(ctl1.get("thresholds")))
        check(not held(("BRAKE", "FREEZE")), "nothing is paused by the limit")
        check([x for x in held() if x[1] not in ("BRAKE", "FREEZE")] == kept0, "still off, by the other guards, as before: %s" % ", ".join(x[0] for x in kept0))
        if not bad and OLD in names:
            b.delete_budget(AccountId=ACCOUNT, BudgetName=OLD)
            r.ok("the $400 warning is gone")
        for x in b.describe_budgets(AccountId=ACCOUNT)["Budgets"]:
            sp = x.get("CalculatedSpend") or {}
            r.log("AWS warning %s: $%s, spent %s, forecast %s" % (x["BudgetName"], x["BudgetLimit"]["Amount"], (sp.get("ActualSpend") or {}).get("Amount"), (sp.get("ForecastedSpend") or {}).get("Amount")))
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
