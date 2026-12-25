"""ops 17247 - the $400 guard itself: governor 1.9.0 (pause order, narrower lines) and the backstop's new lines go in now, the way ops 17108 did it; the update queue brings the same
files again later.  Proven on the canary and by read-only plans; nothing of his is paused.  Then the -600 budget goes (the -400 copy has its notices), December's stand-in cap goes (the
budget is the limit again), and the paid part of a storage report nobody reads is switched off.  UNDO: the code before is in the private bucket under spend-governor/backups/before-17247/."""
from datetime import datetime, timezone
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
GOV, STOP, NEW, OLD = "justhodl-spend-governor", "justhodl-spend-backstop", "JustHodl-Monthly-Hard-Cap-400", "JustHodl-Monthly-Hard-Cap-600"


def main():
    import boto3
    from botocore.config import Config
    s3, b, lam = (boto3.client(n, region_name=REGION, config=Config(read_timeout=900, retries={"max_attempts": 0 if n == "lambda" else 6})) for n in ("s3", "budgets", "lambda"))
    s3c = boto3.client("s3control", region_name=REGION)
    bad = []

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
                return c
            time.sleep(3)
        return c
    with report("ops_17247_guard_190_live") as r:
        r.heading("ops 17247 - the $400 guard goes in")

        def check(ok, text):
            (r.ok if ok else r.fail)(text)
            if not ok:
                bad.append(text)
            return ok
        for fn in (GOV, STOP):
            t = subprocess.run([sys.executable, str(ROOT / "aws/lambdas" / fn / "tests/run_tests.py")], capture_output=True, text=True, timeout=600)
            if not check(t.returncode == 0, "%s: its tests pass on this machine" % fn):
                return 1
        names = [x["BudgetName"] for x in b.describe_budgets(AccountId=ACCOUNT)["Budgets"]]
        lim = float(b.describe_budget(AccountId=ACCOUNT, BudgetName=NEW)["Budget"]["BudgetLimit"]["Amount"])
        if not check(lim == 400, "the AWS alert it reads is there, at $%.0f" % lim):
            return 1
        while not 11 <= datetime.now(timezone.utc).minute <= 33 and not 41 <= datetime.now(timezone.utc).minute <= 57:       # clear of both hourly looks
            time.sleep(15)
        for fn in (GOV, STOP):
            old = urllib.request.urlopen(lam.get_function(FunctionName=fn)["Code"]["Location"], timeout=60).read()
            s3.put_object(Bucket=PRIVATE, Key="spend-governor/backups/before-17247/%s.zip" % fn, Body=old, ServerSideEncryption="AES256")
            lam.update_function_code(FunctionName=fn, ZipFile=H.build_zip(ROOT / "aws/lambdas" / fn / "source"))
            ready(fn)
        env = ready(GOV)["Environment"]["Variables"]
        lam.update_function_configuration(FunctionName=GOV, Environment={"Variables": dict(env, BUDGET_NAME=NEW)},
                                          Description=json.loads((ROOT / "aws/lambdas" / GOV / "config.json").read_text())["description"][:256])
        ready(GOV)
        st = ask(GOV, {"action": "status"})
        check(st.get("version") == "1.9.0" and st.get("budget_limit") == 400 and st.get("stage") == "NORMAL", "the guard says: version %s, limit $%s, stage %s %s" % (st.get("version"), st.get("budget_limit"), st.get("stage"), st.get("_error") or ""))
        for step in (1, 2, 3):
            p = ask(GOV, {"action": "plan", "stage": "BRAKE", "step": step})
            r.log("step %d would pause %s engines (read only)" % (step, (p.get("would_act_on") or {}).get("lambda")))
        for a in ("selftest", "anomaly_selftest", "storm_selftest"):
            t = ask(GOV, {"action": a})
            check(t.get("ok") is True, "%s on the test engine: %s" % (a, "held and released" if t.get("ok") else json.dumps(t)[:300]))
        k = ask(STOP, {"action": "look"})
        check(k.get("ok") is True, "the second guard looks: %s" % "; ".join(k.get("notes") or [k.get("_error") or "?"]))
        if not bad:
            ctl = json.loads(s3.get_object(Bucket=PRIVATE, Key="spend-governor/control.json")["Body"].read())
            (ctl.get("cap_overrides") or {}).pop("2026-12", None)
            ctl.update(written_at=datetime.now(timezone.utc).isoformat(), written_by="ops 17247")
            s3.put_object(Bucket=PRIVATE, Key="spend-governor/control.json", Body=json.dumps(ctl, indent=1, sort_keys=True).encode(), ContentType="application/json", ServerSideEncryption="AES256")
            t = ask(GOV, {"action": "tick"})
            th = t.get("thresholds") or {}
            check(t.get("stage") == "NORMAL" and th.get("cap") == 400 and th.get("cap_source") == "budget" and len(th.get("steps") or []) == 3, "a full look: limit $%s from %s, stage %s, nothing paused" % (th.get("cap"), th.get("cap_source"), t.get("stage")))
            led = json.loads(s3.get_object(Bucket=PRIVATE, Key="spend-governor/state.json")["Body"].read())["ledger"]
            check(led.get("lambda:justhodl-symdir", {}).get("stage") == "FUSE" and lam.get_function_concurrency(FunctionName="justhodl-symdir").get("ReservedConcurrentExecutions") == 0, "the symbol engine is still off")
            check(not [e for e in led.values() if e["stage"] in ("BRAKE", "FREEZE", "ANOM")], "no other engine is held by this change")
            if not bad and OLD in names:
                b.delete_budget(AccountId=ACCOUNT, BudgetName=OLD)
                r.ok("the $600 alert is gone, the $400 one stands")
        try:
            c = s3c.get_storage_lens_configuration(ConfigId="justhodl-lens", AccountId=ACCOUNT)["StorageLensConfiguration"]
            s3.put_object(Bucket=PRIVATE, Key="spend-governor/backups/before-17247/justhodl-lens.json", Body=json.dumps(c, default=str).encode(), ServerSideEncryption="AES256")
            s3c.put_storage_lens_configuration(ConfigId="justhodl-lens", AccountId=ACCOUNT, StorageLensConfiguration={"Id": "justhodl-lens", "AccountLevel": {"BucketLevel": {}}, "Include": c["Include"], "IsEnabled": True})
            r.ok("the storage report nobody reads is on its free version (about $2.60 a month)")
        except Exception as e:  # noqa: BLE001
            r.warn("storage report not changed: %s" % (getattr(e, "response", {}).get("Error", {}).get("Code") or type(e).__name__))
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
