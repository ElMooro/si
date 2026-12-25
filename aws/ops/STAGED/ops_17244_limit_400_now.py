"""ops 17244 - the $400 month (Khalid, 2026-12-25: "Cut the justhodl aws cost and lock spending under $400"), effective now.

  1. The governor's own figures are worked out FIRST at the new cap; if the new lines alone would pause anything today, nothing is changed.
  2. The guard's settings (private control.json, the version before kept beside it): cap $400 for December, narrower lines, quicker fuses.
  3. AWS Budget JustHodl-Monthly-Hard-Cap-400, a copy of the -600 one with the same subscribers; -600 stays until the governor that reads -400 is live.
     The daily alert goes from $30 to $20.
  4. The governor looks once, and must still say NORMAL.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/lambdas/justhodl-spend-governor/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import governor_core as core  # noqa: E402
REGION, ACCOUNT, PRIVATE = "us-east-1", "857687956942", "justhodl-ops-private-857687956942"
OLD, NEW, DAILY, GOV = "JustHodl-Monthly-Hard-Cap-600", "JustHodl-Monthly-Hard-Cap-400", "JustHodl-Daily-Spend-Guard", "justhodl-spend-governor"
CAP = 400.0
LINES = {"support_month_usd": 29.0, "lag_days": 0.5, "brake_gap_usd": 15.0, "brake_gap_days": 1.0, "anom_hard_usd": 2.5, "diffuse_fleet_usd_day": 40.0,
         "s3_writer_usd_h": 2.0, "s3_writer_usd_hard": 4.0, "s3_user_usd_hard": 3.0, "svc_alert_lambda": 6.0}


def main():
    import boto3
    from botocore.config import Config
    s3, b, lam = (boto3.client(n, region_name=REGION, config=Config(read_timeout=890, retries={"max_attempts": 1 if n == "lambda" else 6})) for n in ("s3", "budgets", "lambda"))

    def doc(key):
        return json.loads(s3.get_object(Bucket=PRIVATE, Key="spend-governor/" + key)["Body"].read())
    with report("ops_17244_limit_400_now") as r:
        r.heading("ops 17244 - the $400 month")
        now, st, ctl = datetime.now(timezone.utc), doc("state.json"), doc("control.json")
        t, cfg = st["last"]["thresholds"], core.merged_cfg(dict(ctl.get("thresholds") or {}, **LINES))
        th = core.thresholds(CAP, t["mtd"], now, t["baseline_usd_day"], t["residual_usd_day"], cfg)
        if core.decide("NORMAL", t["mtd"], th, None, cfg)[0] != "NORMAL" or st.get("stage") != "NORMAL":
            r.fail("the new line alone would pause engines today: nothing changed")
            return 1
        r.ok("at $400 the month so far is below every line: nothing is paused by the change")
        s3.put_object(Bucket=PRIVATE, Key="spend-governor/control-before-17244.json", Body=json.dumps(ctl, indent=1, sort_keys=True).encode(), ServerSideEncryption="AES256")
        ctl["thresholds"] = dict(ctl.get("thresholds") or {}, **LINES)
        ctl["cap_overrides"] = dict(ctl.get("cap_overrides") or {}, **{now.strftime("%Y-%m"): {"cap_usd": CAP, "why": "Khalid 2026-12-25: lock spending under $400"}})
        ctl.update(fuse_interval_h=1, written_at=now.isoformat(), written_by="ops 17244")
        s3.put_object(Bucket=PRIVATE, Key="spend-governor/control.json", Body=json.dumps(ctl, indent=1, sort_keys=True).encode(), ContentType="application/json",
                      ServerSideEncryption="AES256")
        r.ok("the guard's settings: $400, narrower lines, quicker fuses")
        # the AWS alerts
        try:
            old = b.describe_budget(AccountId=ACCOUNT, BudgetName=OLD)["Budget"]
            names = [x["BudgetName"] for x in b.describe_budgets(AccountId=ACCOUNT)["Budgets"]]
            if NEW not in names:
                nb = {k: old[k] for k in ("CostFilters", "CostTypes", "TimeUnit", "BudgetType", "TimePeriod") if old.get(k)}
                b.create_budget(AccountId=ACCOUNT, Budget=dict(nb, BudgetName=NEW, BudgetLimit={"Amount": "400", "Unit": "USD"}))
            have = {(n["NotificationType"], float(n["Threshold"])) for n in b.describe_notifications_for_budget(AccountId=ACCOUNT, BudgetName=NEW).get("Notifications", [])}
            for n in b.describe_notifications_for_budget(AccountId=ACCOUNT, BudgetName=OLD).get("Notifications", []):
                if (n["NotificationType"], float(n["Threshold"])) not in have:
                    subs = b.describe_subscribers_for_notification(AccountId=ACCOUNT, BudgetName=OLD, Notification=n)["Subscribers"]
                    b.create_notification(AccountId=ACCOUNT, BudgetName=NEW, Subscribers=subs,
                                          Notification={k: n[k] for k in ("NotificationType", "ComparisonOperator", "Threshold", "ThresholdType") if k in n})
            r.ok("AWS alert %s: %d notices" % (NEW, len(b.describe_notifications_for_budget(AccountId=ACCOUNT, BudgetName=NEW)["Notifications"])))
            d = b.describe_budget(AccountId=ACCOUNT, BudgetName=DAILY)["Budget"]
            nb = {k: d[k] for k in ("BudgetName", "CostFilters", "CostTypes", "TimeUnit", "BudgetType", "TimePeriod") if d.get(k)}
            b.update_budget(AccountId=ACCOUNT, NewBudget=dict(nb, BudgetLimit={"Amount": "20", "Unit": "USD"}))
            r.ok("the daily alert: $20")
        except Exception as e:  # noqa: BLE001
            r.warn("AWS alerts not changed: %s" % (getattr(e, "response", {}).get("Error", {}).get("Code") or type(e).__name__))
        out = json.loads(lam.invoke(FunctionName=GOV, Payload=json.dumps({"action": "tick", "source": "ops"}).encode())["Payload"].read())
        after = doc("state.json")
        cap = after["last"]["thresholds"]["cap"]
        held = [e for e in after["ledger"].values() if e.get("stage") in ("BRAKE", "FREEZE")]
        ok = cap == CAP and after.get("stage") == "NORMAL" and not held and "justhodl-symdir" in [e["id"] for e in after["ledger"].values() if e["stage"] == "FUSE"]
        (r.ok if ok else r.fail)("the governor ran on $%.0f, stage %s, %d paused, the symbol engine still off: %s" % (cap, out.get("stage"), len(held), ok))
        return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
