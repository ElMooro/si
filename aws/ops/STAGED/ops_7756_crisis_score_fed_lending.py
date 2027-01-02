"""ops 7756 - crisis score 1.2.0: banks' borrowing from the Fed as a candidate reading in the funding and dollar channel.

Khalid, 2026-12-14: total borrowing from the Fed going exponential came with past crises.
  A. waits for the 1.2.0 deploy
  B. dry check on this runner with the repository's code and real inputs: the fed_lending reading's own record, which
     reading the funding channel picks, and the score's line rule (7 of 7 groups, 7 of 7 held out, false alarms at most
     0.5 a year, at most 20% of weeks in alarm). If the rule fails, nothing is run.
  C. today's three crisis documents are backed up privately, the engine runs once, the published score is read back.
"""
from pathlib import Path
import json
import re
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-crisis-scorecard" / "source"))
NAME = "ops_7756_crisis_score_fed_lending"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
SC = "justhodl-crisis-scorecard"
DOCS = ("data/crisis-score.json", "data/crisis-scorecard.json", "data/crisis-scorecard-history.json")
SINCE = "2026-12-14T01:30"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?<![\d.])\d{12}(?![\d.])", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=700, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    with report(NAME) as r:
        r.heading("ops 7756 - crisis score 1.2.0 with Fed lending")
        r.section("A. deploy")
        deadline = time.time() + 1200
        cfg = {}
        while time.time() < deadline:
            cfg = lam.get_function_configuration(FunctionName=SC)
            if str(cfg.get("LastModified", ""))[:16] >= SINCE and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in ("Successful", None):
                break
            time.sleep(20)
        r.kv(modified=cfg.get("LastModified"), since=SINCE)
        live = json.loads(s3.get_object(Bucket=BUCKET, Key="data/crisis-score.json")["Body"].read())
        r.log("live before: score %s (%s), line %s, version %s" % (live.get("score"), live.get("band"), live.get("alarm_at"), live.get("version")))
        for p in live.get("parts") or []:
            r.log("   before %s: %s pct %s" % (p["channel"], p["reading"], None if p.get("pct") is None else round(p["pct"])))

        r.section("B. dry check")
        import lambda_function as E
        r.kv(version=E.VERSION)
        S, ofr, ciss, spx, months, errors = E.gather(s3, time.monotonic() + 420)
        r.log("inputs: fred %d (WLCFLL %s, TERAUCT %s), errors %s" % (len(S), len(S.get("WLCFLL") or []), len(S.get("TERAUCT") or []), errors))
        card, dry, _ = E.build(S, ofr, ciss, spx, months)
        fl = next((b for b in card.get("benchmarks") or [] if b["id"] == "fed_lending"), None)
        r.log("fed_lending record: %s" % clean(json.dumps(fl))[:1500])
        own, loo = dry["own_line"], dry["leave_one_out"]
        r.log("dry: score %s (%s), line %s, %s of %s groups, lead %s d, false alarms %s/yr, %s%% in alarm"
              % (dry["score"], dry["band"], dry["alarm_at"], own["episodes_hit"], own["episodes_covered"], own["median_lead_days"],
                 own["false_alarms_per_year"], own["time_in_alarm_pct"]))
        for p in dry.get("parts") or []:
            r.log("   dry %s: %s pct %s skill %s" % (p["channel"], p["reading"], None if p.get("pct") is None else round(p["pct"]), p.get("skill")))
        good = (own["episodes_hit"] == own["episodes_covered"] and all(x["hit"] for x in loo.values())
                and (own["false_alarms_per_year"] or 0) <= 0.5 and (own["time_in_alarm_pct"] or 0) <= 20)
        if not good:
            r.fail("dry check failed the line rule; the engine was not run (repository change to be reverted)")
            raise SystemExit(1)
        r.ok("dry check within the line rule")

        r.section("C. back up, run once, check")
        for key in DOCS:
            body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            s3.put_object(Bucket=PRIVATE, Key="backups/crisis-score-v110-%s/%s" % (stamp, key.replace("/", "__")), Body=body, ContentType="application/json")
        r.log("backed up under backups/crisis-score-v110-%s" % stamp)
        t0 = time.time()
        resp = lam.invoke(FunctionName=SC, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("ran %.0f s; function error %s; answer %s" % (time.time() - t0, resp.get("FunctionError"), clean(json.dumps(out))[:600]))
        sc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/crisis-score.json")["Body"].read())
        ok = sc.get("version") == "1.2.0" and not resp.get("FunctionError")
        (r.ok if ok else r.fail)("live: score %s (%s), version %s, line %s" % (sc.get("score"), sc.get("band"), sc.get("version"), sc.get("alarm_at")))
        for p in sc.get("parts") or []:
            r.log("   live %s: %s pct %s counts %s" % (p["channel"], p["reading"], None if p.get("pct") is None else round(p["pct"]), p.get("counts_today")))
        if not ok:
            raise SystemExit(1)


main()
