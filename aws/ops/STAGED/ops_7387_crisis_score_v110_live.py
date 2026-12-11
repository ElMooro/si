"""ops 7387 - crisis score 1.1.0 live: mean of the three highest channel percentiles (apply once).

  A. the deployed justhodl-crisis-scorecard runs the repository's code byte for byte
  B. dry check on this runner with the repository's code and the same real inputs: the score must flag all seven
     episode groups at its chosen line, flag every group when that group is held out, and stay within the line rule
     (false alarms at most 0.5 a year, at most 20% of weeks in alarm).  If not, nothing is run.
  C. today's three crisis documents are backed up privately, then the engine runs once and its published score is
     checked against the dry check.
"""
from pathlib import Path
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-crisis-scorecard" / "source"))
NAME = "ops_7387_crisis_score_v110_live"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
SC = "justhodl-crisis-scorecard"
FILES = ("lambda_function.py", "cs_series.py", "cs_replay.py", "cs_study.py", "cs_inputs.py")
DOCS = ("data/crisis-score.json", "data/crisis-scorecard.json", "data/crisis-scorecard-history.json")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?<![\d.])\d{12}(?![\d.])", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def stranger(key):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=700, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7387 - crisis score 1.1.0 live (apply once)")
        r.section("A. what is deployed")
        info = lam.get_function(FunctionName=SC)
        with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:     # signed address: never logged
            z = zipfile.ZipFile(io.BytesIO(resp.read()))
        held = set(z.namelist())
        same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / SC / "source" / n).read_bytes() for n in FILES)
        cfg = info["Configuration"]
        check(same and cfg.get("State") == "Active", "%s runs the repository's code byte for byte (code of %s) and is Active" % (SC, str(cfg.get("LastModified"))[:19]))
        if fails:
            r.fail("nothing was run")
            raise SystemExit(1)

        r.section("B. dry check on this runner")
        import lambda_function as E
        check(E.VERSION == "1.1.0", "repository engine version %s" % E.VERSION)
        S, ofr, ciss, spx, months, errors = E.gather(s3, time.monotonic() + 420)
        r.log("inputs: fred %d, ofr %d, ciss %d, spx days %d, canary months %d, errors %s" % (len(S), len(ofr), len(ciss), len(spx), len(months), errors))
        _, dry, _ = E.build(S, ofr, ciss, spx, months)
        own = dry["own_line"]
        loo = dry["leave_one_out"]
        r.log("dry: score %s (%s), line %s, %s of %s groups, lead %s d, false alarms %s/yr, %s%% in alarm, AUC %s / %s"
              % (dry["score"], dry["band"], dry["alarm_at"], own["episodes_hit"], own["episodes_covered"], own["median_lead_days"],
                 own["false_alarms_per_year"], own["time_in_alarm_pct"], dry["record"]["auc_episode"], dry["record"]["auc_early"]))
        for g, x in loo.items():
            r.log("   held out %s: flagged %s, lead %s, peak %s" % (g, x["hit"], x["lead_days"], x["peak"]))
        good = (own["episodes_hit"] == 7 and all(x["hit"] for x in loo.values())
                and (own["false_alarms_per_year"] or 0) <= 0.5 and (own["time_in_alarm_pct"] or 0) <= 20)
        if not check(good, "dry check: 7 of 7 groups at the line, 7 of 7 held out, within the line rule"):
            r.fail("the engine was not run; the live documents are unchanged")
            raise SystemExit(1)

        r.section("C. back up, run once, check")
        for key in DOCS:
            body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            s3.put_object(Bucket=PRIVATE, Key="backups/crisis-score-v100-%s/%s" % (stamp, key.replace("/", "__")), Body=body, ContentType="application/json")
            r.log("backed up %s (%d bytes) under backups/crisis-score-v100-%s" % (key, len(body), stamp))
        t0 = time.time()
        resp = lam.invoke(FunctionName=SC, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("%s ran %.0f s; function error %s; answer %s" % (SC, time.time() - t0, resp.get("FunctionError"), clean(json.dumps(out))[:700]))
        if check(not resp.get("FunctionError") and out.get("ok") and out.get("published") and out.get("version") == "1.1.0", "the engine published 1.1.0"):
            sc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/crisis-score.json")["Body"].read())
            o2 = sc.get("own_line") or {}
            check(sc.get("version") == "1.1.0" and sc.get("alarm_at") == dry["alarm_at"] and o2.get("episodes_hit") == 7
                  and all(x["hit"] for x in (sc.get("leave_one_out") or {}).values()),
                  "live: score %s (%s) as of %s, line %s, %s of 7 groups, lead %s d, false alarms %s/yr, %s%% in alarm; held out: %s"
                  % (sc.get("score"), sc.get("band"), sc.get("as_of"), sc.get("alarm_at"), o2.get("episodes_hit"), o2.get("median_lead_days"),
                     o2.get("false_alarms_per_year"), o2.get("time_in_alarm_pct"),
                     {g: (x["hit"], x["peak"]) for g, x in (sc.get("leave_one_out") or {}).items()}))
            r.log("bands: %s" % sc.get("bands"))
            for p in sc.get("parts") or []:
                r.log("   %s: %s, percentile %s, counts today %s" % (p["channel"], p["reading"], None if p.get("pct") is None else round(p["pct"]), p.get("counts_today")))
            for line in sc.get("alarm_lines") or []:
                r.log("   line %s: %s of %s, lead %s, false alarms %s/yr, %s%% in alarm" % (line["at"], line["episodes_hit"], line["episodes_covered"], line["median_lead_days"], line["false_alarms_per_year"], line["time_in_alarm_pct"]))
            for key in DOCS:
                check(stranger(key) == 200, "a stranger can read %s" % key)
        r.section("Verdict")
        if fails:
            r.fail("%d check(s) failed; backups under backups/crisis-score-v100-%s" % (len(fails), stamp))
            raise SystemExit(1)
        r.ok("crisis score 1.1.0 is live and catches late 2018 with that episode held out")


main()
