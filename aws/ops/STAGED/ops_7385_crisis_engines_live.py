#!/usr/bin/env python3
"""ops 7385 - APPLY ONCE: the crisis-engine repairs go live and each runs once.

Khalid, 2026-12-11 03:34 UTC: "Fix the next three" (item 2 of the Dec 11 engine audit: the crisis and
dollar-shortage engines, never tested against past stress).

  A. what is deployed: the repository's code, byte for byte, in justhodl-systemic-stress (parallel ECB reads with a
     deadline and the CISS warehouse as fallback, 240 s), justhodl-funding-plumbing (Treasury account read in
     billions) and the new justhodl-crisis-scorecard (1024 MB, 600 s); the scorecard's daily schedule exists
  B. the bucket's engine list and schedule list gain the scorecard (previous copies backed up privately)
  C. a failed scheduled run of the scorecard is not retried
  D. each of the three runs once by hand; the systemic-stress and funding-plumbing documents are backed up privately
     first, and each new document is checked

NEVER re-run as a check: ops 7386 is the read-only check.
"""
from datetime import datetime, timezone
from pathlib import Path
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7385_crisis_engines_live"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
ENGINES, SCHEDULES = "data/engine-manifest.json", "config/schedule-manifest.json"
SC = "justhodl-crisis-scorecard"
SCHEDULE, CRON = "justhodl-crisis-scorecard-daily", "cron(23 17 * * ? *)"
FUNCS = {
    "justhodl-systemic-stress": (("lambda_function.py",), 240, "data/systemic-stress.json"),
    "justhodl-funding-plumbing": (("lambda_function.py",), None, "data/funding-plumbing.json"),
    SC: (("lambda_function.py", "cs_series.py", "cs_replay.py", "cs_study.py", "cs_inputs.py"), 600, "data/crisis-score.json"),
}


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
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
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def doc(key):
            return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

        r.heading("ops 7385 - crisis engines: repairs live, scorecard first light (apply once)")
        r.section("A. what is deployed")
        for fn, (files, timeout, _) in FUNCS.items():
            try:
                info = lam.get_function(FunctionName=fn)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:     # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / fn / "source" / n).read_bytes() for n in files)
                cfg = info["Configuration"]
                r.log("%s: code of %s; %s; %s MB, %s s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout")))
                check(same and cfg.get("State") == "Active" and (timeout is None or cfg.get("Timeout") == timeout),
                      "%s runs the repository's code byte for byte (%s) and is Active" % (fn, ", ".join(files)))
            except Exception as e:  # noqa: BLE001
                check(False, "%s could not be read: %s" % (fn, type(e).__name__))
        sched_live = None
        try:
            sched_live = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHEDULE)
            check(sched_live.get("State") == "ENABLED" and sched_live.get("ScheduleExpression") == CRON and sched_live.get("Target", {}).get("Arn", "").endswith(":function:" + SC),
                  "schedule %s: %s %s, %s (once a day)" % (SCHEDULE, sched_live.get("ScheduleExpression"), sched_live.get("ScheduleExpressionTimezone"), sched_live.get("State")))
        except Exception as e:  # noqa: BLE001
            check(False, "the schedule %s could not be read: %s" % (SCHEDULE, type(e).__name__))
        if fails:
            r.fail("nothing was changed and nothing was run")
            raise SystemExit(1)

        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        r.section("B. the bucket's engine list and schedule list")
        try:
            body = (ROOT / "engine-manifest.json").read_bytes()
            mine = json.loads(body)["engines"]
            old_raw = s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read()
            old = json.loads(old_raw)["engines"]

            def names_of(e):
                return set(e if isinstance(e, dict) else [x.get("engine") for x in e])
            gained, lost = sorted(names_of(mine) - names_of(old)), sorted(names_of(old) - names_of(mine))
            if old_raw == body:
                r.log("the bucket's engine list is already the repository's (%d engines)" % len(mine))
            elif lost or gained not in ([SC], []):
                r.warn("the two lists differ by more than this engine (gained %s, no longer named %s): left as it is" % (gained[:6], lost[:6]))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: %d engines (previous copy backed up under %s)" % (len(mine), stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)
        try:
            want = next(s for s in json.loads((ROOT / SCHEDULES).read_text())["schedules"] if s["name"] == SCHEDULE)
            live_raw = s3.get_object(Bucket=BUCKET, Key=SCHEDULES)["Body"].read()
            live = json.loads(live_raw)
            have = [s for s in live.get("schedules") or [] if s.get("name") == SCHEDULE]
            if have == [want]:
                r.log("the bucket's schedule list already declares %s" % SCHEDULE)
            elif have:
                r.warn("the bucket's schedule list declares %s differently: left as it is" % SCHEDULE)
            elif sched_live.get("ScheduleExpression") != want["expr"]:
                r.warn("the live schedule does not match the declared one: the bucket's schedule list is left as it is")
            else:
                live["schedules"].append(want)
                s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.before.json" % stamp, Body=live_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=SCHEDULES, Body=json.dumps(live, indent=1, ensure_ascii=False).encode("utf-8"), ContentType="application/json")
                back = json.loads(s3.get_object(Bucket=BUCKET, Key=SCHEDULES)["Body"].read())
                check([s for s in back["schedules"] if s.get("name") == SCHEDULE] == [want],
                      "the bucket's schedule list now declares %s (%d schedules; previous copy backed up under %s)" % (SCHEDULE, len(back["schedules"]), stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's schedule list was not changed: %s" % type(e).__name__)

        r.section("C. retries")
        try:
            lam.put_function_event_invoke_config(FunctionName=SC, MaximumRetryAttempts=0)
            r.ok("a failed scheduled run of %s is not retried" % SC)
        except Exception as e:  # noqa: BLE001
            r.warn("retries could not be set to none: %s" % type(e).__name__)

        r.section("D. one run each")
        for fn in ("justhodl-systemic-stress", "justhodl-funding-plumbing"):
            key = FUNCS[fn][2]
            try:
                before = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                s3.put_object(Bucket=PRIVATE, Key="backups/crisis-engines-%s/%s" % (stamp, key.replace("/", "__")), Body=before, ContentType="application/json")
                r.log("backed up %s (%d bytes) under backups/crisis-engines-%s" % (key, len(before), stamp))
            except Exception as e:  # noqa: BLE001
                r.warn("%s could not be backed up (%s): not run" % (key, type(e).__name__))
                continue
            t0 = time.time()
            resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
            out = resp["Payload"].read().decode("utf-8", "replace")
            r.log("%s ran %.0f s; function error %s; answer %s" % (fn, time.time() - t0, resp.get("FunctionError"), clean(out)[:500]))
            d = doc(key)
            if fn == "justhodl-systemic-stress":
                comp = d.get("composite") or {}
                check(not resp.get("FunctionError") and d.get("ok") and d.get("generated_at", "")[:10] == stamp[:4] + "-" + stamp[4:6] + "-" + stamp[6:8],
                      "systemic-stress published today: composite %s %s, fragmentation %s, %d CISS + %d SovCISS, from warehouse %s, errors %s, %s s"
                      % (comp.get("score_0_100"), comp.get("regime"), (d.get("sovereign_stress") or {}).get("fragmentation_label"),
                         len((d.get("systemic_stress") or {}).get("countries") or {}) + (1 if (d.get("systemic_stress") or {}).get("euro_area") else 0),
                         len((d.get("sovereign_stress") or {}).get("countries") or {}), d.get("from_warehouse"), d.get("errors"), d.get("elapsed_s")))
            else:
                tga = (d.get("signals") or {}).get("tga") or {}
                check(not resp.get("FunctionError") and str(d.get("generated_at", ""))[:10] == "%s-%s-%s" % (stamp[:4], stamp[4:6], stamp[6:8]),
                      "funding-plumbing published today: %s %s; TGA $%sB, 4-week change $%sB: %s" % (d.get("plumbing_stress_score"), d.get("regime"), tga.get("tga_usd_b"), tga.get("chg_4wk_usd_b"), tga.get("note")))
        t0 = time.time()
        resp = lam.invoke(FunctionName=SC, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("%s ran %.0f s; function error %s; answer %s" % (SC, time.time() - t0, resp.get("FunctionError"), clean(json.dumps(out))[:900]))
        if check(not resp.get("FunctionError") and out.get("ok") and out.get("published"), "the scorecard published its first reading"):
            sc = doc("data/crisis-score.json")
            card = doc("data/crisis-scorecard.json")
            check(sc.get("score") is not None and abs(sum((sc.get("weights") or {}).values()) - 1) < 0.01,
                  "crisis score %s (%s) as of %s, alarm line %s; weights %s" % (sc.get("score"), sc.get("band"), sc.get("as_of"), sc.get("alarm_at"), sc.get("weights")))
            for p in sc.get("parts") or []:
                r.log("   part %s: %s weight %s, percentile %s" % (p["channel"], p["reading"], p["weight"], None if p.get("pct") is None else round(p["pct"])))
            rec = sc.get("record") or {}
            own = sc.get("own_line") or {}
            r.log("   record: AUC episode %s, AUC early %s; flags %s of %s episode groups (%s), median lead %s days, false alarms %s a year, %s%% of weeks in alarm"
                  % (rec.get("auc_episode"), rec.get("auc_early"), own.get("episodes_hit"), own.get("episodes_covered"), own.get("hit_names"),
                     own.get("median_lead_days"), own.get("false_alarms_per_year"), own.get("time_in_alarm_pct")))
            for line in sc.get("alarm_lines") or []:
                r.log("   line %s: %s of %s, lead %s, false alarms %s/yr, %s%% in alarm" % (line["at"], line["episodes_hit"], line["episodes_covered"], line["median_lead_days"], line["false_alarms_per_year"], line["time_in_alarm_pct"]))
            for g, x in (sc.get("leave_one_out") or {}).items():
                r.log("   leave out %s: flagged %s, lead %s, peak %s" % (g, x["hit"], x["lead_days"], x["peak"]))
            check(len(card.get("engines") or []) >= 12 and len(card.get("benchmarks") or []) >= 12,
                  "the scorecard holds %d engine readings and %d official or plain readings" % (len(card.get("engines") or []), len(card.get("benchmarks") or [])))
            for e in card.get("engines") or []:
                r.log("   %s: %s (AUC %s / %s)" % (e["id"], e["verdict"], e.get("auc_episode"), e.get("auc_early")))
            for key in ("data/crisis-score.json", "data/crisis-scorecard.json", "data/crisis-scorecard-history.json"):
                check(stranger(key) == 200, "a stranger can read %s: 200" % key)
        r.section("Verdict")
        r.kv(status="RED" if fails else "GREEN")
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("the crisis engine repairs are live and the scorecard has its first reading")


if __name__ == "__main__":
    main()
