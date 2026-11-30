#!/usr/bin/env python3
"""ops 7070 - FIRST LIGHT of justhodl-us-eod, the US end-of-day stand-in for Massive's whole-market file (APPLY).

After deploy-lambdas has created justhodl-us-eod with its schedule, this op
  1. checks the function, the code it holds (byte for byte against the repo) and its schedule, and sets a failed run not
     to retry itself;
  2. adds the one schedule to the deployed schedule manifest (nothing else in it is touched; backup in the private bucket);
  3. runs the engine ONCE: it asks FMP for the newest sessions' whole-market files (at most three), builds each session
     beside Massive's and measures the two;
  4. reads what it wrote: the sessions, how they compare, and that nothing in Massive's folder was touched.
The engine is run at most once by this op: when its manifest is already in the bucket it is not run again.
NEVER use this op as a follow-up check of the engine's own runs.
"""
from datetime import datetime, timezone
from pathlib import Path
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7070_us_eod_first_light"
REGION, LIVE, PRIVATE = "us-east-1", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED, MANIFEST = "justhodl-us-eod", "justhodl-us-eod-daily", "config/schedule-manifest.json"
OUT_KEY = "data/warm/us-eod/manifest.json"
OWN, KEEP, MASSIVE = "data/warm/us-eod/grouped/%s/%s.json.gz", "data/warm/us-eod/fmp-eod-bulk/%s/%s.csv.gz", "data/warm/polygon-full/grouped/%s/%s.json.gz"
MODULES = ("lambda_function.py", "ue_build.py")
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def fn_of(arn):
    return str(arn or "").split(":function:")[-1].split(":")[0]


def entries(m):
    return {(e["kind"], e["name"]): e for sec in ("rules", "schedules") for e in m.get(sec, [])}


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    lam_once = boto3.client("lambda", region_name=REGION, config=Config(retries={"max_attempts": 0}, read_timeout=240, connect_timeout=20))
    sch = boto3.client("scheduler", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1800])
            if not ok:
                fails.append(text)
            return ok

        def stop(text):
            r.fail(clean(text)[:900])
            r.kv(failed_checks=len(fails) + 1)
            raise SystemExit(1)

        def held(key):
            try:
                return s3.head_object(Bucket=LIVE, Key=key)
            except Exception:                    # noqa: BLE001
                return None

        r.heading("7070 - the US end-of-day stand-in: first light, %s" % now.isoformat(timespec="minutes"))

        r.section("1. The function, its code, its schedule")
        try:
            cf = lam.get_function_configuration(FunctionName=FN)
        except Exception as e:                   # noqa: BLE001
            stop("%s is not deployed yet (%s): wait for deploy-lambdas, then run this op again" % (FN, type(e).__name__))
        cfg = json.loads((ROOT / "aws/lambdas" / FN / "config.json").read_text(encoding="utf-8"))
        env = (cf.get("Environment") or {}).get("Variables", {})
        say("%s: %s, %s MB, %s s, state %s, last update %s, code changed %s" % (FN, cf.get("Runtime"), cf.get("MemorySize"), cf.get("Timeout"), cf.get("State"), cf.get("LastUpdateStatus"), str(cf.get("LastModified"))[:19]))
        if cf.get("State") != "Active" or cf.get("LastUpdateStatus") not in (None, "Successful") or cf.get("Runtime") != cfg["runtime"] or cf.get("MemorySize") != cfg["memory"] or cf.get("Timeout") != cfg["timeout"] \
                or cf.get("Handler") != cfg["handler"] or any(env.get(k) != v for k, v in cfg["env"].items()):
            stop("the function is not Active or differs from its config.json: nothing is run")
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        src = ROOT / "aws/lambdas" / FN / "source"
        same = [m for m in MODULES if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
        if not check(len(same) == len(MODULES), "the function holds the repo's %d modules, byte for byte: %s" % (len(MODULES), same)):
            stop("the deployed code is not the repo's: wait for deploy-lambdas, then run this op again. Nothing is run")
        try:
            live = sch.get_schedule(Name=SCHED, GroupName="default")
        except Exception as e:                   # noqa: BLE001
            stop("the schedule %s is missing (%s)" % (SCHED, type(e).__name__))
        sc = cfg["eventbridge_scheduler"]
        if live.get("ScheduleExpression") != sc["cron"] or fn_of((live.get("Target") or {}).get("Arn")) != FN or live.get("State") != "ENABLED":
            stop("the live schedule differs from config.json: %s %s -> %s" % (live.get("ScheduleExpression"), live.get("State"), fn_of((live.get("Target") or {}).get("Arn"))))
        try:
            attempts = lam.get_function_event_invoke_config(FunctionName=FN).get("MaximumRetryAttempts")
        except Exception:                        # noqa: BLE001 - none set: Lambda's default is two retries
            attempts = None
        if attempts != 0:
            lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0, MaximumEventAgeInSeconds=900)
            say("a failed run was set to be retried %s by Lambda itself; now 0: a run that fails waits for the next day" % ("twice (the default)" if attempts is None else attempts))
        r.ok("the function and %s %s (%s, target %s) match config.json; once a day, no self-retry" % (SCHED, live.get("ScheduleExpression"), live.get("ScheduleExpressionTimezone"), FN))

        r.section("2. The deployed schedule manifest gains this one schedule (nothing else in it is touched)")
        repo_text = (ROOT / MANIFEST).read_text(encoding="utf-8")
        old_text = s3.get_object(Bucket=LIVE, Key=MANIFEST)["Body"].read().decode("utf-8")
        a = entries(json.loads(old_text))
        if ("scheduler", SCHED) in a:
            e = a[("scheduler", SCHED)]
            check(e["expr"] == live.get("ScheduleExpression") and e["state"] == "ENABLED", "the deployed manifest already declares %s %s" % (SCHED, e["expr"]))
        else:
            m = re.search(r'  \{\n   "expr": "[^"\n]*",\n   "group": "default",\n   "kind": "scheduler",\n   "name": "%s",\n.*?\n  \}' % re.escape(SCHED), repo_text, re.S)
            tail = "\n ]\n}\n"
            if not m or not old_text.endswith("  }" + tail):
                stop("the entry was not found in the repo's manifest, or the deployed manifest does not end as expected: nothing is uploaded")
            new_text = old_text[:-len(tail)] + ",\n" + m.group(0) + tail
            b = entries(json.loads(new_text))
            e = b.get(("scheduler", SCHED)) or {}
            if set(b) - set(a) != {("scheduler", SCHED)} or any(a[k] != b[k] for k in a) or e.get("expr") != live.get("ScheduleExpression") or fn_of(e["targets"][0]["arn"]) != FN:
                stop("the patched manifest is not the deployed one plus this schedule: nothing is uploaded")
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.json" % stamp, Body=old_text.encode("utf-8"), ServerSideEncryption="AES256")
            s3.put_object(Bucket=LIVE, Key=MANIFEST, Body=new_text.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
            r.ok("manifest uploaded: %d entries + %s %s; backup backups/schedule-manifest/%s/ in the private bucket" % (len(a), SCHED, e["expr"], stamp))

        import gzip

        def doc_of(key):
            raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        ran = None
        if held(OUT_KEY):
            r.section("3. The engine is already lit")
            r.ok("%s is in the bucket (written %s): the engine is NOT run again by this op" % (OUT_KEY, held(OUT_KEY)["LastModified"].strftime("%Y-%m-%d %H:%M:%S")))
        else:
            r.section("3. First light: one run")
            ran = datetime.now(timezone.utc)
            resp = lam_once.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")       # it waits a minute between FMP's files: watched by what it writes
            say("ONE run started by hand at %s UTC (HTTP %s)" % (ran.strftime("%H:%M:%S"), resp.get("StatusCode")))
            for _ in range(66):
                time.sleep(5)
                if held(OUT_KEY):
                    break
            if not held(OUT_KEY):
                stop("no manifest after 330 s: the run did not finish; read its log before anything else. It is NOT started again")
            say("the manifest was written %s UTC, %d s after the start" % (held(OUT_KEY)["LastModified"].strftime("%H:%M:%S"), (held(OUT_KEY)["LastModified"] - ran).total_seconds()))

        r.section("4. What it wrote")
        man = doc_of(OUT_KEY)
        sess = man.get("sessions") or {}
        say("the manifest: version %s, generated %s, newest session %s, stands in for %s, no session %s, universe %s, last run %s" % (
            man.get("version"), man.get("generated_at"), man.get("newest_session"), man.get("stands_in_for"), man.get("no_session"), man.get("universe"), man.get("last_run")))
        check(man.get("schema") == "us-eod-manifest.v1" and len(sess) >= 2 and man.get("stands_in_for") == [] and (man.get("universe") or {}).get("names", 0) >= 11000,
              "%d sessions built from FMP's whole-market file for %d US-listed tickers (%s); it stands in for none: Massive's files are all there" % (
                  len(sess), (man.get("universe") or {}).get("names", 0), (man.get("universe") or {}).get("source")))
        for ds in sorted(sess, reverse=True):
            c = sess[ds].get("compared") or {}
            check(c.get("names_pct", 0) >= 97.0 and c.get("dollars_pct", 0) >= 99.5 and c.get("close_within_0_1_pct", 0) >= 97.5 and c.get("same_stamp") is True,
                  "%s: %s names; %s of Massive's %s tickers (%.2f%% of names, %.3f%% of dollars); close within 0.1%% on %.2f%%, all four prices within 0.2%% on %.2f%%; volume ratio %s; asked by name %s, answered %s" % (
                      ds, sess[ds].get("names"), c.get("both"), c.get("theirs"), c.get("names_pct", 0), c.get("dollars_pct", 0), c.get("close_within_0_1_pct", 0), c.get("ohlc_within_0_2_pct", 0),
                      c.get("volume_ratio_median"), sess[ds].get("asked_by_name"), sess[ds].get("answered_by_name")))
            own, keep, theirs = held(OWN % (ds[:4], ds)), held(KEEP % (ds[:4], ds)), held(MASSIVE % (ds[:4], ds))
            check(bool(own) and bool(keep) and bool(theirs) and "stand-in" not in (theirs.get("Metadata") or {}) and (ran is None or theirs["LastModified"] < ran),
                  "%s: its own document (%.2f MB) and FMP's file as it came (%.2f MB) are kept; Massive's file of that day is as it was (written %s)" % (
                      ds, (own or {}).get("ContentLength", 0) / 1e6, (keep or {}).get("ContentLength", 0) / 1e6, theirs and theirs["LastModified"].strftime("%m-%d %H:%M")))
        newest = sorted(sess)[-1] if sess else None
        if newest:
            d = doc_of(OWN % (newest[:4], newest))
            rows = {x["T"]: x for x in d.get("results") or []}
            say("%s in its own document: %s" % (newest, [rows.get(t) for t in ("SPY", "AAPL", "BRK.B")]))
            check(d.get("stand_in", {}).get("not_carried") == ["vw", "n"] and all("vw" not in x and "n" not in x for x in d["results"][:50]) and "\x40" not in json.dumps(d.get("stand_in")),
                  "the document says what it is and what it does not carry: %s" % {k: v for k, v in (d.get("stand_in") or {}).items() if k in ("source", "session", "names", "universe_names", "not_carried", "asked_by_name")})
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", sessions=len(sess), newest=newest or "", stands_in_for=len(man.get("stands_in_for") or []))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("the stand-in is lit: %d sessions kept beside Massive's, none replaced" % len(sess))


if __name__ == "__main__":
    main()
