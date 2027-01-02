#!/usr/bin/env python3
"""ops 7056 - FIRST LIGHT of the capital-inflows-by-country engine (APPLY).

After deploy-lambdas has created justhodl-capital-inflows-countries with its schedule, this op
  1. checks the function, the code it holds (byte for byte against the repo) and its schedule, and sets a failed run not
     to retry itself;
  2. adds the one schedule to the deployed schedule manifest (nothing else in it is touched; backup in the private bucket);
  3. runs the engine ONCE: it reads the Treasury file the research engine keeps and writes data/capital-inflows-countries.json;
  4. reads what it wrote and checks it against the research engine's document.
The engine is run at most once by this op: when its document is already in the bucket it is not run again.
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
NAME = "ops_7056_capital_inflows_countries_first_light"
REGION, LIVE, PRIVATE = "us-east-1", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED, MANIFEST = "justhodl-capital-inflows-countries", "justhodl-capital-inflows-countries-daily", "config/schedule-manifest.json"
OUT_KEY, RESEARCH_KEY = "data/capital-inflows-countries.json", "data/capital-inflows.json"
MODULES = ("lambda_function.py", "cc_build.py", "cc_places.py")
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

        r.heading("7056 - capital inflows by country: first light, %s" % now.isoformat(timespec="minutes"))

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
        r.ok("the function and %s %s (%s, target %s) match config.json; once a day, no self-retry, no request to any provider" % (SCHED, live.get("ScheduleExpression"), live.get("ScheduleExpressionTimezone"), FN))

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

        ran = None
        if held(OUT_KEY):
            r.section("3. The engine is already lit")
            r.ok("%s is in the bucket (written %s): the engine is NOT run again by this op" % (OUT_KEY, held(OUT_KEY)["LastModified"].strftime("%Y-%m-%d %H:%M:%S")))
        else:
            r.section("3. First light: one run")
            ran = datetime.now(timezone.utc)
            resp = lam_once.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            res = json.loads(resp["Payload"].read() or b"{}")
            if resp.get("FunctionError"):
                stop("the run failed: %s" % json.dumps(res)[:800])
            check(res.get("changed") and res.get("current", 0) >= 60 and res.get("matches_research") is True and not res.get("unmapped"),
                  "ONE run by hand at %s UTC, %s s: as of %s, %s countries (%s current, %s late), %s groups; %s of %s series read; grand total %s equals the research engine's; %s bytes written" % (
                      ran.strftime("%H:%M:%S"), res.get("seconds"), res.get("as_of"), res.get("countries"), res.get("current"), res.get("late"), res.get("groups"), res.get("series_read"), res.get("series_in_file"),
                      res.get("grand_total"), res.get("bytes")))

        r.section("4. What it wrote")
        doc = json.loads(s3.get_object(Bucket=LIVE, Key=OUT_KEY)["Body"].read())
        research = json.loads(s3.get_object(Bucket=LIVE, Key=RESEARCH_KEY)["Body"].read())
        ev = research["sources"]["native_archive"]["evidence"]
        gt = research["measurements"]["FORLTTOTALNET99996"]
        c = doc["counts"]
        check(doc["schema"] == "capital-inflows-countries.v1" and doc["source"]["sha256"] == ev["sha256"] and doc["source"]["key"] == ev["key"] and doc["as_of"] == gt["as_of"],
              "the document is of the file the research engine keeps now (%s...), for %s" % (ev["sha256"][:16], doc["as_of"]))
        check(doc["checks"]["grand_total_matches_research"] and abs(doc["checks"]["grand_total_here"] - float(gt["current_vintage_totals"]["1"]["usd_million_decimal"])) < 0.5,
              "its grand total, %s million for %s, is the research engine's verified figure" % (doc["checks"]["grand_total_here"], doc["checks"]["grand_total_month"]))
        by = {x["iso3"]: x for x in doc["countries"]}
        check(c["current"] >= 60 and not doc["unmapped"] and not doc["double"] and all(k in by for k in ("JPN", "CHN", "GBR", "CYM", "LUX", "IRL", "CAN")),
              "%d countries (%d current, %d late), %d groups kept apart, no unknown name, no country twice" % (c["countries"], c["current"], c["late"], c["groups"]))
        jp = by["JPN"]
        say("Japan: net buying of all long-term securities %s; all Treasuries held %s" % (json.dumps(jp["flows"]["total"]), json.dumps(jp["holdings"].get("all_treas"))))
        text = json.dumps(doc)
        check("\x40" not in text and not re.search(r'"(isin|cusip|figi|sedol)', text, re.I), "nothing in it that should not be published (%d bytes)" % len(text))
        try:
            req = urllib.request.Request(BASE + "/data/capital-inflows-countries.json?t=%d" % (time.time() * 1000), headers={"User-Agent": UA, "Cache-Control": "no-cache"})
            with urllib.request.urlopen(req, timeout=40) as resp:
                served = json.loads(resp.read())
            check(served.get("generated_at") == doc["generated_at"], "the site hands out the same document (%s)" % served.get("generated_at"))
        except Exception as exc:                 # noqa: BLE001
            check(False, "the site does not hand out the document yet: %s" % str(exc)[:160])
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", as_of=doc["as_of"], countries=c["countries"], current=c["current"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("capital inflows by country is in the bucket: %d countries for %s" % (c["current"], doc["as_of"]))


if __name__ == "__main__":
    main()
