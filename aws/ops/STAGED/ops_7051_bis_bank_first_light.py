#!/usr/bin/env python3
"""ops 7051 - FIRST LIGHT of the BIS exchange-rate bank and of the Dollar desk 1.2.0 that reads it (APPLY).

After deploy-lambdas has created justhodl-bis-xru with its schedule and put 1.2.0 on justhodl-dollar-desk, this op
  1. checks the new function, the code it holds and its schedule against the repo, and sets a failed run not to retry itself;
  2. adds the one schedule to the deployed schedule manifest (nothing else in it is touched; backup in the private bucket);
  3. runs the bank ONCE: one request to the BIS, the bank's three objects written;
  4. checks the Dollar desk's function holds 1.2.0 and runs it ONCE, so the countries without a daily quote are drawn today
     (its own run is 23:52 UTC; this is its third run by hand of 2026-11-29, each for a new version);
  5. reads what both wrote.
Each engine is run at most once by this op: when the bank's document is in the bucket the bank is not run again, and when
the desk's document is already 1.2.0 with its monthly block the desk is not run again.
NEVER use this op as a follow-up check of the engines' own runs: that is ops 7043 (read-only).
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7051_bis_bank_first_light"
REGION, LIVE, PRIVATE = "us-east-1", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
BANK_FN, BANK_SCHED, MANIFEST = "justhodl-bis-xru", "justhodl-bis-xru-daily", "config/schedule-manifest.json"
DESK_FN = "justhodl-dollar-desk"
RAW_KEY, BANK_KEY, SUMMARY_KEY = "data/warm/bis/xru/WS_XRU_M.csv.gz", "data/warm/bis/xru/monthly.json.gz", "data/warm/bis/xru/latest-summary.json"
DESK_KEY = "data/dollar-desk.json"
BANK_MODULES = ("lambda_function.py", "xru_bank.py")
DESK_MODULES = ("lambda_function.py", "dw_catalog.py", "dw_desk.py", "dw_dollar.py", "dw_monthly.py", "dw_universe.py", "dw_warehouse.py", "gm_math.py")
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
    lam_once = boto3.client("lambda", region_name=REGION, config=Config(retries={"max_attempts": 0}, read_timeout=330, connect_timeout=20))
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

        def holds(fn, folder, modules):
            cf = lam.get_function_configuration(FunctionName=fn)
            cfg = json.loads((ROOT / "aws/lambdas" / folder / "config.json").read_text(encoding="utf-8"))
            env = (cf.get("Environment") or {}).get("Variables", {})
            say("%s: %s, %s MB, %s s, state %s, last update %s, code changed %s" % (fn, cf.get("Runtime"), cf.get("MemorySize"), cf.get("Timeout"), cf.get("State"), cf.get("LastUpdateStatus"), str(cf.get("LastModified"))[:19]))
            if cf.get("State") != "Active" or cf.get("LastUpdateStatus") not in (None, "Successful") or cf.get("Runtime") != cfg["runtime"] or cf.get("MemorySize") != cfg["memory"] or cf.get("Timeout") != cfg["timeout"] \
                    or cf.get("Handler") != cfg["handler"] or any(env.get(k) != v for k, v in cfg["env"].items()):
                stop("%s is not Active or differs from its config.json: nothing is run" % fn)
            with urllib.request.urlopen(lam.get_function(FunctionName=fn)["Code"]["Location"], timeout=60) as resp:
                zf = zipfile.ZipFile(io.BytesIO(resp.read()))
            names = set(zf.namelist())
            src = ROOT / "aws/lambdas" / folder / "source"
            same = [m for m in modules if m in names and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
            if not check(len(same) == len(modules), "%s holds the repo's %d modules, byte for byte: %s" % (fn, len(modules), same)):
                stop("the deployed code of %s is not the repo's: wait for deploy-lambdas, then run this op again. Nothing is run" % fn)
            return cfg

        r.heading("7051 - the BIS exchange-rate bank and the Dollar desk 1.2.0: first light, %s" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------ 1
        r.section("1. The bank's function, its code, its schedule")
        try:
            cfg = holds(BANK_FN, "justhodl-bis-xru", BANK_MODULES)
        except SystemExit:
            raise
        except Exception as e:                   # noqa: BLE001
            stop("%s is not deployed yet (%s): wait for deploy-lambdas, then run this op again" % (BANK_FN, type(e).__name__))
        try:
            live = sch.get_schedule(Name=BANK_SCHED, GroupName="default")
        except Exception as e:                   # noqa: BLE001
            stop("the schedule %s is missing (%s)" % (BANK_SCHED, type(e).__name__))
        sc = cfg["eventbridge_scheduler"]
        if live.get("ScheduleExpression") != sc["cron"] or fn_of((live.get("Target") or {}).get("Arn")) != BANK_FN or live.get("State") != "ENABLED":
            stop("the live schedule differs from config.json: %s %s -> %s" % (live.get("ScheduleExpression"), live.get("State"), fn_of((live.get("Target") or {}).get("Arn"))))
        try:
            attempts = lam.get_function_event_invoke_config(FunctionName=BANK_FN).get("MaximumRetryAttempts")
        except Exception:                        # noqa: BLE001 - none set: Lambda's default is two retries
            attempts = None
        if attempts != 0:
            lam.put_function_event_invoke_config(FunctionName=BANK_FN, MaximumRetryAttempts=0, MaximumEventAgeInSeconds=900)
            say("a failed run was set to be retried %s by Lambda itself; now 0: a run that fails waits for the next day" % ("twice (the default)" if attempts is None else attempts))
        r.ok("the function and %s %s (%s, target %s) match config.json; one request to the BIS a day, no self-retry" % (BANK_SCHED, live.get("ScheduleExpression"), live.get("ScheduleExpressionTimezone"), BANK_FN))

        # ------------------------------------------------------------------ 2
        r.section("2. The deployed schedule manifest gains this one schedule (nothing else in it is touched)")
        repo_text = (ROOT / MANIFEST).read_text(encoding="utf-8")
        old_text = s3.get_object(Bucket=LIVE, Key=MANIFEST)["Body"].read().decode("utf-8")
        a = entries(json.loads(old_text))
        if ("scheduler", BANK_SCHED) in a:
            e = a[("scheduler", BANK_SCHED)]
            check(e["expr"] == live.get("ScheduleExpression") and e["state"] == "ENABLED", "the deployed manifest already declares %s %s" % (BANK_SCHED, e["expr"]))
        else:
            m = re.search(r'  \{\n   "expr": "[^"\n]*",\n   "group": "default",\n   "kind": "scheduler",\n   "name": "%s",\n.*?\n  \}' % re.escape(BANK_SCHED), repo_text, re.S)
            tail = "\n ]\n}\n"
            if not m or not old_text.endswith("  }" + tail):
                stop("the entry was not found in the repo's manifest, or the deployed manifest does not end as expected: nothing is uploaded")
            new_text = old_text[:-len(tail)] + ",\n" + m.group(0) + tail
            b = entries(json.loads(new_text))
            e = b.get(("scheduler", BANK_SCHED)) or {}
            if set(b) - set(a) != {("scheduler", BANK_SCHED)} or any(a[k] != b[k] for k in a) or e.get("expr") != live.get("ScheduleExpression") or fn_of(e["targets"][0]["arn"]) != BANK_FN:
                stop("the patched manifest is not the deployed one plus this schedule: nothing is uploaded")
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.json" % stamp, Body=old_text.encode("utf-8"), ServerSideEncryption="AES256")
            s3.put_object(Bucket=LIVE, Key=MANIFEST, Body=new_text.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
            r.ok("manifest uploaded: %d entries + %s %s; backup backups/schedule-manifest/%s/ in the private bucket" % (len(a), BANK_SCHED, e["expr"], stamp))

        # ------------------------------------------------------------------ 3
        bank_ran = None
        if held(BANK_KEY):
            r.section("3. The bank is already lit")
            r.ok("%s is in the bucket (written %s): the bank is NOT run again by this op" % (BANK_KEY, held(BANK_KEY)["LastModified"].strftime("%Y-%m-%d %H:%M:%S")))
        else:
            r.section("3. The bank's first light: one run, one request to the BIS")
            bank_ran = datetime.now(timezone.utc)
            resp = lam_once.invoke(FunctionName=BANK_FN, InvocationType="RequestResponse", Payload=b"{}")
            res = json.loads(resp["Payload"].read() or b"{}")
            if resp.get("FunctionError"):
                stop("the bank's run failed: %s" % json.dumps(res)[:800])
            check(res.get("changed") and res.get("areas", 0) >= 180 and (res.get("newest") or "") >= "2026-09",
                  "ONE run of the bank by hand at %s UTC, %s s: %s economies, %s monthly values, newest month %s, %.1f MB from the BIS" % (bank_ran.strftime("%H:%M:%S"), res.get("seconds"), res.get("areas"), res.get("values"), res.get("newest"), (res.get("bytes") or 0) / 1e6))
        bank = json.loads(gzip.decompress(s3.get_object(Bucket=LIVE, Key=BANK_KEY)["Body"].read()))
        summary = json.loads(s3.get_object(Bucket=LIVE, Key=SUMMARY_KEY)["Body"].read())
        raw_head = held(RAW_KEY)
        xm = bank["areas"].get("XM") or {}
        check(bank.get("schema") == "bis-xru-monthly.v1" and len(bank["areas"]) >= 180 and summary.get("sha256") == bank.get("sha256") and raw_head and xm.get("ccy") == "EUR" and len(xm["E"]["d"]) > 300,
              "the bank holds %d economies since %s, newest month %s (%s); the BIS's own answer is kept beside it (%.0f KB); the summary names the same answer" % (
                  len(bank["areas"]), xm["E"]["d"][0], bank.get("newest"), "economies by their newest month, last four: %s" % dict(list(bank["counts"]["newest_month_of_each_area"].items())[-4:]), (raw_head or {}).get("ContentLength", 0) / 1024))

        # ------------------------------------------------------------------ 4
        r.section("4. The Dollar desk 1.2.0")
        holds(DESK_FN, "justhodl-dollar-desk", DESK_MODULES)
        before = json.loads(s3.get_object(Bucket=LIVE, Key=DESK_KEY)["Body"].read())
        say("the desk's document before: version %s, generated %s, %s of %s countries drawn" % (before.get("version"), before.get("generated_at"), before["counts"]["countries_with_a_quote"], before["counts"]["countries"]))
        desk_ran = None
        if str(before.get("version")) >= "1.2.0" and before.get("monthly"):
            r.ok("the document is already 1.2.0 with its monthly block (generated %s): the desk is NOT run again by this op" % before.get("generated_at"))
        else:
            desk_ran = datetime.now(timezone.utc)
            resp = lam_once.invoke(FunctionName=DESK_FN, InvocationType="RequestResponse", Payload=b"{}")
            res = json.loads(resp["Payload"].read() or b"{}")
            if resp.get("FunctionError"):
                stop("the desk's run failed: %s" % json.dumps(res)[:800])
            check(res.get("version") == "1.2.0" and res.get("currencies", 0) >= 120 and not (res.get("dollar") or {}).get("failed"),
                  "ONE run of the desk by hand at %s UTC, %.1f s: %s currencies for %s of %s countries; the resolver was asked for %s series; %s currency documents written" % (
                      desk_ran.strftime("%H:%M:%S"), res.get("elapsed_seconds") or -1, res.get("currencies"), res.get("countries_with_a_quote"), res.get("countries"), (res.get("dollar") or {}).get("asked"), res.get("currency_documents_written")))

        # ------------------------------------------------------------------ 5
        r.section("5. What the desk's document says now")
        desk = json.loads(s3.get_object(Bucket=LIVE, Key=DESK_KEY)["Body"].read())
        c, m = desk["counts"], desk.get("monthly") or {}
        by = {x["ccy"]: x for x in desk["currencies"]}
        none = [k for k in desk["countries"] if k["how"] == "none"]
        check(desk["version"] == "1.2.0" and c["countries_monthly"] == len(m.get("drawn") or []) >= 7 and c["countries_with_a_quote"] == before["counts"]["countries_with_a_quote"] + (c["countries_monthly"] if not before.get("monthly") else 0)
              and all(bool(k.get("monthly")) != bool(k.get("why_blank")) for k in none),
              "version %s, generated %s: %d of %d countries drawn, %d of them from the BIS's month-ends; %d blank; each of the %d without a daily quote is drawn or says why not" % (
                  desk["version"], desk["generated_at"], c["countries_with_a_quote"], c["countries"], c["countries_monthly"], c["countries_blank"], len(none)))
        for d in m.get("drawn") or []:
            x = by[d["ccy"]]
            a2 = bank["areas"][x["pair"].split(".")[1]]["E"]
            check(a2["d"][-1] == x["period"] and abs(a2["v"][-1] - x["per_usd"]) <= 1e-5 * max(1.0, a2["v"][-1]) and "1W" not in x["usd"]["chg"],
                  "%s (%s): %s to the dollar at the end of %s, as the bank holds it; against the dollar %s -> %s%s" % (d["ccy"], ",".join(x["countries"]), x["per_usd"], x["period"], x["usd"]["chg"], x["usd"]["state"], " (fixed)" if x["usd"]["fixed"] else ""))
        for d in m.get("stale") or []:
            say("  blank %s: %s" % (d["ccy"], d["why"]))
        docs = [k for k in (d["ccy"] for d in m.get("drawn") or []) if held("data/dollar-desk/%s.json" % k)]
        check(len(docs) == len(m.get("drawn") or []), "each monthly currency has its own document of month-ends: %s" % docs)
        f, sh = desk.get("fred") or {}, desk.get("shortage") or {}
        check(f.get("cards") == 103 and not f.get("missing") and len((sh.get("gauges") or {}).get("measures") or {}) == 15 and desk["as_of"] == before["as_of"],
              "the rest is as it was: 103 cards, 15 shortage measures, closes of %s" % desk["as_of"]["currencies"])
        text = json.dumps(desk)
        check(not re.search(r'"(isin|cusip|figi|sedol)', text, re.I) and "\x40" not in text and "api_key" not in text.lower(), "nothing in it that should not be published")
        try:
            req = urllib.request.Request(BASE + "/data/dollar-desk.json?t=%d" % (time.time() * 1000), headers={"User-Agent": UA, "Cache-Control": "no-cache"})
            with urllib.request.urlopen(req, timeout=40) as resp:
                served = json.loads(resp.read())
            check(served.get("generated_at") == desk["generated_at"], "the site hands out the same document (%s)" % served.get("generated_at"))
        except Exception as exc:                 # noqa: BLE001
            check(False, "the site does not hand out the document yet: %s" % str(exc)[:160])
        r.kv(failed_checks=len(fails), bank_ran=bank_ran.isoformat(timespec="seconds") if bank_ran else "", desk_ran=desk_ran.isoformat(timespec="seconds") if desk_ran else "", drawn=c["countries_monthly"], blank=c["countries_blank"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("the BIS exchange-rate bank is in the warehouse and the Dollar desk draws %d more countries from it" % c["countries_monthly"])


if __name__ == "__main__":
    main()
