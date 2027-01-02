#!/usr/bin/env python3
"""ops 7041 - FIRST LIGHT of justhodl-dollar-desk (APPLY: one run of the engine, once).

After deploy-lambdas has created the function and its schedule from config.json, this op
  1. checks the function, the code it holds and its schedule against the repo, and sets a failed run not to retry itself;
  2. uploads the schedule manifest (additions only, with a backup in the private bucket);
  3. asks the Lambda for its own dry run (nothing written);
  4. runs it ONCE so the desk's documents exist before the page is published;
  5. reads what it wrote, and reads the bank a second time on the runner to compare.
It runs the engine at most once ever: when the desk's document is already in the bucket it only verifies.
NEVER use this op as a follow-up check of the engine's own runs: that is ops 7043 (read-only).
"""
from datetime import datetime, timedelta, timezone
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
SRC = ROOT / "aws" / "lambdas" / "justhodl-dollar-desk" / "source"
NAME = "ops_7041_dollar_desk_first_light"
REGION, LIVE, PRIVATE = "us-east-1", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED, KEY = "justhodl-dollar-desk", "justhodl-dollar-desk-daily", "config/schedule-manifest.json"
DESK_KEY, CURRENCY_ROOT, STATE_KEY = "data/dollar-desk.json", "data/dollar-desk/", "data/dollar-desk/state.json"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MODULES = ("lambda_function.py", "dw_desk.py", "dw_universe.py", "dw_warehouse.py", "gm_math.py")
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


class ReadOnly:
    def __init__(self, s3):
        self._s3 = s3

    def get_object(self, **kw):
        return self._s3.get_object(**kw)

    def put_object(self, **kw):
        raise RuntimeError("the second reading does not write")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    lam_once = boto3.client("lambda", region_name=REGION, config=Config(retries={"max_attempts": 0}, read_timeout=330, connect_timeout=20))
    sch = boto3.client("scheduler", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        def stop(text):
            r.fail(clean(text)[:1700])
            raise SystemExit(1)

        def held(key):
            try:
                return s3.head_object(Bucket=LIVE, Key=key)
            except Exception:                    # noqa: BLE001
                return None

        r.heading("7041 - the Dollar desk's engine: first light, %s" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------ 1
        r.section("1. The function, the code it holds, its schedule")
        cfg = json.loads((ROOT / "aws/lambdas/justhodl-dollar-desk/config.json").read_text(encoding="utf-8"))
        try:
            cf = lam.get_function_configuration(FunctionName=FN)
        except Exception as e:                   # noqa: BLE001
            stop("%s is not deployed yet (%s): wait for deploy-lambdas, then run this op again" % (FN, type(e).__name__))
        env = (cf.get("Environment") or {}).get("Variables", {})
        say("%s: %s, %s MB, %s s, state %s, code changed %s, handler %s" % (FN, cf.get("Runtime"), cf.get("MemorySize"), cf.get("Timeout"), cf.get("State"), str(cf.get("LastModified"))[:19], cf.get("Handler")))
        if cf.get("Runtime") != cfg["runtime"] or cf.get("MemorySize") != cfg["memory"] or cf.get("Timeout") != cfg["timeout"] or cf.get("Handler") != cfg["handler"] \
                or cf.get("State") != "Active" or any(env.get(k) != v for k, v in cfg["env"].items()):
            stop("the live function differs from config.json or is not Active")
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        names = set(zf.namelist())
        same = [m for m in MODULES if m in names and zf.read(m).decode("utf-8") == (SRC / m).read_text(encoding="utf-8")]
        if not check(len(same) == len(MODULES), "the function holds the repo's five modules, byte for byte: %s" % same):
            stop("the deployed code is not the repo's: nothing is run")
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
        r.ok("the function and %s %s (%s, target %s) match config.json; one run a day, no self-retry" % (SCHED, live.get("ScheduleExpression"), live.get("ScheduleExpressionTimezone"), FN))

        # ------------------------------------------------------------------ 2
        r.section("2. The deployed schedule manifest gains this one schedule (nothing else in it is touched)")
        repo_text = (ROOT / KEY).read_text(encoding="utf-8")
        old_text = s3.get_object(Bucket=LIVE, Key=KEY)["Body"].read().decode("utf-8")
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
            s3.put_object(Bucket=LIVE, Key=KEY, Body=new_text.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
            r.ok("manifest uploaded: %d entries + %s %s; backup backups/schedule-manifest/%s/ in the private bucket" % (len(a), SCHED, e["expr"], stamp))

        # ------------------------------------------------------------------ 3, 4
        before = held(DESK_KEY)
        ran_at, result = None, None
        if before:
            r.section("3-4. Already lit")
            r.ok("%s is already in the bucket (written %s): the engine is NOT run again by this op" % (DESK_KEY, before["LastModified"].strftime("%Y-%m-%d %H:%M:%S")))
        else:
            r.section("3. The Lambda's own dry run: nothing written")
            resp = lam_once.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"dry_run": True}).encode())
            dry = json.loads(resp["Payload"].read() or b"{}")
            if resp.get("FunctionError") or not dry.get("dry_run"):
                stop("the dry run failed: %s" % json.dumps(dry)[:600])
            check(dry.get("currencies", 0) >= 110 and dry.get("countries_with_a_quote", 0) >= 150 and held(DESK_KEY) is None and held(STATE_KEY) is None,
                  "the Lambda's dry run: %s currencies for %s of %s countries, as of %s; nothing is in the bucket yet" % (dry.get("currencies"), dry.get("countries_with_a_quote"), dry.get("countries"), dry.get("as_of")))
            if fails:
                stop("the dry run does not look right: the engine is not run")

            r.section("4. First light: one run")
            ran_at = datetime.now(timezone.utc)
            resp = lam_once.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            result = json.loads(resp["Payload"].read() or b"{}")
            if resp.get("FunctionError"):
                stop("the run failed: %s" % json.dumps(result)[:800])
            check(result.get("currencies", 0) >= 110 and result.get("currency_documents") == result.get("currency_documents_written") == result.get("currencies"),
                  "ONE run by hand at %s UTC, %.1f s: %s currencies, %s currency documents written, desk %s bytes" % (
                      ran_at.strftime("%H:%M:%S"), result.get("elapsed_seconds") or -1, result.get("currencies"), result.get("currency_documents_written"), result.get("desk_bytes")))

        # ------------------------------------------------------------------ 5
        r.section("5. What the bucket holds")
        desk = json.loads(s3.get_object(Bucket=LIVE, Key=DESK_KEY)["Body"].read())
        state = json.loads(s3.get_object(Bucket=LIVE, Key=STATE_KEY)["Body"].read())
        c = desk["counts"]
        keys = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=CURRENCY_ROOT):
            keys += [o["Key"][len(CURRENCY_ROOT):] for o in page.get("Contents") or []]
        docs = sorted(k[:-5] for k in keys if k.endswith(".json") and k != "state.json")
        on_desk = sorted(x["ccy"] for x in desk["currencies"])
        check(desk["schema"] == "dollar-desk.v1" and desk["version"] == "1.0.0" and c["currencies"] >= 110 and c["countries"] == 184 and c["countries_with_a_quote"] + c["countries_blank"] == 184,
              "the desk: %s %s, generated %s, as of %s; %d currencies for %d of %d countries, %d blank, %d left out" % (
                  desk["schema"], desk["version"], desk["generated_at"], desk["as_of"], c["currencies"], c["countries_with_a_quote"], c["countries"], c["countries_blank"], len(desk["left_out"])))
        check(docs == on_desk and sorted(state["hashes"]) == on_desk, "one document for each of the desk's %d currencies and a hash for each (%d documents, %d hashes)" % (len(on_desk), len(docs), len(state["hashes"])))
        jp = json.loads(s3.get_object(Bucket=LIVE, Key=CURRENCY_ROOT + "JPY.json")["Body"].read())
        by = {x["ccy"]: x for x in desk["currencies"]}
        check(jp["schema"] == "dollar-desk-currency.v1" and jp["as_of"] == by["JPY"]["date"] and abs(jp["daily"]["usd_per"][-1] - by["JPY"]["usd_per"]) < 1e-9 and all(v is not None for v in jp["daily"]["oz_per"]),
              "the yen's own document: %d days to %s, %d month-ends since %s, no hole against gold" % (len(jp["daily"]["d"]), jp["as_of"], len(jp["monthly"]["d"]), jp["history_from"]))
        say("against the dollar: %s | against gold: %s" % (c["states"]["usd"]["currencies"], c["states"]["gold"]["currencies"]))
        dx = desk["dollar"].get("dxy") or {}
        say("the dollar index rebuilt %s (%s); gold %s; left out %s; blank %s" % (dx.get("last"), dx.get("chg"), desk["gold"]["spot"]["last"], [(x["ccy"], x["why"][:60]) for x in desk["left_out"]], [x["iso3"] for x in desk["blank"]]))
        try:
            req = urllib.request.Request(BASE + "/data/dollar-desk.json?t=%d" % (time.time() * 1000), headers={"User-Agent": UA, "Cache-Control": "no-cache"})
            with urllib.request.urlopen(req, timeout=40) as resp:
                served = json.loads(resp.read())
            check(served.get("generated_at") == desk["generated_at"], "the site hands out the same document (%s)" % served.get("generated_at"))
        except Exception as exc:                 # noqa: BLE001
            check(False, "the site does not hand out the document yet: %s" % str(exc)[:160])
        text = json.dumps(desk)
        check(not re.search(r'"(isin|cusip|figi|sedol)', text, re.I) and "\x40" not in text and "api_key" not in text.lower(), "nothing in it that should not be published")

        # ------------------------------------------------------------------ 6
        r.section("6. A second reading of the bank, on the runner")
        sys.path.insert(0, str(SRC))
        import dw_desk as D
        import dw_warehouse as W
        again = D.build(W.Store(ReadOnly(s3), LIVE), now, log=lambda *_: None)["desk"]
        b2 = {x["ccy"]: x for x in again["currencies"]}
        diffs = []
        for k, x in by.items():
            y = b2.get(k)
            if not y:
                diffs.append("%s is not in the second reading" % k)
                continue
            for layer in ("usd", "gold"):
                if not x.get(layer) or not y.get(layer):
                    continue
                if x[layer]["state"] != y[layer]["state"]:
                    diffs.append("%s %s state %s / %s" % (k, layer, x[layer]["state"], y[layer]["state"]))
                for w, v in x[layer]["chg"].items():
                    if abs(v - y[layer]["chg"].get(w, 1e9)) > 0.011:
                        diffs.append("%s %s %s %s / %s" % (k, layer, w, v, y[layer]["chg"].get(w)))
        same_day = again["as_of"] == desk["as_of"]
        check(sorted(b2) == on_desk and (not diffs or not same_day), "the runner reads the same %d currencies, every move and every state the same (%d differences%s)%s" % (
            len(b2), len(diffs), ": %s" % diffs[:5] if diffs else "", "" if same_day else "; the bank has moved on to %s since the run" % again["as_of"]))

        # ------------------------------------------------------------------ 7
        r.section("7. Its log")
        start = int((now - timedelta(hours=2)).timestamp() * 1000)
        runs, errors = [], []
        try:
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + FN, startTime=start, filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 50}):
                for ev in page.get("events") or []:
                    m = re.search(r"Duration: ([\d.]+) ms.*Memory Size: (\d+) MB.*Max Memory Used: (\d+) MB", ev["message"])
                    runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S"), m and round(float(m.group(1)) / 1000, 1), m and "%s of %s MB" % (m.group(3), m.group(2))))
            for pat in ('"Task timed out"', '"Traceback"', '"Runtime.OutOfMemory"', '"[ERROR]"'):
                for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + FN, startTime=start, filterPattern=pat, PaginationConfig={"MaxItems": 20}):
                    errors += [ev["message"][:200] for ev in page.get("events") or []]
        except Exception as exc:                 # noqa: BLE001
            say("the log could not be read yet: %s" % str(exc)[:120])
        say("runs in the last two hours (time, seconds, memory): %s" % runs)
        check(not errors, "no error, timeout or memory failure in its log: %s" % errors[:3])
        r.kv(failed_checks=len(fails), ran_once=bool(ran_at), currencies=c["currencies"], countries=c["countries_with_a_quote"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("FIRST LIGHT: the desk's documents are in the bucket; the engine runs itself at 23:52 UTC every day from here")


if __name__ == "__main__":
    main()
