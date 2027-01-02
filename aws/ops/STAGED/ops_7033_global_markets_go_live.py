"""ops 7033 - GO LIVE for justhodl-global-markets 2.0.  APPLY.  Re-runnable: each step first looks at what stands.

  1. the deployed function is the 2.0 code (its zip is opened and read), 1024 MB, 300 s
  2. its one schedule, global-markets-sched, moves from 07:15 to 23:46 UTC through scripts/cadence_apply (drift
     check against the expected "before", the schedule kept in the private bucket first), and the live
     config/schedule-manifest.json is patched byte for byte (previous copy to the private bucket)
  3. ONE run by hand, quiet (no Telegram), so the desk's documents exist before the page is looked at - a one-off
     run outside its schedule, to be disclosed.  Skipped when the desk's document is already the 2.0 engine's
  4. what it wrote: the desk, one document per country, its state, and the first engine's document key for key

This op INVOKES the engine once (step 3).  It is not a follow-up check: use ops 7035 for that.
"""
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))
NAME = "ops_7033_global_markets_go_live"
REGION, ACCOUNT = "us-east-1", "857687956942"
LIVE, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
FN = "justhodl-global-markets"
LEGACY_KEY, DESK_KEY, ROOT_KEY, STATE_KEY, SCHED_KEY = "data/global-markets.json", "data/global-markets-desk.json", "data/global-markets/", "data/global-markets/state.json", "config/schedule-manifest.json"
RETIME = {"kind": "sched", "op": "retime", "name": "global-markets-sched", "group": "default",
          "before": {"expr": "cron(15 7 ? * * *)", "state": "ENABLED"}, "after": {"expr": "cron(46 23 ? * * *)", "state": "ENABLED"}}
FIRST_KEYS = ["generated_at", "generated_at_unix", "version", "source", "elapsed_seconds", "n_etfs", "n_with_data", "n_with_err", "by_sym", "composite", "composite_regime",
              "composite_signal", "regime_changed_from_prior", "history_60d"]
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"bot\d+:[\w-]+"), "bot***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def earlier(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().parent / (name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    import boto3
    from botocore.config import Config
    import cadence_apply as ca
    from ops_report import report
    patch_manifest = earlier("ops_7021_cot_go_live").patch_manifest
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION, config=Config(read_timeout=330, retries={"max_attempts": 1}))
    events = boto3.client("events", region_name=REGION)
    scheduler = boto3.client("scheduler", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1600])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1600])
            if not ok:
                fails.append(text)
            return ok

        def maybe(key):
            try:
                return json.loads(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())
            except Exception:                               # noqa: BLE001
                return None

        r.heading("7033 - Global Markets 2.0 goes live, %s" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------ 1
        r.section("1. The deployed function")
        cfg = lam.get_function_configuration(FunctionName=FN)
        say("function: %s MB, %s s, %s, code changed %s, description: %s" % (cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("Runtime"), str(cfg.get("LastModified"))[:19], cfg.get("Description")))
        code = lam.get_function(FunctionName=FN)["Code"]["Location"]
        with urllib.request.urlopen(code, timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        names = set(zf.namelist())
        desk_src = zf.read("gm_desk.py").decode("utf-8") if "gm_desk.py" in names else ""
        leaders_src = zf.read("gm_leaders.py").decode("utf-8") if "gm_leaders.py" in names else ""
        handler_src = zf.read("lambda_function.py").decode("utf-8") if "lambda_function.py" in names else ""
        mods = ["gm_desk.py", "gm_warehouse.py", "gm_math.py", "gm_leaders.py", "gm_catalysts.py", "gm_universe.py", "gm_legacy.py"]
        deployed = check(all(m in names for m in mods) and 'VERSION = "2.0.0"' in desk_src and "VALUE_LIMIT_USD" in leaders_src and "import gm_desk as D" in handler_src
                         and "financialmodelingprep" not in handler_src and cfg.get("MemorySize") == 1024 and cfg.get("Timeout") == 300,
                         "the function that is deployed is the 2.0 engine: its eight modules are in the zip (%d files), it reads the bucket only, 1024 MB / 300 s" % len(names))
        if not deployed:
            r.fail("the 2.0 code is not what is deployed - nothing is retimed and nothing is run. Deploy it, then run this again")
            raise SystemExit(1)

        # ------------------------------------------------------------------ 2
        r.section("2. Its schedule: 07:15 -> 23:46 UTC, after the banks it reads")
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        store = ca.Store(s3, PRIVATE, "backups/global-markets-2026-11-29/%s" % stamp)

        def state():
            live = scheduler.get_schedule(Name=RETIME["name"], GroupName=RETIME["group"])
            return live.get("ScheduleExpression"), live.get("State"), live.get("ScheduleExpressionTimezone"), [ca.fn_name((live.get("Target") or {}).get("Arn"))], (live.get("Target") or {}).get("Input")
        expr, st, tz, fns, inp = state()
        say("before: %s | %s | tz %s | targets %s | input %s" % (expr, st, tz, fns, inp))
        arn = "arn:aws:lambda:%s:%s:function:%s" % (REGION, ACCOUNT, FN)
        rules = events.list_rule_names_by_target(TargetArn=arn).get("RuleNames") or []
        others = []
        for page in scheduler.get_paginator("list_schedules").paginate():
            others += [s["Name"] for s in page.get("Schedules") or [] if (s.get("Target") or {}).get("Arn", "").startswith(arn) and s["Name"] != RETIME["name"]]
        check(fns == [FN] and not rules and not others and tz in (None, "UTC"), "it is this engine's one trigger (no classic rule %s, no other schedule %s), in UTC" % (rules, others))
        if fns == [FN]:
            res = ca.apply_actions([RETIME], events, scheduler, store, dry_run=False, log=lambda *_: None)
            status = res[0]["status"] if res else "none"
            expr, st, tz, fns, inp = state()
            check(status in ("applied", "already") and expr == RETIME["after"]["expr"] and st == "ENABLED" and fns == [FN], "%s: %s -> now %s | %s | targets %s" % (RETIME["name"], status, expr, st, fns))
        live_text = s3.get_object(Bucket=LIVE, Key=SCHED_KEY)["Body"].read().decode("utf-8")
        new_text, how = patch_manifest(live_text, RETIME["name"], RETIME["before"]["expr"], RETIME["after"]["expr"])
        repo_doc = json.loads((ROOT / SCHED_KEY).read_text(encoding="utf-8"))
        repo = {e["name"]: e["expr"] for sec in ("rules", "schedules") for e in repo_doc[sec]}
        repo_ok = repo.get(RETIME["name"]) == RETIME["after"]["expr"]
        if how == "patched" and repo_ok:
            s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.json" % stamp, Body=live_text.encode("utf-8"), ServerSideEncryption="AES256")
            s3.put_object(Bucket=LIVE, Key=SCHED_KEY, Body=new_text.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
        declared_doc = json.loads(s3.get_object(Bucket=LIVE, Key=SCHED_KEY)["Body"].read())
        declared = {e["name"]: e["expr"] for sec in ("rules", "schedules") for e in declared_doc[sec]}
        check(how in ("patched", "already") and repo_ok and declared.get(RETIME["name"]) == RETIME["after"]["expr"], "the declaration (live bucket and repository) names the new time: %s" % how)

        # ------------------------------------------------------------------ 3
        r.section("3. One run by hand, quiet")
        desk = maybe(DESK_KEY)
        legacy_before = maybe(LEGACY_KEY) or {}
        say("before: desk %s; the first document version %s, generated %s, regime %s" % ((desk or {}).get("version"), legacy_before.get("version"), str(legacy_before.get("generated_at"))[:19], legacy_before.get("composite_regime")))
        ran = None
        if desk and desk.get("version") == "2.0.0" and (now - datetime.fromisoformat(desk["generated_at"])).total_seconds() < 20 * 3600:
            say("the desk's document is already the 2.0 engine's, written %s: no second run by hand" % desk["generated_at"])
        else:
            t0 = time.time()
            out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"quiet": True}).encode())
            payload = json.loads(out["Payload"].read() or b"{}")
            ran = datetime.now(timezone.utc)
            body = json.loads(payload.get("body") or "{}") if isinstance(payload, dict) else {}
            say("ONE-OFF RUN at %s UTC, %.1f s by the clock here: function error %s | %s" % (ran.strftime("%H:%M:%S"), time.time() - t0, out.get("FunctionError"), json.dumps(body)[:900]))
            check(not out.get("FunctionError") and body.get("success") is True and body.get("alert_sent") is False and body.get("with_stocks", 0) >= 45,
                  "the run ended well: %s countries, %s with a stock market, %s country documents written, no message sent" % (body.get("countries"), body.get("with_stocks"), body.get("country_documents_written")))
            time.sleep(6)
            try:
                start = int((ran.timestamp() - 400) * 1000)
                for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + FN, startTime=start, filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 5}):
                    for ev in page.get("events") or []:
                        m = re.search(r"Duration: ([\d.]+) ms.*Memory Size: (\d+) MB.*Max Memory Used: (\d+) MB", ev["message"])
                        if m:
                            say("on Lambda: %.1f s, %s MB used of %s" % (float(m.group(1)) / 1000, m.group(3), m.group(2)))
            except Exception as e:                          # noqa: BLE001
                say("log line not read: %s" % type(e).__name__)

        # ------------------------------------------------------------------ 4
        r.section("4. What it wrote")
        desk = maybe(DESK_KEY) or {}
        cov = desk.get("coverage") or {}
        check(desk.get("schema") == "global-markets-desk.v1" and desk.get("version") == "2.0.0" and cov.get("with_stocks", 0) >= 45 and cov.get("with_bond", 0) >= 40 and cov.get("with_cds", 0) >= 40,
              "the desk: %s %s, generated %s, as of %s; coverage %s" % (desk.get("schema"), desk.get("version"), desk.get("generated_at"), (desk.get("as_of") or {}).get("stocks"), cov))
        say("booming %s | dumping %s | left out %s | notes %s" % ((desk.get("lists") or {}).get("booming"), (desk.get("lists") or {}).get("dumping"), [x["what"] for x in desk.get("left_out") or []], desk.get("notes")))
        keys = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=ROOT_KEY):
            keys += [(o["Key"][len(ROOT_KEY):], o["Size"]) for o in page.get("Contents") or []]
        docs = [k for k, _ in keys if re.fullmatch(r"[A-Z]{3}\.json", k)]
        state_doc = maybe(STATE_KEY) or {}
        want = (desk.get("country_documents") or {}).get("n")
        check(len(docs) == want and len(state_doc.get("hashes") or {}) == want and want >= 45, "one document per country: %d written (%.1f MB), the desk names %s, the state holds %d" % (
            len(docs), sum(s for k, s in keys if k in docs) / 1e6, want, len(state_doc.get("hashes") or {})))
        jp = maybe(ROOT_KEY + "JPN.json") or {}
        check(jp.get("schema") == "global-markets-country.v1" and len((jp.get("stock") or {}).get("d") or []) > 300 and len((jp.get("leaders") or {}).get("rows") or []) >= 40,
              "Japan's document: %d days of its index, %d companies, %d headlines, %d releases" % (len((jp.get("stock") or {}).get("d") or []), len((jp.get("leaders") or {}).get("rows") or []),
                                                                                                 len(jp.get("headlines") or []), len((jp.get("events") or {}).get("released") or [])))
        legacy = maybe(LEGACY_KEY) or {}
        check(list(legacy)[:14] == FIRST_KEYS and legacy.get("version") == "2.0.0" and legacy.get("n_with_data") == 15 and (legacy.get("desk") or {}).get("published") is True,
              "the first engine's document, key for key: %s funds, regime %s (%s), and it points at the desk" % (legacy.get("n_with_data"), legacy.get("composite_regime"), legacy.get("composite_signal")))
        same = sorted(set((legacy_before.get("by_sym") or {}).get("SPY") or {}) - set((legacy.get("by_sym") or {}).get("SPY") or {}))
        check(not same and set(legacy_before) <= set(legacy), "nothing its readers used is gone: fields missing from a fund's row %s, keys missing %s" % (same, sorted(set(legacy_before) - set(legacy))))
        blob = json.dumps(desk).lower() + json.dumps(jp).lower()
        check('"isin' not in blob and '"cusip' not in blob and "apikey" not in blob, "no security identifier and no key in what was published")
        r.kv(failed_checks=len(fails), one_off_run_utc=(ran.strftime("%Y-%m-%d %H:%M:%S") if ran else "none this time"), schedule=RETIME["after"]["expr"], markets=cov.get("with_stocks"))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("LIVE: the 2.0 engine is deployed, runs daily at 23:46 UTC, and its documents are in the bucket")


if __name__ == "__main__":
    main()
