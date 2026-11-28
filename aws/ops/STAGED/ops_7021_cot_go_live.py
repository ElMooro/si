"""ops 7021 - the COT rebuild goes live.  APPLY.  Re-runnable: once everything is in place it changes nothing and
invokes nothing.

Khalid, 2026-11-28: "improve this engine: https://justhodl.ai/cot-extremes.html add whatever data and readings that
would improve it exponentially and also add a lot of visuals".  Dry run: ops 7020, clean.

In this order, each step only if it is still needed:
  1. The deployed code is the committed code (the bank carries cftc_bank.py 2.0.0, the scanner cot_desk.py 3.0.0).
     If not, nothing is done: the deploy comes first.
  2. The two schedules.  Both were classic rules, both are retimed in place (same name, same target, same state),
     through scripts/cadence_apply (drift check against the expected "before", the rule and its targets saved to the
     private bucket, read-back), and the declaration config/schedule-manifest.json in the live bucket is brought in
     step for these two entries, its previous copy saved.
        justhodl-cftc-full-daily              cron(47 6 * * ? *)    ->  cron(40 21 * * ? *)   after the CFTC publishes
        justhodl-cot-extremes-scanner-weekly  cron(0 19 ? * FRI *)  ->  cron(10 22 * * ? *)   once a day, after the bank
  3. The bank's first run (a one-off invoke, disclosed): every year-file of the three reports into
     data/warm/cftc/history/.  Skipped when the warehouse already holds the whole of it.
  4. The scanner's first run from the warehouse (a one-off invoke, disclosed, {"mode": "audit_refresh"} so it cannot
     notify).  Skipped when the desk's document is already 3.0.0 on the bank's newest report.
  5. What is live: the bank whole; the desk document; one document per market; the v2 publication from the
     warehouse; all of it readable from outside as the page will read it.
"""
from concurrent.futures import ThreadPoolExecutor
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
sys.path.insert(0, str(ROOT / "scripts"))
NAME = "ops_7021_cot_go_live"
REGION, ACCOUNT = "us-east-1", "857687956942"
LIVE, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
BANK, SCANNER = "justhodl-cftc-full-datasets", "justhodl-cot-extremes-scanner"
MANIFEST_KEY = "data/warm/cftc/history/manifest.json"
DESK_KEY, V2_KEY, SCHED_KEY = "data/cot-desk.json", "cot/extremes/current.json", "config/schedule-manifest.json"
RETIMES = [
    {"kind": "rule", "op": "retime", "name": "justhodl-cftc-full-daily", "fn": BANK,
     "before": {"expr": "cron(47 6 * * ? *)", "state": "ENABLED"}, "after": {"expr": "cron(40 21 * * ? *)", "state": "ENABLED"}},
    {"kind": "rule", "op": "retime", "name": "justhodl-cot-extremes-scanner-weekly", "fn": SCANNER,
     "before": {"expr": "cron(0 19 ? * FRI *)", "state": "ENABLED"}, "after": {"expr": "cron(10 22 * * ? *)", "state": "ENABLED"}},
]
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def patch_manifest(text, name, before_expr, after_expr):
    """Change the expr of ONE declared entry, byte for byte everywhere else.  -> (new text, status)."""
    doc = json.loads(text)
    hits = [e for sec in ("rules", "schedules") for e in doc.get(sec, []) if e.get("name") == name]
    if len(hits) != 1:
        return text, "entry count %d" % len(hits)
    if hits[0].get("expr") == after_expr:
        return text, "already"
    if hits[0].get("expr") != before_expr:
        return text, "drift: declared %s" % hits[0].get("expr")
    marker = '"name": "%s"' % name
    at = text.find(marker)
    if at < 0 or text.find(marker, at + 1) >= 0:
        return text, "entry text not unique"
    start = text.rfind("{", 0, at)
    old = '"expr": "%s"' % before_expr
    pos = text.find(old, start, at)
    if pos < 0:
        return text, "expr text not found in the entry"
    new_text = text[:pos] + '"expr": "%s"' % after_expr + text[pos + len(old):]
    back = json.loads(new_text)
    again = [e for sec in ("rules", "schedules") for e in back.get(sec, []) if e.get("name") == name]
    if len(again) != 1 or again[0].get("expr") != after_expr or len(new_text) - len(text) != len(after_expr) - len(before_expr):
        return text, "patch did not read back"
    return new_text, "patched"


def selftest():
    text = json.dumps({"rules": [{"expr": "cron(47 6 * * ? *)", "kind": "events", "name": "a"}, {"expr": "cron(47 6 * * ? *)", "kind": "events", "name": "b"}], "schedules": []}, indent=1)
    new, how = patch_manifest(text, "b", "cron(47 6 * * ? *)", "cron(40 21 * * ? *)")
    doc = json.loads(new)
    assert how == "patched" and doc["rules"][0]["expr"] == "cron(47 6 * * ? *)" and doc["rules"][1]["expr"] == "cron(40 21 * * ? *)"
    assert patch_manifest(new, "b", "cron(47 6 * * ? *)", "cron(40 21 * * ? *)")[1] == "already"
    assert patch_manifest(text, "b", "cron(1 1 * * ? *)", "cron(40 21 * * ? *)")[1].startswith("drift")
    assert patch_manifest(text, "c", "x", "y")[1] == "entry count 0"
    print("selftest ok")


def main():
    import boto3
    from botocore.config import Config
    import cadence_apply as ca
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION, config=Config(read_timeout=60, retries={"max_attempts": 2}))
    events = boto3.client("events", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text))
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            return json.loads(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())

        def maybe(key):
            try:
                return get(key)
            except Exception:                    # noqa: BLE001
                return None

        def report_lines(fn, since_ms, n=3):
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, filterPattern="REPORT", startTime=since_ms, limit=20).get("events") or []
                return [re.sub(r"\s+", " ", e["message"])[re.sub(r"\s+", " ", e["message"]).find("Duration"):][:170] for e in ev[-n:]]
            except Exception as e:               # noqa: BLE001
                return ["logs not read: %s" % type(e).__name__]

        r.heading("7021 - the COT rebuild goes live, %s" % now.isoformat(timespec="minutes"))

        r.section("1. The deployed code")
        deployed = {}
        for fn, member, want in ((BANK, "cftc_bank.py", 'VERSION = "2.0.0"'), (SCANNER, "lambda_function.py", 'VERSION = "3.0.0"')):
            info = lam.get_function(FunctionName=fn)
            cfg = info["Configuration"]
            with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:
                names = zipfile.ZipFile(io.BytesIO(resp.read()))
            has = member in names.namelist() and want in names.read(member).decode("utf-8", "replace")
            same = has and all(names.read(p.name) == p.read_bytes() for p in (ROOT / "aws" / "lambdas" / fn / "source").glob("*.py") if p.name in names.namelist())
            deployed[fn] = has and same
            say("%s: %s MB / %s s, modified %s, %d files; carries %s: %s; every source file equals the repository's: %s" % (
                fn, cfg["MemorySize"], cfg["Timeout"], cfg["LastModified"][:19], len(names.namelist()), want, has, same))
        if not check(all(deployed.values()), "both functions run the committed code"):
            r.fail("the deploy has not landed - nothing was changed. Dispatch deploy-lambdas.yml for the held-back commits, then run this again")
            raise SystemExit(1)
        cfg = lam.get_function_configuration(FunctionName=SCANNER)
        check(cfg["MemorySize"] >= 2048 and cfg["Timeout"] >= 300, "the scanner has the memory its run needs (%s MB, %s s; a run peaks near 930 MB)" % (cfg["MemorySize"], cfg["Timeout"]))
        cfg = lam.get_function_configuration(FunctionName=BANK)
        check(cfg["Timeout"] >= 900, "the bank has the time a first run needs (%s s; the dry runs took 253 and 348 s)" % cfg["Timeout"])

        r.section("2. The two schedules")
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        store = ca.Store(s3, PRIVATE, "backups/cot-rebuild-2026-11-28/%s" % stamp)
        for a in RETIMES:
            live = events.describe_rule(Name=a["name"])
            targets = events.list_targets_by_rule(Rule=a["name"]).get("Targets") or []
            fns = [ca.fn_name(t.get("Arn")) for t in targets]
            say("%s before: %s | %s | targets %s" % (a["name"], live.get("ScheduleExpression"), live.get("State"), fns))
            if fns != [a["fn"]]:
                check(False, "%s targets %s, not %s alone - left alone" % (a["name"], fns, a["fn"]))
                continue
            res = ca.apply_actions([{k: v for k, v in a.items() if k != "fn"}], events, None, store, dry_run=False, log=lambda *_: None)
            status = res[0]["status"] if res else "none"
            after = events.describe_rule(Name=a["name"])
            again = [ca.fn_name(t.get("Arn")) for t in events.list_targets_by_rule(Rule=a["name"]).get("Targets") or []]
            check(status in ("applied", "already") and after.get("ScheduleExpression") == a["after"]["expr"] and after.get("State") == "ENABLED" and again == [a["fn"]],
                  "%s: %s -> now %s | %s | targets %s" % (a["name"], status, after.get("ScheduleExpression"), after.get("State"), again))
        live_text = s3.get_object(Bucket=LIVE, Key=SCHED_KEY)["Body"].read().decode("utf-8")
        new_text, hows = live_text, []
        for a in RETIMES:
            new_text, how = patch_manifest(new_text, a["name"], a["before"]["expr"], a["after"]["expr"])
            hows.append(how)
        repo = {e["name"]: e["expr"] for e in json.loads((ROOT / SCHED_KEY).read_text(encoding="utf-8"))["rules"]}
        repo_ok = all(repo.get(a["name"]) == a["after"]["expr"] for a in RETIMES)
        if "patched" in hows and all(h in ("patched", "already") for h in hows) and repo_ok:
            s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.json" % stamp, Body=live_text.encode("utf-8"), ServerSideEncryption="AES256")
            s3.put_object(Bucket=LIVE, Key=SCHED_KEY, Body=new_text.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
        declared = {e["name"]: e["expr"] for e in json.loads(s3.get_object(Bucket=LIVE, Key=SCHED_KEY)["Body"].read())["rules"]}
        check(all(h in ("patched", "already") for h in hows) and repo_ok and all(declared.get(a["name"]) == a["after"]["expr"] for a in RETIMES),
              "the declaration (live bucket and repository) names both new times: %s" % hows)

        r.section("3. The bank")
        manifest = maybe(MANIFEST_KEY)
        whole = bool(manifest) and manifest.get("phase") == "STEADY" and manifest.get("version") == "2.0.0" and manifest.get("reports_agree_on_newest")
        say("before: %s" % (json.dumps({k: manifest.get(k) for k in ("phase", "version", "generated_at", "newest_report", "years_missing")}) if manifest else "no manifest - the history has never been banked"))
        if not whole:
            t0 = time.time()
            started_ms = int(t0 * 1000) - 5000
            lam.invoke(FunctionName=BANK, InvocationType="Event", Payload=b"{}")
            say("ONE-OFF RUN of %s started %s (asynchronous; watched through its manifest)" % (BANK, datetime.now(timezone.utc).strftime("%H:%M:%S UTC")))
            while time.time() - t0 < 880:
                time.sleep(20)
                manifest = maybe(MANIFEST_KEY)
                if manifest and (manifest.get("run") or {}).get("at", "") >= now.isoformat(timespec="seconds"):
                    break
            say("the run took about %.0f s; its own report: %s" % (time.time() - t0, json.dumps((manifest or {}).get("run"))[:600]))
            for line in report_lines(BANK, started_ms):
                say("  " + line)
            if manifest and manifest.get("phase") != "STEADY":
                say("not whole after one run (%s years missing): a second one-off run fills what did not answer" % manifest.get("years_missing"))
                mark = datetime.now(timezone.utc).isoformat(timespec="seconds")
                t0 = time.time()
                lam.invoke(FunctionName=BANK, InvocationType="Event", Payload=b"{}")
                while time.time() - t0 < 600:
                    time.sleep(20)
                    manifest = maybe(MANIFEST_KEY)
                    if manifest and (manifest.get("run") or {}).get("at", "") >= mark:
                        break
                say("second run: %s" % json.dumps((manifest or {}).get("run"))[:600])
        else:
            say("the warehouse already holds the whole history: no run")
        manifest = maybe(MANIFEST_KEY) or {}
        reps = manifest.get("reports") or {}
        years = [(rep, y, e) for rep, body in reps.items() for y, e in (body.get("years") or {}).items()]
        heads = 0

        def head(item):
            try:
                return s3.head_object(Bucket=LIVE, Key=item[2]["key"])["ContentLength"] == item[2]["gz_bytes"]
            except Exception:                    # noqa: BLE001
                return False
        with ThreadPoolExecutor(max_workers=16) as pool:
            heads = sum(1 for ok in pool.map(head, years) if ok)
        say("held: %s" % json.dumps({rep: {k: body.get(k) for k in ("years_held", "rows", "first_report", "newest_report", "years_missing")} for rep, body in reps.items()}))
        check(manifest.get("phase") == "STEADY" and manifest.get("reports_agree_on_newest") and len(years) == 83 and heads == 83,
              "the bank is whole: %d year-files, each in the warehouse at the size its manifest says (%d of %d), every year equal to the CFTC's own count (%s), newest report %s" % (
                  len(years), heads, len(years), all(e.get("rows") == e.get("source_count") for _, _, e in years), manifest.get("newest_report")))
        summary = maybe("data/warm/cftc/latest-summary.json") or {}
        check("history" in summary and "datasets" in summary, "the first bank's two files and summary are written as before, the summary now carrying the history's state")

        r.section("4. The desk")
        desk = maybe(DESK_KEY)
        current = bool(desk) and desk.get("version") == "3.0.0" and desk.get("report_date") == manifest.get("newest_report")
        say("before: %s" % (json.dumps({k: desk.get(k) for k in ("version", "report_date", "generated_at")}) if desk else "no desk document"))
        if not current and manifest.get("phase") == "STEADY":
            t0 = time.time()
            started_ms = int(t0 * 1000) - 5000
            mark = datetime.now(timezone.utc).isoformat()
            lam.invoke(FunctionName=SCANNER, InvocationType="Event", Payload=json.dumps({"mode": "audit_refresh"}).encode())
            say("ONE-OFF RUN of %s started %s with {\"mode\": \"audit_refresh\"} (it cannot notify)" % (SCANNER, datetime.now(timezone.utc).strftime("%H:%M:%S UTC")))
            while time.time() - t0 < 400:
                time.sleep(10)
                desk = maybe(DESK_KEY)
                if desk and desk.get("generated_at", "") >= mark:
                    break
            say("the run took about %.0f s" % (time.time() - t0))
            time.sleep(8)
            for line in report_lines(SCANNER, started_ms):
                say("  " + line)
        elif current:
            say("the desk's document is already 3.0.0 on the bank's newest report: no run")

        r.section("5. What is live")
        desk, v2 = maybe(DESK_KEY) or {}, maybe(V2_KEY) or {}
        rows = desk.get("markets") or []
        check(desk.get("schema") == "cot-desk.v1" and desk.get("version") == "3.0.0" and desk.get("report_date") == manifest.get("newest_report"),
              "the desk document: %s %s, report %s (%s days old), built %s" % (desk.get("schema"), desk.get("version"), desk.get("report_date"), desk.get("report_age_days"), (desk.get("generated_at") or "")[:19]))
        core = [m for m in rows if m.get("core")]
        check(len(rows) >= 350 and len(core) == 62 and sum(1 for m in core if m.get("px")) >= 50,
              "%d markets, %d leaders, %d with a banked price, %d with what followed counted" % (len(rows), len(core), sum(1 for m in core if m.get("px")), sum(1 for m in core if m.get("study"))))
        bad = [m["code"] for m in rows for g in (m.get("g") or {}).values() if g["net"] != g["l"] - g["s"]]
        check(not bad, "every net position is its longs less its shorts (%d group readings)" % sum(len(m.get("g") or {}) for m in rows))
        say("summary: %s" % json.dumps(desk.get("summary")))
        bet = desk.get("dollar") or {}
        say("the dollar bet: %s" % (json.dumps({k: (bet.get("spec_now") or {}).get(k) for k in ("date", "usd", "p", "d1")}) if bet.get("available") else "not built"))

        def has(m):
            try:
                return s3.head_object(Bucket=LIVE, Key="data/cot-desk/%s.json" % m["id"])["ContentLength"] > 500
            except Exception:                    # noqa: BLE001
                return False
        with ThreadPoolExecutor(max_workers=16) as pool:
            n_docs = sum(1 for ok in pool.map(has, rows) if ok)
        check(n_docs == len(rows) and rows, "one document per market in the warehouse (%d of %d)" % (n_docs, len(rows)))
        statuses = {}
        for row in v2.get("contracts") or []:
            statuses[row.get("status")] = statuses.get(row.get("status"), 0) + 1
        check(v2.get("schema_version") == "cot-extremes.v2" and v2.get("engine_version") == "3.0.0" and "LOADED" in str(v2.get("source")) and len(v2.get("contracts") or []) >= 30,
              "the v2 publication is written from the warehouse: %s contracts, statuses %s, source: %s" % (len(v2.get("contracts") or []), statuses, v2.get("source")))
        say("v2 ranks are withheld by its own 10-day rule while the newest report is %s days old; they return with the next report" % desk.get("report_age_days") if statuses.get("stale_report") else "v2 ranks are current")
        for url in ("https://justhodl.ai/data/cot-desk.json", "https://justhodl.ai/data/cot-desk/13874A.json"):
            try:
                req = urllib.request.Request(url + "?t=%d" % time.time(), headers={"User-Agent": "Mozilla/5.0 (JustHodl ops 7021)"})
                with urllib.request.urlopen(req, timeout=30) as resp:
                    body = json.loads(resp.read())
                ok = body.get("schema") in ("cot-desk.v1", "cot-market.v1")
                check(ok, "read from outside as the page reads it: %s -> %s" % (url, body.get("schema")))
            except Exception as e:               # noqa: BLE001
                check(False, "read from outside: %s -> %s" % (url, type(e).__name__))
        r.kv(failed_checks=len(fails), report_date=desk.get("report_date"), markets=len(rows))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("LIVE: the bank holds every report by year, the desk is built from it, the schedules follow the CFTC's publication")


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
    else:
        main()
