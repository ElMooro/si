"""ops 7026 - APPLY: the five COT changes go live (Khalid, 2026-11-28: "do you best judgement"). Re-runnable.

What this changes, in order, each step only if it is not already so:
  1. Nothing, until every one of the six functions is found running the committed code (their deployed packages are
     opened and compared with the repository, file for file). A deploy that has not landed stops the op here.
  2. The bank: ONE-OFF RUN of justhodl-cftc-full-datasets, so the three combined reports and the index of markets
     are in the warehouse before any reader looks for them (a second run only if the first did not finish).
  3. Five schedules, through scripts/cadence_apply (drift check against the expected "before", the rule or schedule
     saved to the private bucket, read-back), and their five entries in the live declaration
     config/schedule-manifest.json (previous copy to the private bucket). Every one is daily, after the bank's 21:40,
     on a minute that fewer than four other triggers share:
       cftc-cot-weekly-update (the positioning agent)      06:48 daily      -> 21:57 daily
       crypto-cot-sched                                      21:00 daily      -> 21:59 daily
       cot-feed-daily                                        11:45 daily      -> 22:04 daily
       justhodl-cot-tracker-weekly                           Fridays 22:01    -> 22:06 daily
       justhodl-cftc-deep-view-sched                         Fri, Sat 21:00   -> 22:12 daily
  4. ONE-OFF RUN of the positioning agent with {"refresh": true}: its cache is rebuilt from the bank (its rule never
     rebuilt it: it sent no path, and the agent answered with its list of endpoints).
  5. ONE-OFF RUN of justhodl-cot-extremes-scanner with {"mode": "audit_refresh"} (it cannot notify): the desk and
     the first publication carry 3.1.0 tonight rather than tomorrow evening.
The COT tracker, the COT feed, the crypto COT engine and the deep view are NOT invoked: their first runs on the bank
are their own, this evening from 21:59 UTC (ops 7028 reads them).
  6. Read-only: what is live.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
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
NAME = "ops_7026_cot_five_changes_go_live"
REGION, ACCOUNT = "us-east-1", "857687956942"
LIVE, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
BANK, SCANNER, AGENT = "justhodl-cftc-full-datasets", "justhodl-cot-extremes-scanner", "cftc-futures-positioning-agent"
TRACKER, FEED, CRYPTO, DEEP = "justhodl-cot-tracker", "justhodl-cot-feed", "justhodl-crypto-cot", "justhodl-cftc-deep-view"
MANIFEST_KEY, MARKETS_KEY = "data/warm/cftc/history/manifest.json", "data/warm/cftc/history/markets.json"
DESK_KEY, V2_KEY, SCHED_KEY, CACHE_KEY = "data/cot-desk.json", "cot/extremes/current.json", "config/schedule-manifest.json", "data/cftc-all-cache.json"
# function -> (file in its package, text it must carry, other files its package must hold)
DEPLOYED = {
    BANK: ("cftc_bank.py", 'VERSION = "2.1.0"', ()),
    SCANNER: ("lambda_function.py", 'VERSION = "3.1.0"', ("cot_calendar.py",)),
    AGENT: ("lambda_function.py", "from cftc_bank_read import Bank", ("cftc_bank_read.py",)),
    TRACKER: ("lambda_function.py", "from cftc_bank_read import Bank", ("cftc_bank_read.py", "cot_universe.py")),
    FEED: ("lambda_function.py", 'MARKER = "cot-feed v2.0 bank"', ("cftc_bank_read.py",)),
    CRYPTO: ("lambda_function.py", '"version": "1.1"', ("cftc_bank_read.py",)),
}
RETIMES = [
    {"kind": "rule", "op": "retime", "name": "cftc-cot-weekly-update", "fn": AGENT,
     "before": {"expr": "cron(48 6 * * ? *)", "state": "ENABLED"}, "after": {"expr": "cron(57 21 * * ? *)", "state": "ENABLED"}},
    {"kind": "sched", "op": "retime", "name": "crypto-cot-sched", "group": "default", "fn": CRYPTO,
     "before": {"expr": "cron(0 21 * * ? *)", "state": "ENABLED"}, "after": {"expr": "cron(59 21 * * ? *)", "state": "ENABLED"}},
    {"kind": "sched", "op": "retime", "name": "cot-feed-daily", "group": "default", "fn": FEED,
     "before": {"expr": "cron(45 11 * * ? *)", "state": "ENABLED"}, "after": {"expr": "cron(4 22 * * ? *)", "state": "ENABLED"}},
    {"kind": "rule", "op": "retime", "name": "justhodl-cot-tracker-weekly", "fn": TRACKER,
     "before": {"expr": "cron(1 22 ? * FRI *)", "state": "ENABLED"}, "after": {"expr": "cron(6 22 * * ? *)", "state": "ENABLED"}},
    {"kind": "rule", "op": "retime", "name": "justhodl-cftc-deep-view-sched", "fn": DEEP,
     "before": {"expr": "cron(0 21 ? * FRI,SAT *)", "state": "ENABLED"}, "after": {"expr": "cron(12 22 * * ? *)", "state": "ENABLED"}},
]
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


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
    lam = boto3.client("lambda", region_name=REGION, config=Config(read_timeout=180, retries={"max_attempts": 1}))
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
        r.heading("7026 - the five COT changes go live, %s" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------ 1
        r.section("1. The deployed code")
        deployed = {}
        for fn, (member, want, others) in DEPLOYED.items():
            try:
                info = lam.get_function(FunctionName=fn)
                cfg = info["Configuration"]
                with urllib.request.urlopen(info["Code"]["Location"], timeout=90) as resp:
                    names = zipfile.ZipFile(io.BytesIO(resp.read()))
                listed = set(names.namelist())
                has = member in listed and want in names.read(member).decode("utf-8", "replace") and all(o in listed for o in others)
                same = has and all(names.read(p.name) == p.read_bytes() for p in (ROOT / "aws" / "lambdas" / fn / "source").glob("*.py") if p.name in listed)
                shared = "cftc_bank_read.py" not in others or names.read("cftc_bank_read.py") == (ROOT / "aws" / "shared" / "cftc_bank_read.py").read_bytes()
                deployed[fn] = has and same and shared
                say("%s: %s MB / %s s, modified %s; carries its mark and %s: %s; every source file equals the repository's: %s" % (
                    fn, cfg["MemorySize"], cfg["Timeout"], cfg["LastModified"][:19], list(others) or "nothing else needed", has, same and shared))
            except Exception as e:               # noqa: BLE001
                deployed[fn] = False
                say("%s: not read (%s)" % (fn, type(e).__name__))
        if not check(all(deployed.values()), "all six functions run the committed code: %s" % {k: v for k, v in deployed.items()}):
            r.fail("the deploy has not landed - nothing was changed. Dispatch deploy-lambdas.yml for the held-back commits, then run this again")
            raise SystemExit(1)

        # ------------------------------------------------------------------ 2
        r.section("2. The bank: the combined reports and the index of markets")
        manifest = maybe(MANIFEST_KEY) or {}

        def whole(m):
            return (m.get("version") == "2.1.0" and m.get("phase") == "STEADY" and m.get("reports_agree_on_newest") and len(m.get("reports") or {}) == 6
                    and (m.get("markets_index") or {}).get("years_pending") == 0 and (m.get("markets_index") or {}).get("years_indexed"))
        say("before: %s" % json.dumps({k: manifest.get(k) for k in ("version", "phase", "generated_at", "newest_report", "years_missing", "markets_index")}))
        runs = 0
        while not whole(manifest) and runs < 2:
            runs += 1
            mark = datetime.now(timezone.utc).isoformat(timespec="seconds")
            t0 = time.time()
            started_ms = int(t0 * 1000) - 5000
            lam.invoke(FunctionName=BANK, InvocationType="Event", Payload=b"{}")
            say("ONE-OFF RUN %d of %s started %s (asynchronous; watched through its manifest)" % (runs, BANK, datetime.now(timezone.utc).strftime("%H:%M:%S UTC")))
            while time.time() - t0 < 890:
                time.sleep(20)
                manifest = maybe(MANIFEST_KEY) or {}
                if (manifest.get("run") or {}).get("at", "") >= mark:
                    break
            say("   about %.0f s; its own report: %s" % (time.time() - t0, json.dumps(manifest.get("run"))[:500]))
            time.sleep(6)
            for line in report_lines(BANK, started_ms):
                say("   " + line)
        if not runs:
            say("the bank already holds six reports and a whole index: no run")
        reps = manifest.get("reports") or {}
        years = [(rep, y, e) for rep, body in reps.items() for y, e in (body.get("years") or {}).items()]

        def head(item):
            try:
                return s3.head_object(Bucket=LIVE, Key=item[2]["key"])["ContentLength"] == item[2]["gz_bytes"]
            except Exception:                    # noqa: BLE001
                return False
        with ThreadPoolExecutor(max_workers=16) as pool:
            heads = sum(1 for ok in pool.map(head, years) if ok)
        index = maybe(MARKETS_KEY) or {}
        say("held: %s" % json.dumps({rep: {k: body.get(k) for k in ("years_held", "rows", "first_report", "newest_report")} for rep, body in reps.items()}))
        bank_ok = check(bool(whole(manifest)) and heads == len(years) == 157 and all(e.get("rows") == e.get("source_count") for _, _, e in years),
                        "the bank is whole: six reports, %d year-files each in the warehouse at the size its manifest says (%d), every year equal to the CFTC's own count, newest report %s, %.1f MB gzipped" % (
                            len(years), heads, manifest.get("newest_report"), sum(e.get("gz_bytes") or 0 for _, _, e in years) / 1e6))
        check(index.get("schema") == "cftc-markets.v1" and (index.get("reports") or {}).get("legacy", {}).get("132741", [None, None, None])[2] == "2023-06-13",
              "the index of markets is in the warehouse: %s markets by report; it knows three-month Eurodollars last reported on 2023-06-13" % {k: len(v) for k, v in (index.get("reports") or {}).items()})
        if not bank_ok:
            r.fail("the bank is not whole - the schedules and the readers are left as they are. Run this again")
            raise SystemExit(1)

        # ------------------------------------------------------------------ 3
        r.section("3. Five schedules, after the bank")
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        store = ca.Store(s3, PRIVATE, "backups/cot-readers-2026-11-29/%s" % stamp)

        def state(a):
            if a["kind"] == "rule":
                live = events.describe_rule(Name=a["name"])
                return live.get("ScheduleExpression"), live.get("State"), [ca.fn_name(t.get("Arn")) for t in events.list_targets_by_rule(Rule=a["name"]).get("Targets") or []]
            live = scheduler.get_schedule(Name=a["name"], GroupName=a["group"])
            return live.get("ScheduleExpression"), live.get("State"), [ca.fn_name((live.get("Target") or {}).get("Arn"))]
        for a in RETIMES:
            expr, st, fns = state(a)
            say("%s before: %s | %s | targets %s" % (a["name"], expr, st, fns))
            if fns != [a["fn"]]:
                check(False, "%s targets %s, not %s alone - left alone" % (a["name"], fns, a["fn"]))
                continue
            res = ca.apply_actions([{k: v for k, v in a.items() if k != "fn"}], events, scheduler, store, dry_run=False, log=lambda *_: None)
            status = res[0]["status"] if res else "none"
            expr, st, fns = state(a)
            check(status in ("applied", "already") and expr == a["after"]["expr"] and st == "ENABLED" and fns == [a["fn"]], "%s: %s -> now %s | %s | targets %s" % (a["name"], status, expr, st, fns))
        live_text = s3.get_object(Bucket=LIVE, Key=SCHED_KEY)["Body"].read().decode("utf-8")
        new_text, hows = live_text, []
        for a in RETIMES:
            new_text, how = patch_manifest(new_text, a["name"], a["before"]["expr"], a["after"]["expr"])
            hows.append(how)
        repo_doc = json.loads((ROOT / SCHED_KEY).read_text(encoding="utf-8"))
        repo = {e["name"]: e["expr"] for sec in ("rules", "schedules") for e in repo_doc[sec]}
        repo_ok = all(repo.get(a["name"]) == a["after"]["expr"] for a in RETIMES)
        if "patched" in hows and all(h in ("patched", "already") for h in hows) and repo_ok:
            s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.json" % stamp, Body=live_text.encode("utf-8"), ServerSideEncryption="AES256")
            s3.put_object(Bucket=LIVE, Key=SCHED_KEY, Body=new_text.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
        declared_doc = json.loads(s3.get_object(Bucket=LIVE, Key=SCHED_KEY)["Body"].read())
        declared = {e["name"]: e["expr"] for sec in ("rules", "schedules") for e in declared_doc[sec]}
        check(all(h in ("patched", "already") for h in hows) and repo_ok and all(declared.get(a["name"]) == a["after"]["expr"] for a in RETIMES),
              "the declaration (live bucket and repository) names the five new times: %s" % hows)

        # ------------------------------------------------------------------ 4
        r.section("4. The positioning agent's cache, from the bank")
        cache = maybe(CACHE_KEY) or {}
        say("before: cached_at %s, %s contracts, read from: %s" % (cache.get("cached_at"), cache.get("contracts"), cache.get("read_from") or "the CFTC's API"))
        if not cache.get("read_from"):
            t0 = time.time()
            started_ms = int(t0 * 1000) - 5000
            out = lam.invoke(FunctionName=AGENT, InvocationType="RequestResponse", Payload=json.dumps({"refresh": True}).encode())
            body = json.loads(out["Payload"].read() or b"{}")
            say("ONE-OFF RUN of %s with {\"refresh\": true}: %.1f s; it answered %s" % (AGENT, time.time() - t0, str(body.get("body"))[:300]))
            time.sleep(6)
            for line in report_lines(AGENT, started_ms, n=1):
                say("   " + line)
            cache = maybe(CACHE_KEY) or {}
        else:
            say("the cache is already built from the bank: no run")
        data = cache.get("data") or {}
        newest = sorted({(v.get("current") or {}).get("report_date") for v in data.values()})
        check(cache.get("read_from") and len(data) == 29 and newest == [manifest.get("newest_report")],
              "the agent's cache holds 29 contracts read from the bank, every one on the report of %s (cached %s)" % (newest, cache.get("cached_at")))

        # ------------------------------------------------------------------ 5
        r.section("5. The COT desk engine 3.1.0")
        desk = maybe(DESK_KEY) or {}
        say("before: %s" % json.dumps({k: desk.get(k) for k in ("version", "report_date", "generated_at")}))
        if desk.get("version") != "3.1.0":
            t0 = time.time()
            started_ms = int(t0 * 1000) - 5000
            mark = datetime.now(timezone.utc).isoformat()
            lam.invoke(FunctionName=SCANNER, InvocationType="Event", Payload=json.dumps({"mode": "audit_refresh"}).encode())
            say("ONE-OFF RUN of %s started %s with {\"mode\": \"audit_refresh\"} (it cannot notify)" % (SCANNER, datetime.now(timezone.utc).strftime("%H:%M:%S UTC")))
            while time.time() - t0 < 400:
                time.sleep(10)
                desk = maybe(DESK_KEY) or {}
                if desk.get("generated_at", "") >= mark:
                    break
            say("   about %.0f s" % (time.time() - t0))
            time.sleep(8)
            for line in report_lines(SCANNER, started_ms):
                say("   " + line)
        else:
            say("the desk's document is already 3.1.0: no run")

        # ------------------------------------------------------------------ 6
        r.section("6. What is live")
        desk, v2 = maybe(DESK_KEY) or {}, maybe(V2_KEY) or {}
        leaders = [m for m in desk.get("markets") or [] if m.get("core")]
        nxt = desk.get("next_report") or {}
        check(desk.get("version") == "3.1.0" and desk.get("report_date") == manifest.get("newest_report") and len(leaders) == 62 and all(m.get("px") for m in leaders),
              "the desk: version %s on the report of %s, %d markets, %d leaders, every leader with a price; built %s" % (
                  desk.get("version"), desk.get("report_date"), len(desk.get("markets") or []), len(leaders), desk.get("generated_at")))
        stand = sorted(m["t"] for m in leaders if (m.get("px") or {}).get("stand"))
        check(stand == ["MFS", "MME", "SR1", "SR3", "TN", "UB", "ZW"] and not [m["t"] for m in leaders if (m.get("px") or {}).get("stand") and (m.get("usd") or {}).get("basis") == "price on the report date"],
              "seven leaders are priced by a named stand-in (%s), and none of them has a dollar figure taken from it" % ", ".join(stand))
        say("   next report: positions of %s, due %s%s; this one is current for %s days" % (nxt.get("positions_of"), nxt.get("due"), " (moved by %s)" % ", ".join(nxt["moved_by"]) if nxt.get("moved_by") else "", nxt.get("current_for_days")))
        rows = v2.get("contracts") or []
        by = {}
        for row in rows:
            by[row.get("status")] = by.get(row.get("status"), 0) + 1
        age = (now.date() - date.fromisoformat(desk["report_date"])).days if desk.get("report_date") else None
        limit = nxt.get("current_for_days") or 10
        ranked_now = by.get("ok", 0) >= 30
        check(v2.get("engine_version") == "3.1.0" and ranked_now == (age is not None and age <= limit) and all(row.get("next_report_due") for row in rows if row.get("report_date")),
              "the first publication: %s; the report is %s days old and current for %s, so its ranks are %s; every row names when the next report is due; notification %s" % (
                  by, age, limit, "published" if ranked_now else "withheld", v2.get("notification_status")))
        say("   extremes in it: %s; clusters: %s" % ([(row["contract"], row["percentile"], row["extreme"]) for row in rows if row.get("extreme")], [(a["category"], a["direction"], a["contracts"]) for a in v2.get("cluster_alerts") or []]))
        marked = 0
        for m in leaders:
            for study in (m.get("study") or {}).values():
                marked += sum(1 for side in ("high", "low") for h in study[side]["after"].values() if h.get("jump"))
        say("   what followed: %d leaders counted; %d of their horizon figures hold a window with a roll or a dislocation, marked" % (sum(1 for m in leaders if m.get("study")), marked))
        for fn, key in ((TRACKER, "screener/cot-latest.json"), (FEED, "data/cot-feed.json"), (CRYPTO, "data/crypto-cot.json"), (DEEP, "data/cftc-deep-view.json")):
            try:
                h = s3.head_object(Bucket=LIVE, Key=key)
                say("   %s: not invoked; %s was last written %s - its own run on the bank is tomorrow evening" % (fn, key, h["LastModified"].strftime("%Y-%m-%d %H:%M UTC")))
            except Exception as e:               # noqa: BLE001
                say("   %s: %s not read (%s)" % (fn, key, type(e).__name__))
        r.kv(failed_checks=len(fails), report_date=desk.get("report_date"), bank_runs=runs)
        if fails:
            r.fail("%d checks failed" % len(fails))
        else:
            r.ok("LIVE: the bank holds six reports and an index of markets; five schedules follow it; the agent's cache and the COT desk are built from it")


if __name__ == "__main__":
    main()
