#!/usr/bin/env python3
"""ops 7071 - justhodl-us-eod, the US end-of-day stand-in for Massive's whole-market file: its own runs
(READ-ONLY, never invokes).

Khalid, 2026-11-29: "substitute the data i get from massive with free data source ( as much as you can) bcs they are
about to cancel my account".  The engine was lit on 2026-11-30 by ops 7070 (one run by hand, 01:20:44 UTC) and runs
at 02:44 UTC daily.  This op reads, and changes nothing:
  - the code the function holds against the repo's, its schedule, that a failed run does not retry itself;
  - its log: every run since first light, whether each was on its schedule and alone that day, errors, time, memory;
  - its manifest: every session it keeps, how each compares with Massive's own file, which ones it stands in for;
  - Massive's folder: whether the newest sessions are Massive's own or stand-ins, and whether Massive still writes.
It starts no engine.  Re-runnable at any time.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7071_us_eod_own_runs_check"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
UTC = timezone.utc
ENGINES = [
    {"fn": "justhodl-us-eod", "sched": "justhodl-us-eod-daily", "cron": "cron(44 2 * * ? *)", "at": (2, 44), "hand": datetime(2026, 11, 30, 1, 23, 0, tzinfo=UTC),
     "first": datetime(2026, 11, 30, 2, 44, tzinfo=UTC), "modules": ("lambda_function.py", "ue_build.py"), "max_s": 280, "max_mb": 900},
]
MANIFEST, OWN, MASSIVE = "data/warm/us-eod/manifest.json", "data/warm/us-eod/grouped/%s/%s.json.gz", "data/warm/polygon-full/grouped/"


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    scheduler = boto3.client("scheduler", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    now = datetime.now(UTC)
    fails = []
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        r.heading("7071 - the US end-of-day stand-in's own runs, %s (read-only)" % now.isoformat(timespec="minutes"))
        own_all = {}
        for e in ENGINES:
            fn = e["fn"]
            r.section(fn)
            cfg = lam.get_function_configuration(FunctionName=fn)
            with urllib.request.urlopen(lam.get_function(FunctionName=fn)["Code"]["Location"], timeout=60) as resp:
                zf = zipfile.ZipFile(io.BytesIO(resp.read()))
            src = ROOT / "aws/lambdas" / fn / "source"
            same = [m for m in e["modules"] if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
            check(len(same) == len(e["modules"]) and cfg.get("State") == "Active", "the function holds the repo's %d modules, byte for byte (code changed %s, %s MB, %s s)" % (
                len(e["modules"]), str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
            g = scheduler.get_schedule(Name=e["sched"], GroupName="default")
            try:
                attempts = lam.get_function_event_invoke_config(FunctionName=fn).get("MaximumRetryAttempts")
            except Exception:                        # noqa: BLE001
                attempts = None
            check(g.get("ScheduleExpression") == e["cron"] and g.get("State") == "ENABLED" and attempts == 0,
                  "%s: %s %s tz %s; a failed run is retried %s times by Lambda" % (e["sched"], g.get("ScheduleExpression"), g.get("State"), g.get("ScheduleExpressionTimezone"), attempts))
            start = int((e["hand"] - timedelta(hours=2)).timestamp() * 1000)
            group = "/aws/lambda/" + fn
            runs, errors, said = [], [], []
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 300}):
                for ev in page.get("events") or []:
                    m = re.search(r"Duration: ([\d.]+) ms.*Memory Size: (\d+) MB.*Max Memory Used: (\d+) MB", ev["message"])
                    runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), m and round(float(m.group(1)) / 1000, 1), m and int(m.group(3)), m and int(m.group(2))))
            for pat in ('"Task timed out"', '"Traceback"', '"Runtime.OutOfMemory"', '"nothing is published"', '"[ERROR]"'):
                for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern=pat, PaginationConfig={"MaxItems": 40}):
                    errors += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC).strftime("%m-%d %H:%M"), ev["message"][:200]) for ev in page.get("events") or []]
            for pat in ('"[us-eod]"',):
                for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern=pat, PaginationConfig={"MaxItems": 60}):
                    said += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), ev["message"].strip()[:420]) for ev in page.get("events") or []]
            runs.sort()
            said.sort()
            say("every run since first light (ended, seconds, memory): %s" % [(t.strftime("%m-%d %H:%M:%S"), d, "%s of %s MB" % (mem, size)) for t, d, mem, size in runs])
            own = [x for x in runs if x[0] > e["hand"] + timedelta(minutes=5)]
            own_all[fn] = own
            h, mi = e["at"]
            on_time = [x for x in own if 0 <= ((x[0].hour * 60 + x[0].minute) - (h * 60 + mi)) % 1440 <= 14]
            per_day = {}
            for t, _, _, _ in own:
                per_day[t.date().isoformat()] = per_day.get(t.date().isoformat(), 0) + 1
            due = int(((now - timedelta(minutes=14)) - e["first"]).total_seconds() // 86400) + 1 if now > e["first"] + timedelta(minutes=14) else 0
            if due == 0 and not own:
                say("its first own run is due %s UTC: nothing of its own to judge yet (the run by hand ended %s UTC)" % (e["first"].strftime("%Y-%m-%d %H:%M"), e["hand"].strftime("%H:%M:%S")))
            else:
                check(len(own) == len(on_time) == due and all(v == 1 for v in per_day.values()), "since first light: %d runs of its own, all on its schedule at %02d:%02d UTC, one a day (%d were due): %s" % (len(own), h, mi, due, per_day))
                check(all(d is not None and d < e["max_s"] and mem is not None and mem < e["max_mb"] for _, d, mem, _ in own), "its own runs fit: %s" % [(d, mem) for _, d, mem, _ in own])
                for t, line in said:
                    if t > e["hand"] + timedelta(minutes=5):
                        say("%s it said: %s" % (t.strftime("%m-%d %H:%M"), line))
            check(not errors, "no error, timeout or memory failure in its log: %s" % errors[:4])
            gbs = sum((d or 0) * (size or 0) / 1024.0 for _, d, _, size in runs)
            say("all its runs so far: %.0f GB-seconds, about $%.4f of Lambda time" % (gbs, gbs * 0.0000166667))

            man = get(MANIFEST)
            sess = man.get("sessions") or {}
            say("the manifest: version %s, generated %s, newest session %s, stands in for %s, no session %s, last run %s" % (
                man.get("version"), man.get("generated_at"), man.get("newest_session"), man.get("stands_in_for"), sorted(man.get("no_session") or {}), man.get("last_run")))
            for ds in sorted(sess, reverse=True)[:6]:
                c, v = sess[ds].get("compared") or {}, sess[ds]
                if v.get("stands_in"):
                    say("%s: STANDS IN for Massive's file since %s: %s names (asked by name %s, answered %s: %s)" % (ds, v["stands_in"], v.get("names"), v.get("asked_by_name"), v.get("answered_by_name"), v.get("by_name")))
                else:
                    check(c.get("names_pct", 0) >= 97.0 and c.get("dollars_pct", 0) >= 99.5 and c.get("close_within_0_1_pct", 0) >= 97.5 and c.get("same_stamp") is True,
                          "%s: %s names; %s of Massive's %s tickers (%.2f%% of names, %.3f%% of dollars); close within 0.1%% on %.2f%%; volume ratio %s; asked by name %s, answered %s: %s" % (
                              ds, v.get("names"), c.get("both"), c.get("theirs"), c.get("names_pct", 0), c.get("dollars_pct", 0), c.get("close_within_0_1_pct", 0), c.get("volume_ratio_median"),
                              v.get("asked_by_name"), v.get("answered_by_name"), v.get("by_name")))
            # Massive's folder: the newest sessions, whose they are
            newest, theirs_last = [], None
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=MASSIVE + "%d/" % now.year):
                newest += [(o["Key"], o["LastModified"]) for o in page.get("Contents") or []]
            newest = sorted(newest)[-6:]
            whose = []
            for key, when in newest:
                meta = s3.head_object(Bucket=LIVE, Key=key).get("Metadata") or {}
                ds = key.split("/")[-1][:10]
                whose.append((ds, "stand-in" if meta.get("stand-in") else "Massive's own", when.strftime("%m-%d %H:%M")))
                if not meta.get("stand-in"):
                    theirs_last = ds
            say("Massive's folder, newest sessions (session, whose, written): %s" % whose)
            stood = sorted(d for d, w, _t in whose if w == "stand-in")
            check(sorted(man.get("stands_in_for") or [])[-len(stood):] == stood if stood else True, "every stand-in in Massive's folder is one the manifest names: %s" % stood)
            due_days = []
            day = (now - timedelta(hours=26)).date()
            while len(due_days) < 3:
                if day.weekday() < 5 and day.isoformat() not in (man.get("no_session") or {}):
                    due_days.append(day.isoformat())
                day -= timedelta(days=1)
            held = {d for d, _w, _t in whose}
            check(all(d in held for d in due_days), "the warehouse holds a whole-market file for each of the last three sessions due (%s), Massive's own or a stand-in" % due_days)
            if stood:
                say("MASSIVE HAS STOPPED WRITING or was late: the last session of its own is %s; the stand-in carries %s" % (theirs_last, stood))
            else:
                say("Massive still writes its own file every session (newest %s): the stand-in is kept beside it and replaces nothing" % theirs_last)
        r.kv(failed_checks=len(fails), own_runs=len(own_all.get("justhodl-us-eod") or []), stands_in_for=len(man.get("stands_in_for") or []), newest=man.get("newest_session") or "")
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("the stand-in is as it should be; nothing was started or changed")


if __name__ == "__main__":
    main()
