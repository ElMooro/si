#!/usr/bin/env python3
"""ops 7064 - the three engines the world maps added: their own runs (READ-ONLY, never invokes).

Khalid, 2026-11-29: "add it to all these".  Three small engines were born that day, each run once by hand at first light:
  justhodl-capital-inflows-countries  23:41 UTC daily   data/capital-inflows-countries.json   (hand run 19:42:38 UTC)
  justhodl-trade-map                  13:10 UTC daily   data/trade-map.json                   (hand run 20:36:29 UTC)
  justhodl-world-data                 04:40 UTC daily   data/world-data/index.json            (hand run 21:04:33 UTC)
For each this op reads, and changes nothing:
  - the code the function holds against the repo's, its schedule, that a failed run does not retry itself;
  - its log: every run since first light, whether each was on its schedule and alone that day, errors, time and memory,
    and what each run said it did;
  - the document it keeps, against the documents or banks it is cut from.
It starts no engine.  Re-runnable at any time; before an engine's first own run it says so and fails nothing for it.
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
NAME = "ops_7064_map_engines_own_runs_check"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
UTC = timezone.utc
ENGINES = [
    {"fn": "justhodl-capital-inflows-countries", "sched": "justhodl-capital-inflows-countries-daily", "cron": "cron(41 23 * * ? *)", "at": (23, 41), "hand": datetime(2026, 11, 29, 19, 42, 45, tzinfo=UTC),
     "first": datetime(2026, 11, 29, 23, 41, tzinfo=UTC), "modules": ("lambda_function.py", "cc_build.py", "cc_places.py"), "max_s": 120, "max_mb": 800},
    {"fn": "justhodl-trade-map", "sched": "justhodl-trade-map-daily", "cron": "cron(10 13 * * ? *)", "at": (13, 10), "hand": datetime(2026, 11, 29, 20, 36, 35, tzinfo=UTC),
     "first": datetime(2026, 11, 30, 13, 10, tzinfo=UTC), "modules": ("lambda_function.py", "tm_build.py"), "max_s": 60, "max_mb": 450},
    {"fn": "justhodl-world-data", "sched": "justhodl-world-data-daily", "cron": "cron(40 4 * * ? *)", "at": (4, 40), "hand": datetime(2026, 11, 29, 21, 11, 40, tzinfo=UTC),
     "first": datetime(2026, 11, 30, 4, 40, tzinfo=UTC), "modules": ("lambda_function.py", "wd_build.py"), "max_s": 700, "max_mb": 2600},
]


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

        r.heading("7064 - the map engines' own runs, %s (read-only)" % now.isoformat(timespec="minutes"))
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
            for pat in ('"DONE"', '"UNCHANGED"'):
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

            if fn == "justhodl-capital-inflows-countries":
                doc, research = get("data/capital-inflows-countries.json"), get("data/capital-inflows.json")
                ev = research["sources"]["native_archive"]["evidence"]
                check(doc["checks"]["grand_total_matches_research"] is True and doc["source"]["sha256"] == ev["sha256"] and not doc["unmapped"],
                      "its document (%s, for %s) is of the Treasury file the research engine keeps now, and its grand total is that engine's (%s)" % (doc["generated_at"], doc["as_of"], doc["checks"]["grand_total_here"]))
            elif fn == "justhodl-trade-map":
                doc = get("data/trade-map.json")
                pw, pc = get("data/portwatch.json"), get("data/port-cargo.json")
                between = (11 * 60 + 15) <= now.hour * 60 + now.minute < (13 * 60 + 25)
                same_src = doc["sources"]["cargo"]["generated_at"] == pc.get("generated_at") and doc["sources"]["calls"]["generated_at"] == pw.get("generated_at")
                c = doc["counts"]
                if between and not same_src:
                    say("the two source engines have run today and this one has not yet (13:10 UTC): its document is still yesterday's cut, as it should be at this hour")
                else:
                    check(same_src, "its document (%s) is cut from the two documents as they stand now (port-cargo %s, PortWatch %s)" % (doc["generated_at"], str(pc.get("generated_at"))[:16], str(pw.get("generated_at"))[:16]))
                check(c["ports"] >= 1500 and c["chokepoints_placed"] == c["chokepoints"] >= 20, "%d ports, %d countries, %d of %d chokepoints placed; cargo to %s" % (c["ports"], c["countries"], c["chokepoints_placed"], c["chokepoints"], doc["as_of"]["cargo"]))
            else:
                idx = get("data/world-data/index.json")
                bank = get("data/warm/worldbank-full/_state/state.json")["have"]
                ledger = get("data/world-data/_state/converted.json.gz")
                waiting = [k for k, v in bank.items() if (ledger["wb"].get(k) or {}).get("sha") != v.get("sha")]
                c = idx["counts"]
                head = s3.head_object(Bucket=LIVE, Key="data/warm/imf-full/src/WEO.xml.gz")
                say("the index (%s): %s; the IMF file the bank keeps is of %s, the ledger's etag %s" % (idx["generated_at"], json.dumps(c), head["LastModified"].isoformat(timespec="minutes"), "matches" if head["ETag"].strip('"') == ledger.get("imf_etag") else "differs"))
                late = bool(waiting) and (now.hour * 60 + now.minute) < (4 * 60 + 55) and (now.hour * 60 + now.minute) >= (3 * 60 + 15)
                if late:
                    say("%d indicators changed in the bank's 03:20 UTC run and wait for this engine's 04:40 UTC run, as they should at this hour" % len(waiting))
                else:
                    check(not waiting, "%d indicators whose file the bank changed are waiting to be converted (%s)" % (len(waiting), waiting[:5]))
                check(c["wb"] + c["wb_without_a_figure"] + c["wb_unreadable"] + c["wb_left"] == c["wb_in_bank"] and c["imf"] >= 40, "every indicator of the bank is accounted for: %d with a document, %d without a figure for any economy, %d that did not open, %d waiting, of %d" % (
                    c["wb"], c["wb_without_a_figure"], c["wb_unreadable"], c["wb_left"], c["wb_in_bank"]))
        r.kv(failed_checks=len(fails), **{e["fn"].replace("justhodl-", "").replace("-", "_") + "_own_runs": len(own_all.get(e["fn"]) or []) for e in ENGINES})
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("the three engines are as they should be; nothing was started or changed")


if __name__ == "__main__":
    main()
