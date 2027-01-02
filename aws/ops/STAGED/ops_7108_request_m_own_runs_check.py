#!/usr/bin/env python3
"""ops 7108 - the five engines of 2026-11-30's second build: their own runs (READ-ONLY, never invokes).

Khalid, 2026-11-30: "Holdings from more issuers ... cover all asset classes ... focus on the dollar flow in and out.
Per-stock mutual-fund ownership from SEC N-PORT. FINRA's dark-pool file. A feed of 13D/13G stakes and insider Form 4s."
Lit on 2026-11-30, each by ONE run by hand (the times are in ENGINES below, read from each first-light report):
  justhodl-dark-pool-weekly   ops 7101   its own run 03:17 UTC daily
  justhodl-stakes-harvest     ops 7102   its own run 10:41 UTC daily
  justhodl-ownership-feed     ops 7105   its own run 21:37 UTC daily
  justhodl-etf-issuers        ops 7106   its own run 11:26 UTC daily
  justhodl-fund-owners        ops 7104   its own run 23:52 UTC daily
This op reads, and changes nothing:
  - the code each function holds against the repo's, its schedule, that a failed run does not retry itself;
  - its log: every run since first light, whether each was on its schedule and alone that day, errors, time, memory;
  - what each wrote: how fresh it is, and that it still says what it should.
It starts no engine. Re-runnable at any time.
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
NAME = "ops_7108_request_m_own_runs_check"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"\b[0-9a-fA-F]{24,}\b"), "[hex]")]
UTC = timezone.utc


def at(*parts):
    return datetime(*parts, tzinfo=UTC)


# hand: when the ONE run by hand ended (its first light); first: the first run of its own that was due after that
ENGINES = [
    {"fn": "justhodl-dark-pool-weekly", "sched": "justhodl-dark-pool-weekly-daily", "cron": "cron(17 3 * * ? *)", "at": (3, 17), "hand": at(2026, 11, 30, 17, 27, 15),
     "first": at(2026, 12, 1, 3, 17), "modules": ("lambda_function.py", "dp_build.py"), "max_s": 860, "max_mb": 2800},
    {"fn": "justhodl-stakes-harvest", "sched": "justhodl-stakes-harvest-daily", "cron": "cron(41 10 * * ? *)", "at": (10, 41), "hand": at(2026, 11, 30, 17, 28, 20),
     "first": at(2026, 12, 1, 10, 41), "modules": ("lambda_function.py", "sk_parse.py"), "max_s": 860, "max_mb": 900},
    {"fn": "justhodl-ownership-feed", "sched": "justhodl-ownership-feed-daily", "cron": "cron(37 21 * * ? *)", "at": (21, 37), "hand": at(2026, 11, 30, 17, 54, 25),
     "first": at(2026, 11, 30, 21, 37), "modules": ("lambda_function.py", "of_build.py"), "max_s": 280, "max_mb": 1400},
    {"fn": "justhodl-etf-issuers", "sched": "justhodl-etf-issuers-daily", "cron": "cron(26 11 * * ? *)", "at": (11, 26), "hand": at(2026, 11, 30, 18, 22, 30),
     "first": at(2026, 12, 1, 11, 26), "modules": ("lambda_function.py", "ei_parse.py"), "max_s": 880, "max_mb": 1400},
    {"fn": "justhodl-fund-owners", "sched": "justhodl-fund-owners-daily", "cron": "cron(52 23 * * ? *)", "at": (23, 52), "hand": at(2026, 11, 30, 18, 13, 50),
     "first": at(2026, 11, 30, 23, 52), "modules": ("lambda_function.py", "fo_build.py"), "max_s": 860, "max_mb": 3900},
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

        def get(key, default=None):
            try:
                body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            except Exception:                        # noqa: BLE001
                return default
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        def age_h(stamp):
            return (now - datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))).total_seconds() / 3600.0

        r.heading("7108 - the second build's engines' own runs, %s (read-only)" % now.isoformat(timespec="minutes"))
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
            start = int((e["hand"] - timedelta(hours=3)).timestamp() * 1000)
            group = "/aws/lambda/" + fn
            runs, errors = [], []
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 300}):
                for ev in page.get("events") or []:
                    m = re.search(r"Duration: ([\d.]+) ms.*Memory Size: (\d+) MB.*Max Memory Used: (\d+) MB", ev["message"])
                    runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), m and round(float(m.group(1)) / 1000, 1), m and int(m.group(3)), m and int(m.group(2))))
            for pat in ('"Task timed out"', '"Traceback"', '"Runtime.OutOfMemory"', '"Runtime exited"', '"[ERROR]"'):
                for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern=pat, PaginationConfig={"MaxItems": 40}):
                    errors += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC).strftime("%m-%d %H:%M"), ev["message"][:200]) for ev in page.get("events") or []]
            runs.sort()
            say("every run since first light (ended, seconds, memory): %s" % [(t.strftime("%m-%d %H:%M:%S"), d, "%s of %s MB" % (mem, size)) for t, d, mem, size in runs])
            first_light = [x for x in runs if x[0] <= e["hand"] + timedelta(minutes=5)]
            check(len(first_light) == 1, "ONE run by hand at first light, disclosed: %s" % [(t.strftime("%m-%d %H:%M:%S"), d) for t, d, _, _ in first_light])
            own = [x for x in runs if x[0] > e["hand"] + timedelta(minutes=5)]
            own_all[fn] = own
            h, mi = e["at"]
            on_time = [x for x in own if 0 <= ((x[0].hour * 60 + x[0].minute) - (h * 60 + mi)) % 1440 <= 16]
            per_day = {}
            for t, _, _, _ in own:
                per_day[t.date().isoformat()] = per_day.get(t.date().isoformat(), 0) + 1
            due = int(((now - timedelta(minutes=16)) - e["first"]).total_seconds() // 86400) + 1 if now > e["first"] + timedelta(minutes=16) else 0
            if due == 0 and not own:
                say("its first own run is due %s UTC: nothing of its own to judge yet (the run by hand ended %s UTC)" % (e["first"].strftime("%Y-%m-%d %H:%M"), e["hand"].strftime("%H:%M:%S")))
            else:
                check(len(own) == len(on_time) == due and all(v == 1 for v in per_day.values()), "since first light: %d runs of its own, all on its schedule at %02d:%02d UTC, one a day (%d were due): %s" % (
                    len(own), h, mi, due, per_day))
                check(all(d is not None and d < e["max_s"] and mem is not None and mem < e["max_mb"] for _, d, mem, _ in own), "its own runs fit: %s" % [(d, mem) for _, d, mem, _ in own])
            check(not errors, "no error, timeout or memory failure in its log: %s" % errors[:4])
            gbs = sum((d or 0) * (size or 0) / 1024.0 for _, d, _, size in runs)
            say("all its runs so far: %.0f GB-seconds, about $%.4f of Lambda time; a run a day at the last run's size is about $%.2f a month" % (
                gbs, gbs * 0.0000166667, 30 * 0.0000166667 * (sum((d or 0) * (size or 0) / 1024.0 for _, d, _, size in runs[-1:]) or 0)))

        # ------------------------------------------------------------------------------------------ what they wrote
        def fresh(doc, fn, hours=26):
            """A document is less than a day old once its engine has had a run of its own."""
            stamp = (doc or {}).get("generated_at")
            return bool(stamp) and (age_h(stamp) < hours or not own_all.get(fn))

        r.section("Dark pools: FINRA's weekly file")
        dp = get("data/dark-pool-weekly.json") or {}
        src = dp.get("source") or {}
        say("generated %s; as of %s; stocks %s; weekly files kept %s, asked in the last run %s, unanswered %s" % (
            dp.get("generated_at"), json.dumps(dp.get("as_of")), dp.get("stocks"), src.get("weekly_files_kept"), src.get("weekly_files_asked_now"), src.get("weekly_files_unanswered")))
        check(fresh(dp, "justhodl-dark-pool-weekly") and (dp.get("stocks") or 0) >= 10000 and (src.get("weekly_files_kept") or 0) >= 400 and not src.get("weekly_files_unanswered"),
              "the dark-pool document is fresh: %s stocks, %s weekly files kept" % (dp.get("stocks"), src.get("weekly_files_kept")))
        nv = get("data/dark-pool-weekly/t/NVDA.json") or {}
        check(len(nv.get("series") or []) >= 40, "NVDA's own page carries its weeks (%d)" % len(nv.get("series") or []))

        r.section("Stakes: the Schedule 13D / 13G bank")
        sk = get("data/warm/stakes-harvest/manifest.json") or {}
        say("generated %s; through %s; %s filings on file, %s read in the last run, %s left; errors %s" % (sk.get("generated_at"), sk.get("through"), sk.get("filings"), sk.get("read_now"), sk.get("left"), sk.get("errors")))
        check(fresh(sk, "justhodl-stakes-harvest") and (sk.get("filings") or 0) >= 14179 and not sk.get("left"), "the stakes bank is whole: %s filings, %s left to read" % (sk.get("filings"), sk.get("left")))

        r.section("Stakes and insiders: the feed")
        of = get("data/ownership-feed.json") or {}
        n = of.get("counts") or {}
        say("generated %s; as of %s; window %s; counts %s" % (of.get("generated_at"), json.dumps(of.get("as_of")), json.dumps(of.get("window")), json.dumps(n)))
        check(fresh(of, "justhodl-ownership-feed") and (n.get("stake_filings") or 0) >= 1500 and (n.get("insider_buys") or 0) + (n.get("insider_sells") or 0) >= 500,
              "the feed is fresh: %s stake filings, %s insider trades in its window" % (n.get("stake_filings"), (n.get("insider_buys") or 0) + (n.get("insider_sells") or 0)))
        ins_stamp = (get("data/insider-trades-full.json") or {}).get("generated_at")
        say("the insider engine's own document was written %s (%.1f h ago): the feed is as fresh as it" % (ins_stamp, age_h(ins_stamp) if ins_stamp else -1))

        r.section("More issuers: their own holdings files")
        ei = get("data/warm/etf-issuers/manifest.json") or {}
        on = ei.get("on_file") or {}
        for name, rep in sorted((ei.get("sources") or {}).items()):
            say("%-12s %s" % (name, json.dumps(rep)))
        ok_sources = [k for k, v in (ei.get("sources") or {}).items() if v.get("status") == "ok"]
        say("on file: %s funds, %s; worth $%.1fbn; by what a line is %s; newest day %s" % (on.get("funds"), json.dumps(on.get("by_issuer")), (on.get("worth_usd") or 0) / 1e9,
                                                                                      json.dumps({k: round(v / 1e9, 1) for k, v in (on.get("by_what_a_line_is_usd") or {}).items()}), on.get("newest_day")))
        check(fresh(ei, "justhodl-etf-issuers") and len(ok_sources) >= 8 and (on.get("funds") or 0) >= 700, "the issuers bank is fresh: %d issuers read, %s funds on file" % (len(ok_sources), on.get("funds")))
        keys = [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/warm/etf-issuers/holdings/") for o in page.get("Contents", [])]
        check(len(keys) == on.get("funds"), "funds' holdings in the warehouse: %d objects for %s funds" % (len(keys), on.get("funds")))
        uni = get("data/etf-universe.json") or {}
        cls = ((uni.get("lookthrough") or {}).get("classes")) or []
        say("the universe (version %s, generated %s) reads them: every asset class %s" % (uni.get("version"), uni.get("generated_at"), [(c.get("name"), round((c.get("val") or 0) / 1e9, 1)) for c in cls]))
        check(len(cls) >= 6, "the universe's look-through carries every asset class (%d classes)" % len(cls))

        r.section("Registered funds: N-PORT")
        fo = get("data/fund-owners.json") or {}
        sec = get("data/warm/sec-datasets/manifest.json") or {}
        files = (((sec.get("sets") or {}).get("nport") or {}).get("files") or {})
        nport = [name for _q, name in sorted((tuple(int(x) for x in m.groups()), name) for name in files for m in [re.match(r"^(\d{4})q([1-4])_nport\.zip$", name.lower())] if m and "#" not in name)]
        tot = fo.get("totals") or {}
        say("generated %s; period %s; totals %s; the SEC bank's newest N-PORT archives %s" % (fo.get("generated_at"), json.dumps(fo.get("period")), json.dumps(tot), nport[-2:]))
        state = get("data/warm/fund-owners/_state/state.json.gz") or {}
        say("its state: archives %s, updated %s, %d documents' marks" % (state.get("archives"), state.get("updated_at"), len(state.get("hashes") or {})))
        newest = (fo.get("period") or {}).get("newest")
        check((tot.get("funds") or 0) >= 9000 and (not nport or newest == nport[-1]),
              "the fund document is built from the newest archive on file (%s; the bank's newest %s): %s funds, %s stocks" % (newest, nport[-1:] or None, tot.get("funds"), tot.get("stocks")))
        say("version %s; largest inflows against assets: %s" % (fo.get("version"), [(str(x.get("name"))[:34], x.get("flow_pct")) for x in (fo.get("funds_in_pct") or [])[:5]]))
        if fo.get("version") == "1.0.0":
            say("version 1.0.0 is what first light published: a fund that began the quarter with almost nothing reads thousands of percent on that one board; 1.0.1 rebuilds it at the engine's own 23:52 UTC run")
        else:
            # a flow is held against the fund's assets now or before the money moved, whichever is larger. An outflow
            # cannot pass -100%. An inflow can pass +100% in one case only: the fund is worth less now than the money
            # it took in (ops 7126: 2X single-stock daily funds that lost it; 32 rows of 100 on 2026-11-30).
            def base_of(x):
                return max(x.get("net") or 0.0, (x.get("net") or 0.0) - (x.get("flow") or 0.0))
            both_boards = (fo.get("funds_in_pct") or []) + (fo.get("funds_out_pct") or [])
            off = [x.get("name") for x in both_boards if base_of(x) > 0 and abs((x.get("flow_pct") or 0) - 100.0 * (x.get("flow") or 0) / base_of(x)) > 0.02]
            over = [x for x in fo.get("funds_in_pct") or [] if (x.get("flow_pct") or 0) > 100.0]
            check(not off and all((x.get("flow_pct") or 0) >= -100.0 for x in fo.get("funds_out_pct") or []) and all((x.get("flow") or 0) > (x.get("net") or 0) for x in over)
                  and max([x.get("flow_pct") or 0 for x in fo.get("funds_in_pct") or []] or [0]) < 1000.0,
                  "a flow is held against assets now or before it, whichever is larger: no outflow beyond -100%%, no inflow in the thousands of percent; %d inflows above 100%% are funds worth less now than the money they took in (largest %s)" % (
                      len(over), [(str(x.get("name"))[:30], x.get("flow_pct")) for x in over[:2]]))
        ap = get("data/fund-owners/t/AAPL.json") or {}
        check(len(ap.get("holders") or []) >= 50, "Apple's own page: %s funds hold it" % ((ap.get("summary") or {}).get("funds")))

        r.kv(failed_checks=len(fails), engines=len(ENGINES), own_runs=json.dumps({k: len(v) for k, v in own_all.items()}))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
