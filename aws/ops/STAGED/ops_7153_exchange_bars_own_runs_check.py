#!/usr/bin/env python3
"""ops 7153 - justhodl-exchange-bars (coins and crosses from FMP, the stand-in's bank for them) running by itself.
READ-ONLY and re-runnable: reads the function's code and configuration, its schedule, its log and its manifest;
starts nothing, writes nothing.  (ops 7138 was its first light, one run by hand 2026-12-02 00:24 UTC - never re-run.)

  the schedule   justhodl-exchange-bars-daily, cron(20 0 * * ? *) UTC
  an own run     adds the day that just finished to each symbol it keeps; a symbol the price bank keeps fresh is left to it
  1.1.0          (deployed 2026-12-02) every coin of Massive's own day files is kept, and the whole-market coin file of a
                 day is built beside Massive's own - in its place only once Massive has missed two days running
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7153_exchange_bars_own_runs_check"
REGION, LIVE, FN = "us-east-1", "justhodl-dashboard-live", "justhodl-exchange-bars"
FIRST_LIGHT = datetime(2026, 12, 2, 0, 24, 47, tzinfo=timezone.utc)      # ops 7138, by hand
UTC = timezone.utc
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3, lam, logs, sched = (boto3.client(x, region_name=REGION) for x in ("s3", "lambda", "logs", "scheduler"))
    now, fails = datetime.now(UTC), []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        r.heading("7153 - the coin and cross bank running by itself, %s (read-only)" % now.isoformat(timespec="minutes"))

        r.section("1. the code and the schedule")
        cfg = lam.get_function_configuration(FunctionName=FN)
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        src = ROOT / "aws/lambdas" / FN / "source"
        modules = ["lambda_function.py", "xb_build.py"]
        same = [m for m in modules if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
        check(len(same) == len(modules) and cfg.get("State") == "Active", "the function holds the repo's %d modules, byte for byte (%s MB, %s s, state %s)" % (
            len(modules), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("State")))
        try:
            s = sched.get_schedule(Name="justhodl-exchange-bars-daily")
            check(s.get("State") == "ENABLED" and s.get("ScheduleExpression") == "cron(20 0 * * ? *)", "the schedule: %s, %s, zone %s, retries %s" % (
                s.get("State"), s.get("ScheduleExpression"), s.get("ScheduleExpressionTimezone"), ((s.get("Target") or {}).get("RetryPolicy") or {}).get("MaximumRetryAttempts")))
        except Exception as e:                               # noqa: BLE001
            check(False, "the schedule could not be read: %s" % type(e).__name__)

        r.section("2. its runs since the first light")
        group, start = "/aws/lambda/" + FN, int((FIRST_LIGHT - timedelta(minutes=2)).timestamp() * 1000)
        runs, errors, said = [], [], []
        for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 200}):
            for ev in page.get("events") or []:
                m = re.search(r"Duration: ([\d.]+) ms.*Max Memory Used: (\d+) MB", ev["message"])
                runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), m and round(float(m.group(1)) / 1000, 1), m and int(m.group(2))))
        for pat in ('"Task timed out"', '"Traceback"', '"Runtime.OutOfMemory"', '"[ERROR]"'):
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern=pat, PaginationConfig={"MaxItems": 30}):
                errors += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC).strftime("%m-%d %H:%M"), ev["message"][:200]) for ev in page.get("events") or []]
        for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern='"[exchange-bars]"', PaginationConfig={"MaxItems": 200}):
            said += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), ev["message"].strip()[:700]) for ev in page.get("events") or []]
        runs.sort()
        own = [x for x in runs if x[0] > FIRST_LIGHT + timedelta(minutes=10)]
        say("runs in all: %d (the first light by hand + %d of its own): %s" % (len(runs), len(own), [(t.strftime("%m-%d %H:%M"), secs, mb) for t, secs, mb in runs[-8:]]))
        for t, line in said[-4:]:
            say("   %s %s" % (t.strftime("%m-%d %H:%M"), line))
        due = [d for d in (FIRST_LIGHT.date() + timedelta(days=n) for n in range(1, 40)) if datetime(d.year, d.month, d.day, 0, 20, tzinfo=UTC) + timedelta(minutes=10) < now]
        if not due:
            say("no own run is due yet: the first is %s 00:20 UTC" % (FIRST_LIGHT.date() + timedelta(days=1)).isoformat())
        else:
            days_run = {t.date() for t, _, _ in own if (t.hour, t.minute) >= (0, 19) and t.hour == 0}
            check(all(d in days_run for d in due), "an own run at 00:20 UTC on each day due (%d due, missing %s)" % (len(due), [d.isoformat() for d in due if d not in days_run]))
            per_day = {}
            for t, _, _ in own:
                per_day[t.date()] = per_day.get(t.date(), 0) + 1
            check(all(n == 1 for n in per_day.values()), "once a day and no more: %s" % {d.isoformat(): n for d, n in sorted(per_day.items())})
            check(max((secs or 0) for _, secs, _ in own) < 560 and max((mb or 0) for _, _, mb in own) < 480, "an own run ends inside its time and memory (600 s, 512 MB): longest %s s, most memory %s MB" % (
                max((secs or 0) for _, secs, _ in own), max((mb or 0) for _, _, mb in own)))
        check(not errors, "no time-out, traceback or error line in its log: %s" % errors[:4])

        r.section("3. what it keeps")
        man = get("data/warm/exchange-bars/manifest.json")
        syms = man.get("symbols") or {}
        made = datetime.fromisoformat(str(man.get("generated_at")).replace("Z", "+00:00"))
        say("manifest: version %s, generated %s, source %s, last run %s" % (man.get("version"), man.get("generated_at"), man.get("source"), man.get("last_run")))
        yesterday = (now - timedelta(days=1)).date().isoformat()
        kept = {k: v for k, v in syms.items() if "newest" in v}
        left = {k: v.get("left_to_the_price_bank") for k, v in syms.items() if v.get("left_to_the_price_bank")}
        trouble = {k: (v.get("refused") or v.get("not_read") or v.get("waiting")) for k, v in syms.items() if v.get("refused") or v.get("not_read") or v.get("waiting")}
        say("kept here: %s" % {k: (v.get("newest"), v.get("days"), "+%s" % v.get("added")) for k, v in sorted(kept.items())})
        say("left to the price bank (it keeps them fresh): %s" % left)
        check(not trouble, "no symbol was refused, unread or left waiting: %s" % trouble)
        if due:
            check((now - made) < timedelta(hours=26), "the manifest is of the last day (%s)" % man.get("generated_at"))
            behind = {k: v.get("newest") for k, v in kept.items() if str(v.get("newest")) < (made - timedelta(days=2)).date().isoformat()}
            # 2026-12-03: FMP stopped quoting a few small coins long ago (CLOUDUSD, MAGICUSD, NANOUSD, COWUSD, DSHUSD): their histories are
            # kept as they are and the stand-in does not answer from a series that stopped.  A symbol a few days behind is the fault to see.
            # the engine asks every symbol again each run with six days of overlap: one with nothing new for over a week stopped at FMP
            stopped = {k: v for k, v in behind.items() if str(v) < (made - timedelta(days=8)).date().isoformat()}
            late = {k: v for k, v in behind.items() if k not in stopped}
            say("FMP stopped quoting %d of the %d symbols kept (their newest day is over a week old): %s" % (len(stopped), len(kept), stopped))
            check(not late and len(stopped) <= max(3, 0.03 * len(kept)), "every symbol FMP still quotes reaches the day before its run, or the one before that: behind %s" % late)
            stale_left = {k: d for k, d in left.items() if str(d) < (made - timedelta(days=4)).date().isoformat()}
            check(not stale_left, "a symbol left to the price bank is fresh there: stale %s" % stale_left)
        for sym in sorted(kept)[:3]:
            doc = get("data/warm/exchange-bars/%s.json.gz" % sym)
            rows = doc if isinstance(doc, list) else []
            dates = [x.get("date") for x in rows]
            say("   %s: %d days, %s .. %s; newest row %s" % (sym, len(rows), dates[-1] if dates else None, dates[0] if dates else None,
                                                             {k: rows[0].get(k) for k in ("date", "open", "high", "low", "close", "volume")} if rows else None))
            check(dates == sorted(set(dates), reverse=True) and (not dates or dates[0] <= yesterday), "%s: newest first, no day twice, no day still running" % sym)
        r.section("4. the coin market (1.1.0)")
        market = man.get("coin_market") or {}
        day = market.get("day_file") or {}
        none = sorted(k for k, v in syms.items() if v.get("no_history_since"))
        slips = {k: v["starts_after_a_unit_slip"] for k, v in syms.items() if v.get("starts_after_a_unit_slip")}
        say("manifest: %s coins of Massive's files %s; kept here %d, left to the price bank %d, FMP has no history of %d %s; first fills cut at a unit slip: %s" % (
            market.get("coins"), (market.get("read_from") or [])[-2:], len(kept), len(left), len(none), none[:30], slips))
        say("the day file: %s" % json.dumps(day)[:900])
        shelf_days = [o["Key"] for o in s3.list_objects_v2(Bucket=LIVE, Prefix="data/warm/massive-standin/grouped-crypto/", MaxKeys=50).get("Contents", [])]
        built_days = sorted(o["Key"].rsplit("/", 1)[1][:10] for o in s3.list_objects_v2(Bucket=LIVE, Prefix="data/warm/massive-standin/_built/grouped-crypto/", MaxKeys=1000).get("Contents", []))
        massive_newest = max((o["Key"].rsplit("/", 1)[1][:10] for o in s3.list_objects_v2(Bucket=LIVE, Prefix="data/warm/polygon-bank/grouped-crypto/%s/" % now.year, MaxKeys=1000).get("Contents", [])), default=None)
        say("built beside Massive's: %s; in Massive's place: %s; Massive's own newest day file: %s" % (built_days[-6:], shelf_days[-6:], massive_newest))
        if man.get("version") not in ("1.1.0", "1.2.0") or not market:
            say("the manifest is still of 1.0.0: the first own run of 1.1.0 is the next 00:20 UTC")
        else:
            bm = day.get("beside_massive") or {}
            check((market.get("coins") or 0) >= 250 and len(kept) + len(left) >= 250, "the market kept: %s coins asked, %d with a history" % (market.get("coins"), len(kept) + len(left)))
            # the whole market of 308 coins (2026-12-03): the close within 1% on 275 - the small coins' venues part by more
            check(bool(day.get("built_beside_massive")) and bm.get("on_both", 0) >= 200 and bm.get("close_within_1_percent", 0) >= 0.85 * bm.get("on_both", 1),
                  "a day file was built beside Massive's (%s): %s coins on both, the close within 1%% on %s; FMP's dollars traded %s times Massive's (median)" % (
                      day.get("built_beside_massive"), bm.get("on_both"), bm.get("close_within_1_percent"), bm.get("dollars_traded_over_massives_median")))
            if man.get("version") == "1.2.0":
                ratio = bm.get("dollars_traded_over_massives_median")
                say("the coin volume factors (1.2.0): %s" % json.dumps(market.get("volume_scale"))[:500])
                check(ratio is not None and 0.5 <= ratio <= 2.0, "with the coin's factor the built day file's dollars traded sit at %s times Massive's (27.65 before the factor)" % ratio)
            frozen = (day.get("massive_file_missing_days_running") or 0) >= 2
            check(bool(shelf_days) == frozen and bool(day.get("written_in_massives_place")) == frozen,
                  "the built file stands in Massive's place only once Massive has missed two days (missing now: %s days; in its place: %d files)" % (day.get("massive_file_missing_days_running"), len(shelf_days)))
            if built_days:
                key = "data/warm/massive-standin/_built/grouped-crypto/%s/%s.json.gz" % (built_days[-1][:4], built_days[-1])
                doc = get(key)
                rows = doc.get("results") or []
                check(len(rows) >= 200 and all(x["T"].startswith("X:") and x["T"].endswith("USD") and x.get("c") for x in rows), "%s: %d coins, each X:<coin>USD with a close; e.g. %s" % (key.rsplit("/", 1)[1], len(rows), rows[:1]))
                try:
                    with urllib.request.urlopen("https://%s.s3.amazonaws.com/%s" % (LIVE, key), timeout=20) as resp:
                        code = resp.status
                except urllib.error.HTTPError as e:
                    code = e.code
                except Exception as e:                       # noqa: BLE001
                    code = type(e).__name__
                check(code == 403, "a stranger asking the bucket for that file by name is refused (HTTP %s)" % code)
        if fails:
            r.fail("%d finding(s)" % len(fails))
            raise SystemExit(1)
        r.ok("clean")


if __name__ == "__main__":
    main()
