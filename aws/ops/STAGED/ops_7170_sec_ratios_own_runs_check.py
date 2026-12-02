#!/usr/bin/env python3
"""ops 7170 - justhodl-sec-ratios (the stock ratios from companies' own SEC filings, beside FMP's) running by itself.
READ-ONLY and re-runnable: reads the function's code and configuration, its schedule, its log, its manifest and its
documents; asks no provider; starts nothing, writes nothing.
(ops 7169 was its first light, one run by hand 2026-12-02 16:48 UTC - never re-run.  1.0.1 deployed after it: a busy
answer from the SEC for one index day no longer stops the reading.)

  the schedule   justhodl-sec-ratios-daily, cron(10 7 * * ? *) UTC
  an own run     asks the SEC who filed and fetches their facts, reads the copies changed, works out the ratios, lays
                 150 tickers beside FMP's own; the folder is closed to outsiders (ops 7167)
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import urllib.request
import time
import urllib.error
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7170_sec_ratios_own_runs_check"
REGION, LIVE, FN = "us-east-1", "justhodl-dashboard-live", "justhodl-sec-ratios"
FIRST_LIGHT = datetime(2026, 12, 2, 16, 48, 1, tzinfo=timezone.utc)       # ops 7169, by hand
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

        r.heading("7170 - the ratios bank running by itself, %s (read-only)" % now.isoformat(timespec="minutes"))

        r.section("1. the code and the schedule")
        cfg = lam.get_function_configuration(FunctionName=FN)
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        src = ROOT / "aws/lambdas" / FN / "source"
        modules = ["lambda_function.py", "sr_build.py"]
        same = [m for m in modules if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
        check(len(same) == len(modules) and cfg.get("State") == "Active", "the function holds the repo's %d modules, byte for byte (%s MB, %s s, state %s)" % (
            len(modules), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("State")))
        try:
            s = sched.get_schedule(Name="justhodl-sec-ratios-daily")
            check(s.get("State") == "ENABLED" and s.get("ScheduleExpression") == "cron(10 7 * * ? *)", "the schedule: %s, %s, zone %s, retries %s" % (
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
        for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern='"[sec-ratios]"', PaginationConfig={"MaxItems": 200}):
            said += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), ev["message"].strip()[:700]) for ev in page.get("events") or []]
        runs.sort()
        own = [x for x in runs if x[0] > FIRST_LIGHT + timedelta(minutes=10)]
        say("runs in all: %d (the first light by hand + %d of its own): %s" % (len(runs), len(own), [(t.strftime("%m-%d %H:%M"), secs, mb) for t, secs, mb in runs[-8:]]))
        for t, line in said[-4:]:
            say("   %s %s" % (t.strftime("%m-%d %H:%M"), line))
        due = [d for d in (FIRST_LIGHT.date() + timedelta(days=n) for n in range(1, 40)) if datetime(d.year, d.month, d.day, 7, 10, tzinfo=UTC) + timedelta(minutes=18) < now]
        if not due:
            say("no own run is due yet: the first is %s 07:10 UTC" % (FIRST_LIGHT.date() + timedelta(days=1)).isoformat())
        else:
            days_run = {t.date() for t, _, _ in own if t.hour == 7 and t.minute >= 9}
            check(all(d in days_run for d in due), "an own run at 07:10 UTC on each day due (%d due, missing %s)" % (len(due), [d.isoformat() for d in due if d not in days_run]))
            per_day = {}
            for t, _, _ in own:
                per_day[t.date()] = per_day.get(t.date(), 0) + 1
            check(all(n == 1 for n in per_day.values()), "once a day and no more: %s" % {d.isoformat(): n for d, n in sorted(per_day.items())})
            check(max((secs or 0) for _, secs, _ in own) < 880 and max((mb or 0) for _, _, mb in own) < 2700, "an own run fits the function (900 s, 3,008 MB): longest %s s, most memory %s MB" % (
                max((secs or 0) for _, secs, _ in own), max((mb or 0) for _, _, mb in own)))
        check(not errors, "no time-out, traceback or error line in its log: %s" % errors[:4])

        r.section("3. what it keeps")
        ROOT_KEY = "data/warm/sec-ratios/"
        man = get(ROOT_KEY + "manifest.json")
        took, filings, ratios, beside = man.get("intake") or {}, man.get("filings") or {}, man.get("ratios") or {}, man.get("beside_fmp") or {}
        made = datetime.fromisoformat(str(man.get("generated_at")).replace("Z", "+00:00"))
        say("manifest: version %s, generated %s, prices of %s, %s s, refused %s" % (man.get("version"), man.get("generated_at"), man.get("price_day"), man.get("seconds"), man.get("refused")))
        say("   step 0 (the SEC): %s" % json.dumps(took))
        say("   the copies kept: %s" % json.dumps(filings))
        say("   ratios: %s" % json.dumps(ratios))
        check(not man.get("refused") and (ratios.get("tickers") or 0) > 500, "nothing was refused; ratios for %s tickers (%s with a market value, %s marked old)" % (
            ratios.get("tickers"), ratios.get("with_a_market_value"), ratios.get("figures_marked_old")))
        check((took.get("not_fetched") or 0) <= max(5, 0.05 * ((took.get("new_facts") or 0) + (took.get("unchanged") or 0))) and (filings.get("unreadable") or 0) == 0,
              "the SEC answered: %s filers sent facts, %s unchanged, %s not fetched, %s wait; the index is read through %s; copies unreadable %s" % (
                  took.get("new_facts"), took.get("unchanged"), took.get("not_fetched"), took.get("left_for_the_next_run"), took.get("read_through"), filings.get("unreadable")))
        latest = get(ROOT_KEY + "latest.json.gz")
        rows = latest.get("tickers") or {}
        through = {}
        for row in rows.values():
            k = str(row["basis"]["twelve_months_to"])[:7]
            through[k] = through.get(k, 0) + 1
        say("   latest.json.gz: %d tickers, prices of %s; the twelve months end in %s" % (len(rows), latest.get("price_day"), dict(sorted(through.items())[-6:])))
        check(len(rows) == ratios.get("tickers") and (now.date() - datetime.strptime(str(latest.get("price_day")), "%Y-%m-%d").date()).days <= 5, "the document holds what the manifest says, on prices no older than five days")
        if due:
            check((now - made) < timedelta(hours=26), "the manifest is of the last day (%s)" % man.get("generated_at"))
        days_kept = sorted(o["Key"].rsplit("/", 1)[1][:10] for o in s3.list_objects_v2(Bucket=LIVE, Prefix=ROOT_KEY + "daily/", MaxKeys=1000).get("Contents", []))
        say("   days kept: %d (%s .. %s)" % (len(days_kept), days_kept[0] if days_kept else None, days_kept[-1] if days_kept else None))

        r.section("4. beside FMP's own ratios (the last thirty days of comparisons)")
        score = beside.get("score") or {}
        say("tickers in the score: %s; asked in the last run: %s (%s requests, %s not answered)" % (beside.get("tickers_in_the_score"), beside.get("tickers_asked"), beside.get("fmp_requests"), beside.get("not_answered")))
        for k, v in sorted(score.items(), key=lambda kv: (-kv[1]["within_5"] / max(1, kv[1]["n"]), kv[0])):
            say("   %-30s n %4d: within 2%% %4d, 5%% %4d, 10%% %4d; median %5.1f%% apart" % (k, v["n"], v["within_2"], v["within_5"], v["within_10"], v["median"]))
        core = [k for k in ("priceToEarningsRatioTTM", "priceToSalesRatioTTM", "priceToBookRatioTTM", "returnOnAssetsTTM", "netProfitMarginTTM") if k in score]
        check(len(core) == 5 and (beside.get("tickers_in_the_score") or 0) >= 100 and all(score[k]["within_10"] >= 0.6 * score[k]["n"] for k in core),
              "the core ratios are within 10%% of FMP's on at least six tickers in ten: %s" % {k: "%d/%d" % (score[k]["within_10"], score[k]["n"]) for k in core})
        state = get(ROOT_KEY + "_state.json.gz")
        cmp_ = state.get("beside") or {}
        far = sorted(((abs(c["fields"]["priceToEarningsRatioTTM"][0] / c["fields"]["priceToEarningsRatioTTM"][1] - 1), t) for t, c in cmp_.items() if "priceToEarningsRatioTTM" in c.get("fields", {})), reverse=True)[:12]
        say("   P/E furthest from FMP's (ticker, ours, FMP's, our twelve months end): %s" % [(t, cmp_[t]["fields"]["priceToEarningsRatioTTM"][0], cmp_[t]["fields"]["priceToEarningsRatioTTM"][1],
                                                                                         (rows.get(t) or {}).get("basis", {}).get("twelve_months_to")) for _, t in far])
        say("   copies remembered as read: %d; filers still due from the SEC: %d" % (len(state.get("seen") or {}), len((state.get("intake") or {}).get("due") or {})))

        r.section("5. a stranger")
        for path in ("latest.json.gz", "manifest.json", "fundamentals.json.gz"):
            try:
                with urllib.request.urlopen("https://justhodl-dashboard-live.s3.amazonaws.com/" + ROOT_KEY + path, timeout=20) as resp:
                    got = resp.status
            except urllib.error.HTTPError as e:
                got = e.code
            except Exception as e:                           # noqa: BLE001
                got = type(e).__name__
            check(got == 403, "a stranger asking the bucket for %s is refused (HTTP %s)" % (path, got))
        if fails:
            r.fail("%d finding(s)" % len(fails))
            raise SystemExit(1)
        r.ok("clean")


if __name__ == "__main__":
    main()
