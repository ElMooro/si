#!/usr/bin/env python3
"""ops 7158 - justhodl-actions-index (a listed ticker's dividends and splits for the stand-in) running by itself.
READ-ONLY and re-runnable: reads the function's code and configuration, its schedule, its log, its manifest and a few
documents; asks Massive two small questions to lay beside them; starts nothing, writes nothing.
(ops 7156 was its first light, one run by hand 2026-12-02 13:59 UTC - never re-run.)

  the schedule   justhodl-actions-index-daily, cron(40 3 * * ? *) UTC
  an own run     reads the banks' months, writes only a document that changed; the folder is closed to outsiders (ops 7157)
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
NAME = "ops_7158_actions_index_own_runs_check"
REGION, LIVE, FN = "us-east-1", "justhodl-dashboard-live", "justhodl-actions-index"
FIRST_LIGHT = datetime(2026, 12, 2, 13, 59, 35, tzinfo=timezone.utc)      # ops 7156, by hand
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

        r.heading("7158 - the dividends and splits index running by itself, %s (read-only)" % now.isoformat(timespec="minutes"))

        r.section("1. the code and the schedule")
        cfg = lam.get_function_configuration(FunctionName=FN)
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        src = ROOT / "aws/lambdas" / FN / "source"
        modules = ["lambda_function.py", "ai_build.py"]
        same = [m for m in modules if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
        check(len(same) == len(modules) and cfg.get("State") == "Active", "the function holds the repo's %d modules, byte for byte (%s MB, %s s, state %s)" % (
            len(modules), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("State")))
        try:
            s = sched.get_schedule(Name="justhodl-actions-index-daily")
            check(s.get("State") == "ENABLED" and s.get("ScheduleExpression") == "cron(40 3 * * ? *)", "the schedule: %s, %s, zone %s, retries %s" % (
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
        for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern='"[actions-index]"', PaginationConfig={"MaxItems": 200}):
            said += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), ev["message"].strip()[:700]) for ev in page.get("events") or []]
        runs.sort()
        own = [x for x in runs if x[0] > FIRST_LIGHT + timedelta(minutes=10)]
        say("runs in all: %d (the first light by hand + %d of its own): %s" % (len(runs), len(own), [(t.strftime("%m-%d %H:%M"), secs, mb) for t, secs, mb in runs[-8:]]))
        for t, line in said[-4:]:
            say("   %s %s" % (t.strftime("%m-%d %H:%M"), line))
        due = [d for d in (FIRST_LIGHT.date() + timedelta(days=n) for n in range(1, 40)) if datetime(d.year, d.month, d.day, 3, 40, tzinfo=UTC) + timedelta(minutes=10) < now]
        if not due:
            say("no own run is due yet: the first is %s 03:40 UTC" % (FIRST_LIGHT.date() + timedelta(days=1)).isoformat())
        else:
            days_run = {t.date() for t, _, _ in own if t.hour == 3 and t.minute >= 39}
            check(all(d in days_run for d in due), "an own run at 03:40 UTC on each day due (%d due, missing %s)" % (len(due), [d.isoformat() for d in due if d not in days_run]))
            per_day = {}
            for t, _, _ in own:
                per_day[t.date()] = per_day.get(t.date(), 0) + 1
            check(all(n == 1 for n in per_day.values()), "once a day and no more: %s" % {d.isoformat(): n for d, n in sorted(per_day.items())})
            check(max((secs or 0) for _, secs, _ in own) < 300 and max((mb or 0) for _, _, mb in own) < 1300, "an own run fits the function (600 s, 1,536 MB): longest %s s, most memory %s MB" % (
                max((secs or 0) for _, secs, _ in own), max((mb or 0) for _, _, mb in own)))
        check(not errors, "no time-out, traceback or error line in its log: %s" % errors[:4])

        r.section("3. what it keeps")
        man = get("data/warm/massive-standin/_index/actions-manifest.json")
        sets = man.get("sets") or {}
        made = datetime.fromisoformat(str(man.get("generated_at")).replace("Z", "+00:00"))
        say("manifest: version %s, generated %s, listed %s, %s s" % (man.get("version"), man.get("generated_at"), man.get("listed"), man.get("seconds")))
        for what, a in sets.items():
            say("   %s: %s" % (what, json.dumps(a)))
        check(not any((sets.get(w) or {}).get("refused") for w in ("dividends", "splits")) and (man.get("listed") or 0) > 12000, "neither set was refused; %s listings" % man.get("listed"))
        if due:
            check((now - made) < timedelta(hours=26), "the manifest is of the last day (%s)" % man.get("generated_at"))
            check(all(0 <= ((sets.get(w) or {}).get("written") or 0) < 3000 for w in ("dividends", "splits")), "an own run writes only what changed: dividends %s, splits %s documents" % (
                (sets.get("dividends") or {}).get("written"), (sets.get("splits") or {}).get("written")))
        frozen = (sets.get("dividends") or {}).get("frozen")
        say("the Polygon bank is %s (last written %s); rows added from FMP: dividends %s, splits %s" % (
            "FROZEN - Massive has stopped feeding it" if frozen else "fed", (sets.get("dividends") or {}).get("bank_last_written"),
            (sets.get("dividends") or {}).get("rows_from_fmp"), (sets.get("splits") or {}).get("rows_from_fmp")))

        r.section("4. the stand-in reading the shelf from inside, Massive beside it, and a stranger")
        import boto3 as _b
        import massive_standin as MS
        key = _b.client("ssm", region_name=REGION).get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        for url in ("https://api.polygon.io/v3/reference/dividends?ticker=KO&limit=1000", "https://api.polygon.io/v3/reference/splits?ticker=NVDA&limit=1000"):
            raw = MS.stand_in(url + "&apiKey=CHECK", now)
            ours = json.loads(raw) if raw else None
            time.sleep(0.6)
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
                    live, err = json.loads(resp.read()), None
            except urllib.error.HTTPError as e:
                live, err = None, "HTTP %s" % e.code
            except Exception as e:                           # noqa: BLE001
                live, err = None, type(e).__name__
            field = "execution_date" if "/splits" in url else "ex_dividend_date"
            a = sorted(str((x.get(field), x.get("cash_amount", x.get("split_to")))) for x in (ours or {}).get("results") or [])
            b = sorted(str((x.get(field), x.get("cash_amount", x.get("split_to")))) for x in (live or {}).get("results") or [])
            if err:
                check(ours is not None and len(a) > 0, "%s: the stand-in gives %d rows from the shelf; Massive did not answer the comparison (%s)" % (url.split("?")[0].rsplit("/", 1)[1], len(a), err))
            else:
                check(ours is not None and len(set(a) ^ set(b)) <= 1, "%s: the stand-in gives %d rows from the shelf, Massive now %d; rows apart %d (one declared since the run is expected); %s" % (
                    url.split("?")[0].rsplit("/", 1)[1], len(a), len(b), len(set(a) ^ set(b)), (ours or {}).get("stand_in")))
        for path in ("data/warm/massive-standin/dividends/KO.json.gz", "data/warm/massive-standin/_index/actions-manifest.json", "data/warm/exchange-bars/BTCUSD.json.gz"):
            try:
                with urllib.request.urlopen("https://justhodl-dashboard-live.s3.amazonaws.com/" + path, timeout=20) as resp:
                    got = resp.status
            except urllib.error.HTTPError as e:
                got = e.code
            except Exception as e:                           # noqa: BLE001
                got = type(e).__name__
            check(got == 403, "a stranger asking the bucket for %s is refused (HTTP %s)" % (path.split("/", 2)[2], got))
        if fails:
            r.fail("%d finding(s)" % len(fails))
            raise SystemExit(1)
        r.ok("clean")


if __name__ == "__main__":
    main()
