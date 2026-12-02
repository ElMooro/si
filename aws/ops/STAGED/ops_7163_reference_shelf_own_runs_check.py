#!/usr/bin/env python3
"""ops 7163 - justhodl-reference-shelf (the list of listings and every ticker's details for the stand-in) running by itself.
READ-ONLY and re-runnable: reads the function's code and configuration, its schedule, its log, its manifest and a few
documents; asks Massive three small questions to lay beside them; starts nothing, writes nothing.
(ops 7162 was its first light, one run by hand 2026-12-02 15:35 UTC - never re-run.)

  the schedule   justhodl-reference-shelf-daily, cron(20 4 * * ? *) UTC
  an own run     reads the bucket only; writes the list, and only a details document that changed or is getting old;
                 the folder is closed to outsiders (ops 7157)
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
NAME = "ops_7163_reference_shelf_own_runs_check"
REGION, LIVE, FN = "us-east-1", "justhodl-dashboard-live", "justhodl-reference-shelf"
FIRST_LIGHT = datetime(2026, 12, 2, 15, 35, 31, tzinfo=timezone.utc)      # ops 7162, by hand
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

        r.heading("7163 - the list and details shelf running by itself, %s (read-only)" % now.isoformat(timespec="minutes"))

        r.section("1. the code and the schedule")
        cfg = lam.get_function_configuration(FunctionName=FN)
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        src = ROOT / "aws/lambdas" / FN / "source"
        modules = ["lambda_function.py", "rs_build.py"]
        same = [m for m in modules if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
        check(len(same) == len(modules) and cfg.get("State") == "Active", "the function holds the repo's %d modules, byte for byte (%s MB, %s s, state %s)" % (
            len(modules), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("State")))
        try:
            s = sched.get_schedule(Name="justhodl-reference-shelf-daily")
            check(s.get("State") == "ENABLED" and s.get("ScheduleExpression") == "cron(20 4 * * ? *)", "the schedule: %s, %s, zone %s, retries %s" % (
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
        for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern='"[reference-shelf]"', PaginationConfig={"MaxItems": 200}):
            said += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), ev["message"].strip()[:700]) for ev in page.get("events") or []]
        runs.sort()
        own = [x for x in runs if x[0] > FIRST_LIGHT + timedelta(minutes=10)]
        say("runs in all: %d (the first light by hand + %d of its own): %s" % (len(runs), len(own), [(t.strftime("%m-%d %H:%M"), secs, mb) for t, secs, mb in runs[-8:]]))
        for t, line in said[-4:]:
            say("   %s %s" % (t.strftime("%m-%d %H:%M"), line))
        due = [d for d in (FIRST_LIGHT.date() + timedelta(days=n) for n in range(1, 40)) if datetime(d.year, d.month, d.day, 4, 20, tzinfo=UTC) + timedelta(minutes=10) < now]
        if not due:
            say("no own run is due yet: the first is %s 04:20 UTC" % (FIRST_LIGHT.date() + timedelta(days=1)).isoformat())
        else:
            days_run = {t.date() for t, _, _ in own if t.hour == 4 and t.minute >= 19}
            check(all(d in days_run for d in due), "an own run at 04:20 UTC on each day due (%d due, missing %s)" % (len(due), [d.isoformat() for d in due if d not in days_run]))
            per_day = {}
            for t, _, _ in own:
                per_day[t.date()] = per_day.get(t.date(), 0) + 1
            check(all(n == 1 for n in per_day.values()), "once a day and no more: %s" % {d.isoformat(): n for d, n in sorted(per_day.items())})
            check(max((secs or 0) for _, secs, _ in own) < 600 and max((mb or 0) for _, _, mb in own) < 1500, "an own run fits the function (900 s, 2,048 MB): longest %s s, most memory %s MB" % (
                max((secs or 0) for _, secs, _ in own), max((mb or 0) for _, _, mb in own)))
        check(not errors, "no time-out, traceback or error line in its log: %s" % errors[:4])

        r.section("3. what it keeps")
        man = get("data/warm/massive-standin/_index/reference-manifest.json")
        lst, det = man.get("list") or {}, man.get("details") or {}
        made = datetime.fromisoformat(str(man.get("generated_at")).replace("Z", "+00:00"))
        say("manifest: version %s, generated %s, %s s, not written %s" % (man.get("version"), man.get("generated_at"), man.get("seconds"), man.get("not_written")))
        say("   the list: %s" % json.dumps({k: v for k, v in lst.items() if k not in ("new_e_g", "gone_e_g")}))
        say("   details: %s" % json.dumps(det)[:1400])
        check(man.get("not_written") == [] and (lst.get("rows") or 0) > 12000 and lst.get("written") is True, "nothing was refused; the list holds %s tickers, from %s" % (lst.get("rows"), lst.get("from")))
        if lst.get("frozen"):
            say("MASSIVE HAS STOPPED FEEDING THE BANK'S LIST (last written %s): the directory keeps the list - %s new listings, %s gone; e.g. new %s, gone %s" % (
                lst.get("massive_list_written"), lst.get("new_from_the_directory"), lst.get("gone"), lst.get("new_e_g"), lst.get("gone_e_g")))
        cmp_ = lst.get("beside_the_directory") or {}
        say("   the directory beside Massive's list: on both %s, only Massive %s, only the directory %s; the name rule gives Massive's type on %s; the exchange on %s" % (
            cmp_.get("on_both"), cmp_.get("only_massive"), cmp_.get("only_directory"), cmp_.get("type_rule_agrees"), cmp_.get("exchange_agrees")))
        say("   counts carried from a filing or the ledger, beside Massive's own when it next read the ticker: %s" % json.dumps(det.get("beside_massive_when_it_next_read_the_ticker")))
        if due:
            check((now - made) < timedelta(hours=26), "the manifest is of the last day (%s)" % man.get("generated_at"))
            check(0 <= (det.get("written") or 0) < 9000, "an own run writes only a document that changed or is getting old: %s of %s" % (det.get("written"), det.get("tickers")))
        listing = s3.head_object(Bucket=LIVE, Key="data/warm/massive-standin/tickers-stocks-active/latest.json.gz")
        check((now - listing["LastModified"]) < timedelta(hours=26 if due else 48), "the list on the shelf was written %s (the stand-in refuses one older than 45 days)" % listing["LastModified"].isoformat(timespec="minutes"))
        state = get("data/warm/massive-standin/_index/reference-state.json.gz")
        ages = sorted((now.date() - datetime.strptime(v[1], "%Y-%m-%d").date()).days for v in (state.get("prints") or {}).values())
        check(bool(ages) and ages[-1] <= 31, "every details document was written within %s days (the oldest; the stand-in refuses one older than 45): median %s" % (ages[-1] if ages else None, ages[len(ages) // 2] if ages else None))
        say("   share counts kept for %d tickers, by source %s; held now %d" % (len(state.get("shares") or {}), dict(__import__("collections").Counter(v.get("s") for v in (state.get("shares") or {}).values())),
                                                                              sum(1 for v in (state.get("shares") or {}).values() if v.get("held"))))

        r.section("4. the stand-in reading the shelf from inside, Massive beside it, and a stranger")
        import boto3 as _b
        import massive_standin as MS
        key = _b.client("ssm", region_name=REGION).get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]

        def massive(url):
            time.sleep(0.6)
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
                    return json.loads(resp.read()), None
            except urllib.error.HTTPError as e:
                return None, "HTTP %s" % e.code
            except Exception as e:                           # noqa: BLE001
                return None, type(e).__name__
        for t in ("AAPL", "SPY"):
            raw = MS.stand_in("https://api.polygon.io/v3/reference/tickers/%s?apiKey=CHECK" % t, now)
            ours = (json.loads(raw) if raw else {}) or {}
            live, err = massive("https://api.polygon.io/v3/reference/tickers/%s" % t)
            a, b = ours.get("results") or {}, (live or {}).get("results") or {}
            near = all(abs(a[k] / b[k] - 1) <= 0.05 for k in ("weighted_shares_outstanding", "share_class_shares_outstanding") if a.get(k) and b.get(k))
            apart = {k: "%.2f%%" % (abs(a[k] / b[k] - 1) * 100) for k in ("weighted_shares_outstanding", "share_class_shares_outstanding", "market_cap") if a.get(k) and b.get(k)}
            check(bool(a) and (ours.get("stand_in") or {}).get("source") == "shelf ticker-details" and not any(k in a for k in ("cik", "composite_figi", "share_class_figi")) and (err is not None or (a.get("name") == b.get("name") and near)),
                  "%s: the stand-in answers from the shelf (written %s)%s; apart from Massive's live answer: %s" % (t, (ours.get("stand_in") or {}).get("as_of"), " - Massive did not answer the comparison (%s)" % err if err else "", apart))
        url = "https://api.polygon.io/v3/reference/tickers?market=stocks&type=ADRC&active=true&limit=1000"
        ours = json.loads(MS.stand_in(url + "&apiKey=CHECK", now) or b"{}")
        live, err = massive(url)
        a, b = [x["ticker"] for x in ours.get("results") or []], [x["ticker"] for x in (live or {}).get("results") or []]
        check(bool(a) and (ours.get("stand_in") or {}).get("source") == "shelf tickers-stocks-active/latest" and (err is not None or len(set(a) ^ set(b)) <= 3),
              "the list of depositary receipts: %d from the shelf, Massive now %d%s; tickers apart %d (a listing or delisting since the run is expected)" % (len(a), len(b), " [%s]" % err if err else "", len(set(a) ^ set(b))))
        for path in ("data/warm/massive-standin/tickers-stocks-active/latest.json.gz", "data/warm/massive-standin/ticker-details/AAPL.json.gz", "data/warm/massive-standin/_index/reference-state.json.gz"):
            try:
                with urllib.request.urlopen("https://justhodl-dashboard-live.s3.amazonaws.com/" + path, timeout=20) as resp:
                    got = resp.status
            except urllib.error.HTTPError as e:
                got = e.code
            except Exception as e:                           # noqa: BLE001
                got = type(e).__name__
            check(got == 403, "a stranger asking the bucket for %s is refused (HTTP %s)" % (path.split("/", 3)[3], got))
        if fails:
            r.fail("%d finding(s)" % len(fails))
            raise SystemExit(1)
        r.ok("clean")


if __name__ == "__main__":
    main()
