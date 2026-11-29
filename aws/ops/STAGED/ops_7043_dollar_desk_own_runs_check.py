#!/usr/bin/env python3
"""ops 7043 - the Dollar desk's engine: its OWN runs.  READ-ONLY, re-runnable.  It never invokes the engine.

justhodl-dollar-desk was given first light by hand once (ops 7041, 2026-11-29 14:39 UTC).  From then on it runs on its
own schedule, 23:52 UTC every day.  This reads the code the function holds, its schedule, its log and what its newest
run wrote, and checks that there is one run a day, on time, and that the documents are that run's.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7043_dollar_desk_own_runs_check"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
FN, SCHED = "justhodl-dollar-desk", "justhodl-dollar-desk-daily"
DESK_KEY, CURRENCY_ROOT, STATE_KEY = "data/dollar-desk.json", "data/dollar-desk/", "data/dollar-desk/state.json"
GO_LIVE = datetime(2026, 11, 29, 18, 7, tzinfo=timezone.utc)             # the last run by hand ended 18:06:01 (ops 7051, first light of 1.2.0; ops 7048 ended 17:02:45, ops 7041 14:39:53)
FIRST_OWN = datetime(2026, 11, 29, 23, 52, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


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
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        r.heading("7043 - the Dollar desk's engine: its own runs, %s" % now.isoformat(timespec="minutes"))

        r.section("0. The code the function holds")
        cfg = lam.get_function_configuration(FunctionName=FN)
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        src = zf.read("dw_desk.py").decode("utf-8") if "dw_desk.py" in zf.namelist() else ""
        held = (re.search(r'^VERSION = "([^"]+)"', src, re.M) or [None, None])[1]
        repo = (re.search(r'^VERSION = "([^"]+)"', (ROOT / "aws/lambdas/justhodl-dollar-desk/source/dw_desk.py").read_text(encoding="utf-8"), re.M) or [None, None])[1]
        check(held == repo and cfg.get("State") == "Active", "the function holds version %s, the repo's (code changed %s, %s MB, %s s)" % (held, str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))

        r.section("1. Its schedule")
        g = scheduler.get_schedule(Name=SCHED, GroupName="default")
        try:
            attempts = lam.get_function_event_invoke_config(FunctionName=FN).get("MaximumRetryAttempts")
        except Exception:                        # noqa: BLE001
            attempts = None
        check(g.get("ScheduleExpression") == "cron(52 23 * * ? *)" and g.get("State") == "ENABLED" and attempts == 0,
              "%s: %s %s tz %s; a failed run is retried %s times by Lambda" % (SCHED, g.get("ScheduleExpression"), g.get("State"), g.get("ScheduleExpressionTimezone"), attempts))

        r.section("2. Its runs")
        start = int((now - timedelta(days=4)).timestamp() * 1000)
        runs, errors = [], []
        for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + FN, startTime=start, filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 200}):
            for ev in page.get("events") or []:
                m = re.search(r"Duration: ([\d.]+) ms.*Memory Size: (\d+) MB.*Max Memory Used: (\d+) MB", ev["message"])
                runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc), m and round(float(m.group(1)) / 1000, 1), m and int(m.group(3)), m and int(m.group(2))))
        for pat in ('"Task timed out"', '"Traceback"', '"Runtime.OutOfMemory"', '"nothing is published"', '"[ERROR]"'):
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + FN, startTime=int(GO_LIVE.timestamp() * 1000) - 120000, filterPattern=pat, PaginationConfig={"MaxItems": 40}):
                errors += [(datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), ev["message"][:200]) for ev in page.get("events") or []]
        runs.sort()
        say("runs of the last four days (ended, seconds, memory): %s" % [(t.strftime("%m-%d %H:%M:%S"), d, "%s of %s MB" % (mem, size)) for t, d, mem, size in runs])
        own = [x for x in runs if x[0] > GO_LIVE + timedelta(minutes=5)]
        on_time = [x for x in own if (x[0].hour, x[0].minute) in ((23, 52), (23, 53), (23, 54))]
        per_day = {}
        for t, _, _, _ in own:
            per_day[t.date().isoformat()] = per_day.get(t.date().isoformat(), 0) + 1
        due = int(((now - timedelta(minutes=3)) - FIRST_OWN).total_seconds() // 86400) + 1 if now > FIRST_OWN + timedelta(minutes=3) else 0
        check(len(own) == len(on_time) == due and all(v == 1 for v in per_day.values()), "since first light: %d runs, all on its schedule at 23:52 UTC, one a day (%d were due): %s" % (len(own), due, per_day))
        check(not errors, "no error, timeout or memory failure in its log since first light: %s" % errors[:4])
        if own:
            check(all(d is not None and d < 120 and mem is not None and mem < 800 for _, d, mem, _ in own), "its own runs fit: %s" % [(d, mem) for _, d, mem, _ in own])

        r.section("3. What the newest run wrote")
        desk, state = get(DESK_KEY), get(STATE_KEY)
        written = datetime.fromisoformat(desk["generated_at"])
        newest = runs[-1][0] if runs else None
        c = desk["counts"]
        by = {x["ccy"]: x for x in desk["currencies"]}
        check(desk["version"] == held and newest is not None and -5 <= (newest - written).total_seconds() < 400 and c["currencies"] >= 110 and c["countries"] == 184,
              "the desk is the newest run's (%s) and is whole: %s, %d currencies for %d of %d countries, %d blank, %d left out" % (
                  newest and newest.strftime("%m-%d %H:%M"), desk["version"], c["currencies"], c["countries_with_a_quote"], c["countries"], c["countries_blank"], len(desk["left_out"])))
        if own:
            age = (written.date() - datetime.fromisoformat(desk["as_of"]["currencies"]).date()).days
            check(age <= 3, "the run read the newest closes the bank held: currencies %s, gold %s (the run was on %s)" % (desk["as_of"]["currencies"], desk["as_of"]["gold"], written.date()))
        keys = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=CURRENCY_ROOT):
            keys += [(o["Key"][len(CURRENCY_ROOT):], o["LastModified"]) for o in page.get("Contents") or []]
        docs = sorted(k[:-5] for k, _ in keys if k.endswith(".json") and k not in ("state.json", "fred-state.json"))
        missing = sorted(set(by) - set(docs))
        fresh = sum(1 for k, m in keys if k not in ("state.json", "fred-state.json") and abs((m - written).total_seconds()) < 600)
        # 1.1.0: every card of the Dollar desk, the baskets, the dollar shortage
        f, sh = desk.get("fred") or {}, desk.get("shortage") or {}
        left = [n for n in desk.get("notes") or [] if "could not" in n]
        check(f.get("cards") == 103 and len(f.get("missing") or []) <= 2 and len((sh.get("gauges") or {}).get("measures") or {}) == 15 and len((sh.get("swaps") or {}).get("banks") or []) >= 10 and len((sh.get("holders") or {}).get("rows") or []) >= 20
              and len(desk.get("baskets") or {}) == 8 and not left,
              "the indexes and the shortage are in it: %s cards (%d without a reading, the resolver was asked for %s series, refused %s), %d measures of %s, %d central banks with $%.1f m drawn, %d holders for %s; left out: %s" % (
                  f.get("cards"), len(f.get("missing") or []), f.get("asked"), f.get("errors"), len((sh.get("gauges") or {}).get("measures") or {}), str((sh.get("gauges") or {}).get("generated_at"))[:10],
                  len((sh.get("swaps") or {}).get("banks") or []), ((sh.get("swaps") or {}).get("now") or 0) / 1e6, len((sh.get("holders") or {}).get("rows") or []), (sh.get("holders") or {}).get("as_of"), left))
        check(not missing and sorted(state["hashes"]) == sorted(by), "a document and a hash for each of the desk's %d currencies (%d documents in the folder, none ever deleted; %d written by this run, the rest unchanged)" % (
            len(by), len(docs), fresh))
        usd = by["USD"]
        bad = []
        for k, x in by.items():
            if x.get("is_dollar") or not x.get("gold") or x.get("monthly"):          # a monthly currency is measured over its own months, not the dollar's days
                continue
            for w in ("1M", "3M", "1Y"):
                if w in x["usd"]["chg"] and w in x["gold"]["chg"] and w in usd["gold"]["chg"]:
                    chained = ((1 + x["usd"]["chg"][w] / 100.0) * (1 + usd["gold"]["chg"][w] / 100.0) - 1) * 100.0
                    if abs(chained - x["gold"]["chg"][w]) > 0.6:
                        bad.append("%s %s %.2f / %.2f" % (k, w, x["gold"]["chg"][w], chained))
        check(len(bad) <= 2, "a move against gold = the move against the dollar carried by the dollar's own against gold, on %d currencies (%d exceptions: %s)" % (len(by) - 1, len(bad), bad[:4]))
        # 1.2.0: the currencies no price bank quotes, from the BIS's month-ends
        mo = desk.get("monthly") or {}
        if mo:
            try:
                xru = get(mo["bank"])
                off = []
                for d in mo.get("drawn") or []:
                    x = by[d["ccy"]]
                    e = xru["areas"][x["pair"].split(".")[1]]["E"]
                    i = e["d"].index(x["period"]) if x["period"] in e["d"] else -1
                    if i < 0 or abs(e["v"][i] - x["per_usd"]) > 1e-5 * max(1.0, e["v"][i]) or "1W" in x["usd"]["chg"] or "1D" in x["usd"]["chg"] or not 1 <= x["lag_months"] <= 6:
                        off.append(d["ccy"])
                none = [k for k in desk["countries"] if k["how"] == "none"]
                check(not off and c["countries_monthly"] == len(mo.get("drawn") or []) and all(bool(k.get("monthly")) != bool(k.get("why_blank")) for k in none),
                      "%d countries are drawn from the BIS's month-ends, each at the bank's own figure for its month and with no day or week (%s); %d stay blank, each with its reason (the bank's newest month %s, written %s)" % (
                          c["countries_monthly"], ", ".join("%s %s" % (d["ccy"], d["period"]) for d in mo.get("drawn") or []), c["countries_blank"], mo.get("bank_newest"), str(mo.get("bank_generated_at"))[:16]))
            except Exception as exc:             # noqa: BLE001
                check(False, "the BIS bank could not be read beside the desk: %s" % str(exc)[:160])
            # the bank's own daily check (justhodl-bis-xru-daily, 21:37 UTC; its first light by hand was 18:05:25 on 2026-11-29)
            try:
                seen = get("data/warm/bis/xru/latest-summary.json")
                at = datetime.fromisoformat(seen["checked_at"])
                due = now.replace(hour=21, minute=37, second=0, microsecond=0)
                if now < due + timedelta(minutes=10):
                    due -= timedelta(days=1)
                if due < datetime(2026, 11, 29, 21, 37, tzinfo=timezone.utc):
                    say("the BIS bank's first own check is due 2026-11-29 21:37 UTC; its last check was %s (by hand)" % seen["checked_at"])
                else:
                    check(at >= due - timedelta(minutes=2) and seen.get("areas", 0) >= 150,
                          "the BIS bank made its own daily check: %s UTC (due %s), %s economies, newest month %s, %s s, the BIS's answer %s" % (
                              at.strftime("%m-%d %H:%M:%S"), due.strftime("%m-%d %H:%M"), seen.get("areas"), seen.get("newest"), seen.get("seconds"), "changed" if seen.get("changed") else "unchanged since %s" % str(seen.get("changed_at"))[:16]))
            except Exception as exc:             # noqa: BLE001
                check(False, "the BIS bank's summary could not be read: %s" % str(exc)[:160])
        dx = desk["dollar"].get("dxy") or {}
        try:
            bank = get("data/warm/fmp/historical-price-eod-full/DX-Y.NYB.json.gz")
            rows = bank if isinstance(bank, list) else bank.get("rows") or bank.get("historical") or bank.get("data") or []
            same = [x["close"] for x in rows if isinstance(x, dict) and str(x.get("date"))[:10] == dx.get("date") and isinstance(x.get("close"), (int, float))]
            if same:
                check(abs(dx["last"] / same[0] - 1.0) * 100 < 0.6, "the dollar index rebuilt from six pairs, %.3f on %s, against the bank's own print %.3f: %.3f%% apart" % (dx["last"], dx["date"], same[0], abs(dx["last"] / same[0] - 1.0) * 100))
            else:
                say("the bank holds no dollar-index print for %s to compare with (rebuilt %s)" % (dx.get("date"), dx.get("last")))
        except Exception as exc:                 # noqa: BLE001
            say("the bank's own dollar index could not be read: %s" % str(exc)[:120])
        say("against the dollar: %s | against gold: %s" % (c["states"]["usd"]["currencies"], c["states"]["gold"]["currencies"]))
        say("pumping against the dollar: %s | dumping (first ten): %s" % (desk["lists"]["usd"]["pumping"], desk["lists"]["usd"]["dumping"][:10]))
        say("gold %s on %s %s; the dollar index %s %s" % (desk["gold"]["spot"]["last"], desk["gold"]["spot"]["date"], desk["gold"]["spot"]["chg"], dx.get("last"), dx.get("chg")))
        say("notes: %s" % desk.get("notes"))

        r.section("4. What a visitor is handed")
        try:
            def fetch(url):
                req = urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"})
                with urllib.request.urlopen(req, timeout=40) as resp:
                    return resp.read().decode("utf-8", "replace")
            served = json.loads(fetch(BASE + "/data/dollar-desk.json?t=%d" % (time.time() * 1000)))
            html = fetch(BASE + "/dollar-indexes.html?t=%d" % (time.time() * 1000))
            check(served.get("generated_at") == desk["generated_at"] and "jh-dollar-map.js" in html and "JHDollarMap.mount(window)" in html,
                  "the site hands out the run's document (%s) and the Dollar desk's page loads the map" % served.get("generated_at"))
        except Exception as exc:                 # noqa: BLE001
            check(False, "the site could not be read: %s" % str(exc)[:160])
        r.kv(failed_checks=len(fails), own_runs=len(own), due=due, currencies=c["currencies"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("the engine ran on its own, once a day, and the documents are its newest run's" if own else "no scheduled run was due yet; the documents of first light stand")


if __name__ == "__main__":
    main()
