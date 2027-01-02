"""ops 7035 - read-only: justhodl-global-markets' own scheduled runs since it went live (ops 7033). Re-runnable.
Nothing is written, nothing is invoked.

  1. its schedule as it stands
  2. every run of the last four days: when, how long, how much memory, any error
  3. what the newest run wrote: the desk, the country documents, the first engine's document
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7035_global_markets_own_runs_check"
REGION, ACCOUNT, LIVE = "us-east-1", "857687956942", "justhodl-dashboard-live"
FN = "justhodl-global-markets"
GO_LIVE = datetime(2026, 11, 29, 3, 39, tzinfo=timezone.utc)            # the one run by hand of ops 7033
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"bot\d+:[\w-]+"), "bot***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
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

        r.heading("7035 - Global Markets: its own runs, %s" % now.isoformat(timespec="minutes"))

        r.section("0. The code the function holds")
        import io, urllib.request, zipfile
        lam = boto3.client("lambda", region_name=REGION)
        cfg = lam.get_function_configuration(FunctionName=FN)
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        src = zf.read("gm_desk.py").decode("utf-8") if "gm_desk.py" in zf.namelist() else ""
        held = (re.search(r'^VERSION = "([^"]+)"', src, re.M) or [None, None])[1]
        check(held == "2.0.1" and 'row.get("spread_vs_bund_bp")' not in src and 'b["vs_bund_bp"] = round((b["y10"] - bund["y10"]) * 100.0, 1)' in src,
              "the function holds version %s (code changed %s): the spread to the Bund is its own arithmetic, the sovereign table's field is not read" % (held, str(cfg.get("LastModified"))[:19]))

        r.section("1. Its schedule")
        g = scheduler.get_schedule(Name="global-markets-sched", GroupName="default")
        check(g.get("ScheduleExpression") == "cron(46 23 ? * * *)" and g.get("State") == "ENABLED", "global-markets-sched: %s %s tz %s" % (g.get("ScheduleExpression"), g.get("State"), g.get("ScheduleExpressionTimezone")))

        r.section("2. Its runs")
        start = int((now - timedelta(days=4)).timestamp() * 1000)
        runs, errors = [], []
        for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + FN, startTime=start, filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 200}):
            for ev in page.get("events") or []:
                m = re.search(r"Duration: ([\d.]+) ms.*Memory Size: (\d+) MB.*Max Memory Used: (\d+) MB", ev["message"])
                runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc), m and round(float(m.group(1)) / 1000, 1), m and int(m.group(3)), m and int(m.group(2))))
        for pat in ('"Task timed out"', '"Traceback"', '"Runtime.OutOfMemory"', '"desk not built"', '"[ERROR]"'):
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + FN, startTime=int(GO_LIVE.timestamp() * 1000) - 120000, filterPattern=pat, PaginationConfig={"MaxItems": 20}):
                errors += [(datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), ev["message"][:200]) for ev in page.get("events") or []]
        say("runs of the last four days: %s" % [(t.strftime("%m-%d %H:%M:%S"), d, "%s of %s MB" % (mem, size)) for t, d, mem, size in runs])
        own = [x for x in runs if x[0] > GO_LIVE + timedelta(minutes=5)]
        on_time = [x for x in own if (x[0].hour, x[0].minute) in ((23, 46), (23, 47), (23, 48))]
        per_day = {}
        for t, _, _, _ in own:
            per_day[t.date().isoformat()] = per_day.get(t.date().isoformat(), 0) + 1
        due = int(((now - timedelta(minutes=3)) - datetime(2026, 11, 29, 23, 46, tzinfo=timezone.utc)).total_seconds() // 86400) + 1 if now > datetime(2026, 11, 29, 23, 49, tzinfo=timezone.utc) else 0
        check(len(own) == len(on_time) == due and all(v == 1 for v in per_day.values()), "since it went live: %d runs, all on its schedule at 23:46 UTC, one a day (%d were due): %s" % (len(own), due, per_day))
        check(not errors, "no error, timeout or memory failure in its log since it went live: %s" % errors[:4])
        if own:
            check(all(d is not None and d < 200 and mem is not None and mem < 900 for _, d, mem, _ in own), "its own runs fit: %s" % [(d, mem) for _, d, mem, _ in own])

        r.section("3. What the newest run wrote")
        desk, legacy, state = get("data/global-markets-desk.json"), get("data/global-markets.json"), get("data/global-markets/state.json")
        cov = desk["coverage"]
        written = datetime.fromisoformat(desk["generated_at"])
        newest = max((t for t, _, _, _ in runs), default=None)
        say("the desk: generated %s, as of %s, companies as filed %s (earlier days %s); coverage %s" % (desk["generated_at"], desk["as_of"]["stocks"], desk["as_of"]["companies"], desk["as_of"]["companies_earlier"], cov))
        check(desk["version"] == ("2.0.1" if own else desk["version"]) and newest is not None and abs((newest - written).total_seconds()) < 400 and cov["with_stocks"] >= 45 and cov["with_bond"] >= 40 and cov["with_cds"] >= 40 and cov["with_why"] >= 40,
              "the desk is the newest run's (%s) and is whole: %d stock markets, %d yields, %d CDS, %d readings of a move" % (newest and newest.strftime("%m-%d %H:%M"), cov["with_stocks"], cov["with_bond"], cov["with_cds"], cov["with_why"]))
        if own:
            age = (written.date() - datetime.fromisoformat(desk["as_of"]["stocks"]).date()).days
            check(age <= 3 and desk["as_of"]["companies"] == written.date().isoformat(), "the run read that day's banks: closes to %s (%d days before the run), companies as filed %s" % (desk["as_of"]["stocks"], age, desk["as_of"]["companies"]))
        say("booming %s | dumping %s | jumped %s | dumped %s" % (desk["lists"]["booming"], desk["lists"]["dumping"], desk["lists"]["jumped"], desk["lists"]["dumped"]))
        say("left out %s | notes %s | not read %s" % ([(x["what"], x["why"][:70]) for x in desk["left_out"]], desk["notes"], desk["not_read"][:5]))
        say("country documents: %s; state holds %d hashes, updated %s" % (desk.get("country_documents"), len(state.get("hashes") or {}), state.get("updated_at")))
        check((desk.get("country_documents") or {}).get("n") == len(state.get("hashes") or {}) >= 45, "one document per country, each written only when it changed (%s this run)" % (desk.get("country_documents") or {}).get("written_this_run"))
        check(legacy.get("version") == desk["version"] and legacy.get("n_with_data") == 15 and abs((datetime.fromisoformat(legacy["generated_at"]) - written).total_seconds()) < 400 and (legacy.get("desk") or {}).get("published") is True,
              "the first engine's document was written by the same run: 15 funds, regime %s (%s)" % (legacy.get("composite_regime"), legacy.get("composite_signal")))
        if own:
            # 2.0.1: the spread to the Bund is the desk's own arithmetic on the two 10-year yields (the sovereign table's field of that name is not that spread)
            de = next((c["bond"] for c in desk["countries"] if c["iso3"] == "DEU" and c.get("bond")), {})
            sp = [(c["iso3"], c["bond"]["vs_bund_bp"], round((c["bond"]["y10"] - de["y10"]) * 100.0, 1)) for c in desk["countries"] if isinstance((c.get("bond") or {}).get("vs_bund_bp"), (int, float))]
            check("vs_bund_bp" not in de and len(sp) >= 40 and all(abs(a - b) < 0.11 for _, a, b in sp),
                  "against the Bund = its 10-year yield less Germany's (%s%%) for %d countries: %s" % (de.get("y10"), len(sp), ", ".join("%s %+.0f" % (i, a) for i, a, _ in sorted(sp, key=lambda x: -x[1])[:4] + sorted(sp, key=lambda x: x[1])[:3])))
        movers = sorted([c for c in desk["countries"] if c.get("why", {}).get("1D")], key=lambda c: -abs(c["stock"]["usd"].get("1D") or 0))[:5]
        for c in movers:
            say("  %s last session %+.1f%%: %s" % (c["name"], c["why"]["1D"]["r"], c["why"]["1D"]["first"][:300]))
        r.kv(failed_checks=len(fails), own_runs=len(own), newest_run=(newest.strftime("%Y-%m-%d %H:%M") if newest else None), as_of=desk["as_of"]["stocks"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("the engine runs on its own schedule and its documents are whole" if own else "no scheduled run was due yet; the documents of the first run stand")


if __name__ == "__main__":
    main()
