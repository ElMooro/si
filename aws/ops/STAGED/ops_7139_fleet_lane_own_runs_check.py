#!/usr/bin/env python3
"""ops 7139 - the fleet lane after its deploy: the shim's importers as they run by themselves. READ-ONLY, re-runnable.
Nothing is invoked or written; the functions' own configuration and logs are read.

  1. every importer carries the code deployed with the fleet lane (changed after the push)
  2. their own runs since: how many ran, how many ended in an error, timeout or memory failure - against the same
     engines' failures in the day before the deploy
  3. where the stand-in spoke: the lines "[massive-standin] ..." (Massive refused and the warehouse answered)
  4. the switch object (none = auto)
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))
NAME = "ops_7139_fleet_lane_own_runs_check"
LIVE = "justhodl-dashboard-live"
PUSHED = datetime(2026, 12, 6, 22, 59, tzinfo=timezone.utc)   # the ninth fleet deploy: stand-in 1.8.0 (no-session days, a coin's finished day, off says what it withheld); the eighth was 2026-12-03 03:10 UTC
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[0-9a-fA-F]{24,}\b"), "[hex]")]
BAD = '?"Traceback" ?"Task timed out" ?"Runtime exited" ?"errorMessage" ?"Runtime.ImportModuleError"'


_NAMES = re.compile(r"/(ticker|tickers|options|related-companies|contracts|quotes|trades)/[^/\s?]+")


def no_names(text):
    """A stand-in line with every name taken out of its path: the stand-in's own rule lets a name that starts with a digit
    (6752.T) through, and a report is public while the firm's book is not."""
    return _NAMES.sub(r"/\1/<name>", str(text))


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    from shared_dependents import dependents
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7139 - the fleet lane's importers running by themselves, %s (read-only)" % now.isoformat(timespec="minutes"))
        deps = dependents(ROOT, ["aws/shared/polygon_bankfirst.py"])
        r.section("1. the code they carry")
        fresh, old, gone = [], [], []
        for fn in deps:
            try:
                cfg = lam.get_function_configuration(FunctionName=fn)
            except Exception:                                # noqa: BLE001
                gone.append(fn)
                continue
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            (fresh if at >= PUSHED else old).append(fn)
        check(len(fresh) >= 0.95 * (len(deps) - len(gone)), "%d of %d importers carry code changed after the push of %s UTC; not changed: %s; no such function: %s" % (len(fresh), len(deps), PUSHED.strftime("%Y-%m-%d %H:%M"), old[:20], gone[:20]))

        r.section("2. their own runs since the deploy")
        since = int(PUSHED.timestamp() * 1000)
        day_before = int((PUSHED - timedelta(hours=24)).timestamp() * 1000)
        ran, failed_now, failed_before, spoke = 0, {}, {}, {}
        for fn in fresh:
            group = "/aws/lambda/" + fn
            try:
                runs = logs.filter_log_events(logGroupName=group, filterPattern="REPORT", startTime=since, limit=50).get("events", [])
            except Exception:                                # noqa: BLE001
                continue
            if not runs:
                continue
            ran += 1
            try:
                bad = logs.filter_log_events(logGroupName=group, filterPattern=BAD, startTime=since, limit=20).get("events", [])
                was = logs.filter_log_events(logGroupName=group, filterPattern=BAD, startTime=day_before, endTime=since, limit=20).get("events", [])
                said = logs.filter_log_events(logGroupName=group, filterPattern='"massive-standin"', startTime=since, limit=60).get("events", [])
            except Exception:                                # noqa: BLE001
                continue
            if bad:
                failed_now[fn] = (len(bad), len(runs), bad[-1]["message"].strip()[:200])
            if was:
                failed_before[fn] = len(was)
            if said:
                spoke[fn] = (len(said), no_names(said[-1]["message"].strip())[:160])
        say("%d of %d importers have run since the deploy" % (ran, len(fresh)))
        new_failures = {fn: v for fn, v in failed_now.items() if fn not in failed_before}
        for fn, v in sorted(failed_now.items()):
            say("   %s: %d failure line(s) in %d run(s)%s - %s" % (fn, v[0], v[1], "" if fn in new_failures else " (it failed the day before the deploy too)", v[2]))
        named = [fn for fn, v in new_failures.items() if re.search(r"massive_standin|polygon_bankfirst|OpenerDirector|_open\b", v[2])]
        check(not named, "no failure names the shim or the stand-in: %s" % named)
        say("engines failing now that did not fail the day before: %s (read each: a failure of its own, or ours?)" % sorted(new_failures))
        say("engines that failed the day before the deploy: %d; failing since: %d" % (len(failed_before), len(failed_now)))

        r.section("3. where the stand-in spoke")
        for fn, v in sorted(spoke.items()):
            say("   %s: %d line(s) - %s" % (fn, v[0], v[1]))
        say("%d engines carry stand-in lines since the deploy" % len(spoke))

        r.section("3b. the warehouse first: who answered from the warehouse, and what each still sent on to Massive")
        first, left, refused, off, withheld = [], {}, [], [], {}
        for fn in sorted(spoke):
            try:
                lines = [no_names(e["message"].strip()) for e in logs.filter_log_events(logGroupName="/aws/lambda/" + fn, filterPattern='"massive-standin"', startTime=since, limit=60).get("events", [])]
            except Exception:                                # noqa: BLE001
                continue
            if any("warehouse first: answering" in x for x in lines):
                first.append(fn)
            if any("Massive refused" in x for x in lines):
                refused.append(fn)
            if any("Massive is off: the warehouse answers alone" in x for x in lines):
                off.append(fn)
            for x in lines:
                m = re.search(r"nothing held for (\S+) - Massive asked", x)
                if m:
                    left.setdefault(m.group(1), set()).add(fn.replace("justhodl-", ""))
                m = re.search(r"Massive is off: nothing held for (\S+) - refused here", x)
                if m:
                    withheld.setdefault(m.group(1), set()).add(fn.replace("justhodl-", ""))
        say("answered from the warehouse first (%d): %s" % (len(first), ", ".join(f.replace("justhodl-", "") for f in first)))
        say("answered from the warehouse after a refusal from Massive (%d): %s" % (len(refused), ", ".join(f.replace("justhodl-", "") for f in refused)))
        for kind, who in sorted(left.items()):
            say("   still Massive's: %s  <- %s" % (kind, ", ".join(sorted(who))))
        say("%d kinds of request were sent on to Massive by engines on the warehouse first" % len(left))
        # mode off (stand-in 1.8.0): the warehouse answers alone; each kind it does not hold is refused in the engine and said once
        say("ran with Massive OFF (%d): %s" % (len(off), ", ".join(f.replace("justhodl-", "") for f in off)))
        for kind, who in sorted(withheld.items()):
            say("   refused with Massive off (the warehouse does not hold it): %s  <- %s" % (kind, ", ".join(sorted(who))))
        clean_off = [f.replace("justhodl-", "") for f in off if not any(f.replace("justhodl-", "") in who for who in withheld.values())]
        say("ran with Massive off and were refused nothing (%d): %s" % (len(clean_off), ", ".join(clean_off)))

        r.section("4. the switch")
        try:
            raw = s3.get_object(Bucket=LIVE, Key="data/warm/polygon-full/_switch.json")["Body"].read()
            say("the switch object says: %s" % raw[:900])
        except Exception as e:                               # noqa: BLE001
            say("no switch object (%s): the fleet runs in auto - Massive first, the warehouse on a refusal" % type(e).__name__)
        r.kv(failed_checks=len(fails), importers=len(deps), fresh=len(fresh), ran=ran, failing_now=len(failed_now), new_failures=len(new_failures), stood_in=len(spoke), warehouse_first=len(first), still_massive_kinds=len(left), ran_off=len(off), refused_kinds_off=len(withheld))
        if fails:
            raise SystemExit(1)
        r.ok("read")


if __name__ == "__main__":
    main()
