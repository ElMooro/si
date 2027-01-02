#!/usr/bin/env python3
"""ops 9040 - first run of justhodl-fred-cache 1.0.0 and proof that the US cycle engine reads fresh FRED dates
(Khalid's task: keep improving the engines and make sure they get all the data they need).

data/fred-cache.json had not been rewritten since 2026-09-18, and the S3-cache FRED shim answered from it with the wrong
sort order, so justhodl-us-cycle showed SLOOS as of 1996-10, claims 2024-06, quits 2016-08, real 10y and 5y5y 2026-04.
Commit e49e54a7 made the shim answer from the cache only when it is fresh and exact, and added the daily refresher.
  1. waits for both deploys; reads the new schedule and adds it to the bucket copy of config/schedule-manifest.json
     (backup to the private bucket first; nothing else in it changes).
  2. runs justhodl-fred-cache (asynchronous, polled in S3) and reads data/fred-cache-status.json and fred-cache.json.
  3. runs justhodl-us-cycle and checks every FRED pillar's as_of is recent.
Read-mostly: writes only the two cache documents (by the engine), us-cycle's own output (by the engine) and the bucket
schedule manifest line.
"""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9040_fred_cache_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED, CYCLE = "justhodl-fred-cache", "justhodl-fred-cache-daily", "justhodl-us-cycle"
PUSHED = datetime(2026, 12, 17, 5, 28, 0, tzinfo=timezone.utc)
# pillar -> how old its latest observation may be (days) for a monthly / weekly / daily FRED series
FRESH = {"sahm": 75, "sloos": 200, "claims": 21, "quits": 100, "real_10y": 10, "infl_5y5y": 10, "term_premium": 21}
T0 = time.time()


def deployed(lam, fn, r):
    while time.time() - T0 < 35 * 60:
        try:
            cfg = lam.get_function(FunctionName=fn)["Configuration"]
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                r.log("%s deployed %s, %s MB, %s s" % (fn, cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
                return True
        except lam.exceptions.ResourceNotFoundException:
            pass
        time.sleep(30)
    return False


def run_and_wait(lam, s3, fn, key, minutes, r):
    t1 = time.time()
    lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
    while time.time() - t1 < minutes * 60:
        try:
            if s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp() > t1:
                return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    try:
        logs = __import__("boto3").client("logs", region_name="us-east-1")
        for e in logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=int(t1 * 1000) - 5000)["events"][-25:]:
            r.log("%s log: %s" % (fn, e["message"].strip()[:600]))
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    return None


def main():
    import boto3
    from ops_report import report
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        now = datetime.now(timezone.utc)

        r.section("1. deploys and schedule")
        if not check(deployed(lam, FN, r), "%s is deployed" % FN):
            sys.exit(1)
        check(deployed(lam, CYCLE, r), "%s is redeployed with the new shim" % CYCLE)
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
            check(sch.get("State") == "ENABLED", "schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("schedule not read: %s" % str(e)[:100])
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
            m = json.loads(raw)
            if SCHED in {x.get("name") for x in m.get("schedules") or []}:
                r.ok("bucket schedule manifest already lists %s" % SCHED)
            else:
                s3.put_object(Bucket=PRIV, Key="backups/fred-cache-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(),
                              ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup in the private bucket)" % SCHED)
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. first run of the cache refresher")
        st = run_and_wait(lam, s3, FN, "data/fred-cache-status.json", 12, r)
        if not check(st is not None, "the refresher wrote data/fred-cache-status.json"):
            sys.exit(1)
        c = st.get("counts") or {}
        r.log("status: version %s, wrote_cache %s, counts %s, %s s, newest obs %s" % (
            st.get("version"), st.get("wrote_cache"), json.dumps(c), st.get("seconds"), st.get("newest_observation")))
        if st.get("failed"):
            r.log("failed series: %s" % ", ".join(str(x) for x in st["failed"][:60]))
        check(st.get("wrote_cache") is True, "the refresher rewrote data/fred-cache.json")
        check((c.get("fresh") or 0) >= 0.9 * (c.get("series") or 1), "%s of %s series fresh" % (c.get("fresh"), c.get("series")))
        try:
            cache = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fred-cache.json")["Body"].read())
            ages = {}
            for sid in ("DGS10", "ICSA", "JTSQUR", "DRTSCILM", "DFII10", "T5YIFR", "UNRATE", "SAHMREALTIME"):
                obs = cache.get(sid) or []
                if obs:
                    ages[sid] = (obs[0].get("date"), (obs[0].get("_meta") or {}).get("fetched_at"))
            r.log("newest point and fetch time: %s" % json.dumps(ages))
            got = [v[1] for v in ages.values() if v[1]]
            check(got and min(got) >= (now - timedelta(hours=1)).isoformat()[:16], "cache points were fetched in this run")
            check(ages.get("DGS10", ("",))[0] >= (now - timedelta(days=7)).strftime("%Y-%m-%d"), "10y yield in the cache is current (%s)" % ages.get("DGS10", ("?",))[0])
        except Exception as e:  # noqa: BLE001
            check(False, "cache not read: %s" % str(e)[:120])

        r.section("3. US cycle engine reads fresh FRED dates")
        cyc = run_and_wait(lam, s3, CYCLE, "data/us-cycle.json", 10, r)
        if not check(cyc is not None, "us-cycle wrote data/us-cycle.json"):
            sys.exit(1)
        r.log("us-cycle %s generated %s, score %s" % (cyc.get("version"), cyc.get("generated_at"), json.dumps(cyc.get("cycle_score"))[:300]))
        pil = cyc.get("pillars") or {}
        for k, p in pil.items():
            r.log("%-18s as_of %s value %s" % (k, p.get("as_of"), json.dumps({x: p.get(x) for x in ("value", "level", "latest", "z", "signal") if x in p})[:200]))
        for k, days in FRESH.items():
            p = pil.get(k)
            if p is None:
                r.warn("pillar %s missing" % k)
                continue
            asof = str(p.get("as_of") or "")
            floor = (now - timedelta(days=days)).strftime("%Y-%m-%d")
            check(asof >= floor, "%s as of %s (needs %s or later)" % (k, asof, floor))
        r.log("problems: %d" % len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
