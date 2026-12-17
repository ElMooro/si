#!/usr/bin/env python3
"""ops 9202 - first run (rerun of 9200 after the deploy was redone) of justhodl-risk-engine 1.0.0, the shelf behind the portfolio risk page (Khalid, 2026-12-17
05:06 UTC, "I like these build all of them"; item 10: value at risk, expected loss in a crash, 2008/2020/2022 replays).

  1. waits for the deploy, reads the new daily schedule, adds it to the bucket copy of config/schedule-manifest.json
     (backed up to the private bucket first; nothing else in it changes)
  2. runs the engine (asynchronous invoke polled in S3) until its first fill of the private price bank is complete
     (at most three runs), then reads back what it wrote: coverage, stand-ins, liquidity, factor sensitivities
  3. sanity: the S&P 500 fund's own returns through 2008, 2020 and 2022 and its yearly returns since 1996
Writes only what the engine's own runs write, plus the one manifest entry.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9202_risk_engine_first_run_after_redeploy"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-risk-engine", "justhodl-risk-engine-daily"
DOC, STATE = "data/risk-engine.json", "data/risk-engine/_state.json"
PUSHED = datetime(2026, 12, 17, 5, 18, 0, tzinfo=timezone.utc)
T0 = time.time()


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

        def get(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.section("1. deploy and schedule")
        ready = False
        while time.time() - T0 < 20 * 60:
            try:
                cfg = lam.get_function(FunctionName=FN)["Configuration"]
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("deployed %s, %s MB, %s s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
                    ready = True
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not check(ready, "the engine is deployed"):
            sys.exit(0)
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
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                s3.put_object(Bucket=PRIV, Key="backups/risk-engine-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(),
                              ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup backups/risk-engine-%s/ in the private bucket)" % (SCHED, stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. runs")
        logs = boto3.client("logs", region_name="us-east-1")
        doc = None
        for attempt in (1, 2, 3):
            if time.time() - T0 > 40 * 60:
                r.warn("stopping before run %d to stay inside the runner's hour" % attempt)
                break
            t1 = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            got = None
            while time.time() - t1 < 16 * 60:
                try:
                    if s3.head_object(Bucket=BUCKET, Key=STATE)["LastModified"].timestamp() > t1:
                        got = get(STATE)
                        break
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(20)
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
                for e in ev[-25:]:
                    msg = e["message"].strip()
                    if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                        r.log("run %d log: %s" % (attempt, msg[:600]))
            except Exception as e:  # noqa: BLE001
                r.log("logs not read: %s" % str(e)[:80])
            r.log("run %d state: %s" % (attempt, json.dumps(got)[:600] if got else None))
            if got:
                doc = get(DOC)
                if not got.get("behind"):
                    break
        if not check(bool(doc), "the engine wrote data/risk-engine.json"):
            sys.exit(0)

        r.section("3. what it wrote")
        c = doc.get("coverage") or {}
        uni = doc.get("universe") or []
        check(doc.get("first") == "1995-12-29" and doc.get("days", 0) > 7000,
              "calendar %s to %s, %s days" % (doc.get("first"), doc.get("as_of"), doc.get("days")))
        check(uni and uni[0]["s"] == "SPY", "universe starts with the S&P 500 fund (%d symbols)" % len(uni))
        sp = [u for u in uni if u.get("sp")]
        check(len(sp) >= 480, "S&P 500 members on the shelf: %d" % len(sp))
        r.log("behind: %s" % c.get("behind"))
        r.log("left out: %s" % c.get("left_out"))
        r.log("notes: %s" % json.dumps(c.get("notes"))[:1500])
        kinds = {}
        for u in uni:
            kinds[u["k"]] = kinds.get(u["k"], 0) + 1
        r.log("kinds: %s" % kinds)
        proxied = [u for u in uni if u.get("p0") is not None]
        r.log("with a stand-in before they traded: %d; without real or stand-in days from 1996: %d" % (
            len(proxied), sum(1 for u in uni if u["i0"] > 5 and u.get("p0") is None)))
        for s in ("SPY", "AAPL", "NVDA", "TSLA", "META", "TLT", "GLD", "HYG", "IBIT", "BTCUSD", "XLC"):
            u = next((x for x in uni if x["s"] == s), None)
            if u:
                f = get("data/risk-engine/s/%s.json" % s)
                r.log("%s: i0 %s p0 %s last %s px %s vol %s beta %s adv %s sec %s fb %s proxy %s" % (
                    s, u["i0"], u.get("p0"), u.get("last"), u.get("px"), u.get("vol"), u.get("beta"), u.get("adv"),
                    u.get("sec"), json.dumps(u.get("fb")), json.dumps(f.get("proxy"))))
            else:
                r.warn("%s not on the shelf" % s)
        r.log("S&P 500 sector weights: %s" % json.dumps(doc.get("spx_sectors")))
        r.log("factor weeks: %s" % json.dumps(doc.get("factor_weeks")))
        stale = [u["s"] for u in uni if u.get("stale")]
        r.log("stale (no close in the last week): %d %s" % (len(stale), stale[:30]))

        r.section("4. sanity: S&P 500 fund through the crises and by year")
        cal = get("data/risk-engine/calendar.json")["dates"]
        spy = get("data/risk-engine/s/SPY.json")
        rr = [None if x is None else x / spy["scale"] for x in spy["r"]]
        check(len(rr) == len(cal), "return count matches the calendar (%d)" % len(cal))
        for cr in doc.get("crises") or []:
            g = 1.0
            for k in range(cr["i"] + 1, cr["j"] + 1):
                g *= 1 + (rr[k] or 0)
            r.log("%s %s..%s: S&P 500 fund %+.1f%%" % (cr["name"], cal[cr["i"]], cal[cr["j"]], (g - 1) * 100))
        years = {}
        for d, x in zip(cal, rr):
            if x is not None:
                years[d[:4]] = years.get(d[:4], 1.0) * (1 + x)
        r.log("years: " + ", ".join("%s %+.1f%%" % (y, (g - 1) * 100) for y, g in sorted(years.items())))
        y08 = years.get("2008", 1) - 1
        check(-0.40 < y08 < -0.34, "2008 total return %.1f%% (SPY's was about -36.8%%)" % (y08 * 100))
        r.log("%d problem(s)" % len(fails))
    sys.exit(0)


if __name__ == "__main__":
    main()
