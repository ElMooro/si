#!/usr/bin/env python3
"""ops 9700 - first run of justhodl-risk-reward 1.0.0, the risk versus reward meter (Khalid, 2026-12-17 05:28 UTC,
"Build all of them": reward to risk, expected value, Sharpe/Sortino/Calmar, excursion, Monte Carlo, capture vs S&P 500).

  1. waits for the deploy, reads the new daily schedule, adds it to the bucket copy of config/schedule-manifest.json
     (backed up to the private bucket first; nothing else in it changes); reads the risk engine's state it builds on
  2. runs the engine (asynchronous invoke polled in S3), at most three runs while its own bank fills
  3. reads back what it wrote: coverage, picks found, key markets, a sample stock, calibration
  4. sanity: the S&P 500 fund's 2008 year, its capture of itself, a plan test and the Monte Carlo ranges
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

NAME = "ops_9700_risk_reward_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-risk-reward", "justhodl-risk-reward-daily"
DOC, STATE = "data/risk-reward.json", "data/risk-reward/_state.json"
PUSHED = datetime(2026, 12, 17, 5, 47, 0, tzinfo=timezone.utc)
T0 = time.time()


def pc(x):
    return "-" if x is None else "%+.1f%%" % (x * 100)


def f2(x):
    return "-" if x is None else "%.2f" % x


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

        r.section("1. deploy, schedule and the risk engine underneath")
        ready = False
        while time.time() - T0 < 25 * 60:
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
                s3.put_object(Bucket=PRIV, Key="backups/risk-reward-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(),
                              ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup in the private bucket)" % SCHED)
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])
        try:
            st = get("data/risk-engine/_state.json")
            r.log("risk engine state: %s" % json.dumps(st)[:800])
            n = 0
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="risk-engine-bank/v1/"):
                n += len(page.get("Contents") or [])
            r.log("risk engine bank files: %d" % n)
        except Exception as e:  # noqa: BLE001
            r.warn("risk engine state not read: %s" % str(e)[:120])

        r.section("2. runs")
        logs = boto3.client("logs", region_name="us-east-1")
        doc = None
        for attempt in (1, 2, 3):
            if time.time() - T0 > 42 * 60:
                r.warn("stopping before run %d to stay inside the runner's hour" % attempt)
                break
            t1 = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=json.dumps({"cal": attempt == 1}).encode())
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
                        r.log("run %d log: %s" % (attempt, msg[:700]))
            except Exception as e:  # noqa: BLE001
                r.log("logs not read: %s" % str(e)[:80])
            r.log("run %d state: %s" % (attempt, json.dumps(got)[:600] if got else None))
            if got:
                doc = get(DOC)
                if not got.get("behind"):
                    break
        if not check(bool(doc), "the engine wrote data/risk-reward.json"):
            sys.exit(0)

        r.section("3. what it wrote")
        cols = doc["columns"]
        rows = [dict(zip(cols, x)) for x in doc["rows"]]
        c = doc.get("coverage") or {}
        check(rows and rows[0]["s"] == "SPY", "board starts with the S&P 500 fund (%d symbols)" % len(rows))
        check(len(rows) >= 450, "symbols on the board: %d of %s" % (len(rows), c.get("symbols")))
        r.log("behind: %d %s" % (len(c.get("behind") or []), (c.get("behind") or [])[:30]))
        r.log("own bank: %s, picks outside the risk engine: %s" % (c.get("own_bank"), c.get("picks_outside_risk_engine")))
        r.log("notes: %s" % json.dumps(c.get("notes"))[:1500])
        r.log("picks found: %s" % json.dumps(doc.get("picks_found"))[:1500])
        r.log("calibration: %s" % json.dumps(doc.get("calibration"))[:1500])
        for s in ("SPY", "QQQ", "TLT", "GLD", "HYG", "BTCUSD", "AAPL", "NVDA", "TSLA"):
            x = next((y for y in rows if y["s"] == s), None)
            if not x:
                r.warn("%s not on the board" % s)
                continue
            r.log("%s first %s px %s | 3m stretches up %s gain %s loss %s EV %s omega %s | plan v12 win %s EV %sR "
                  "target %s stop %s MAE %sR n %s | MC 3m p5/50/95 %s loss odds %s | 1y %s Sharpe %s (yr ago %s) "
                  "Sortino %s | 10y Sharpe %s | since 96 Sharpe %s Calmar %s dd %s | capture 5y up %s down %s beta %s" % (
                      s, x["first"], x["px"], f2(x["p_up3"]),
                      pc(x["gain3"]), pc(x["loss3"]), pc(x["ev3"]), f2(x["omega3"]), f2(x["pw"]), f2(x["pev"]),
                      f2(x["ptg"]), f2(x["pst"]), f2(x["pmae"]), x["pn"], x["m3"], f2(x["ml3"]), pc(x["r1"]),
                      f2(x["sh1"]), f2(x["sh1p"]), f2(x["so1"]), f2(x["sh10"]), f2(x["sha"]), f2(x["cal"]), pc(x["dd"]),
                      f2(x["up5"]), f2(x["dn5"]), f2(x["beta"])))

        r.section("4. sanity")
        spy = get("data/risk-reward/s/SPY.json")
        y08 = next((y for y in spy["years"] if y["y"] == 2008), {})
        check(-0.40 < (y08.get("ret") or 0) < -0.34, "S&P 500 fund 2008: %s (SPY's was about -36.8%%)" % pc(y08.get("ret")))
        cap = (spy["win"].get("5y") or {}).get("cap") or {}
        check(abs((cap.get("up") or 0) - 1) < 1e-6 and abs((cap.get("down") or 0) - 1) < 1e-6,
              "S&P 500 fund captures 100%% of itself up and down (%s / %s)" % (cap.get("up"), cap.get("down")))
        a = spy["win"]["all"]
        check(0.2 < (a.get("sharpe") or 0) < 0.9, "since 1996: CAGR %s, vol %s, Sharpe %s, Sortino %s, worst fall %s "
              "(%s to %s), Calmar %s" % (pc(a["ret"]), pc(a["vol"]), f2(a["sharpe"]), f2(a["sortino"]), pc(a["dd"]),
                                         a["dd_peak"], a["dd_low"], f2(a["calmar"])))
        r.log("years: " + ", ".join("%s %s" % (y["y"], pc(y["ret"])) for y in spy["years"]))
        for p in spy["plans"]:
            t = p.get("test") or {}
            r.log("plan %s: n %s win %s target %s stop %s timed out %s EV %sR (%s) MAE p50/75/90 %s MFE %s years %s" % (
                p["name"], t.get("n"), f2(t.get("win")), f2(t.get("hit_target")), f2(t.get("hit_stop")),
                f2(t.get("timed_out")), f2(t.get("ev_r")), pc(t.get("ev")), t.get("mae_r"), t.get("mfe_r"),
                json.dumps((t.get("years") or [])[-5:])))
        for key in ("hist", "now"):
            mc = (spy.get("mc") or {}).get(key)
            if mc:
                r.log("MC %s (scale %s): %s; plans %s" % (key, mc.get("scale"), json.dumps(
                    {m: {"p": h["p"], "loss": h["p_loss"], "dd": h["dd"]} for m, h in mc["h"].items()}), json.dumps(mc.get("plans"))))
        try:
            cal = get("data/risk-reward/calibration.json")
            for mk in cal.get("markets") or []:
                r.log("calibration %s: %s quarters, inside %s below %s above %s" % (
                    mk["s"], mk["n"], f2(mk["inside"]), f2(mk["below"]), f2(mk["above"])))
        except Exception as e:  # noqa: BLE001
            r.warn("calibration not read: %s" % str(e)[:100])
        r.log("%d problem(s)" % len(fails))
    sys.exit(0)


if __name__ == "__main__":
    main()
