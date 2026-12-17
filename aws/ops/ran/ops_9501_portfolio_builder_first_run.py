#!/usr/bin/env python3
"""ops 9501 - first run (9500 was cancelled in the serial lane before it ran) of justhodl-portfolio-builder 1.0.0 (Khalid, 2026-12-17 05:20 UTC: "I like the picking stocks
and etfs and building portfolio ones so build them ... biggest gains smallest risk in all asset classes").

  1. waits for the deploy, reads the new daily schedule, adds it to the bucket copy of config/schedule-manifest.json
     (backed up to the private bucket first; nothing else in it changes)
  2. runs the engine once (asynchronous invoke polled in S3) and reads back data/portfolio-builder.json
  3. checks: S&P 500 fund 2008 about -37%, backtest from January 1996, every portfolio inside its caps, attribution
     adds up; prints each method's record, the rebalancing table, how close built history is to the real funds,
     the views' out-of-sample record and today's portfolios
Writes only what the engine's own run writes, plus the one manifest entry.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9501_portfolio_builder_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-portfolio-builder", "justhodl-portfolio-builder-daily"
DOC, STATE = "data/portfolio-builder.json", "data/portfolio-builder/_state.json"
PUSHED = datetime(2026, 12, 17, 6, 1, tzinfo=timezone.utc)
T0 = time.time()


def pct(x):
    return "n/a" if x is None else "%+.1f%%" % (x * 100)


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
        while time.time() - T0 < 45 * 60:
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
            sys.exit(1)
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
                s3.put_object(Bucket=PRIV, Key="backups/portfolio-builder-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(),
                              ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup in the private bucket)" % SCHED)
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. run")
        logs = boto3.client("logs", region_name="us-east-1")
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
            for e in ev[-30:]:
                msg = e["message"].strip()
                if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                    r.log("log: %s" % msg[:700])
        except Exception as e:  # noqa: BLE001
            r.log("logs not read: %s" % str(e)[:80])
        r.log("state: %s" % (json.dumps(got)[:900] if got else None))
        if not check(bool(got), "the engine wrote its state"):
            sys.exit(1)
        doc = get(DOC)

        r.section("3. what it wrote")
        bt = doc["backtest"]
        r.log("as of %s, elapsed %s s, rf %s" % (doc["as_of"], doc.get("elapsed_seconds"), doc.get("rf")))
        r.log("fred points: %s" % json.dumps(doc["coverage"]["fred"]))
        for a in doc["assets"]:
            r.log("%s from %s real %s built %d months %s source %s" % (
                a["s"], a["from"], a["real_from"], a["built_months"],
                json.dumps((a.get("built") or {}).get("check")), a.get("source")))
        check(bt["months"][0] == "1996-01", "backtest starts %s, ends %s (%d months)" % (
            bt["months"][0], bt["months"][-1], len(bt["months"])))
        spx = next(m for m in bt["methods"] if m["id"] == "spx")
        y08 = spx["years"].get("2008")
        check(y08 is not None and -0.40 < y08 < -0.34, "S&P 500 fund 2008 %s (SPY's was about -36.8%%)" % pct(y08))
        r.log("S&P 500 years: " + ", ".join("%s %s" % (y, pct(v)) for y, v in sorted(spx["years"].items())))
        r.log("%-46s %7s %6s %6s %7s %7s %7s %6s %6s" % ("method", "CAGR", "vol", "Sharpe", "worst", "worstY",
                                                          "1996-10", "11-26", "turn"))
        for m in bt["methods"]:
            st = m["stats"]
            r.log("%-46s %7s %6.1f %6.2f %7s %7s %7s %6s %6.2f" % (
                m["n"][:46], pct(st["cagr"]), st["vol"] * 100, st["sharpe"] or 0, pct(st["max_dd"]),
                pct(st["worst_year"]), pct((st.get("first_half") or {}).get("cagr")),
                pct((st.get("second_half") or {}).get("cagr")), st["turnover"]))
            att = m["attribution"].get("2008") or {}
            yr = m["years"].get("2008")
            if yr is not None:
                tot = sum(v for v in att.values() if v is not None)
                if abs(tot - yr) > 0.002:
                    check(False, "%s 2008 attribution %.4f vs return %.4f" % (m["id"], tot, yr))
            r.log("   2008 by class: %s; worst falls: %s" % (
                json.dumps(att), json.dumps(m["drawdowns"][:2])))
        r.section("4. rebalancing (balanced portfolio)")
        for x in bt["rebalancing"]:
            st = x["stats"]
            r.log("%-26s CAGR %s worst %s turnover %.2f costs %.2f%% trades/yr %s" % (
                x["n"], pct(st["cagr"]), pct(st["max_dd"]), st["turnover"], st["costs"] * 100, x["trades_per_year"]))
        r.section("5. views and today")
        r.log("view model: %s" % json.dumps(doc["view_model"]))
        td = doc["today"]
        r.log("funds today: %s; shrink %s; S&P 500 below trend %s; picker %s" % (
            td["syms"], td["shrink"], td["spy_below_trend"], json.dumps(td.get("picker"))[:300]))
        r.log("views: %s" % json.dumps(td["views"])[:1500])
        caps = {a["s"]: a["cap"] for a in doc["assets"]}
        for mid, p in td["portfolios"].items():
            over = [s for s, w in p["w"].items() if w > caps.get(s, 1) + 1e-3]
            check(not over, "%s inside caps" % mid)
            r.log("%s: exp %s vol %s sharpe %s beta %s cash %s w %s mix %s" % (
                mid, pct(p.get("exp_return")), pct(p["vol"]), p["sharpe"], p["beta"], p["cash"], json.dumps(p["w"]),
                json.dumps(p["mix"])))
        r.log("hedge: %s" % json.dumps(td["hedge"]))
        r.log("%d problem(s)" % len(fails))
    sys.exit(0)


if __name__ == "__main__":
    main()
