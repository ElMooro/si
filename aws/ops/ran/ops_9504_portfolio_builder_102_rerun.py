#!/usr/bin/env python3
"""ops 9504 - puts justhodl-portfolio-builder 1.0.2 in place and reruns it. 1.0.2 fixes how today's views use the asset
picker (live since Dec 17): its board numbers are already over cash (1.0.1 took cash off again), rows on fewer than 24
look-alike months (bitcoin 9, ether 8) give no view, and the picker's views go in beside the model's own trend views at a
quarter of the trust, because none of its methods has beaten its plain basket since 2011 (1.0.1 replaced the trend views).

Was: ops 9503 - 1.0.1. The deploy queue holds
17 runs ahead of it, so this writes the code the way deploy-lambdas packs it (aws/shared modules, then the engine's own
source); settings, schedule and permissions stay as the deploy left them. The queued push deploy later writes the same code.

Was: ops 9501 - first run (9500 was cancelled in the serial lane before it ran) of justhodl-portfolio-builder 1.0.0 (Khalid, 2026-12-17 05:20 UTC: "I like the picking stocks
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

NAME = "ops_9504_portfolio_builder_102_rerun"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-portfolio-builder", "justhodl-portfolio-builder-daily"
DOC, STATE = "data/portfolio-builder.json", "data/portfolio-builder/_state.json"
PUSHED = datetime(2026, 12, 17, 9, 16, tzinfo=timezone.utc)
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

        r.section("1. code")
        import _lambda_deploy_helpers as H
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        r.log("zip %d bytes" % len(z))
        for _ in range(8):
            try:
                lam.update_function_code(FunctionName=FN, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(20)
        ready = False
        for _ in range(60):
            cfg = lam.get_function(FunctionName=FN)["Configuration"]
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if cfg.get("LastUpdateStatus") == "Successful" and cfg.get("State") == "Active" and at > PUSHED:
                ready = True
                break
            time.sleep(5)
        if not check(ready, "1.0.2 code in place (%s)" % cfg.get("LastModified")):
            sys.exit(1)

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
        check(doc.get("version") == "1.0.2", "version %s" % doc.get("version"))
        check(doc["as_of"] == doc["backtest"]["months"][-1], "today's portfolio decided at the last complete month: %s (backtest ends %s)" % (
            doc["as_of"], doc["backtest"]["months"][-1]))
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
        pk = td.get("picker") or {}
        pdoc = get("data/asset-picker.json")
        board = {str(x.get("sym") or x.get("s")).upper(): x for x in ((pdoc.get("assets") or {}).get("board") or [])}
        r.log("picker as of %s, views used %s" % (pdoc.get("as_of"), json.dumps(pk.get("views"))))
        if check(bool(pk.get("views")), "picker views used"):
            for s, v in pk["views"].items():
                b = board.get(s) or {}
                if b:
                    check(abs(v["q"] - b.get("exp_12m", 9)) < 1e-3, "%s view %s = picker board %s (already over cash)" % (
                        s, v["q"], b.get("exp_12m")))
                    check((b.get("same_months") or 0) >= 24, "%s on %s like months" % (s, b.get("same_months")))
                check(v["trust"] == (1.0 if b.get("backed") else 0.25), "%s trust %s" % (s, v["trust"]))
        check(len(td["views"]) >= 10, "model's own trend views kept (%d)" % len(td["views"]))
        try:
            import urllib.request
            js = urllib.request.urlopen("https://justhodl.ai/jh-portfolio-builder.js?n=%d" % time.time(), timeout=20).read().decode()
            r.log("page text 'Picker estimate' live: %s" % ("Picker estimate" in js))
        except Exception as e:  # noqa: BLE001
            r.log("page not read: %s" % str(e)[:80])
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
