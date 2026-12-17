#!/usr/bin/env python3
"""ops 9402 - first run of justhodl-asset-picker 1.0.0 (Khalid, 2026-12-17: picking stocks and ETFs, "biggest gains
smallest risk in all asset classes", picked with no look-ahead).

  1. waits for the deploy; checks the daily schedule; adds it to the bucket copy of config/schedule-manifest.json.
  2. fills the private banks (mode "fill", one synchronous run at a time until every company and fund is read).
  3. one daily run, then prints what the page will show: regime, the stock record (in and out of sample), coverage by
     year, the picks, the asset board, the fund scorecard and the first ideas. Prints no key and no link with a key.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9402_asset_picker_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-asset-picker", "justhodl-asset-picker-daily"
DOC, IDEAS, STATE = "data/asset-picker.json", "data/asset-picker/ideas.json", "data/asset-picker/_state.json"
PUSHED = datetime(2026, 12, 17, 6, 0, 0, tzinfo=timezone.utc)
T0 = time.time()


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1",
                           config=Config(read_timeout=960, connect_timeout=20, retries={"max_attempts": 0}))
        s3 = boto3.client("s3", region_name="us-east-1")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

        r.section("1. deploy and schedule")
        ready = False
        while time.time() - T0 < 5 * 60:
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
        if not ready:
            r.warn("the deploy queue has not reached the engine yet; nothing run, dispatch this op again once it lands")
            return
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
                s3.put_object(Bucket=PRIV, Key="backups/asset-picker-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(),
                              ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup in the private bucket)" % SCHED)
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        def run(event):
            t1 = time.time()
            try:
                resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps(event).encode())
                body = json.loads(resp["Payload"].read() or b"{}")
                if resp.get("FunctionError"):
                    return {"ok": False, "error": str(body)[:600]}, time.time() - t1
                return body, time.time() - t1
            except Exception as e:  # noqa: BLE001
                return {"ok": False, "error": "%s %s" % (type(e).__name__, str(e)[:300])}, time.time() - t1

        r.section("2. fill the banks")
        done, errs = False, 0
        for i in range(30):
            if time.time() - T0 > 38 * 60:
                break
            out, secs = run({"mode": "fill", "fill_seconds": 600, "threads": 12})
            r.log("fill %d: %.0fs read=%s of=%s calls=%s stats=%s" % (i + 1, secs, out.get("read"), out.get("of"),
                                                                     out.get("calls"), json.dumps(out.get("stats"))[:600]))
            if out.get("error"):
                errs += 1
                r.warn("fill %d error: %s" % (i + 1, out["error"]))
                if errs >= 3:
                    break
                time.sleep(60)
                continue
            for line in (out.get("log") or [])[-6:]:
                r.log("   " + str(line)[:300])
            if out.get("mode") != "fill":           # every bank was read, so the run went on and published
                done = True
                break
        if not done:
            r.warn("the banks are still filling (the Asset picker fill workflow carries on); run this op again once it ends")
            return
        r.ok("every company and fund bank read")

        r.section("3. daily run")
        out, secs = run({})
        r.log("daily run %.0fs: %s" % (secs, json.dumps({k: v for k, v in out.items() if k != "log"})[:800]))
        for line in out.get("log") or []:
            r.log("LOG " + str(line)[:400])
        try:
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
        except Exception as e:  # noqa: BLE001
            check(False, "read %s: %s" % (DOC, type(e).__name__))
            sys.exit(1)
        check(doc.get("generated_at", "") >= datetime.fromtimestamp(T0, timezone.utc).isoformat()[:16],
              "%s written by this run (%s)" % (DOC, doc.get("generated_at")))
        reg = doc.get("regime") or {}
        r.log("regime now %s, basis %s" % (reg.get("now"), reg.get("basis")))
        st = doc.get("stocks") or {}
        b = st.get("blend") or {}
        for part in ("all", "early", "late"):
            x = b.get(part) or {}
            r.log("blend %s: months=%s hit=%s avg_excess_m=%s worst_month=%s worst_12m=%s cagr picks/all=%s/%s ir=%s ic=%s" % (
                part, x.get("months"), x.get("hit_rate"), x.get("avg_excess_m"), x.get("worst_month"), x.get("worst_12m"),
                x.get("cagr_picks"), x.get("cagr_all"), x.get("info_ratio"), x.get("avg_ic")))
        for k, s in (st.get("signals") or {}).items():
            rec = s.get("record") or {}
            oos = rec.get("late") or {}
            r.log("signal %s: since 2011 months=%s hit=%s avg_excess_m=%s ic=%s" % (k, oos.get("months"), oos.get("hit_rate"),
                                                                            oos.get("avg_excess_m"), oos.get("avg_ic")))
        cov = st.get("coverage") or {}
        r.log("coverage note: %s" % cov.get("note"))
        r.log("share priced by year: %s" % json.dumps(cov.get("share_priced_by_year"))[:900])
        r.log("dropped reused tickers: %d" % len(cov.get("dropped_reused_tickers") or []))
        picks = st.get("picks") or []
        check(len(picks) >= 10, "stock picks: %d" % len(picks))
        for p in picks[:15]:
            r.log("PICK %s %s exp_12m=%s vol=%s ret_risk=%s tenth=%s win=%s" % (p.get("sym"), p.get("sector"), p.get("exp_12m"), p.get("vol"),
                                                                        p.get("ret_risk"), p.get("tenth"), p.get("win")))
        a = doc.get("assets") or {}
        r.log("asset method %s, record %s" % (a.get("method"), json.dumps((a.get("record") or {}).get(a.get("method")))[:500]))
        board = a.get("board") or []
        check(bool(board) and board[0].get("sym") == "SPY",
              "asset board starts with the S&P 500 (%s)" % (board[0].get("sym") if board else None))
        for x in board[:15]:
            r.log("ASSET %s %s %s exp_12m=%s vol=%s score=%s picked_hit=%s" % (x.get("sym"), x.get("class"), x.get("name"), x.get("exp_12m"), x.get("vol"), x.get("score"), x.get("picked_hit")))
        f = doc.get("funds") or {}
        r.log("funds: count=%s with_holdings=%s record=%s" % (f.get("count"), f.get("with_holdings"), json.dumps(f.get("record"))[:600]))
        for x in (f.get("rows") or [])[:10]:
            r.log("FUND %s %s fee=%s score=%s ret_risk=%s overlap=%s" % (x.get("sym"), x.get("name"), x.get("fee"), x.get("score"), x.get("ret_risk"), x.get("sp500_overlap")))
        try:
            ideas = json.loads(s3.get_object(Bucket=BUCKET, Key=IDEAS)["Body"].read())
            rows = ideas.get("ideas") or []
            check(len(rows) >= 20, "ideas file for the portfolio builder: %d ideas" % len(rows))
            for x in rows[:12]:
                r.log("IDEA %s %s exp_12m=%s vol=%s score=%s" % (x.get("sym"), x.get("class"), x.get("exp_12m"), x.get("vol"), x.get("score")))
        except Exception as e:  # noqa: BLE001
            check(False, "read %s: %s" % (IDEAS, type(e).__name__))
        r.log("doc bytes %d" % len(json.dumps(doc)))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
