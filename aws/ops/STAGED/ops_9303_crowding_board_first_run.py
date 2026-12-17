#!/usr/bin/env python3
"""ops 9303 - first runs of justhodl-crowding-board 1.0.0 (Khalid, 2026-12-17 05:06 UTC, "I like these build all of
them", item 6: stocks most owned by hedge funds at once from 13F overlap, short interest and borrow cost, ranked by
forced-exit risk).

  1. waits for the deploy, checks the daily schedule, adds it to the bucket copy of config/schedule-manifest.json
     (backed up to the private bucket first; nothing else changes)
  2. runs the engine one invoke at a time (asynchronous, polled through its private state file) so it reads the
     SEC 13F windows into its private bank newest first, then builds the boards; stops before the job's time limit
  3. reads back what it published (no CUSIP, no key, no link with a signature goes in this report)
Writes only what the engine writes, plus the one manifest entry.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9303_crowding_board_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-crowding-board", "justhodl-crowding-board-daily"
DOC, STATE = "data/crowding-board.json", "crowding-bank/v1/_state.json"
PUSHED = datetime(2026, 12, 17, 5, 40, 0, tzinfo=timezone.utc)
T0 = time.time()
STOP = 52 * 60


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    with report(NAME) as r:
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=60))
        s3 = boto3.client("s3", region_name="us-east-1")
        logs = boto3.client("logs", region_name="us-east-1")

        def get(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def modified(key):
            try:
                return s3.head_object(Bucket=BUCKET, Key=key)["LastModified"]
            except Exception:  # noqa: BLE001
                return None

        def tail(n=40):
            try:
                grp = "/aws/lambda/" + FN
                ls = logs.describe_log_streams(logGroupName=grp, orderBy="LastEventTime", descending=True, limit=1)["logStreams"]
                ev = logs.get_log_events(logGroupName=grp, logStreamName=ls[0]["logStreamName"], limit=n)["events"]
                for e in ev[-n:]:
                    r.log(e["message"][:300].rstrip())
            except Exception as e:  # noqa: BLE001
                r.warn("logs not read: %s" % str(e)[:100])

        r.section("1. deploy and schedule")
        ready = False
        while time.time() - T0 < 3 * 60:   # the deploy lane is long: do not hold the ops lane; rerun once deployed
            try:
                cfg = lam.get_function(FunctionName=FN)["Configuration"]
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("deployed %s, %s MB, %s s, disk %s MB" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout"),
                                                                  (cfg.get("EphemeralStorage") or {}).get("Size")))
                    ready = True
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not ready:
            r.warn("the engine is not deployed yet (deploy lane busy); this script is rerun once it is")
            return
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
            r.ok("schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("schedule not read: %s" % str(e)[:100])
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
            m = json.loads(raw)
            if SCHED in {x.get("name") for x in m.get("schedules") or []}:
                r.ok("bucket schedule manifest already lists %s" % SCHED)
            else:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                s3.put_object(Bucket=PRIV, Key="backups/crowding-board-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s" % SCHED)
        except Exception as e:  # noqa: BLE001
            r.warn("manifest not updated: %s" % str(e)[:120])

        r.section("2. read the 13F windows, then build")
        built = False
        rounds = 0
        while time.time() - T0 < STOP - 16 * 60:
            rounds += 1
            before = modified(STATE)
            start = datetime.now(timezone.utc)
            lam.invoke(FunctionName=FN, InvocationType="Event",
                       Payload=json.dumps({"budget_s": 640, "max_windows": 60, "build_when_complete": True}).encode())
            st, last_doc = None, modified(DOC)
            while time.time() - T0 < STOP:
                time.sleep(30)
                at = modified(STATE)
                if at and at > start and at != before:
                    # the read step writes the state once; a build writes it again at the end
                    time.sleep(5)
                    st = get(STATE)
                    if st.get("windows_left"):
                        break
                    if (modified(DOC) or start) > start and (st.get("built_at") or "") >= start.isoformat()[:19]:
                        break
                    before = at
            if st is None:
                r.warn("round %d: no state written in time" % rounds)
                tail()
                break
            rd = st.get("last_read") or []
            errs = [x for x in rd if x.get("error")]
            r.log("round %d: read %d windows (%s .. %s), %d errors, %s left" % (
                rounds, len(rd), rd[-1]["window"] if rd else "-", rd[0]["window"] if rd else "-", len(errs), st.get("windows_left")))
            for x in errs[:5]:
                r.warn("window %s: %s" % (x["window"], x["error"][:160]))
            for x in rd[:3]:
                r.log("  %s" % json.dumps({k: v for k, v in x.items() if k != "window"})[:300])
            if not st.get("windows_left") and (st.get("built_at") or "") >= start.isoformat()[:19]:
                built = True
                r.ok("built %s: %s quarters in %ss" % (st.get("period"), st.get("quarters"), st.get("seconds")))
                break
        if not built:
            r.warn("not built in this run; the daily run carries on reading the remaining windows and builds each day")
            st = get(STATE) if modified(STATE) else {}
            r.kv(windows_banked=len(st.get("windows") or {}), windows_left=st.get("windows_left"))
            if not modified(DOC):
                tail()
                return

        r.section("3. what it says")
        doc = get(DOC)
        r.kv(summary=doc.get("summary"))
        r.kv(sp500=doc.get("sp500"))
        for row in (doc.get("longs") or [])[:15]:
            r.log("long  %-6s %s %-9s %s" % (row.get("t"), row.get("score"), row.get("level"), json.dumps({k: row.get(k) for k in ("n", "t10", "owned", "exit_days", "dn", "dt10", "fee")})))
        for row in (doc.get("shorts") or [])[:10]:
            r.log("short %-6s %s %-9s %s" % (row.get("t"), row.get("score"), row.get("level"), json.dumps({k: row.get(k) for k in ("short_pct", "dtc", "fee", "n", "parts")})))
        r.kv(years=(doc.get("years") or [])[-6:], rolling12=(doc.get("rolling12") or [])[-3:])
        f = get("data/crowding-board/funds.json")
        r.log("funds %d, not found %d: %s" % (len(f.get("funds") or []), len(f.get("not_found") or []), (f.get("not_found") or [])[:20]))
        for x in (f.get("funds") or [])[:8]:
            r.log("fund %s %s %s top %s" % (x.get("name"), x.get("style"), x.get("positions"), [t for t, _ in (x.get("top") or [])[:6]]))
        h = get("data/crowding-board/history.json")
        r.kv(months=len(h.get("monthly") or []), first=(h.get("monthly") or [{}])[0], last=(h.get("monthly") or [{}])[-1], price_sources=h.get("price_sources"))
        hb = get("data/crowding-board/hf-book.json")
        r.kv(hf_book_quarters=[q["period"] for q in hb.get("quarters") or []])
        r.kv(sizes=get(STATE).get("sizes"))


if __name__ == "__main__":
    main()
