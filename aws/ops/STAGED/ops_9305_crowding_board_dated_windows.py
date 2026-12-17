#!/usr/bin/env python3
"""ops 9305 - justhodl-crowding-board 1.0.1 reads the 13F files the SEC has named by date since 2024, then the factor
model runs again to pick up the hedge fund tilts (Khalid, 2026-12-17 05:06 UTC, "I like these build all of them",
items 1 and 6).

ops 9303 filled 2013 Q2 to 2023 Q3 but 2023 Q4 to 2026 Q2 had only 1 to 4 funds: 1.0.0 took only the old
2024q1_form13f.zip names from sec.gov, and the SEC has named its files 01mar2024-31may2024_form13f.zip since 2024.
  1. waits for the 1.0.1 deploy
  2. runs the engine one invoke at a time until it has read every window and built the boards
  3. reads back the quarters (funds, overlap) and the summary
  4. runs justhodl-factor-model once more and reads its hedge fund tilt
Writes only what the two engines write. No CUSIP, no key, no signed link goes in this report.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9305_crowding_board_dated_windows"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-crowding-board", "justhodl-crowding-board-daily"
DOC, STATE = "data/crowding-board.json", "crowding-bank/v1/_state.json"
PUSHED = datetime(2026, 12, 17, 9, 25, 0, tzinfo=timezone.utc)
FM_FN, FM_DOC, FM_STATE = "justhodl-factor-model", "data/factor-model.json", "factor-model-bank/v1/_state.json"
T0 = time.time()
STOP = 50 * 60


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
        for q in doc.get("quarters") or []:
            if q.get("period", "") >= "2022-12-31":
                r.log("quarter %s funds %s pickers %s stocks %s overlap %s top20 %s" % (
                    q.get("period"), q.get("funds"), q.get("pickers"), q.get("stocks"), q.get("overlap"), q.get("top20_share")))
        thin = [q["period"] for q in doc.get("quarters") or [] if (q.get("funds") or 0) < 40]
        (r.warn if thin else r.ok)("quarters under 40 funds: %s" % (thin or "none"))
        r.kv(summary=doc.get("summary"))
        r.kv(years=(doc.get("years") or [])[-6:], rolling12=(doc.get("rolling12") or [])[-3:])
        h = get("data/crowding-board/history.json")
        r.kv(months=len(h.get("monthly") or []), last=(h.get("monthly") or [{}])[-1])
        hb = get("data/crowding-board/hf-book.json")
        r.kv(hf_book_quarters=[q["period"] for q in hb.get("quarters") or []])
        if not built:
            return

        r.section("4. factor model again, with the hedge fund book")
        start = datetime.now(timezone.utc).isoformat()
        lam.invoke(FunctionName=FM_FN, InvocationType="Event", Payload=b"{}")
        fst = None
        while time.time() - T0 < 59 * 60:
            time.sleep(30)
            try:
                s = get(FM_STATE)
            except Exception:  # noqa: BLE001
                continue
            if (s.get("ran_at") or "") > start:
                fst = s
                break
        if fst is None:
            r.warn("factor model did not finish inside this job; its daily run at 03:45 UTC picks up the book")
            return
        r.ok("factor model ran in %ss: %s stocks, %s sessions" % (fst.get("seconds"), fst.get("stocks"), fst.get("sessions")))
        fd = get(FM_DOC)
        r.log("version %s" % fd.get("version"))
        for line in fd.get("summary") or []:
            r.log(line)
        for c in fd.get("crowding") or []:
            r.log("crowding %-16s %s %s hf %s" % (c["name"], c["score"], c["level"], (c.get("hf_tilts") or [])[-3:]))

if __name__ == "__main__":
    main()
