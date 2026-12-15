#!/usr/bin/env python3
"""ops 7969 - APPLY ONCE: central bank monitor 1.0.1 (market-rate years left out of monthly hike/cut counts) deployed and rerun.

Khalid, 2026-12-15: "Go add all Bloomberg features and all the important and cool features from the top charting sites
and financial systems used by large institutions and hedge funds to my system"

  justhodl-central-banks (new) data/central-banks.json + history + _state (BIS policy rates and inflation)

The deployed code is the repository's, the daily schedule is on, a run by hand, the documents read back and public,
the figures looked at. No key is logged.
"""
from pathlib import Path
import gzip
import io
import json
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7969_central_banks_rerun"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-central-banks"
FILES = ("lambda_function.py", "cb_core.py")
SCHEDULE = "justhodl-central-banks-daily"
STATE = "data/central-banks/_state.json"


def stranger(key):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    fails = []

    def read(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), len(raw)

    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7969 - central bank monitor 1.0.1 rerun")
        r.section("deployed")
        differ = list(FILES)
        for _ in range(40):
            try:
                info = lam.get_function(FunctionName=FN)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                differ = [n for n in FILES if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes())]
                cfg = info["Configuration"]
                if not differ and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("code of %s; %s MB, %s s" % (str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not check(not differ, "deployed code is the repository's" if not differ else "deployed code differs: %s" % differ):
            raise SystemExit(1)
        sch = None
        for _ in range(12):
            try:
                sch = sched.get_schedule(Name=SCHEDULE)
                break
            except Exception:  # noqa: BLE001
                time.sleep(15)
        check(bool(sch) and sch.get("State") == "ENABLED", "schedule %s: %s" % (SCHEDULE, (sch or {}).get("ScheduleExpression", "not found")))

        r.section("run by hand")
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        body = out["Payload"].read().decode()[:2000]
        check(not out.get("FunctionError"), "run in %.0f s: %s" % (time.time() - t0, body))
        doc, n = read("data/central-banks.json")
        check(stranger("data/central-banks.json") == 200, "data/central-banks.json public (%d bytes)" % n)
        check(stranger("data/central-banks/history.json") == 200, "history public")
        st, _ = read(STATE)
        r.log("state: %s" % json.dumps(st))
        check(all(v == "live" for v in (doc.get("status") or {}).values()), "BIS read live: %s" % doc.get("status"))
        rows = doc.get("rows") or []
        check(len(rows) >= 35, "%d banks on the board, as of %s" % (len(rows), doc.get("as_of")))
        check(rows and rows[0]["area"] == "US", "Federal Reserve first")
        r.log("summary: %s" % doc.get("summary"))
        r.log("stale: %s" % doc.get("stale"))
        r.log("notes: %s" % doc.get("notes"))
        for x in rows:
            r.log("  %s %-15s %-8s %s lm %s run %s 3m %s 12m %s mv %s/%s ago %s range %s..%s cpi %s (%s) real %s imf %s fwd %s market %s ppp %s" % (
                x["area"], x["country"][:15], x["rate"], x["date"], x.get("last_move"), x.get("streak"), x.get("chg_3m"), x.get("chg_12m"), x.get("hikes_12m"), x.get("cuts_12m"),
                x.get("year_ago"), x.get("low96"), x.get("high96"), x.get("cpi"), x.get("cpi_month"), x.get("real"), x.get("imf_infl_next"), x.get("real_fwd"), x.get("market"), x.get("ppp_bn")))
        us = rows[0] if rows else {}
        check(0 <= (us.get("rate") or -1) <= 10, "Fed rate %s" % us.get("rate"))
        agg = (doc.get("aggregates") or {}).get("rows") or []
        check(agg and agg[0][0] <= "1996-01", "world months from %s to %s" % (agg[0][0] if agg else None, agg[-1][0] if agg else None))
        for a in agg[-14:]:
            r.log("  agg %s" % a)
        for a in [x for x in agg if x[0].endswith("-06")]:
            r.log("  agg %s" % a)
        busy = max((x[2] + x[3]) / float(x[1]) for x in agg if x[1])
        check(busy < 0.8, "busiest month has %.0f%% of banks moving (market-rate years left out)" % (busy * 100))
        check(any("24 times" in n for n in doc.get("notes") or []), "note on left-out years present")
        hist, hn = read("data/central-banks/history.json")
        r.log("history %d bytes stored; %d monthly, %d cpi, %d moves lists" % (hn, len(hist.get("monthly") or {}), len(hist.get("cpi") or {}), len(hist.get("moves") or {})))
        r.log("US moves: %s" % (hist.get("moves") or {}).get("US"))
        r.kv(status="RED" if fails else "GREEN")
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
