#!/usr/bin/env python3
"""ops 7543 - APPLY ONCE: justhodl-industry-cycle is deployed and runs once (its first reading).

Khalid, 2026-12-12: "build an engine for Strong ve weak industries based on pending orders, manufacturing employment in
that sector, trade statistic for that industry, firing, and what capacity is each industry runnjng at, pending orders"

  A. what is deployed: the function's code is the repository's, byte for byte; its daily schedule exists
  B. one run by hand (FRED, BLS, Census trade, the census-us M3 bank, the EOD price bank); graded signals are logged
  C. the published reading: data/industry-cycle.json and its history are public, the S&P 500 and all manufacturing sit on
     top, industries are ordered by the boom or bust score, and the back test is carried with the reading

A rerun repeats the run (harmless: same data month logs no new signals). No key is logged.
"""
from datetime import datetime, timezone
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
NAME = "ops_7543_industry_cycle_first_light"
BUCKET = "justhodl-dashboard-live"
FN, OUT, HIST = "justhodl-industry-cycle", "data/industry-cycle.json", "data/industry-cycle/history.json"
FILES = ("lambda_function.py", "ic_catalog.py", "ic_fetch.py", "ic_model.py")
SCHEDULE = "justhodl-industry-cycle-daily"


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
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=660, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7543 - strong vs weak industries: deployed, and its first reading")
        r.section("A. what is deployed")
        differ = list(FILES)
        for attempt in range(20):
            try:
                info = lam.get_function(FunctionName=FN)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                differ = [n for n in FILES if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes())]
                cfg = info["Configuration"]
                if not differ and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("%s: code of %s; %s MB, %s s" % (FN, str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not check(not differ, "deployed code is the repository's" if not differ else "deployed code differs: %s" % differ):
            raise SystemExit(1)
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHEDULE)
            check(sch.get("State") == "ENABLED", "schedule %s: %s %s" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:
            check(False, "schedule %s not found: %s" % (SCHEDULE, e))

        r.section("B. one run by hand")
        try:
            prev = unpacked(OUT).get("generated_at") or ""
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(prev.replace("Z", "+00:00"))).total_seconds() / 60
        except Exception:  # noqa: BLE001
            age = 1e9
        if age < 90:
            r.log("the reading was built %.0f minutes ago (%s): not run again" % (age, prev[:19]))
        else:
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
            body = json.loads(resp["Payload"].read() or b"{}")
            r.log("ran in %.0f s" % (time.time() - t0))
            if resp.get("FunctionError"):
                import base64
                tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")[-2500:]
                check(False, "the run failed: %s | %s" % (json.dumps(body)[:600], tail))
                raise SystemExit(1)
            r.log("answer: %s" % json.dumps(body))

        r.section("C. the published reading")
        doc = unpacked(OUT)
        hist = unpacked(HIST)
        check(stranger(OUT) == 200, "a stranger can read %s" % OUT)
        check(stranger(HIST) == 200, "a stranger can read %s" % HIST)
        bench = [b.get("name") for b in doc.get("bench", [])]
        check(bench[:1] == ["S&P 500 (SPY)"] and "All manufacturing" in bench, "on top: %s" % bench)
        for part in ("manufacturing", "other"):
            rows = doc.get(part) or []
            f = [x.get("forward_score") for x in rows if x.get("forward_score") is not None]
            check(len(rows) >= (20 if part == "manufacturing" else 10) and f == sorted(f, reverse=True),
                  "%s: %d industries, ordered by the boom or bust score" % (part, len(rows)))
            for x in rows[:4] + rows[-4:]:
                mk = x.get("market") or {}
                r.log("  %-34s fwd %5s  now %5s  %-15s %s  fund %s vs SPY 3m %s" % (x.get("name"), x.get("forward_score"), x.get("strength_score"), x.get("stage"),
                      x.get("forward_month"), x.get("etf"), mk.get("r3m_vs_spy")))
        check(bool(doc.get("data_month")), "data month %s, built %s" % (doc.get("data_month"), doc.get("generated_at")))
        t = doc.get("test") or {}
        ch = [v for v in t.get("variants") or [] if v.get("chosen")]
        r.log("test (chosen): %s" % json.dumps(ch[0] if ch else None)[:900])
        check(bool(t), "the back test is carried with the reading")
        r.log("history: %s" % "%d industries" % len(hist.get("series") or {}))
        spy = (doc.get("bench") or [{}])[0]
        r.log("S&P 500 row: %s" % json.dumps(spy)[:600])
        r.log("headline: %s" % json.dumps(doc.get("headline"))[:900])
        r.log("checked %s" % datetime.now(timezone.utc).isoformat()[:19])
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
