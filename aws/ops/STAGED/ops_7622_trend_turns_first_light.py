#!/usr/bin/env python3
"""ops 7622 - APPLY ONCE: justhodl-trend-turns is deployed and run once (its first reading).

Khalid, 2026-12-12: "Continue with visuals for the engines ... at least back to 1996 and add year change to detect trends
reversal", then "Continue". The trend turns board gathers every series the long view draws.

  A. what is deployed: the function's code is the repository's, byte for byte; the daily schedule exists
  B. one run by hand; data/trend-turns.json is read back and checked (141 measures, S&P 500 first, breadth since 1996,
     headline month within the last five months, public)

A rerun skips a run made within 90 minutes. No key is logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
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
NAME = "ops_7622_trend_turns_first_light"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-trend-turns"
OUT = "data/trend-turns.json"
FILES = ("lambda_function.py", "tt_core.py", "series.json")
SCHEDULE = "justhodl-trend-turns-daily"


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
    sched = boto3.client("scheduler", region_name="us-east-1")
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

        r.heading("ops 7622 - trend turns: deployed, and its first reading")
        r.section("A. what is deployed")
        differ, cfg = list(FILES), {}
        for _ in range(30):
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
            sch = sched.get_schedule(Name=SCHEDULE)
            check(sch.get("State") == "ENABLED", "schedule %s: %s %s" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            check(False, "schedule %s not found: %s" % (SCHEDULE, str(e)[:200]))

        r.section("B. one run by hand")
        try:
            prev = unpacked(OUT).get("generated") or ""
            age = (datetime.now(timezone.utc) - datetime.fromisoformat(prev.replace("Z", "+00:00"))).total_seconds() / 60
        except Exception:  # noqa: BLE001
            prev, age = "", 1e9
        code_at = str(cfg.get("LastModified") or "")[:19].replace("T", " ")
        if age < 90 and prev[:19].replace("T", " ") > code_at:
            r.log("the reading was built %.0f minutes ago (%s), after the code (%s): not run again" % (age, prev[:19], code_at))
        else:
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
            body = json.loads(resp["Payload"].read() or b"{}")
            tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
            r.log("ran in %.0f s" % (time.time() - t0))
            for line in tail.splitlines()[-25:]:
                if "key" not in line.lower() and "token" not in line.lower():
                    r.log("  log: " + line[:300])
            if resp.get("FunctionError"):
                check(False, "run failed: %s" % json.dumps(body)[:800])
                raise SystemExit(1)
            r.log("answer: %s" % json.dumps(body)[:1200])
        doc = unpacked(OUT)
        check(stranger(OUT) == 200, "%s is public" % OUT)
        h = doc.get("head") or {}
        r.kv(month=h.get("month"), econ=h.get("econ"), econ_3m_ago=h.get("econ_3m_ago"), markets=h.get("markets"), bucket=h.get("bucket"),
             read=doc.get("measures_read"), listed=doc.get("measures_listed"), missing=len(doc.get("missing") or []))
        r.log("counts: %s" % json.dumps(doc.get("counts")))
        for x in doc.get("missing") or []:
            r.warn(str(x)[:300])
        check((doc.get("measures_read") or 0) >= 130, "measures read: %s of %s" % (doc.get("measures_read"), doc.get("measures_listed")))
        check((doc.get("measures") or [{}])[0].get("key") == "spx", "the S&P 500 first")
        check((doc.get("breadth") or [{}])[0].get("m") == "1996-01", "breadth starts January 1996 (%d months)" % len(doc.get("breadth") or []))
        now = datetime.now(timezone.utc)
        months = (now.year * 12 + now.month) - (int(h["month"][:4]) * 12 + int(h["month"][5:7])) if h.get("month") else 99
        check(months <= 5, "headline month %s is %d months back" % (h.get("month"), months))
        check(len(doc.get("recent_turns") or []) > 0, "recent turns listed: %d" % len(doc.get("recent_turns") or []))
        r.kv(status="RED" if fails else "GREEN")
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
