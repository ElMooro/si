#!/usr/bin/env python3
"""ops 7626 - APPLY ONCE: justhodl-brain-check is deployed and run once; the sealed review copy is deleted.

Khalid, 2026-12-12: use the brain notes "to improve my system ... check its accuracy against history before
implementing". The notes' recurring market ideas are now rules in justhodl-brain-check, tested since 1996.

  A. what is deployed: the function's code is the repository's, byte for byte; the daily schedule exists
  B. one run by hand; data/brain-check.json is read back and checked (36 rules, 34 series, verdicts, S&P 500 first,
     charts from 1996, the new-note count read from the brain store; public)
  C. the one-time sealed copy of the notes that ops 7624 left for the review (ops-sealed/brain-review/) is deleted

A rerun skips a run made within 90 minutes. No key or note text is logged.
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
NAME = "ops_7626_brain_check_first_light"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-brain-check"
OUT = "data/brain-check.json"
FILES = ("lambda_function.py", "bc_core.py")
SCHEDULE = "justhodl-brain-check-daily"
SEALED = "ops-sealed/brain-review/"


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

        r.heading("ops 7626 - brain check: deployed, its first reading, and the sealed copy removed")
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
        r.kv(counts=json.dumps(doc.get("counts")), series=doc.get("series_read"), listed=doc.get("series_listed"),
             firing=",".join(f["key"] for f in doc.get("firing_now") or []) or "none", spx_month=(doc.get("spx") or {}).get("month"))
        for x in doc.get("missing") or []:
            r.warn(str(x)[:300])
        rules = doc.get("rules") or []
        check(len(rules) == 36, "rules tested: %d" % len(rules))
        check((doc.get("series_read") or 0) >= 33, "series read: %s of %s" % (doc.get("series_read"), doc.get("series_listed")))
        check(not [x["key"] for x in rules if x["verdict"] == "no_data"], "every rule had its data")
        check((doc.get("spx_chart") or [[""]])[0][0] == "1996-01", "the S&P 500 line starts January 1996")
        for x in rules:
            h = x.get("halves") or [{}, {}]
            r.log("%-22s %-9s events %s/%s  diff %s / %s  robust %s  on %s" % (x["key"], x["verdict"], h[0].get("events"), h[1].get("events"),
                  h[0].get("diff"), h[1].get("diff"), (x.get("robust") or {}).get("same"), x.get("on_now")))
        it = doc.get("intake") or {}
        check(bool(it.get("ok")), "the new-note count read the brain store: %s notes, %s new since the review" % (it.get("notes_now"), it.get("new_since_review")))
        check("text" not in json.dumps(it).lower().replace('"text"', ""), "the new-note count holds counts only")

        r.section("C. the sealed review copy")
        gone = 0
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=SEALED):
            for o in page.get("Contents") or []:
                s3.delete_object(Bucket=BUCKET, Key=o["Key"])
                gone += 1
        left = s3.list_objects_v2(Bucket=BUCKET, Prefix=SEALED).get("KeyCount", 0)
        check(left == 0, "sealed copies deleted: %d, left: %d" % (gone, left))
        r.kv(status="RED" if fails else "GREEN")
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
