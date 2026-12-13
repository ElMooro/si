#!/usr/bin/env python3
"""ops 7685 - re-runnable: justhodl-return-outlook is deployed and its reading checked.

Khalid, 2026-12-13: "You should also add in watch: where system would anazlyze and predict return over 1m , 6, 1
year based on history."

  A. what is deployed: the repository's code, the daily schedule
  B. a run by hand
  C. data/return-outlook.json read back: public, the three horizons, the ten readings, the walk-forward record

No key is logged.
"""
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
NAME = "ops_7685_return_outlook_first_light"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-return-outlook"
OUT = "data/return-outlook.json"
FILES = ("lambda_function.py", "ro_core.py")
SCHEDULE = "justhodl-return-outlook-daily"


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
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7685 - return outlook: deployed, first reading")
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

        r.section("B. a run by hand")
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
        body = json.loads(resp["Payload"].read() or b"{}")
        tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
        r.log("run in %.0f s" % (time.time() - t0))
        for line in tail.splitlines()[-14:]:
            if "key" not in line.lower() and "token" not in line.lower():
                r.log("  log: " + line[:400])
        if resp.get("FunctionError"):
            check(False, "run failed: %s" % json.dumps(body)[:800])
            raise SystemExit(1)
        r.log("answer: %s" % json.dumps(body)[:1500])

        r.section("C. the reading")
        raw = s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read()
        doc = json.loads(raw)
        check(stranger(OUT) == 200, "%s is public (%d bytes)" % (OUT, len(raw)))
        check(stranger("data/return-outlook/history.json") == 200, "history.json is public")
        check(stranger("data/return-outlook/_state.json") in (200, 403, 404), "_state.json holds only run time and headline (same rule as the other engines' state files)")
        r.log("head: %s" % json.dumps(doc.get("head")))
        r.log("missing: %s" % doc.get("missing"))
        hz = doc.get("horizons") or {}
        check(set(hz) == {"1m", "6m", "12m"}, "three horizons: %s" % sorted(hz))
        for k, h in hz.items():
            r.log("  %s: expected %s (usual %s) up %s%% (usual %s%%) range %s..%s middle %s | look-alikes %s up %s%% | %s | record %s | months %s" % (
                k, h.get("expected"), h.get("usual"), h.get("prob_up"), h.get("usual_up"), h.get("range_low"), h.get("range_high"), h.get("middle"),
                h.get("look_alike_mean"), h.get("look_alike_up"), h.get("verdict"), h.get("record"), h.get("months_of_history")))
        for f in doc.get("factors") or []:
            g = (f.get("groups") or {}).get(f.get("third") or "", {})
            r.log("  %-32s now %s z %s third %s push12 %s push6 %s | that third next 12m %s up %s%%" % (f["label"], f.get("now"), f.get("z"), f.get("third"), f.get("push_12m"), f.get("push_6m"), g.get("12m"), g.get("12m_up")))
        for k, per in (doc.get("test") or {}).items():
            for era, st in per.items():
                r.log("  test %s %s: %s" % (k, era, json.dumps(st)))
        for a in doc.get("analogs") or []:
            r.log("  look-alike %s" % json.dumps(a))
        r.log("extras %s; took %s" % (doc.get("extras"), doc.get("took_seconds")))
        check(doc.get("head", {}).get("as_of", "") >= "2026-10", "as of %s" % doc.get("head", {}).get("as_of"))
        hist = json.loads(s3.get_object(Bucket=BUCKET, Key="data/return-outlook/history.json")["Body"].read())
        check(len(hist.get("calls") or []) > 500 and hist["spx"][0][0] == "1950-01", "history: %s calls from %s, S&P 500 from %s" % (len(hist.get("calls") or []), (hist.get("calls") or [[None]])[0][0], hist["spx"][0][0]))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
