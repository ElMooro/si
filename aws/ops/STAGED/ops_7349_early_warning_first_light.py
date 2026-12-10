#!/usr/bin/env python3
"""ops 7349 - APPLY ONCE: the early-warning engine is deployed and runs once (its first reading).

Khalid, 2026-12-10 20:34 UTC, answering which of the ten free early-warning sources to build: "All ten"

  A. what is deployed: justhodl-early-warning's code is the repository's, byte for byte; its daily schedule exists
  B. the bucket's engine list and schedule list are brought level with the repository's for this engine
     (previous copies backed up privately). Without the schedule entry the reconciler would treat the
     schedule as undeclared.
  C. justhodl-early-warning 1.0.0, ONCE by hand: about fifty requests to the twelve public sources, paced
     1.5 s apart. GDACS is only asked between 04:00 and 06:45 UTC (its robots file), so outside that window
     the disasters reading waits for the engine's own 04:30 UTC run. Then: the overview and the readings
     are published; retries on the engine are set to none.

NEVER re-run as a check (every run of this op runs the engine and asks the sources): ops 7348 (the dry run)
and ops 7350 (its own run) are the read-only ones. No key is read; a signed code address is used and never logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7349_early_warning_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
FN, OUT = "justhodl-early-warning", "data/early-warning.json"
STATE = "data/warm/early-warning/_state.json"
ENGINES, SCHEDULES = "data/engine-manifest.json", "config/schedule-manifest.json"
FILES = ("lambda_function.py", "ew_common.py", "ew_money.py", "ew_industry.py", "ew_hazards.py")
SCHEDULE, CRON = "justhodl-early-warning-daily", "cron(30 4 * * ? *)"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    text = re.sub(r"(?<![\d.])\d{12}(?![\d.])", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def stranger(key):
    """What someone with no credentials gets for a key of the bucket: the HTTP status."""
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=930, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7349 - the early-warning engine: deployed, and its first reading (apply once)")
        r.section("A. what is deployed")
        sched_live = None
        try:
            info = lam.get_function(FunctionName=FN)
            with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                z = zipfile.ZipFile(io.BytesIO(resp.read()))
            held = set(z.namelist())
            same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes() for n in FILES)
            cfg = info["Configuration"]
            r.log("%s: code of %s; state %s; %s MB, %s s; handler %s; runtime %s" % (FN, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("Handler"), cfg.get("Runtime")))
            check(same and cfg.get("Timeout") == 900 and cfg.get("State") == "Active", "the deployed code is the repository's, byte for byte (%s), and the function is Active" % ", ".join(FILES))
        except Exception as e:  # noqa: BLE001
            check(False, "%s could not be read: %s" % (FN, type(e).__name__))
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHEDULE)
            sched_live = sch
            check(sch.get("State") == "ENABLED" and sch.get("ScheduleExpression") == CRON and sch.get("Target", {}).get("Arn", "").endswith(":function:" + FN),
                  "its schedule %s: %s %s, %s (once a day)" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("ScheduleExpressionTimezone"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("the schedule %s could not be read from here (%s)" % (SCHEDULE, type(e).__name__))
        if fails:
            r.fail("nothing was changed and the engine was not run")
            raise SystemExit(1)

        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        r.section("B. the bucket's engine list and schedule list")
        try:
            body = (ROOT / "engine-manifest.json").read_bytes()
            mine = json.loads(body)["engines"]
            old_raw = s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read()
            old = json.loads(old_raw)["engines"]

            def names_of(e):
                return set(e if isinstance(e, dict) else [x.get("engine") for x in e])
            gained, lost = sorted(names_of(mine) - names_of(old)), sorted(names_of(old) - names_of(mine))
            if old_raw == body:
                r.log("the bucket's engine list is already the repository's (%d engines)" % len(mine))
            elif lost or gained not in ([FN], []):
                r.warn("the two lists differ by more than this engine (gained %s, no longer named %s): left as it is" % (gained[:6], lost[:6]))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: %d engines (previous copy backed up privately under %s)" % (len(mine), stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)
        try:
            want = next(s for s in json.loads((ROOT / SCHEDULES).read_text())["schedules"] if s["name"] == SCHEDULE)
            live_raw = s3.get_object(Bucket=BUCKET, Key=SCHEDULES)["Body"].read()
            live = json.loads(live_raw)
            have = [s for s in live.get("schedules") or [] if s.get("name") == SCHEDULE]
            if have == [want]:
                r.log("the bucket's schedule list already declares %s" % SCHEDULE)
            elif have:
                r.warn("the bucket's schedule list declares %s differently (%s): left as it is" % (SCHEDULE, clean(json.dumps(have))[:300]))
            elif sched_live is None or sched_live.get("ScheduleExpression") != want["expr"]:
                r.warn("the live schedule could not be matched to the declared one: the bucket's schedule list is left as it is")
            else:
                live["schedules"].append(want)
                s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.before.json" % stamp, Body=live_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=SCHEDULES, Body=json.dumps(live, indent=1, ensure_ascii=False).encode("utf-8"), ContentType="application/json")
                back = json.loads(s3.get_object(Bucket=BUCKET, Key=SCHEDULES)["Body"].read())
                check(len(back["schedules"]) == len(live["schedules"]) and [s for s in back["schedules"] if s.get("name") == SCHEDULE] == [want],
                      "the bucket's schedule list now declares %s (%d schedules; previous copy backed up privately under %s)" % (SCHEDULE, len(back["schedules"]), stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's schedule list was not changed: %s" % type(e).__name__)
        try:
            lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
            r.ok("a failed scheduled run of %s is not retried (it would ask every source again)" % FN)
        except Exception as e:  # noqa: BLE001
            r.warn("retries could not be set to none: %s" % type(e).__name__)

        r.section("C. the first reading, once")
        r.log("before: a stranger gets %s for the overview" % stranger(OUT))
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("%s ran %.0f s; status %s; function error %s" % (FN, time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
        r.log("its answer: %s" % clean(json.dumps(out, ensure_ascii=False))[:1200])
        if check(not resp.get("FunctionError") and out.get("ok") is True and out.get("version") == "1.0.0" and (out.get("sections_ok") or 0) >= 10,
                 "the engine read %s of %s sources in one run (%s requests)" % (out.get("sections_ok"), out.get("sections"), out.get("requests"))):
            doc = unpacked(OUT)
            check(doc.get("engine") == FN and doc.get("ok") and len(doc.get("sections") or {}) == 12,
                  "the overview: %d readings, flags %s" % (len(doc.get("sections") or {}), json.dumps(doc.get("counts"))))
            for name, sec in sorted((doc.get("sections") or {}).items()):
                r.log("   %s %s: %s" % ("ok " if sec.get("ok") else "NOT", name, clean(sec.get("headline") or sec.get("problem"))[:300]))
            for f in (doc.get("flags") or [])[:20]:
                r.log("   flag %s [%s] %s" % (f.get("level"), f.get("section"), clean(f.get("text"))[:240]))
            for p in (doc.get("problems") or [])[:14]:
                r.log("   note: %s" % clean(p)[:260])
            check(stranger(OUT) == 200, "a stranger can read the overview: 200")
            for name, key in sorted((doc.get("files") or {}).items()):
                if (doc.get("sections") or {}).get(name, {}).get("ok"):
                    check(stranger(key) == 200, "a stranger can read %s: 200" % key)
            r.log("   the warm folder (kept between runs): a stranger gets %s for the run state" % stranger(STATE))
            state = unpacked(STATE)
            r.log("   state: %s" % clean(json.dumps({k: state.get(k) for k in ("at", "version", "requests", "seconds")})))
        else:
            r.log("the engine's own schedule (04:30 UTC) asks again tomorrow; nothing else is done here")
        r.section("Verdict")
        r.kv(status="RED" if fails else "GREEN", hand_runs=1)
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("the early-warning engine is live with its first reading")


if __name__ == "__main__":
    main()
