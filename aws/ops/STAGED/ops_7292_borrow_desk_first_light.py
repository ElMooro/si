#!/usr/bin/env python3
"""ops 7292 - APPLY ONCE: first light of justhodl-borrow-desk (the published reading of the borrow bank).

Khalid, 2026-12-06 23:22 CT: "Give me direct links to view these different data".

The engine was deployed by the commit before this run; the page that draws it is pushed after it. It is run ONCE by
hand - disclosed to the owner:
  A. what is deployed: the engine's code is the repository's, byte for byte; its schedule exists
  B. the bucket's schedule manifest declares the new schedule as the repository's does (previous copy backed up); the
     bucket's engine list is brought level with the repository's (previous copy backed up)
  C. the desk, once: data/borrow-desk.json written - an excerpt (at most 750 names), no identifier in it, readable by
     a visitor; the bank it reads is still refused to a stranger

NEVER re-run as a check (every run of this op runs the engine): ops 7291 (the dry run) and ops 7293 (the live proof)
are the re-runnable ones. No key is read; a signed code address is used and never logged.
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
NAME = "ops_7292_borrow_desk_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
DESK = "justhodl-borrow-desk"
MANIFEST, ENGINES = "config/schedule-manifest.json", "data/engine-manifest.json"
SCHEDULES = {"justhodl-borrow-desk-daily": ("cron(50 14 ? * MON-FRI *)", "America/New_York")}
FILES = {DESK: ("lambda_function.py", "borrow_desk.py")}
OUT = "data/borrow-desk.json"
ISIN, FIGI = re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), re.compile(r"\bBBG[A-Z0-9]{9}\b")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = ISIN.sub("<isin>", FIGI.sub("<figi>", text))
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
    sched = boto3.client("scheduler", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def once(fn, event=None):
            t0 = time.time()
            resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=json.dumps(event or {}).encode())
            out = json.loads(resp["Payload"].read() or b"{}")
            r.log("%s ran %.0f s; status %s; function error %s" % (fn, time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
            return resp, out if isinstance(out, dict) else {}

        r.heading("ops 7292 - first light of the borrow desk (apply once)")
        r.section("A. what is deployed")
        for fn, names in FILES.items():
            try:
                info = lam.get_function(FunctionName=fn)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                same = all(n in held and z.read(n).decode("utf-8") == (ROOT / "aws/lambdas" / fn / "source" / n).read_text(encoding="utf-8") for n in names)
                cfg = info["Configuration"]
                r.log("%s: code of %s; state %s; %s MB, %s s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout")))
                check(same, "%s: the deployed code is the repository's, byte for byte (%s)" % (fn, ", ".join(names)))
            except Exception as e:  # noqa: BLE001
                check(False, "%s could not be read: %s" % (fn, type(e).__name__))
        for name, (expr, tz) in SCHEDULES.items():
            try:
                s = sched.get_schedule(Name=name)
                check(s.get("State") == "ENABLED" and s.get("ScheduleExpression") == expr and s.get("ScheduleExpressionTimezone") == tz,
                      "schedule %s: %s %s (%s)" % (name, s.get("ScheduleExpression"), s.get("State"), s.get("ScheduleExpressionTimezone")))
            except Exception as e:  # noqa: BLE001
                check(False, "schedule %s could not be read: %s" % (name, type(e).__name__))
        if fails:
            r.fail("nothing was changed and no engine was run")
            raise SystemExit(1)

        r.section("B. the bucket's schedule manifest and engine list")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        repo = json.loads((ROOT / MANIFEST).read_text(encoding="utf-8"))
        wanted = [x for x in repo["schedules"] if x["name"] in SCHEDULES]
        check(len(wanted) == 1, "the repository's manifest declares the schedule")
        live_text = s3.get_object(Bucket=BUCKET, Key=MANIFEST)["Body"].read().decode("utf-8")
        live = json.loads(live_text)
        have = [x["name"] for x in live.get("schedules") or []]
        add = [x for x in wanted if x["name"] not in have]
        if not add:
            r.log("the bucket's copy already declares it (%d schedules): not changed" % len(have))
        elif not fails:
            s3.put_object(Bucket=PRIVATE, Key="backups/schedule-manifest/%s/schedule-manifest.before.json" % stamp, Body=live_text.encode("utf-8"), ContentType="application/json")
            live["schedules"] = list(live.get("schedules") or []) + add
            s3.put_object(Bucket=BUCKET, Key=MANIFEST, Body=(json.dumps(live, indent=1, ensure_ascii=False) + "\n").encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
            back = json.loads(s3.get_object(Bucket=BUCKET, Key=MANIFEST)["Body"].read())
            names = [x["name"] for x in back["schedules"]]
            check(all(n in names for n in SCHEDULES) and len(names) == len(have) + len(add) and len(set(names)) == len(names) and back.get("rules") == json.loads(live_text).get("rules"),
                  "the bucket's manifest now declares %s; its rules and its other %d schedules are as they were (previous copy under s3://%s/backups/schedule-manifest/%s/)" % (
                      ", ".join(x["name"] for x in add), len(have), PRIVATE, stamp))
        try:
            body = (ROOT / "engine-manifest.json").read_bytes()
            mine = json.loads(body)["engines"]
            old_raw = s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read()
            old = json.loads(old_raw)["engines"]
            names_of = lambda e: set(e if isinstance(e, dict) else [x.get("engine") for x in e])   # noqa: E731
            gained, lost = sorted(names_of(mine) - names_of(old)), sorted(names_of(old) - names_of(mine))
            if not gained and not lost and old_raw == body:
                r.log("the bucket's engine list is already the repository's (%d engines)" % len(mine))
            elif lost and len(lost) > 3:
                r.warn("the bucket's engine list names %d engines the repository's does not: left as it is" % len(lost))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: %d engines (was %d); gained %s; no longer named %s" % (
                    len(mine), len(old), gained[:8], lost[:4]))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)
        if fails:
            raise SystemExit(1)

        r.section("C. the desk, once")
        resp, out = once(DESK)
        r.log("returned: %s" % clean(json.dumps(out))[:900])
        if check(not resp.get("FunctionError") and out.get("ok") is True and out.get("written") is True and out.get("tickers", 0) >= 15000, "the desk read the bank and wrote its document: %s tickers, boards %s" % (out.get("tickers"), out.get("boards"))):
            raw = s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read()
            doc = json.loads(raw)
            text = raw.decode("utf-8")
            check(doc["schema"] == "borrow-desk.v1" and [b["key"] for b in doc["boards"]] == ["dearest", "rising", "falling", "scarce"] and "rows" not in doc,
                  "%s: %s bytes, day %s, file read %s New York, generated %s" % (OUT, format(len(raw), ","), doc["day"], doc["file_time_new_york"], doc["generated_at"]))
            check(doc["shown"]["tickers"] <= 750 and doc["shown"]["of"] == doc["market"]["tickers"], "an excerpt: %d of %d tickers on the boards; the whole table is not in the document" % (doc["shown"]["tickers"], doc["shown"]["of"]))
            check(not ISIN.search(text) and not FIGI.search(text) and "\x40" not in text, "no identifier of a security and no address in the document")
            check(sum(b["tickers"] for b in doc["bands"]) == doc["market"]["with_fee"], "every ticker with a fee is in one band: %s" % [(b["label"], b["tickers"]) for b in doc["bands"]])
            check(stranger(OUT) == 200, "a visitor can read the desk's document")
            got = {k: stranger(k) for k in ("borrow-bank/us/latest.json.gz", "borrow-bank/_state.json.gz")}
            check(all(v in (401, 403) for v in got.values()), "a stranger is still refused the bank itself: %s" % sorted(set(got.values())))
            for b in doc["boards"]:
                r.log("   %-24s %3d rows; first: %s" % (b["title"], len(b["rows"]), [[x[0], (x[1] or "")[:24], x[2], x[3], x[5]] for x in b["rows"][:2]]))
            r.kv(failures=len(fails), tickers=doc["market"]["tickers"], shown=doc["shown"]["tickers"], bytes=len(raw))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
