#!/usr/bin/env python3
"""ops 7328 - APPLY ONCE: the Korea trade bank is deployed and runs once (its first reading).

Khalid, 2026-12-07 08:57 CT: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no
stage. I have not looked into why. Do this"

  A. what is deployed: justhodl-korea-trade's code is the repository's, byte for byte; its daily schedule exists
  B. the bucket's engine list is brought level with the repository's (previous copy backed up)
  C. justhodl-korea-trade 1.0.0, ONCE by hand (disclosed to the owner): it walks eight pages of the trade ministry's
     press board and reads the newest ten monthly releases (about forty honest requests, one every two seconds).
     Then: the reading is published; the releases as served are kept outside the published folder and a stranger is
     refused them

NEVER re-run as a check (every run of this op runs the bank and asks the ministry): ops 7326 (the dry run) and ops
7329 (own runs and the page in a browser) are the read-only ones. No key is read; a signed code address is used and
never logged.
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
NAME = "ops_7328_korea_trade_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
FN, OUT = "justhodl-korea-trade", "data/korea-trade.json"
FOLDER, CLOSED = "data/warm/korea-trade/", "korea-trade-bank/original/"
ENGINES = "data/engine-manifest.json"
FILES = ("lambda_function.py", "hangul_docs.py", "korea_release.py", "korea_trade.py")
SCHEDULE, CRON = "justhodl-korea-trade-daily", "cron(20 3 * * ? *)"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    text = re.sub(r"\b\d{12}\b", "<account>", text)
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

        r.heading("ops 7328 - the Korea trade bank: deployed, and its first reading (apply once)")
        r.section("A. what is deployed")
        try:
            info = lam.get_function(FunctionName=FN)
            with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                z = zipfile.ZipFile(io.BytesIO(resp.read()))
            held = set(z.namelist())
            same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes() for n in FILES)
            cfg = info["Configuration"]
            r.log("%s: code of %s; state %s; %s MB, %s s; handler %s" % (FN, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("Handler")))
            check(same and cfg.get("Timeout") == 900, "the deployed code is the repository's, byte for byte (%s)" % ", ".join(FILES))
        except Exception as e:  # noqa: BLE001
            check(False, "%s could not be read: %s" % (FN, type(e).__name__))
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHEDULE)
            check(sch.get("State") == "ENABLED" and sch.get("ScheduleExpression") == CRON and sch.get("Target", {}).get("Arn", "").endswith(":function:" + FN),
                  "its schedule %s: %s %s, %s (once a day)" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("ScheduleExpressionTimezone"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("the schedule %s could not be read from here (%s): ops 7329 reads the bank's own run instead" % (SCHEDULE, type(e).__name__))
        if fails:
            r.fail("nothing was changed and the bank was not run")
            raise SystemExit(1)

        r.section("B. the bucket's engine list")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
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

        r.section("C. the first reading, once")
        r.log("before: a stranger gets %s for the reading; %d objects under the bank's folder" % (stranger(OUT), len(s3.list_objects_v2(Bucket=BUCKET, Prefix=FOLDER).get("Contents", []))))
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("%s ran %.0f s; status %s; function error %s" % (FN, time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
        r.log("its answer: %s" % clean(json.dumps({k: out.get(k) for k in ("ok", "version", "month", "months", "read_this_run", "requests", "problems", "written", "headline")}, ensure_ascii=False))[:900])
        if check(not resp.get("FunctionError") and out.get("ok") is True and out.get("version") == "1.0.0" and len(out.get("read_this_run") or []) >= 3,
                 "the bank read the ministry's releases in one run: %s" % out.get("headline")):
            doc = unpacked(OUT)
            check(doc.get("schema") == "korea-trade.v1" and doc.get("ok") and doc.get("month") and not doc.get("stale"),
                  "the reading: month %s, %s month(s) behind; chips %s" % (doc.get("month"), doc.get("months_behind"), clean(json.dumps(doc.get("chips")))[:300]))
            r.log("   exports %s; imports %s; balance %s; items %d; regions %d; memory %s" % (
                clean(json.dumps(doc.get("exports"))), clean(json.dumps(doc.get("imports"))), (doc.get("balance") or {}).get("usd_bn"), len(doc.get("items") or []), len(doc.get("regions") or []), sorted(doc.get("memory") or {})))
            r.log("   record: %d months %s .. %s; read %s; listed and not read yet %d" % (
                len(doc.get("history") or []), (doc.get("history") or [{}])[0].get("m"), (doc.get("history") or [{}])[-1].get("m"), doc.get("months_read"), len(doc.get("months_listed_not_read") or [])))
            for p in (doc.get("problems") or [])[:14]:
                r.log("   note: %s" % clean(p)[:260])
            kept = sorted(k["Key"] for k in s3.list_objects_v2(Bucket=BUCKET, Prefix=CLOSED).get("Contents", []))
            check(kept and all(stranger(k) == 403 for k in kept[:3]), "the releases as served are kept outside the published folder (%d objects) and a stranger is refused them" % len(kept))
            check(stranger(OUT) == 200, "a stranger can read the reading (figures with their source): 200")
            state = unpacked(FOLDER + "_state.json")
            r.log("   state: %s" % clean(json.dumps({k: state.get(k) for k in ("at", "version", "requests", "months", "newest")})))
        else:
            r.log("the bank's own schedule (03:20 UTC) asks again tomorrow; nothing else is done here")
        r.section("Verdict")
        r.kv(status="RED" if fails else "GREEN", hand_runs=1)
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("the Korea trade bank is live with its first reading")


if __name__ == "__main__":
    main()
