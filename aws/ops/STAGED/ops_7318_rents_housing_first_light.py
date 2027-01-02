#!/usr/bin/env python3
"""ops 7318 - APPLY ONCE: the rents and housing engine is deployed and runs once (its first reading).

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 4. rents and housing.

  A. what is deployed: justhodl-rents-housing's code is the repository's, byte for byte; its daily schedule exists
  B. the bucket's engine list is brought level with the repository's (previous copy backed up)
  C. justhodl-rents-housing 1.0.0, ONCE by hand (disclosed to the owner): eighteen series from the system's own
     series store and one request to the Bureau of Labor Statistics for its research workbook. Then: the reading is
     published, the research indexes, the workbook as published and the state are kept

NEVER re-run as a check (every run of this op runs the engine): ops 7317 (the dry run) and ops 7319 (own runs and the
page in a browser) are the re-runnable ones. No key is read; a signed code address is used and never logged.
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
NAME = "ops_7318_rents_housing_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
FN, OUT = "justhodl-rents-housing", "data/rents-housing.json"
FOLDER = "data/warm/rents-housing/"
ENGINES = "data/engine-manifest.json"
FILES = ("lambda_function.py", "rents_housing.py", "rent_workbook.py")
SCHEDULE, CRON = "justhodl-rents-housing-daily", "cron(40 16 * * ? *)"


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
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=330, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1200])
            if not ok:
                fails.append(text)
            return ok

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7318 - rents and housing: deployed, and its first reading (apply once)")
        r.section("A. what is deployed")
        try:
            info = lam.get_function(FunctionName=FN)
            with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                z = zipfile.ZipFile(io.BytesIO(resp.read()))
            held = set(z.namelist())
            same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes() for n in FILES)
            cfg = info["Configuration"]
            r.log("%s: code of %s; state %s; %s MB, %s s; handler %s" % (FN, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("Handler")))
            check(same and cfg.get("Timeout") == 300, "the deployed code is the repository's, byte for byte (%s)" % ", ".join(FILES))
        except Exception as e:  # noqa: BLE001
            check(False, "%s could not be read: %s" % (FN, type(e).__name__))
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHEDULE)
            check(sch.get("State") == "ENABLED" and sch.get("ScheduleExpression") == CRON and sch.get("Target", {}).get("Arn", "").endswith(":function:" + FN),
                  "its schedule %s: %s %s, %s (once a day)" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("ScheduleExpressionTimezone"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("the schedule %s could not be read from here (%s): ops 7319 reads the engine's own run instead" % (SCHEDULE, type(e).__name__))
        if fails:
            r.fail("nothing was changed and the engine was not run")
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
            elif lost or gained != [FN]:
                r.warn("the two lists differ by more than this engine (gained %s, no longer named %s): left as it is" % (gained[:6], lost[:6]))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: %d engines, this one added (previous copy backed up privately under %s)" % (len(mine), stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)

        r.section("C. the first reading, once")
        before = sorted(k["Key"] for k in s3.list_objects_v2(Bucket=BUCKET, Prefix=FOLDER).get("Contents", []))
        r.log("before: %d objects under the engine's folder; a stranger gets %s for the reading" % (len(before), stranger(OUT)))
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("%s ran %.0f s; status %s; function error %s" % (FN, time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
        r.log("its answer: series %s of %s, month %s, research quarter %s, document %s bytes, objects written %s; problems %s" % (
            out.get("series_read"), out.get("series_wanted"), out.get("month"), out.get("research_quarter"), out.get("document_bytes"), out.get("objects_written"),
            clean(json.dumps(out.get("problems"), ensure_ascii=False))[:500]))
        if check(not resp.get("FunctionError") and out.get("ok") is True and out.get("version") == "1.0.0" and out.get("series_read") == out.get("series_wanted") and not out.get("problems"),
                 "the engine read every series and the bureau's workbook in one run"):
            doc = unpacked(OUT)
            check(doc.get("schema") == "rents-housing.v1" and doc.get("ok") and doc.get("month"), "the reading: %s" % clean(doc.get("headline")))
            rent = doc["rents"]["price_index"]["rent"]
            r.log("   rent %s: %s%% on the year (bridged %s), three-month pace %s%%, %s; research %s; vacancy %s%%" % (
                rent["month"], rent["yoy_pct"], rent["bridged"], rent["pace_3m_pct"], rent["trend"], (doc["rents"].get("research") or {}).get("quarter"), (doc["rents"].get("vacancy") or {}).get("rental_pct")))
            r.log("   %d months of history from %s, %d quarters; %d publishers named; stale series %s" % (
                len(doc["history"]), doc["history"][0]["m"], len(doc["quarters"]), len(doc["sources"]), doc.get("stale_series")))
            after = sorted(k["Key"] for k in s3.list_objects_v2(Bucket=BUCKET, Prefix=FOLDER).get("Contents", []))
            check(FOLDER + "bls-research.json.gz" in after and FOLDER + "_state.json.gz" in after and any(k.startswith(FOLDER + "original/") and k.endswith(".xlsx") for k in after),
                  "kept under the engine's folder: %s" % [k[len(FOLDER):] for k in after])
            state = unpacked(FOLDER + "_state.json.gz")
            r.log("   state: ok %s, %d series counted, workbook of %s bytes first seen %s, newest quarter %s" % (
                state.get("ok"), len(state.get("counts") or {}), (state.get("workbook") or {}).get("bytes"), (state.get("workbook") or {}).get("first_seen"), (state.get("workbook") or {}).get("newest_quarter")))
            check(stranger(OUT) == 200, "a visitor can read the reading (HTTP %s)" % stranger(OUT))
            text = json.dumps(doc)
            check("workers.dev" not in text and "\x40" not in text, "the reading names no address of ours and no e-mail")

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
