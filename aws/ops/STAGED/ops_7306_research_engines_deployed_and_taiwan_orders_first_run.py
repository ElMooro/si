#!/usr/bin/env python3
"""ops 7306 - APPLY ONCE: the four research engines, APAC flows and the Taiwan export-orders engine are deployed; the
Taiwan export-orders engine runs once.

Khalid, 2026-12-07 02:14 CT: "First work on this: Not done - Four engines left alone ... - Broken feed found: the Taiwan
export-orders engine returns errors on both its feeds, so that block in APAC flows is empty. I did not repair it."

  A. what is deployed: each of the six engines' code is the repository's, byte for byte, and each zip holds the two
     shared readers (borrow_read.py, taiwan_read.py) as the repository has them
  B. the bucket's engine list is brought level with the repository's (previous copy backed up)
  C. justhodl-taiwan-moea 1.1.0, ONCE by hand (disclosed to the owner; four requests to public government hosts, a few
     seconds): the document is filled again, says which door answered and how old its newest month is

The other five (Asia leads 14:01 UTC, boom stage 14:07 UTC, microcap float squeeze about 22:00 UTC, squeeze pre-trigger
23:32 UTC, APAC flows on its own run) are NOT run here: each publishes on its own next run, and ops 7305 reads what
they published.

NEVER re-run as a check (every run of this op runs the engine): ops 7304 (the dry run) and ops 7305 (own runs and the
browser proof) are the re-runnable ones. No key is read; a signed code address is used and never logged.
"""
from datetime import datetime, timezone
from pathlib import Path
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
NAME = "ops_7306_research_engines_deployed_and_taiwan_orders_first_run"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
MOEA, OUT = "justhodl-taiwan-moea", "data/taiwan-moea.json"
ENGINES = "data/engine-manifest.json"
FILES = {"justhodl-asia-leads": ("lambda_function.py", "asia_store.py", "asia_measurements.py"), "justhodl-boom-stage": ("lambda_function.py",),
         "justhodl-squeeze-pretrigger": ("lambda_function.py", "squeeze_research_model.py"),
         "justhodl-microcap-float-squeeze": ("lambda_function.py", "float_observations.py"), MOEA: ("lambda_function.py",),
         "justhodl-apac-flows": ("lambda_function.py",)}
SHARED = ("borrow_read.py", "taiwan_read.py")
ISIN, FIGI = re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), re.compile(r"\bBBG[A-Z0-9]{9}\b")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\b\d{12}\b", "<account>", text)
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
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1000])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7306 - the banks in the four research engines: deployed; the Taiwan export-orders engine once (apply once)")
        r.section("A. what is deployed")
        for fn, names in FILES.items():
            try:
                info = lam.get_function(FunctionName=fn)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / fn / "source" / n).read_bytes() for n in names)
                readers = all(n in held and z.read(n) == (ROOT / "aws/shared" / n).read_bytes() for n in SHARED)
                cfg = info["Configuration"]
                r.log("%s: code of %s; state %s; %s MB, %s s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout")))
                check(same and readers, "%s: the deployed code is the repository's, byte for byte (%s), and its zip holds the two readers" % (fn, ", ".join(names)))
            except Exception as e:  # noqa: BLE001
                check(False, "%s could not be read: %s" % (fn, type(e).__name__))
        if fails:
            r.fail("nothing was changed and no engine was run")
            raise SystemExit(1)

        r.section("B. the bucket's engine list")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        try:
            body = (ROOT / "engine-manifest.json").read_bytes()
            mine = json.loads(body)["engines"]
            old_raw = s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read()
            old = json.loads(old_raw)["engines"]
            names_of = lambda e: set(e if isinstance(e, dict) else [x.get("engine") for x in e])   # noqa: E731
            gained, lost = sorted(names_of(mine) - names_of(old)), sorted(names_of(old) - names_of(mine))
            if old_raw == body:
                r.log("the bucket's engine list is already the repository's (%d engines)" % len(mine))
            elif gained or lost:
                r.warn("the two lists name different engines (gained %s, no longer named %s): left as it is" % (gained[:6], lost[:6]))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: the same %d engines, their source records refreshed (previous copy backed up privately under %s)" % (
                    len(mine), stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)

        r.section("C. the Taiwan export-orders engine, once")
        try:
            before = json.loads(s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read())
        except Exception:  # noqa: BLE001
            before = {}
        b_eo, b_sc = before.get("export_orders") or {}, (before.get("semiconductor") or {}).get("production") or {}
        r.log("before: version %s, generated %s; export orders %s; production %s" % (
            before.get("version"), str(before.get("generated_at") or before.get("as_of"))[:19],
            clean(b_eo.get("error") or b_eo.get("latest_period"))[:90], clean(b_sc.get("error") or (before.get("semiconductor") or {}).get("error") or b_sc.get("latest_period"))[:90]))
        t0 = time.time()
        resp = lam.invoke(FunctionName=MOEA, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        r.log("%s ran %.0f s; status %s; function error %s" % (MOEA, time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
        if check(not resp.get("FunctionError") and out.get("ok") is True and out.get("version") == "1.1.0", "the engine answered as 1.1.0: doors %s, stale %s, errors %s" % (
                clean(json.dumps(out.get("doors"), ensure_ascii=False))[:240], out.get("stale"), clean(json.dumps(out.get("errors"), ensure_ascii=False))[:300])):
            after = json.loads(s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read())
            eo, sc, inv = after.get("export_orders") or {}, (after.get("semiconductor") or {}).get("production") or {}, (after.get("semiconductor") or {}).get("inventory") or {}
            check(after.get("version") == "1.1.0" and not eo.get("error") and eo.get("latest_period") and isinstance(eo.get("yoy_pct"), (int, float)),
                  "export orders are filled again: %s, US$%s million, %s%% on the year (three-month %s%%), read %s; door: %s; %s months behind, stale %s" % (
                      eo.get("latest_period"), format(eo.get("latest_value") or eo.get("latest") or 0, ","), eo.get("yoy_pct"), eo.get("yoy_3mma_pct"), eo.get("read"), eo.get("door"), eo.get("months_behind"), eo.get("stale")))
            check(not sc.get("error") and sc.get("latest_period") and isinstance(sc.get("yoy_pct"), (int, float)),
                  "electronic-components production is filled again: %s, %s%% on the year (three-month %s%%); inventory %s%%; door: %s; stale %s" % (
                      sc.get("latest_period"), sc.get("yoy_pct"), sc.get("yoy_3mma_pct"), inv.get("yoy_pct"), sc.get("door"), sc.get("stale")))
            check(len(eo.get("history") or []) >= 24 and len(sc.get("history") or []) >= 24, "the histories the canary grid reads are there: %d and %d months" % (len(eo.get("history") or []), len(sc.get("history") or [])))
            check(after.get("stale") is True or (eo.get("months_behind") or 0) <= 3, "the document says how old it is: stale %s; headline: %s" % (after.get("stale"), clean(after.get("headline"))[:300]))
            refused = eo.get("doors_refused") or (after.get("doors") or {}).get("refused")
            r.log("what the ministry's own door said this run: %s" % clean(json.dumps(refused, ensure_ascii=False))[:400])
            check(stranger(OUT) == 200, "the document is readable on the site as before (it always was a published one)")

        r.section("Verdict")
        r.kv(problems=len(fails))
        if not fails:
            r.ok("six engines carry the new code; the Taiwan export-orders document is filled again and says its age. NEVER re-run this op as a check.")
        else:
            r.fail("%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
