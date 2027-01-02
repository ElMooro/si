"""ops 7085 - first light of justhodl-13f-harvest. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. ONE run of the function, started by hand (after the backfill of ops 7084, so it reads only what was filed since)
     and watched by the manifest it writes last
  3. what it wrote, and that the file and the bank's state agree

Run again, it does not start the function a second time: it reports what is there. Never use it as a follow-up check.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-13f-harvest" / "source"))
NAME = "ops_7085_13f_harvest_first_light"
FN = "justhodl-13f-harvest"
MODULES = ("lambda_function.py", "hv_parse.py")
LIVE = "justhodl-dashboard-live"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def main():
    import boto3
    from ops_report import report
    import first_light as FL
    import lambda_function as L
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1800])
            if not ok:
                fails.append(text)
            return ok

        def stop(text):
            r.fail(clean(text)[:900])
            r.kv(failed_checks=len(fails) + 1)
            raise SystemExit(1)

        def doc_of(key):
            raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def reports():
            try:
                return logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern="REPORT", limit=20).get("events", [])
            except Exception:                    # noqa: BLE001 - no log group: the function has never run
                return []

        r.heading("7085 - the 13F harvest: first light, %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        FL.prepare(r, say, check, stop, FN, MODULES)
        before = doc_of(L.MANIFEST)
        st0 = doc_of(L.STATE)
        say("before: the backfill's manifest of %s: %s filings read, %s rows, %s left; file %s" % (before.get("generated_at"), before.get("filings_read"), before.get("rows"), before.get("left_to_read"), before.get("file")))
        if (before.get("left_to_read") or 0) > 600:
            stop("the backfill is not complete (%s filings left): finish ops 7084 first. Nothing is run" % before.get("left_to_read"))

        ran = None
        if reports():
            r.section("The function has run before")
            r.ok("its log holds a run: the function is NOT run again by this op")
        else:
            r.section("First light: one run")
            ran, _head = FL.start_once(say, stop, FN, L.MANIFEST, 880)
            time.sleep(8)

        r.section("What it wrote")
        man, st = doc_of(L.MANIFEST), doc_of(L.STATE)
        head = s3.head_object(Bucket=LIVE, Key=man["file"])
        say("manifest: %s" % json.dumps({k: v for k, v in man.items() if k not in ("note", "by_filing_day")}), 2400)
        check(man.get("dry_run") is False and man.get("filings_read", 0) >= before.get("filings_read", 0) and not man.get("throttled"),
              "the function's own run: %s filings read now (%s rows), %s on file, %s left; in %s s" % (man.get("read_now"), man.get("rows_now"), man.get("filings_read"), man.get("left_to_read"), man.get("run_seconds")))
        check(st.get("etag") == head["ETag"] and st.get("key") == man["file"] and len(st["done"]) >= len(st0["done"]), "the file (%.1f MB) and the bank's state agree; %d filings accounted for" % (head["ContentLength"] / 1e6, len(st["done"])))
        q = man.get("by_quarter") or {}
        say("by quarter: %s" % q)
        check((q.get("2026-09-30") or {}).get("filers", 0) >= 7000, "the September quarter: %s managers' reports on file" % (q.get("2026-09-30") or {}).get("filers"))
        check(not re.search(r'"[0-9A-Z]{9}"', json.dumps(man)), "the published manifest holds counts and dates, no identifier")

        r.section("The run's own account")
        ev = reports()
        for e in ev[-3:]:
            say(e["message"].strip()[:300])
        try:
            errs = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern='?"Traceback" ?"Task timed out" ?"Runtime exited"', limit=5).get("events", [])
            check(not errs, "no error, timeout or memory failure in its log: %s" % [e["message"][:160] for e in errs])
        except Exception as exc:                 # noqa: BLE001
            say("log: %s" % type(exc).__name__)
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", filings=man.get("filings_read"), read_now=man.get("read_now"))
        if fails:
            raise SystemExit(1)
        r.ok("the 13F harvest is lit: %s filings on file, the newest filed %s" % (man.get("filings_read"), man.get("newest_filing_day")))


if __name__ == "__main__":
    main()
