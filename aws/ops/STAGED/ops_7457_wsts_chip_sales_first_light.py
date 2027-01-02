#!/usr/bin/env python3
"""ops 7457 - APPLY ONCE: the WSTS chip sales bank is deployed and runs once (its first reading).

Khalid, 2026-12-11 (after WSTS's written yes of the same day): "Go ahead and implement the wsts now that we received a reply
and check if it works"

  A. what is deployed: justhodl-wsts-chip-sales's code is the repository's, byte for byte; its daily schedule exists;
     justhodl-ask-desk is 1.0.4 (leaves documents whose providers forbid online AI out of its question router)
  B. the bucket's engine list is brought level with the repository's (previous copy backed up privately)
  C. justhodl-wsts-chip-sales 1.0.0, ONCE by hand: one request for WSTS's Historical Billings Report page and one for the
     workbook it links. Then: the reading is published with WSTS named and linked and the no-online-AI note; the workbook as
     served is kept outside the published folder and a stranger is refused it

WSTS terms (2026-12-11): public monthly figures may be shown in charts and tables and feed a derived cycle indicator, with
WSTS identified and linked wherever they appear; never processed by an online AI service. Nothing here sends them to one.
NEVER re-run as a check (every run of this op runs the bank and asks wsts.org): ops 7456 (the dry run) and ops 7458 (the
page in a browser) are the read-only ones. No key is read; a signed code address is used and never logged.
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
NAME = "ops_7457_wsts_chip_sales_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
FN, OUT = "justhodl-wsts-chip-sales", "data/wsts-chip-sales.json"
FOLDER, CLOSED = "wsts-bank/", "wsts-bank/original/"
ENGINES = "data/engine-manifest.json"
FILES = ("lambda_function.py", "wsts_book.py")
SCHEDULE, CRON = "justhodl-wsts-chip-sales-daily", "cron(10 6 * * ? *)"
WSTS = "https://www.wsts.org/"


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
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def deployed(fn, files):
            info = lam.get_function(FunctionName=fn)
            with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                z = zipfile.ZipFile(io.BytesIO(resp.read()))
            held = set(z.namelist())
            cfg = info["Configuration"]
            r.log("%s: code of %s; state %s; %s MB, %s s; handler %s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("Handler")))
            return cfg, [n for n in files if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / fn / "source" / n).read_bytes())]

        r.heading("ops 7457 - the WSTS chip sales bank: deployed, and its first reading (apply once)")
        r.section("A. what is deployed")
        try:
            cfg, differ = deployed(FN, FILES)
            check(not differ and cfg.get("Timeout") == 300, "the deployed code is the repository's, byte for byte (%s)%s" % (", ".join(FILES), "; differs: %s" % differ if differ else ""))
        except Exception as e:  # noqa: BLE001
            check(False, "%s could not be read: %s" % (FN, type(e).__name__))
        try:
            cfg, differ = deployed("justhodl-ask-desk", ("lambda_function.py",))
            check(not differ, "justhodl-ask-desk is the repository's 1.0.4: it leaves the WSTS reading out of what its online question router may read")
        except Exception as e:  # noqa: BLE001
            check(False, "justhodl-ask-desk could not be read: %s" % type(e).__name__)
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHEDULE)
            check(sch.get("State") == "ENABLED" and sch.get("ScheduleExpression") == CRON and sch.get("Target", {}).get("Arn", "").endswith(":function:" + FN),
                  "its schedule %s: %s %s, %s (once a day)" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("ScheduleExpressionTimezone"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("the schedule %s could not be read from here (%s)" % (SCHEDULE, type(e).__name__))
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
        r.log("its answer: %s" % clean(json.dumps({k: out.get(k) for k in ("ok", "version", "month", "requests", "downloaded_workbook", "problems", "written", "headline", "stage", "chip_cycle")}, ensure_ascii=False))[:1200])
        if check(not resp.get("FunctionError") and out.get("ok") is True and out.get("version") == "1.0.0" and out.get("written") == 3,          # the workbook as served, the reading, the state
                 "the bank read WSTS's workbook in one run (%s request(s)): %s" % (out.get("requests"), out.get("headline"))):
            doc = unpacked(OUT)
            src = doc.get("source") or {}
            check(doc.get("schema") == "wsts-chip-sales.v1" and doc.get("ok") and doc.get("month") and not doc.get("stale"),
                  "the reading: month %s, %s month(s) behind, %d months of record" % (doc.get("month"), doc.get("months_behind"), len(doc.get("rows") or [])))
            check(str(src.get("page", "")).startswith(WSTS) and str(src.get("workbook", "")).startswith(WSTS) and "WSTS" in str(src.get("publisher", "")) and "WSTS" in str(src.get("citation", "")),
                  "WSTS is named and linked in the document: %s; published %s" % (src.get("publisher"), src.get("published")))
            check("online" in str(doc.get("ai_use", "")).lower(), "the document carries WSTS's no-online-AI condition: %s" % str(doc.get("ai_use"))[:300])
            lat, cyc, chip = doc.get("latest") or {}, doc.get("cycle") or {}, doc.get("chip_cycle") or {}
            r.log("   latest: %s" % clean(json.dumps({k: lat.get(k) for k in ("month", "worldwide_bn", "worldwide_yoy_pct", "worldwide_3mma_bn", "worldwide_3mma_yoy_pct", "worldwide_12m_bn", "worldwide_12m_yoy_pct", "ytd_bn", "ytd_yoy_pct")}))[:600])
            r.log("   cycle: %s" % clean(json.dumps({k: cyc.get(k) for k in ("month", "growth_3mma_yoy_pct", "growth_3_months_ago_pct", "move_pp", "stage", "phase", "percentile_since_start")}))[:700])
            r.log("   chip cycle: %s" % clean(json.dumps({"verdict": chip.get("verdict"), "inputs": chip.get("inputs")}))[:900])
            for p in (doc.get("problems") or [])[:14]:
                r.log("   note: %s" % clean(p)[:260])
            kept = sorted(k["Key"] for k in s3.list_objects_v2(Bucket=BUCKET, Prefix=CLOSED).get("Contents", []))
            check(kept and all(stranger(k) == 403 for k in kept[:3]), "the workbook as served is kept outside the published folder (%d object(s)) and a stranger is refused it" % len(kept))
            check(stranger(FOLDER + "_state.json") == 403, "the bank's own state is not public either")
            check(stranger(OUT) == 200, "a stranger can read the reading (figures with their source and link): 200")
            state = unpacked(FOLDER + "_state.json")
            r.log("   state: %s" % clean(json.dumps({k: state.get(k) for k in ("at", "version", "requests", "month", "published")})))
        else:
            r.log("the bank's own schedule (06:10 UTC) asks again tomorrow; nothing else is done here")
        r.section("Verdict")
        r.kv(status="RED" if fails else "GREEN", hand_runs=1)
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("the WSTS chip sales bank is live with its first reading")


if __name__ == "__main__":
    main()
