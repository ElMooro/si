#!/usr/bin/env python3
"""ops 9044 - smart money's short-interest leg gets a change again (Khalid's task: make sure the engines get all the
data they need and feed each other).

Probe 9043 found the factor book's matrix never carried prev_short_interest, so smart-money-footprints' short leg
scored nothing (si_chg blank everywhere), and Polygon's short-interest bank stopped at the Nov 13 settlement while
FINRA's own file holds Nov 30.  justhodl-bank-factors 1.0.10 adds si_shares / si_prev_shares / si_change_pct /
si_settle_ymd from whichever source is newer; justhodl-smart-money-footprints 1.1.1 reads them.  This op:
  1. updates the code of both functions (configuration untouched);
  2. runs the factor book once and checks AAPL / NVDA / TSLA carry the Nov 30 FINRA read;
  3. runs smart money once and counts stocks with a short change and a short leg.
No keys or presigned links are printed.  Undo: redeploy the previous commit's code.
"""
from pathlib import Path
import gzip
import json
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))

NAME = "ops_9044_short_interest_newest_source"
BOOK, SMF = "justhodl-bank-factors", "justhodl-smart-money-footprints"
BUCKET = "justhodl-dashboard-live"


def wait_ready(lam, fn):
    c = {}
    for _ in range(60):
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful") and c.get("LastUpdateStatus") != "InProgress":
            break
        time.sleep(5)
    return c


def get(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
        s3 = boto3.client("s3", region_name="us-east-1")

        r.section("1. code")
        for fn in (BOOK, SMF):
            z = H.build_zip(ROOT / "aws" / "lambdas" / fn / "source")
            wait_ready(lam, fn)
            lam.update_function_code(FunctionName=fn, ZipFile=z)
            c = wait_ready(lam, fn)
            check(c.get("LastUpdateStatus") in (None, "Successful"), "%s code %d bytes, modified %s" % (fn, len(z), c.get("LastModified")))

        r.section("2. factor book run")
        t0 = time.time()
        res = lam.invoke(FunctionName=BOOK, InvocationType="RequestResponse")
        body = json.loads(res["Payload"].read() or b"{}")
        r.log("answer in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:700]))
        check(not res.get("FunctionError") and body.get("ok") is not False, "factor book run %s" % (res.get("FunctionError") or "ok"))
        for t in ("AAPL", "NVDA", "TSLA", "GME", "PLTR"):
            try:
                d = get(s3, "data/warm/factor-book/symbols/%s.json.gz" % t).get("derived") or {}
                r.log("%s source %s, %s shares on %s vs %s before (%s%%), %% float %s" % (
                    t, d.get("short_source"), d.get("si_shares"), d.get("si_settlement_date"), d.get("si_prev_shares"), d.get("si_change_pct"), d.get("short_pct_float")))
                if t == "AAPL":
                    check(d.get("si_shares") and d.get("si_prev_shares") and str(d.get("si_settlement_date") or "") >= "2026-11-30",
                          "AAPL carries the newest settlement with a change")
            except Exception as e:  # noqa: BLE001
                check(False, "%s symbol doc: %s" % (t, type(e).__name__))
        try:
            col = get(s3, "data/warm/factor-book/matrix/cols/si_prev_shares.json.gz")
            vals = col if isinstance(col, list) else (col.get("values") or col.get("col") or [])
            n = sum(1 for v in vals if v is not None)
            check(n > 5000, "matrix column si_prev_shares: %d of %d filled" % (n, len(vals)))
        except Exception as e:  # noqa: BLE001
            check(False, "matrix column si_prev_shares: %s" % type(e).__name__)

        r.section("3. smart money run")
        t0 = time.time()
        res = lam.invoke(FunctionName=SMF, InvocationType="RequestResponse")
        body = json.loads(res["Payload"].read() or b"{}")
        r.log("answer in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:500]))
        check(not res.get("FunctionError"), "smart money run %s" % (res.get("FunctionError") or "ok"))
        doc = get(s3, "data/smart-money-footprints/stocks.json")
        cols = doc.get("columns") or doc.get("cols") or []
        rows = doc.get("rows") or []
        r.log("version %s, %d stocks, generated %s" % (doc.get("version"), len(rows), doc.get("generated_at")))
        if cols and rows and isinstance(rows[0], list):
            ix = {c: i for i, c in enumerate(cols)}
            si = [x[ix["si_chg"]] for x in rows if x[ix["si_chg"]] is not None]
            sl = [x[ix["s_short"]] for x in rows if "s_short" in ix and x[ix["s_short"]] is not None]
            check(len(si) > 1000, "%d of %d stocks show a short change; %d score the short leg" % (len(si), len(rows), len(sl)))
            for x in rows:
                if x[ix["t"]] in ("AAPL", "NVDA", "TSLA"):
                    r.log("%s score %s, short change %s%%, short leg %s" % (x[ix["t"]], x[ix["score"]], x[ix["si_chg"]], x[ix.get("s_short", 0)]))
        try:
            a = get(s3, "data/smart-money-footprints/t/AAPL.json")
            sh = (a.get("detail") or a).get("short") or a.get("short")
            r.log("AAPL file short block: %s" % json.dumps(sh)[:300])
        except Exception as e:  # noqa: BLE001
            r.log("AAPL file: %s" % type(e).__name__)
        r.log("checked at %s" % datetime.now(timezone.utc).isoformat(timespec="seconds"))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
