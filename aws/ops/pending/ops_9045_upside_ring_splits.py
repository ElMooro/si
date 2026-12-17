#!/usr/bin/env python3
"""ops 9045 - market map 1-year / 6-month returns stop reading stock splits as crashes (Khalid's task: keep the
engines getting the data they need and feeding each other).

The market map's tiles are computed from the upside radar's close rings (data/_upside/state.json.gz), which hold one
close per session as printed, so KLA (9-for-1 in June) read -88% on a year, Amphenol -43%, SanDisk -95% on six months.
justhodl-upside-radar 1.0.2 rebases the rings once per recorded split (ring_splits.py). This op:
  1. updates upside-radar's code (configuration untouched);
  2. runs it once and logs the split pass;
  3. runs justhodl-market-map once and checks KLAC / APH / SNDK returns and how many S&P 500 tiles still read
     a 1-year move under -75% or over +400%.
No keys or presigned links are printed. Undo: redeploy the previous commit's code (the rebased rings stay rebased;
the radar's own ring refills over 256 sessions).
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

NAME = "ops_9045_upside_ring_splits"
UP, MM = "justhodl-upside-radar", "justhodl-market-map"
BUCKET = "justhodl-dashboard-live"


def wait_ready(lam, fn):
    c = {}
    for _ in range(60):
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") != "InProgress":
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

        r.section("0. before")
        try:
            mm = get(s3, "data/market-map.json")
            T = {x["t"]: x for x in mm.get("tiles") or []}
            for t in ("KLAC", "APH", "SNDK", "CRWD", "MNST", "DD", "MRNA"):
                x = T.get(t) or {}
                r.log("%s m6 %s y1 %s hi %s" % (t, x.get("m6"), x.get("y1"), x.get("hi")))
        except Exception as e:  # noqa: BLE001
            r.log("market map before: %s" % type(e).__name__)

        r.section("1. code")
        z = H.build_zip(ROOT / "aws" / "lambdas" / UP / "source")
        c = wait_ready(lam, UP)
        r.log("timeout %s s, memory %s MB" % (c.get("Timeout"), c.get("MemorySize")))
        lam.update_function_code(FunctionName=UP, ZipFile=z)
        c = wait_ready(lam, UP)
        check(c.get("LastUpdateStatus") in (None, "Successful"), "%s code %d bytes, modified %s" % (UP, len(z), c.get("LastModified")))

        r.section("2. upside radar run")
        t0 = time.time()
        res = lam.invoke(FunctionName=UP, InvocationType="RequestResponse", LogType="Tail")
        body = json.loads(res["Payload"].read() or b"{}")
        r.log("answer in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:600]))
        try:
            import base64
            tail = base64.b64decode(res.get("LogResult") or b"").decode("utf-8", "replace")
            for line in tail.splitlines():
                if "[splits]" in line:
                    r.log(line[:1400])
        except Exception:  # noqa: BLE001
            pass
        check(not res.get("FunctionError"), "upside radar run %s" % (res.get("FunctionError") or "ok"))
        st = get(s3, "data/_upside/state.json.gz")
        ap = st.get("splits_applied") or {}
        r.log("state last_date %s, %d tickers with split records, %d checked at FMP" % (
            st.get("last_date"), len(ap), len(st.get("split_checked") or {})))
        rings = st.get("rings") or {}
        for t in ("KLAC", "APH", "SNDK", "CRWD", "MNST", "DD", "MRNA"):
            rg = rings.get(t) or []
            big = [(i, rg[i - 1], rg[i]) for i in range(1, len(rg)) if rg[i - 1] and rg[i] and not (0.56 < rg[i] / rg[i - 1] < 1.8)]
            r.log("%s applied %s, one-day jumps left %s" % (t, ap.get(t), big[:3]))
        for t in ("KLAC", "APH"):
            rg = rings.get(t) or []
            check(rg and all(not (rg[i - 1] and rg[i]) or 0.56 < rg[i] / rg[i - 1] < 1.8 for i in range(1, len(rg))),
                  "%s ring has no split-sized one-day jump" % t)

        r.section("3. market map run")
        t0 = time.time()
        res = lam.invoke(FunctionName=MM, InvocationType="RequestResponse")
        body = json.loads(res["Payload"].read() or b"{}")
        r.log("answer in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:400]))
        check(not res.get("FunctionError"), "market map run %s" % (res.get("FunctionError") or "ok"))
        mm = get(s3, "data/market-map.json")
        T = {x["t"]: x for x in mm.get("tiles") or []}
        for t in ("KLAC", "APH", "SNDK", "CRWD", "MNST", "DD", "MRNA"):
            x = T.get(t) or {}
            r.log("%s m3 %s m6 %s y1 %s hi %s" % (t, x.get("m3"), x.get("m6"), x.get("y1"), x.get("hi")))
        for t in ("KLAC", "APH"):
            y = (T.get(t) or {}).get("y1")
            check(y is not None and y > -60, "%s 1-year return now %s%%" % (t, y))
        odd = [(x["t"], x.get("y1")) for x in mm.get("tiles") or [] if x.get("y1") is not None and (x["y1"] < -75 or x["y1"] > 400)]
        r.log("tiles with a 1-year move under -75%% or over +400%%: %s" % odd)
        r.log("market map generated %s, checked at %s" % (mm.get("generated_at"), datetime.now(timezone.utc).isoformat(timespec="seconds")))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
