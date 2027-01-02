#!/usr/bin/env python3
"""ops 7749 - run of justhodl-sp500-watch 1.0.1 (tighter double bottom/top rules; ceiling/floor must be on the right side).

Khalid, 2026-12-13: big S&P 500 stocks dumping (day, week, month), at lows and highs, biggest and smallest candles,
tightest and stretched Bollinger bands, double bottoms and tops (formed or about to form), near a ceiling, with a floor.
  Waits for the function to deploy, invokes it once (writes data/sp500-watch.json), reads back every list's first rows.
No key is logged.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7749_sp500_watch_v101"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-sp500-watch"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7749 - S&P 500 Watch screens 1.0.1")
        deadline = time.time() + 3300
        cfg = None
        while time.time() < deadline:
            try:
                cfg = lam.get_function_configuration(FunctionName=FN)
                if cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in ("Successful", None) and str(cfg.get("LastModified", "")) >= "2026-12-13T22:25":
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            cfg = None
            time.sleep(30)
        if not cfg:
            r.fail("function not deployed within 55 minutes")
            return
        r.kv(memory=cfg.get("MemorySize"), timeout=cfg.get("Timeout"), modified=cfg.get("LastModified"),
             has_fmp_key=bool((cfg.get("Environment") or {}).get("Variables", {}).get("FMP_KEY")))
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        payload = json.loads(resp["Payload"].read() or b"{}")
        r.kv(seconds=round(time.time() - t0, 1), function_error=resp.get("FunctionError"))
        r.ok("result: %s" % json.dumps(payload)[:1500])
        try:
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/sp500-watch.json")["Body"].read())
        except Exception as e:  # noqa: BLE001
            r.fail("no document: %s" % type(e).__name__)
            return
        r.kv(as_of=doc.get("as_of"), screened=doc["universe"]["screened"], missing=len(doc["universe"]["missing"]),
             stale=len(doc["universe"]["stale"]), spy=json.dumps(doc.get("spy")))
        r.ok("missing: %s; stale: %s" % (doc["universe"]["missing"][:20], doc["universe"]["stale"][:20]))
        for x in doc.get("lists") or []:
            r.section("%s (%s) - %d" % (x["title"], x["id"], x["n"]))
            for row in x["rows"][:6]:
                r.ok("%s %s | %s | %s" % (row["t"], row.get("n", "")[:28], row["value"], row["note"]))
        r.kv(version=doc.get("version"))


if __name__ == "__main__":
    main()
