#!/usr/bin/env python3
"""ops 7750 - first run of justhodl-category-odds 1.0.0 (kinds of stock in conditions like today, for This stock).

Khalid, 2026-12-13: what type of stock it is, its history, and whether history and current conditions favor holding,
with the usual 1 month, 1 quarter and 1 year return.
  Waits for the function to deploy, invokes it once, reads back the conditions and each category's figures.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7750_category_odds_first_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-category-odds"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7750 - category odds first run")
        deadline = time.time() + 3300
        cfg = None
        while time.time() < deadline:
            try:
                cfg = lam.get_function_configuration(FunctionName=FN)
                if cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in ("Successful", None):
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            cfg = None
            time.sleep(30)
        if not cfg:
            r.fail("function not deployed within 55 minutes")
            return
        r.kv(memory=cfg.get("MemorySize"), timeout=cfg.get("Timeout"), modified=cfg.get("LastModified"))
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        payload = json.loads(resp["Payload"].read() or b"{}")
        r.kv(seconds=round(time.time() - t0, 1), function_error=resp.get("FunctionError"))
        r.ok("result: %s" % json.dumps(payload)[:2000])
        try:
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/category-odds.json")["Body"].read())
            cal = json.loads(s3.get_object(Bucket=BUCKET, Key="data/category-odds/calendar.json")["Body"].read())
        except Exception as e:  # noqa: BLE001
            r.fail("no document: %s" % type(e).__name__)
            return
        c = doc["conditions"]
        r.section("Conditions %s" % c["month"])
        for x in c["readings"]:
            r.ok("%s: %s" % (x["label"], x["text"]))
        r.ok("similar: %s" % json.dumps(c["similar"]))
        r.ok("calendar rows %d, first %s, last %s" % (len(cal["months"]), cal["months"][0][0], cal["months"][-1][0]))
        r.ok("missing: %s" % doc.get("missing"))
        r.section("Categories")
        for x in doc["categories"]:
            s, a = x["similar"], x["all"]
            r.ok("%s since %s | %s | similar 1m %s 3m %s 12m %s (up %s, n %s, ep %s) | all 12m %s up %s | run %s | record %s" % (
                x["id"], x["since"], x["verdict"], s["1m"].get("median"), s["3m"].get("median"), s["12m"].get("median"),
                s["12m"].get("up"), s["12m"].get("n"), s["12m"].get("episodes"), a["12m"].get("median"), a["12m"].get("up"),
                json.dumps((x.get("run") or {}).get("now")), json.dumps(x.get("record"))[:300]))


if __name__ == "__main__":
    main()
