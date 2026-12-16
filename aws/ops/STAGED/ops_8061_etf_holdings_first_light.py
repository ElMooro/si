"""ops 8061 - first light of the ETF holdings desk (Khalid, 2026-12-15: "Add ETF holdings").

Disclosed hand runs, once each: justhodl-etf-universe 1.3.0 (so every fund's full lines are kept in
data/warm/etf-universe/holdings/), then justhodl-etf-holdings - a dry run over a few funds first, then the real run.
Waits for the deploy of both functions first. Reads back what was published and logs it.
"""
import gzip
import json
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"


def wait_deployed(lam, r, fn, needle, minutes=25):
    for _ in range(minutes * 2):
        try:
            info = lam.get_function(FunctionName=fn)
            cfg = info["Configuration"]
            if cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful") and needle in (cfg.get("Description") or ""):
                r.log("%s deployed: %s, %s MB, modified %s" % (fn, cfg.get("Runtime"), cfg.get("MemorySize"), cfg.get("LastModified")))
                return True
        except lam.exceptions.ResourceNotFoundException:
            pass
        time.sleep(30)
    r.fail("%s not deployed after %d minutes" % (fn, minutes))
    return False


def invoke(lam, fn, payload):
    t0 = time.time()
    out = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=json.dumps(payload).encode())
    body = json.loads(out["Payload"].read() or b"{}")
    return body, out.get("FunctionError"), round(time.time() - t0, 1)


def get(s3, key):
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    return json.loads(body)


with report("ops_8061_etf_holdings_first_light") as r:
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    if wait_deployed(lam, r, "justhodl-etf-holdings", "Every US fund's holdings"):
        # the universe 1.3.0 code goes out in the same deploy; give it a minute more to settle
        time.sleep(60)
        uni = lam.get_function(FunctionName="justhodl-etf-universe")["Configuration"]
        r.log("justhodl-etf-universe modified %s" % uni.get("LastModified"))
        body, err, secs = invoke(lam, "justhodl-etf-universe", {})
        r.log("universe run: error=%s seconds=%s funds=%s changed=%s notes=%s" % (err, secs, body.get("funds"), body.get("documents_changed"), (body.get("notes") or [])[:6]))
        if err or not body.get("ok"):
            r.fail("universe run failed: %s" % json.dumps(body)[:800])
        else:
            keys = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/etf-universe/holdings/", MaxKeys=1000)
            r.log("kept lines files (first page): %d" % keys.get("KeyCount", 0))
            spy = get(s3, "data/warm/etf-universe/holdings/SPY.json.gz")
            r.log("SPY lines: as_of %s, %d rows, prev %s, first %s" % (spy.get("as_of"), len(spy.get("rows") or []), (spy.get("prev") or {}).get("as_of"), spy["rows"][:2]))
            body, err, secs = invoke(lam, "justhodl-etf-holdings", {"only": ["SPY", "IVV", "VOO", "QQQ", "ARKK", "AGG", "JEPI"]})
            r.log("holdings dry run: error=%s seconds=%s notes=%s" % (err, secs, body.get("notes")))
            for row in body.get("rows") or []:
                r.log("  %s" % json.dumps(row)[:600])
            if err or not body.get("ok"):
                r.fail("dry run failed: %s" % json.dumps(body)[:1500])
            else:
                body, err, secs = invoke(lam, "justhodl-etf-holdings", {})
                r.log("holdings run: error=%s seconds=%s %s" % (err, secs, json.dumps({k: v for k, v in body.items() if k != "rows"})[:1500]))
                if err or not body.get("ok"):
                    r.fail("holdings run failed")
                else:
                    head = get(s3, "data/etf-holdings.json")
                    r.log("headline: funds %s stocks %s lines %s with_changes %s with_month %s active %s sources %s" % (
                        head["funds"], head["stocks"], head["lines"], head["with_changes"], head["with_month"], head["n_active"], head["sources"]))
                    r.log("S&P 500 funds: %s" % json.dumps(head["sp500"])[:800])
                    for b in ("active_bought", "active_sold", "all_bought", "all_sold"):
                        r.log("%s: %s" % (b, json.dumps(head[b]["rows"][:6])[:700]))
                    r.log("active new: %s" % json.dumps(head["active_new"][:8])[:700])
                    for t in ("SPY", "ARKK", "QQQ"):
                        f = get(s3, "data/etf-holdings/f/%s.json" % t)
                        r.log("%s page: lines %s, top10 %s, mix %s, changes %s, overlap %s" % (
                            t, f["n_lines"], f["top10_pct"], f["mix"][:5], {k: (v or {}).get("n") for k, v in f["changes"].items()}, f["overlap"][:4]))
                    a = get(s3, "data/etf-holdings/s/NVDA.json")
                    r.log("NVDA: funds %s val %s net %s a_net %s first rows %s" % (a["funds"], a["val"], a["net"], a["a_net"], json.dumps(a["rows"][:4])[:600]))
                    r.ok("ETF holdings desk data published")
