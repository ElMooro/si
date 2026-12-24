""" - filing-date fault, retests (coordinator Dec 23 23:29 UTC: rerun every past test that used those dates, say what changes).
After justhodl-fundamentals-history 1.4.0 rebuilt every company, waits for value-bands 1.1.0 and debt-due 1.2.0 (each figure from
the bank's own first filing day, the reader-side 120-day rule removed), runs them and the factor model once, and prints the records."""
from pathlib import Path
import gzip
import json
import sys
import time

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "pending"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"


def get(s3, key):
    raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


with report("ops_15028_filing_date_retests") as r:
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=930, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    # The release queue holds 25+ runs, so this puts the tested 1.1.0 / 1.2.0 code in place the way deploy-lambdas packs it
    # (aws/shared modules, then the engine's own source). Code only; the queued push deploy later writes the same code.
    import _lambda_deploy_helpers as H
    before = {}
    for fn, doc in (("justhodl-value-bands", "data/value-bands.json"), ("justhodl-debt-due", "data/debt-due.json"), ("justhodl-factor-model", "data/factor-model.json")):
        try:
            d0 = get(s3, doc)
            before[fn] = {k: (v.get("verdict"), v.get("words")) for k, v in (d0.get("record") or {}).items() if isinstance(v, dict) and v.get("verdict")}
            r.log("BEFORE %s %s %s" % (fn, d0.get("version"), json.dumps(before[fn])[:1500]))
        except Exception as e:  # noqa: BLE001
            r.log("BEFORE %s unread %s" % (fn, str(e)[:120]))
    for fn in ("justhodl-value-bands", "justhodl-debt-due"):
        z = H.build_zip(ROOT / "aws" / "lambdas" / fn / "source")
        for _ in range(8):
            try:
                lam.update_function_code(FunctionName=fn, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(20)
        for _ in range(60):
            cfg = lam.get_function(FunctionName=fn)["Configuration"]
            if cfg.get("LastUpdateStatus") == "Successful" and cfg.get("State") == "Active":
                break
            time.sleep(5)
        r.log("code in place %s (%d bytes, %s)" % (fn, len(z), cfg.get("LastModified")))
    for fn, doc, want in (("justhodl-value-bands", "data/value-bands.json", "1.1.0"), ("justhodl-debt-due", "data/debt-due.json", "1.2.0"),
                          ("justhodl-factor-model", "data/factor-model.json", None)):
        resp = lam.invoke(FunctionName=fn, Payload=b"{}")
        out = resp["Payload"].read().decode()[:600]
        r.log("%s: %s" % (fn, out))
        if resp.get("FunctionError"):
            fails.append(fn)
            continue
        d = get(s3, doc)
        if want and d.get("version") != want:
            fails.append("%s is %s, not %s" % (fn, d.get("version"), want))
        rec = d.get("record") or {}
        for k, v in rec.items():
            if isinstance(v, dict) and v.get("verdict"):
                r.log("RECORD %s %s %s cuts %s | %s" % (fn, k, v.get("verdict"), v.get("cuts_risk"), v.get("words")))
        if fn == "justhodl-value-bands":
            sp = d.get("sp500") or {}
            r.log("VB sp500 %s counts %s" % (json.dumps(sp.get("now")), json.dumps(d.get("counts"))))
        if fn == "justhodl-debt-due":
            r.log("DD counts %s squeezed now %s" % (json.dumps(d.get("counts"))[:300], ",".join(x["t"] for x in d.get("board") or [] if x.get("squeeze") and x.get("sp500"))))
        if fn == "justhodl-factor-model":
            r.log("FM summary %s" % json.dumps(d.get("summary"))[:1500])
            r.log("FM sp500 %s" % json.dumps(d.get("sp500"))[:1500])
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("retests done")
