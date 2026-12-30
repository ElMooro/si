"""After the guard fix (fabrication_guard kept only the first 500 items of every list): wait for justhodl-stock-screener's new
deploy, run it once with force, and read back screener/data.json: every S&P 500 member, XOM, UNP and XEL among them.
Writes only the screener's own files (its normal daily output)."""
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

FN = "justhodl-stock-screener"
B = "justhodl-dashboard-live"

with report("ops_15070_screener_full_list") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(60):
        c = lam.get_function(FunctionName=FN)["Configuration"]
        if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and c.get("LastModified", "") >= "2026-12-30T10:1":
            break
        time.sleep(20)
    else:
        r.fail("screener not redeployed")
        sys.exit(1)
    t0 = time.time()
    out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"force": True}).encode(), LogType="Tail")
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-12:]:
        if line.strip() and not line.startswith(("START", "END", "XRAY", "REPORT")):
            r.log("log: " + line[:240])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:300]))
    if out.get("FunctionError"):
        r.fail(str(body)[:300])
        sys.exit(1)
    raw = s3.get_object(Bucket=B, Key="screener/data.json")["Body"].read()
    d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    syms = [x.get("symbol") for x in d.get("stocks") or []]
    cb = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key="data/company-book.json")["Body"].read()))
    members = {i["t"] for i in cb.get("index") or []}
    missing = sorted(m for m in members if m not in syms and m.replace("-", ".") not in syms)
    r.log("screener count %s, rows %d, unique %d, generated %s; members missing %s" % (d.get("count"), len(syms), len(set(syms)), d.get("generated_at"), missing))
    ok = len(syms) == d.get("count") and len(syms) >= 500 and all(t in syms for t in ("XOM", "UNP", "XEL"))
    (r.ok if ok else r.fail)("screener file holds every member it counted: %d of %s, XOM %s, UNP %s, XEL %s" % (len(syms), d.get("count"), "XOM" in syms, "UNP" in syms, "XEL" in syms))
    if not ok:
        sys.exit(1)
