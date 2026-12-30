"""Company book 1.0.1: one run after the listings fix (FMP calendar read in three-month pieces) and the same-company change for the
S&P 500 by region; reads back data/company-book.json. Writes only the engine's own documents."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

FN = "justhodl-company-book"

with report("ops_15039_company_book_rerun") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=700, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(60):
        c = lam.get_function(FunctionName=FN)["Configuration"]
        if c.get("LastUpdateStatus") == "Successful" and "1.0.1" in json.dumps(c.get("Description", "")) or k > 0 and c.get("LastUpdateStatus") == "Successful":
            break
        time.sleep(20)
    time.sleep(30)          # let a push deploy that started after this run finish first
    out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"max": 2}).encode(), LogType="Tail")
    import base64
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-12:]:
        if line.strip() and not line.startswith(("START", "END", "REPORT")):
            r.log("log: " + line[:300])
    body = json.loads(out["Payload"].read() or b"{}")
    if out.get("FunctionError"):
        r.fail(str(body)[:400])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/company-book.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("version %s counts %s" % (doc.get("version"), json.dumps(doc.get("counts"))))
    for row in doc.get("regions") or []:
        r.log("FY%s n=%s share=%s same=%s" % (row["y"], row["n"], json.dumps(row["share"]), json.dumps(row.get("same"))))
    ip = doc.get("ipos") or {}
    r.log("listings ahead %d past %d first ahead %s" % (len(ip.get("ahead") or []), len(ip.get("past") or []), json.dumps((ip.get("ahead") or [None])[0])[:300]))
    r.log("ceo top %s" % json.dumps((doc.get("ceo_pay") or [None])[0])[:300])
    ok = doc.get("version") == "1.0.1" and (len(ip.get("ahead") or []) + len(ip.get("past") or [])) > 5 and doc.get("regions") and doc["regions"][-1].get("same")
    (r.ok if ok else r.fail)("rerun read back")
    if not ok:
        sys.exit(1)
