""" - Proven tools rows for the Bloomberg rounds (hedge-fund task, Dec 23). Runs justhodl-tool-verdicts once and reads the five
new rows (energy backwardation, energy stocks, debt due, debt due while credit widens, cheapest against own ten years)."""
from pathlib import Path
import gzip
import json
import sys

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

with report("ops_15027_tool_verdicts_rows") as r:
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    resp = lam.invoke(FunctionName="justhodl-tool-verdicts", Payload=b"{}")
    out = resp["Payload"].read().decode()[:1500]
    r.kv(invoke=out)
    if resp.get("FunctionError"):
        r.fail("tool verdicts failed")
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/tool-verdicts.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    rows = {t["id"]: t for t in doc.get("tools") or []}
    miss = []
    for tid in ("fcback", "fcstock", "ddavoid", "ddcredit", "vbcheap"):
        t = rows.get(tid)
        if not t:
            miss.append(tid)
            continue
        r.log("%s | %s | %s | strict %s | %s" % (tid, t.get("verdict"), t.get("group"), (t.get("strict") or {}).get("v"), (t.get("record") or "")[:300]))
    r.kv(headline=doc.get("headline"), missing=miss)
    if miss:
        r.fail("rows missing: %s" % miss)
        sys.exit(1)
    r.ok("five new rows on Proven tools")
