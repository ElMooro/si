"""Beige Book tone 1.0.0 (justhodl-beige-book): first runs until every report since 1970 is banked (each run banks what fits in its
time), then read back data/beige-book.json. Writes only the engine's own bank and document."""
from pathlib import Path
import base64
import gzip
import json
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

FN = "justhodl-beige-book"
SINCE = datetime(2026, 12, 30, 15, 28, tzinfo=timezone.utc)

with report("ops_15090_beige_first") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(60):
        try:
            c = lam.get_function(FunctionName=FN)["Configuration"]
            lm = datetime.strptime(c["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and lm >= SINCE:
                break
        except Exception as e:  # noqa: BLE001
            r.log("not deployed yet (%s)" % type(e).__name__)
        time.sleep(20)
    else:
        r.fail("engine not deployed")
        sys.exit(1)
    body = {}
    for k in range(4):
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
        tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
        for line in tail.splitlines()[-10:]:
            if line.strip() and not line.startswith(("START", "END", "XRAY")):
                r.log("log: " + line[:300])
        body = json.loads(out["Payload"].read() or b"{}")
        r.log("run %d in %.0f s: %s" % (k + 1, time.time() - t0, json.dumps(body)[:400]))
        if out.get("FunctionError"):
            r.fail(str(body)[:600])
            sys.exit(1)
        if body.get("left") == 0:
            break
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/beige-book.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("read: %s" % doc.get("read"))
    r.log("latest %s" % doc.get("latest"))
    r.log("coverage %s" % doc.get("coverage"))
    r.log("test %s" % json.dumps(doc.get("test")))
    for row in doc.get("districts") or []:
        r.log("district %s" % row[:6])
    s = doc.get("series") or []
    r.log("series %d: first %s" % (len(s), s[:2]))
    lows = sorted(s, key=lambda x: x[1] if x[1] is not None else 99)[:12]
    r.log("weakest reports %s" % [(x[0], x[1]) for x in lows])
    highs = sorted(s, key=lambda x: -(x[1] if x[1] is not None else -99))[:8]
    r.log("strongest reports %s" % [(x[0], x[1]) for x in highs])
    r.log("last 10 %s" % [(x[0], x[1], x[2]) for x in s[-10:]])
    ok = len(s) >= 300 and body.get("left") == 0
    (r.ok if ok else r.fail)("beige book: %d reports scored, %s left" % (len(s), body.get("left")))
    if not ok:
        sys.exit(1)
