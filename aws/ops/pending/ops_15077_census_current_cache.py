"""Census 1.12.0 reads fundamental-graphs' current cache (v25; it read v21, frozen since Aug 3 2026). Shows how old the v21 and v25
documents are, reruns the census aggregate (its own phase), then justhodl-sp500, and reads back coverage and members.
Writes only those engines' own documents."""
from pathlib import Path
import base64
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"
NEW = ["BE", "ECHO", "FERG", "HONA", "ILMN", "LNG", "OKTA", "P", "RDDT", "RKT", "ROIV", "SKYD", "SN", "TWLO", "VMRK", "VYLR"]

with report("ops_15077_census_current_cache") as r:
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))

    def jget(k):
        return json.loads(s3.get_object(Bucket=B, Key=k)["Body"].read())

    for t in ("AAPL", "MSFT", "NVDA", "JPM", "LNG"):
        for v in ("v21", "v25"):
            try:
                h = s3.head_object(Bucket=B, Key="data/fundgraph/cache/%s_quarter_%s.json" % (t, v))
                r.log("%s %s written %s" % (t, v, h["LastModified"].isoformat()[:16]))
            except Exception:  # noqa: BLE001
                r.log("%s %s none" % (t, v))
    pg = s3.get_paginator("list_objects_v2")
    old = new = 0
    for page in pg.paginate(Bucket=B, Prefix="data/fundgraph/cache/"):
        for o in page.get("Contents") or []:
            if o["Key"].endswith("_quarter_v21.json"):
                old += 1
            elif o["Key"].endswith("_quarter_v25.json"):
                new += 1
    r.log("cache files: %d quarterly v21, %d quarterly v25" % (old, new))
    before = jget("data/fundamental-census.json")
    r.log("census before: %s %s" % (before.get("generated_at"), before.get("coverage")))
    for k in range(60):
        c = lam.get_function_configuration(FunctionName="justhodl-fundamental-census")
        if c.get("LastUpdateStatus") == "Successful" and c.get("LastModified", "") >= "2026-12-30T11:0":
            break
        time.sleep(20)
    else:
        r.fail("census not deployed")
        sys.exit(1)
    r.log("census timeout %s s, memory %s" % (c.get("Timeout"), c.get("MemorySize")))
    t0 = time.time()
    out = lam.invoke(FunctionName="justhodl-fundamental-census", InvocationType="RequestResponse", Payload=json.dumps({"phase": "aggregate"}).encode(), LogType="Tail")
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-8:]:
        if line.strip() and not line.startswith(("START", "END", "XRAY", "REPORT")):
            r.log("log: " + line[:300])
    body = out["Payload"].read()
    r.log("aggregate in %.0f s: %s %s" % (time.time() - t0, out.get("FunctionError"), body[:400]))
    after = jget("data/fundamental-census.json")
    cov = after.get("coverage") or {}
    r.log("census after: %s %s" % (after.get("generated_at"), cov))
    m = jget("data/fundamental-census-matrix.json")
    mt = m.get("tickers") or []
    r.log("matrix %s, %d tickers, new members in: %s" % (m.get("generated_at"), len(mt), [t for t in NEW if t in mt]))
    out = lam.invoke(FunctionName="justhodl-sp500", InvocationType="RequestResponse", Payload=b"{}")
    r.log("sp500: %s %s" % (out.get("FunctionError"), out["Payload"].read()[:300]))
    sp = jget("data/sp500.json")
    mem = sp.get("members") or sp.get("member_rows") or []
    names = set()
    if isinstance(mem, list):
        for x in mem:
            names.add(x.get("t") or x.get("ticker") or x.get("symbol") if isinstance(x, dict) else (x[0] if isinstance(x, list) and x else x))
    elif isinstance(mem, dict):
        names = set(mem)
    r.log("sp500 generated %s, top keys %s, members %d, new members in %d, census %s" % (sp.get("generated_at"), sorted(sp.keys())[:20], len(names),
          sum(t in names for t in NEW), (sp.get("diag") or {}).get("census") or sp.get("census")))
    ok = (cov.get("scored") or 0) >= 495 and (cov.get("dormant_n") or 0) <= 4 and sum(t in mt for t in NEW) >= 14
    (r.ok if ok else r.fail)("census scores %s of %s, %s dormant; %d of 16 new members in the matrix" % (cov.get("scored"), cov.get("universe"), cov.get("dormant_n"), sum(t in mt for t in NEW)))
    if not ok:
        sys.exit(1)
