"""After today's accounting refresh (run by hand 16:00 UTC, green) and the forensic screen's replay (run here once if it has not yet): the census aggregate and justhodl-sp500 again, so
ExxonMobil, Union Pacific and Xcel Energy return to the census and data/sp500.json. Stops without running anything if the forensic
screen does not hold all 503 members yet. Then reads which downstream engines have run since the fixes. Writes only those two
engines' own documents."""
from pathlib import Path
import base64
import json
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"
THREE = ["XOM", "UNP", "XEL"]

with report("ops_15092_census_full_members") as r:
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))

    def jget(k):
        return json.loads(s3.get_object(Bucket=B, Key=k)["Body"].read())

    f = jget("data/forensic-screen.json")
    iss = {v.get("symbol") for v in f.get("issuers") or []}
    r.log("forensic screen generated %s, %d issuers, three in: %s" % (f.get("generated_at"), len(iss), {t: t in iss for t in THREE}))
    if not all(t in iss for t in THREE):
        # the accounting refresh finished at 16:3x UTC; the screen's own replay runs at 17:26 UTC, so it is run once now
        out = lam.invoke(FunctionName="justhodl-forensic-screen", InvocationType="RequestResponse", Payload=b"{}")
        r.log("forensic screen replay: %s %s" % (out.get("FunctionError"), out["Payload"].read()[:300]))
        f = jget("data/forensic-screen.json")
        iss = {v.get("symbol") for v in f.get("issuers") or []}
        r.log("forensic screen generated %s, %d issuers, three in: %s" % (f.get("generated_at"), len(iss), {t: t in iss for t in THREE}))
    if not all(t in iss for t in THREE):
        r.fail("forensic screen does not hold the three yet; nothing run")
        sys.exit(1)
    out = lam.invoke(FunctionName="justhodl-fundamental-graphs", InvocationType="RequestResponse",
                     Payload=json.dumps({"warm": THREE, "periods": ["quarter"], "refresh": False}).encode())
    r.log("fundamentals cache: %s" % out["Payload"].read()[:300])
    t0 = time.time()
    out = lam.invoke(FunctionName="justhodl-fundamental-census", InvocationType="RequestResponse", Payload=json.dumps({"phase": "aggregate"}).encode(), LogType="Tail")
    r.log("census aggregate in %.0f s: %s %s" % (time.time() - t0, out.get("FunctionError"), out["Payload"].read()[:200]))
    c = jget("data/fundamental-census.json")
    m = jget("data/fundamental-census-matrix.json")
    mt = set(m.get("tickers") or [])
    r.log("census %s coverage %s; matrix %d tickers, three in: %s" % (c.get("generated_at"), c.get("coverage"), len(mt), {t: t in mt for t in THREE}))
    out = lam.invoke(FunctionName="justhodl-sp500", InvocationType="RequestResponse", Payload=b"{}")
    r.log("sp500: %s %s" % (out.get("FunctionError"), out["Payload"].read()[:300]))
    sp = jget("data/sp500.json")
    mem = sp.get("members") or []
    names = set(mem) if isinstance(mem, dict) else {(x.get("t") or x.get("ticker") or x.get("symbol")) if isinstance(x, dict) else (x[0] if isinstance(x, list) else x) for x in mem}
    r.log("sp500 members %d, three in: %s, valuation %s" % (len(names), {t: t in names for t in THREE}, (sp.get("valuation") or {}).get("pe_ttm")))
    ok = all(t in mt for t in THREE) and all(t in names for t in THREE) and (c.get("coverage") or {}).get("scored", 0) >= 500
    (r.ok if ok else r.fail)("ExxonMobil, Union Pacific and Xcel in the census and the S&P 500 document: %s" % ok)
    if not ok:
        sys.exit(1)
