"""S&P 500 member list (data/sp500.json) misses 19 of today's 503 members. Reads why for the 16 new members the census calls dormant
(no fundamental-graphs cache) plus XOM, UNP, XEL: the census coverage and walk cursor, each member's cache file; then builds the
quarterly cache for the ones that lack it through justhodl-fundamental-graphs' own warm call (the call the census walk makes), and reads back."""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"
NEW = ["BE", "ECHO", "FERG", "HONA", "ILMN", "LNG", "OKTA", "P", "RDDT", "RKT", "ROIV", "SKYD", "SN", "TWLO", "VMRK", "VYLR", "XOM", "UNP", "XEL"]

with report("ops_15075_census_new_members") as r:
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))

    def jget(k):
        return json.loads(s3.get_object(Bucket=B, Key=k)["Body"].read())

    c = jget("data/fundamental-census.json")
    r.log("census generated %s version %s coverage %s" % (c.get("generated_at"), c.get("version"), c.get("coverage")))
    try:
        r.log("cursor %s" % jget("data/_state/fundamental-census-cursor.json"))
    except Exception as e:  # noqa: BLE001
        r.log("no cursor (%s)" % type(e).__name__)
    m = jget("data/fundamental-census-matrix.json")
    mt = set(m.get("tickers") or [])
    r.log("matrix generated %s, %d tickers" % (m.get("generated_at"), len(mt)))
    f = jget("data/forensic-screen.json")
    iss = {v.get("symbol") for v in f.get("issuers") or []}
    r.log("forensic screen generated %s, %d issuers" % (f.get("generated_at"), len(iss)))
    cfg = lam.get_function_configuration(FunctionName="justhodl-fundamental-census")
    r.log("census engine last modified %s" % cfg.get("LastModified"))
    try:
        ev = boto3.client("scheduler", region_name="us-east-1").list_schedules(NamePrefix="justhodl-fundamental-census")
        for sc in ev.get("Schedules") or []:
            d = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=sc["Name"])
            r.log("schedule %s %s %s input %s" % (sc["Name"], d.get("ScheduleExpression"), d.get("State"), (d.get("Target") or {}).get("Input")))
    except Exception as e:  # noqa: BLE001
        r.log("schedules not read (%s)" % type(e).__name__)
    missing = []
    for t in NEW:
        k = "data/fundgraph/cache/%s_quarter_v21.json" % t
        try:
            h = s3.head_object(Bucket=B, Key=k)
            r.log("%s: cache %s (%d bytes), in forensic %s, in matrix %s" % (t, h["LastModified"].isoformat()[:16], h["ContentLength"], t in iss, t in mt))
            if h["LastModified"].isoformat()[:10] < "2026-12-01":
                missing.append(t)
        except Exception:  # noqa: BLE001
            r.log("%s: NO cache, in forensic %s, in matrix %s" % (t, t in iss, t in mt))
            missing.append(t)
    r.log("to build: %s" % missing)
    errs = {}
    for i in range(0, len(missing), 6):
        batch = missing[i:i + 6]
        t0 = time.time()
        out = lam.invoke(FunctionName="justhodl-fundamental-graphs", InvocationType="RequestResponse",
                         Payload=json.dumps({"warm": batch, "periods": ["quarter"], "refresh": True}).encode())
        body = json.loads(out["Payload"].read() or b"{}")
        r.log("warm %s in %.0f s: %s" % (batch, time.time() - t0, json.dumps(body.get("warmed") or body)[:900]))
        for k, v in (body.get("warmed") or {}).items():
            if not v.get("ok"):
                errs[k] = v.get("error")
        time.sleep(15)
    built = []
    for t in missing:
        try:
            h = s3.head_object(Bucket=B, Key="data/fundgraph/cache/%s_quarter_v21.json" % t)
            if h["LastModified"].isoformat()[:10] >= "2026-12-30":
                built.append(t)
        except Exception:  # noqa: BLE001
            pass
    r.log("built today: %s; errors %s" % (built, errs))
    (r.ok if len(built) == len(missing) else r.fail)("%d of %d member caches built" % (len(built), len(missing)))
    if len(built) != len(missing):
        sys.exit(1)
