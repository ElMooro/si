"""ops 8902 - first run of justhodl-gamma-vol 1.0.0 (Khalid, 2026-12-17 05:06 UTC, "I like these build all of them":
dealer gamma, vanna and charm with flip and walls; the volatility surface, skew, term structure, VRP and VIX curve).

Waits for the deploy, adds the new daily schedule to the bucket copy of config/schedule-manifest.json (backup first;
nothing else changes), runs the engine once (synchronous invoke) and reads back what it wrote. Answers the open
question: do Yahoo's option chains answer from AWS?"""
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"
PRIV = "justhodl-ops-private-857687956942"
FN = "justhodl-gamma-vol"
SCHED = "justhodl-gamma-vol-daily"
PUSHED = datetime(2026, 12, 17, 5, 26, 0, tzinfo=timezone.utc)
T0 = time.time()


def bn(x):
    return "n/a" if x is None else "$%.2fbn" % (x / 1e9)


with report("ops_8902_gamma_vol_first_run") as r:
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    ready = False
    while time.time() - T0 < 30 * 60:
        try:
            cfg = lam.get_function(FunctionName=FN)["Configuration"]
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                r.log("deployed %s, %s MB, %s s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
                ready = True
                break
        except lam.exceptions.ResourceNotFoundException:
            pass
        time.sleep(30)
    if not ready:
        r.fail("not deployed within 30 minutes")
        sys.exit(1)
    try:
        sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
        r.log("schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
    except Exception as e:  # noqa: BLE001
        r.warn("schedule not read: %s" % str(e)[:100])
    try:
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        if SCHED in {x.get("name") for x in m.get("schedules") or []}:
            r.ok("bucket schedule manifest already lists %s" % SCHED)
        else:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            s3.put_object(Bucket=PRIV, Key="backups/gamma-vol-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(),
                          ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup in the private bucket)" % SCHED)
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

    r.heading("run")
    t = time.time()
    resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
    body = resp["Payload"].read().decode("utf-8", "replace")
    r.log("invoke %.0f s, function error: %s" % (time.time() - t, resp.get("FunctionError")))
    if resp.get("FunctionError"):
        r.fail(body[:1500])
        import base64
        r.log(base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")[-2500:])
        sys.exit(1)
    out = json.loads(body)
    r.log("status %s, %s underlyings, run %s s" % (out.get("status"), out.get("underlyings"), out.get("run_seconds")))
    r.log("sources: %s" % json.dumps(out.get("sources")))
    r.log("errors: %s" % json.dumps(out.get("errors"))[:1500])
    r.log("logs: %s" % json.dumps(out.get("logs"))[:800])

    g = json.loads(s3.get_object(Bucket=BUCKET, Key="data/dealer-gamma.json")["Body"].read())
    v = json.loads(s3.get_object(Bucket=BUCKET, Key="data/vol-desk.json")["Body"].read())
    r.heading("dealer gamma (estimates)")
    for u in g["underlyings"]:
        gx = u["gex"]
        s = u.get("surface") or {}
        r.log("%-6s spot %-10s net %-9s flip %-9s callwall %-8s putwall %-8s %s vanna %s charm %s | atm30 %s rv21 %s rr25 %s vrp %s exps %s n %s %s"
              % (u["key"], u["spot"], bn(gx["net"]), gx.get("flip") and round(gx["flip"], 2), gx.get("call_wall"), gx.get("put_wall"),
                 gx.get("regime"), bn(gx.get("vanna")), bn(gx.get("charm")), s.get("atm30"), u.get("rv21"), s.get("rr25"),
                 u.get("vrp"), u.get("expiries"), u.get("contracts"), u.get("source")))
    sp = g["underlyings"][0]
    r.log("S&P says: %s" % sp.get("says"))
    sf = (sp.get("surface") or {})
    r.log("S&P 500 term: %s" % sf.get("term"))
    r.log("S&P 500 30-day deltas: %s" % (sf.get("deltas") or [None, None, None])[2])
    r.heading("vol desk")
    r.log("now: %s" % json.dumps(v["now"]))
    r.log("spot curve now: %s" % v["curves"]["now"])
    r.log("futures: %s" % [(f["sym"], f["px"]) for f in v["futures"]])
    r.log("futures read: %s" % v.get("futures_read"))
    for x in v["indexes"][:26]:
        r.log("%-7s %-30s %s since %s pct %s yoy %s" % (x["sym"], x["name"], x["last"], x["since"], x["pct"], x["yoy"]))
    r.log("deciles: %s" % json.dumps(v["tests"]["deciles"]))
    r.log("backwardation: %s contango: %s" % (v["tests"]["backwardation"], v["tests"]["contango"]))
    r.log("years (VRP earned): %s" % [(y["y"], y["avg"]) for y in v["years"][:6]])
    sizes = {k: s3.head_object(Bucket=BUCKET, Key=k)["ContentLength"] for k in
             ("data/dealer-gamma.json", "data/vol-desk.json", "data/vol-desk/history.json", "data/dealer-gamma/history.json")}
    r.log("sizes %s" % sizes)
    if out.get("status") == "ok":
        r.ok("engine wrote both documents")
    else:
        r.warn("no stock chains: status %s" % out.get("status"))
