"""ops 11802 - justhodl-portfolio-builder 1.1.0 run (Khalid, 2026-12-19 14:02 UTC: "Build all six"): risk parity (equal risk
contribution) and Black-Litterman with views from the combined score join the portfolio builder.

  1. waits for data/combined-score/history.json (written by justhodl-combined-score's first run, ops 11801) and for the
     portfolio builder's deploy.
  2. runs the portfolio builder (asynchronous invoke, polled in S3) and reads back every method's record, both halves, and
     today's risk parity and score portfolios.
Changes nothing else.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_11802_portfolio_builder_score_views"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-portfolio-builder"
DOC = "data/portfolio-builder.json"
HIST = "data/combined-score/history.json"
PUSHED = datetime(2026, 12, 19, 14, 35, 0, tzinfo=timezone.utc)
T0 = time.time()


def body(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


with report(NAME) as r:
    import boto3
    fails = []

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    r.section("1. inputs and deploy")
    have = False
    while time.time() - T0 < 30 * 60:
        try:
            s3.head_object(Bucket=BUCKET, Key=HIST)
            have = True
            break
        except Exception:  # noqa: BLE001
            time.sleep(30)
    if not check(have, "combined score history is published"):
        sys.exit(1)
    ready = False
    while time.time() - T0 < 40 * 60:
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            r.log("deployed %s" % cfg["LastModified"])
            ready = True
            break
        time.sleep(30)
    if not check(ready, "portfolio builder 1.1.0 is deployed"):
        sys.exit(1)
    r.section("2. run")
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    doc = None
    while time.time() - t1 < 16 * 60:
        try:
            if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                time.sleep(10)
                doc = body(s3, DOC)
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    logs = boto3.client("logs", region_name="us-east-1")
    try:
        for e in logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"][-25:]:
            m = e["message"].strip()
            if m and not m.startswith(("START", "END", "INIT_START", "REPORT")):
                r.log("log: %s" % m[:600])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not check(bool(doc) and doc.get("version") == "1.1.0", "portfolio builder 1.1.0 wrote %s" % DOC):
        sys.exit(1)
    for m in doc["backtest"]["methods"]:
        st = m["stats"]
        a, b = st.get("first_half") or {}, st.get("second_half") or {}
        r.log("%-12s from %s all cagr %s sharpe %s mdd %s | 1996-2010 cagr %s sharpe %s mdd %s | 2011+ cagr %s sharpe %s mdd %s" % (
            m["id"], m["from"], st.get("cagr"), st.get("sharpe"), st.get("max_dd"), a.get("cagr"), a.get("sharpe"), a.get("max_dd"),
            b.get("cagr"), b.get("sharpe"), b.get("max_dd")))
    r.log("score view model: %s" % json.dumps(doc.get("score_view_model"))[:1500])
    for mid in ("bl_score", "erc"):
        p = (doc["today"]["portfolios"] or {}).get(mid) or {}
        r.log("today %s: %s cash %s vol %s mix %s" % (mid, json.dumps(p.get("w")), p.get("cash"), p.get("vol"), json.dumps(p.get("mix"))))
    ids = [m["id"] for m in doc["backtest"]["methods"]]
    check("bl_score" in ids and "erc" in ids, "score and risk parity methods in the backtest")
    check(bool(doc.get("score_view_model")), "score view model fitted")
    r.kv(problems=len(fails), fails=fails[:6])
    if fails:
        sys.exit(1)
    r.ok("portfolio builder 1.1.0 published with risk parity and score views")
