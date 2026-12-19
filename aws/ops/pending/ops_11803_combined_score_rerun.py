"""ops 11803 - justhodl-combined-score 1.0.1 run (Khalid, 2026-12-19 14:02 UTC: "Build all six").

1.0.1: the earnings history also reads the companies that left the S&P 500 (FMP's list of past members; the first run read
today's 501 only), the trend replica's positions are for the month ahead, and the record carries the growth curve of the
top third of markets against all markets. Waits for the deploy, runs the engine once with a full earnings read
({"earnings_full": true}) and reads back the drift test, the replica positions and the curve. The second reading of the
signal states compares with the first (a flip would e-mail the notice address, as designed). Changes nothing else.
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

NAME = "ops_11803_combined_score_rerun"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-combined-score"
DOC = "data/combined-score.json"
PUSHED = datetime(2026, 12, 19, 14, 41, 0, tzinfo=timezone.utc)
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
    ready = False
    while time.time() - T0 < 35 * 60:
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            r.log("deployed %s" % cfg["LastModified"])
            ready = True
            break
        time.sleep(30)
    if not check(ready, "1.0.1 is deployed"):
        sys.exit(1)
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b'{"earnings_full": true}')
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
            if m and not m.startswith(("START", "END", "INIT_START")):
                r.log("log: %s" % m[:700])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not check(bool(doc) and doc.get("version") == "1.0.1", "1.0.1 wrote %s" % DOC):
        sys.exit(1)
    r.log("earnings: %s" % json.dumps(doc.get("earnings"))[:3000])
    r.log("trend: positions %s, %s" % ((doc.get("trend") or {}).get("positions_month"), json.dumps((doc.get("trend") or {}).get("replica"))[:1500]))
    cv = (doc.get("record") or {}).get("curve") or []
    r.log("curve %d months %s .. %s" % (len(cv), cv[0] if cv else None, cv[-1] if cv else None))
    al = body(s3, "data/signal-alerts.json")
    r.log("signals: %s; flips today %s; sent %s" % (json.dumps([(x["id"], x["state"]) for x in al.get("states") or []]),
                                                   json.dumps(al.get("events")), json.dumps(al.get("last_sent"))))
    st = body(s3, "data/combined-score/_state.json")
    r.log("state: %s" % json.dumps(st))
    check((doc.get("earnings") or {}).get("companies", 0) > 600, "earnings drift on %s companies (past members included)" % (doc.get("earnings") or {}).get("companies"))
    check(len(cv) > 300, "growth curve since 1996")
    check((doc.get("trend") or {}).get("positions_month") == doc.get("last_full_month"), "replica positions for the month ahead")
    r.kv(problems=len(fails), fails=fails[:6])
    if fails:
        sys.exit(1)
    r.ok("justhodl-combined-score 1.0.1 published")
