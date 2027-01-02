"""ops 11403 - justhodl-pick-models 1.0.1 run (symbol files now carry today's ranks) and the daily schedule check
(Khalid, 2026-12-19 06:27 UTC: "Next batch is hedge funds and institutional investors tools to pick up stock and etfs and
different asset classes"). Waits for the 1.0.1 deploy, invokes once, reads back data/pick-models/_state.json and
data/pick-models/s/AAPL.json, and checks that schedule justhodl-pick-models-daily exists and is enabled. Changes nothing else.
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

NAME = "ops_11403_pick_models_rerun"
BUCKET = "justhodl-dashboard-live"
FN, SCHED = "justhodl-pick-models", "justhodl-pick-models-daily"
PUSHED = datetime(2026, 12, 19, 7, 8, 0, tzinfo=timezone.utc)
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
    while time.time() - T0 < 30 * 60:
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            r.log("deployed %s" % cfg["LastModified"])
            ready = True
            break
        time.sleep(30)
    if not check(ready, "1.0.1 is deployed"):
        sys.exit(1)
    time.sleep(20)
    try:
        sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
        check(sch.get("State") == "ENABLED" and sch.get("ScheduleExpression") == "cron(25 1 * * ? *)" and sch["Target"]["Arn"].endswith(":function:" + FN),
              "schedule %s %s -> %s" % (sch.get("ScheduleExpression"), sch.get("State"), sch["Target"]["Arn"].split(":")[-1]))
    except Exception as e:  # noqa: BLE001
        check(False, "schedule not read: %s" % str(e)[:160])
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    st = None
    while time.time() - t1 < 12 * 60:
        try:
            if s3.head_object(Bucket=BUCKET, Key="data/pick-models/_state.json")["LastModified"].timestamp() > t1:
                st = body(s3, "data/pick-models/_state.json")
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    if not check(bool(st), "the engine ran"):
        sys.exit(1)
    r.log("state: %s" % json.dumps(st))
    a = body(s3, "data/pick-models/s/AAPL.json")
    r.log("AAPL: as of %s, now %s, rows %d, last %s" % (a.get("as_of"), a.get("now"), len(a.get("rows") or []), (a.get("rows") or [None])[-1]))
    check(st.get("version") == "1.0.1" and (st.get("sym_written") or 0) >= 490, "1.0.1 wrote %s symbol files" % st.get("sym_written"))
    check(isinstance(a.get("now"), dict) and a["now"].get("rank") and a["now"].get("of", 0) >= 490, "AAPL file carries today's ranks")
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        sys.exit(1)
    r.ok("justhodl-pick-models 1.0.1 ran; schedule enabled")
