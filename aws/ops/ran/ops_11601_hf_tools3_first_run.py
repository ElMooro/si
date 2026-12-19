"""ops 11601 - first run of justhodl-quant-tools 1.2.0, the third batch of hedge fund tools (Khalid, 2026-12-19 12:57 UTC:
"Add more proven hedge funds and institutional investors tools that my system dont have. Start with the most popular ones").

  1. waits for the deploy of 1.2.0 (pushed after 13:15 UTC).
  2. runs the engine (asynchronous invoke, polled in S3) and reads back data/quant-tools.json (timing_now) and
     data/quant-tools/timing.json: the six timing tools' readings (VIX term structure, SKEW, risk appetite, CAPE / excess CAPE
     yield, net liquidity, calendar), lengths since 1996, coverage notes, sizes and time.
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

NAME = "ops_11601_hf_tools3_first_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-quant-tools"
DOC = "data/quant-tools.json"
PUSHED = datetime(2026, 12, 19, 13, 15, 0, tzinfo=timezone.utc)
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
    r.section("1. deploy")
    ready = False
    while time.time() - T0 < 30 * 60:
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            r.log("deployed %s, %s MB, %s s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
            ready = True
            break
        time.sleep(30)
    if not check(ready, "the engine 1.2.0 is deployed"):
        sys.exit(1)

    r.section("2. run")
    logs = boto3.client("logs", region_name="us-east-1")
    doc = None
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    while time.time() - t1 < 14 * 60:
        try:
            if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                time.sleep(8)
                doc = body(s3, DOC)
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    try:
        ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
        for e in ev[-30:]:
            msg = e["message"].strip()
            if msg and not msg.startswith(("START", "END", "INIT_START")):
                r.log("log: %s" % msg[:900])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not check(bool(doc), "the engine wrote %s" % DOC):
        sys.exit(1)
    check(doc.get("version") == "1.2.0", "version %s" % doc.get("version"))
    cov = doc.get("coverage") or {}
    r.log("as of %s, %s s, board %s" % (doc.get("as_of"), doc.get("elapsed_seconds"), len(doc.get("board") or [])))
    r.log("input notes %s" % json.dumps(cov.get("input_notes"))[:2000])
    tn = doc.get("timing_now") or {}
    r.log("timing now: %s" % json.dumps(tn)[:3000])
    check(bool(tn.get("vts", {}).get("ratio")), "VIX term structure read: %s" % tn.get("vts"))
    check(bool(tn.get("skew", {}).get("level")), "SKEW read: %s" % tn.get("skew"))
    check(tn.get("rai", {}).get("value") is not None, "risk appetite read: %s" % (tn.get("rai") or {}).get("value"))
    check(bool(tn.get("val", {}).get("cape")) and tn["val"].get("f10_real") is not None, "CAPE read: %s" % tn.get("val"))
    check(tn.get("liq", {}).get("level_t") is not None, "net liquidity read: %s" % tn.get("liq"))
    check(bool((tn.get("calendar") or {}).get("fomc")), "calendar: %s" % tn.get("calendar"))
    tm = body(s3, "data/quant-tools/timing.json")
    n = len(tm.get("d") or [])
    check(n > 7500 and tm["d"][0] >= "1996-01-01" and all(len(tm[k]) == n for k in ("vix", "vts", "skew", "rai", "liq", "liq_ch", "cal")),
          "timing.json %d days %s..%s, %d months, %d FOMC days" % (n, tm.get("d", [""])[0], tm.get("d", [""])[-1], len(tm.get("m") or []), len(tm.get("fomc") or [])))
    check(sum(1 for v in tm.get("rai") or [] if v is not None) > 7000, "risk appetite has %d days" % sum(1 for v in tm.get("rai") or [] if v is not None))
    st = body(s3, "data/quant-tools/_state.json")
    r.log("state: %s" % json.dumps({k: st.get(k) for k in ("version", "at", "as_of", "bytes", "elapsed_seconds")}))
    if fails:
        sys.exit(1)
