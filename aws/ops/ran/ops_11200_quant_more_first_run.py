"""ops 11200 - first run of justhodl-quant-tools 1.1.0, the second batch of quant tools (Khalid, 2026-12-19 04:49 UTC:
"I loveeeee these mathematical formulas keep adding whatever ones that you think would improve my system").

  1. waits for the deploy of 1.1.0 (pushed after 05:20 UTC); async retries stay 0.
  2. runs the engine (asynchronous invoke, polled in S3; the first run reads 41 stocks' whole history from FMP into the
     private bank quant-tools-bank/v1/) and reads back data/quant-tools.json, data/quant-tools/market.json and
     data/quant-tools/spx.json: the market readings (volatility risk premium, credit spread trend, fragility), the S&P 500
     row's pain / correlation / CUSUM, coverage notes, the 41 stocks, sizes and time.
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

NAME = "ops_11200_quant_more_first_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-quant-tools"
DOC = "data/quant-tools.json"
PUSHED = datetime(2026, 12, 19, 5, 20, 0, tzinfo=timezone.utc)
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
    if not check(ready, "the engine 1.1.0 is deployed"):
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
    check(doc.get("version") == "1.1.0", "version %s" % doc.get("version"))
    cov = doc.get("coverage") or {}
    r.log("as of %s, %s s, board %s of %s" % (doc.get("as_of"), doc.get("elapsed_seconds"), cov.get("board"), cov.get("of")))
    r.log("notes %s" % json.dumps(cov.get("notes"))[:1200])
    r.log("input notes %s" % json.dumps(cov.get("input_notes"))[:1500])
    mn = doc.get("market_now") or {}
    r.log("market now: %s" % json.dumps(mn))
    check(bool(mn.get("vrp")) and mn["vrp"].get("vix") is not None and mn["vrp"].get("garch21") is not None, "volatility risk premium read")
    check(bool(mn.get("credit")) and mn["credit"].get("spread") is not None, "credit spread trend read")
    fr = mn.get("fragility") or {}
    check(fr.get("markets", 0) >= 35 and fr.get("ar_shift") is not None and fr.get("turb_pct") is not None,
          "fragility: absorption over %s stocks, shift %s, turbulence %s" % (fr.get("markets"), fr.get("ar_shift"), fr.get("turb_pct")))
    b0 = (doc.get("board") or [{}])[0]
    check(b0.get("id") == "SPY" and b0.get("pain") and b0.get("corr") and b0.get("cusum"), "S&P 500 first with pain, correlation and CUSUM: %s" %
          json.dumps({k: b0.get(k) for k in ("id", "pain", "corr", "cusum")}))
    have = sum(1 for b in doc.get("board") or [] if b.get("pain") and b.get("corr") and b.get("cusum"))
    check(have >= 40, "%d board rows carry the second batch" % have)
    mk = body(s3, "data/quant-tools/market.json")
    check(mk.get("d", [""])[0] >= "1996-01-01" and len(mk["d"]) == len(mk["vrp"]) == len(mk["ar_shift"]) == len(mk["turb_pct"]) > 7000,
          "market.json %s days %s..%s" % (len(mk.get("d", [])), mk.get("d", [""])[0], mk.get("d", [""])[-1]))
    spx = body(s3, "data/quant-tools/spx.json")
    check(len(spx.get("d", [])) > 9000 and spx["d"][0] <= "1990-01-05", "spx.json %d closes from %s to %s" % (len(spx.get("d", [])), spx.get("d", [""])[0], spx.get("d", [""])[-1]))
    st = body(s3, "data/quant-tools/_state.json")
    r.log("state: %s" % json.dumps({k: st.get(k) for k in ("version", "at", "as_of", "bytes", "elapsed_seconds")}))
    n_bank = 0
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="quant-tools-bank/v1/"):
        n_bank += len(p.get("Contents") or [])
    check(n_bank >= 35, "private stock bank holds %d files" % n_bank)
    if fails:
        sys.exit(1)
