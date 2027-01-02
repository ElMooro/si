"""ops 13604 - justhodl-buy-check with the softer score (Khalid, 2026-12-21 20:00 UTC "Add the score": a lean buy / lean wait beside
the strict verdict from only the rules with a tested edge, set on 1996-2010 and judged on 2011 on). Waits for the deploy, runs the engine once with {"full": true}
(rebuilds the asset-rule record with the softer asset read), logs the score today, its weights, line and record, and the screener's
softer read. Changes nothing else.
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

NAME = "ops_13604_buy_check_lean_score"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-buy-check"
DOC, SCREEN = "data/buy-check.json", "data/buy-check/screener.json"
PUSHED = datetime(2026, 12, 21, 20, 1, 0, tzinfo=timezone.utc)
T0 = time.time()


def body(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


with report(NAME) as r:
    import boto3
    from botocore.config import Config
    fails = []

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    r.section("1. deploy")
    ready = False
    while time.time() - T0 < 40 * 60:
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            r.log("deployed %s" % cfg["LastModified"])
            ready = True
            break
        time.sleep(30)
    if not check(ready, "the engine with theme heat is deployed"):
        sys.exit(1)
    r.section("2. full run")
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=json.dumps({"full": True}).encode())
    doc = None
    while time.time() - t1 < 17 * 60:
        try:
            if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                time.sleep(8)
                doc = body(s3, DOC)
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    if not check(bool(doc), "the engine wrote %s" % DOC):
        sys.exit(1)
    r.log("inputs missing: %s" % json.dumps(doc.get("inputs_missing")))
    L = (doc.get("macro") or {}).get("lean") or {}
    LR = (doc.get("record") or {}).get("lean") or {}
    r.log("LEAN today: %s" % json.dumps(L)[:2000])
    r.log("LEAN record: %s" % json.dumps(LR)[:4000])
    check(L.get("score") is not None and LR.get("threshold") in (40, 50, 60, 70) and bool(LR.get("weights")),
          "softer score today %s (line %s, %s), weights %s, verdict %s" % (L.get("score"), LR.get("threshold"), "on" if L.get("on") else "off",
                                                                          LR.get("weights"), LR.get("verdict")))
    ar = (doc.get("record") or {}).get("asset") or {}
    r.log("ASSET lean rules %s | lean %s | lean_market %s" % (ar.get("lean_rules"), json.dumps(ar.get("lean")), json.dumps(ar.get("lean_market"))))
    check(ar.get("lean") is not None, "asset softer read tested")
    sc = body(s3, SCREEN)
    r.log("SCREENER lean head: %s" % json.dumps((sc.get("head") or {}).get("lean"))[:2000])
    check(all("lean" in x for x in sc["rows"][:50]), "screener rows carry the softer read")
    for row in sc["rows"][:12]:
        r.log("row %-8s %s" % (row["sym"], row.get("lean")))
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        sys.exit(1)
    r.ok("softer score live on the buy checklist and screener")
