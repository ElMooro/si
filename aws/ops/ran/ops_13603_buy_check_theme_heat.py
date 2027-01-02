"""ops 13603 - justhodl-buy-check with theme heat (the main chat's note, 2026-12-21: wire the hottest themes engine's heat into the
buy checklist and screener, tested on history like the other rules). Waits for the deploy, runs the engine once with {"full": true}
(rebuilds the asset-rule record with the theme rule), logs the theme rule's record, how many screened names pass it, and the
first rows. Changes nothing else.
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

NAME = "ops_13603_buy_check_theme_heat"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-buy-check"
DOC, SCREEN = "data/buy-check.json", "data/buy-check/screener.json"
PUSHED = datetime(2026, 12, 21, 19, 37, 0, tzinfo=timezone.utc)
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
    ar = (doc.get("record") or {}).get("asset") or {}
    r.log("ASSET record (%s): %s" % ((doc.get("record") or {}).get("asset_built"), json.dumps(ar)[:4000]))
    th = ar.get("theme") or {}
    check(bool(th) and (th.get("early", {}).get("picks") or 0) + (th.get("late", {}).get("picks") or 0) > 0,
          "theme rule tested: %s (1996-2010 %s picks %s, 2011 on %s picks %s)" % (th.get("verdict"), (th.get("early") or {}).get("picks"),
          (th.get("early") or {}).get("excess_3m"), (th.get("late") or {}).get("picks"), (th.get("late") or {}).get("excess_3m")))
    sc = body(s3, SCREEN)
    r.log("SCREENER head: %s" % json.dumps(sc.get("head"))[:2500])
    r.log("screener notes: %s" % json.dumps(sc.get("notes")))
    pcnt = (sc.get("head") or {}).get("pass_counts") or {}
    check((pcnt.get("theme") or 0) > 0, "%s screened names pass the theme rule" % pcnt.get("theme"))
    for row in sc["rows"][:15]:
        r.log("row %-8s theme %s | %s" % (row["sym"], row["ok"].get("theme"), str((row.get("why") or {}).get("theme"))[:160]))
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        sys.exit(1)
    r.ok("theme heat wired into the buy checklist and screener")
