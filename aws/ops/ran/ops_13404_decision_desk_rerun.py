"""ops 13404 - rerun justhodl-decision-desk 1.0.1 (weighted readings ranked first under each topic) once its deploy lands,
then read back data/decision-desk.json: the version, the conclusion and the first six engines under each topic.
Changes nothing else (Khalid, 2026-12-21 14:45 UTC: "rank them based on their importance and grade them all")."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_13404_decision_desk_rerun"
BUCKET, FN, DOC = "justhodl-dashboard-live", "justhodl-decision-desk", "data/decision-desk.json"
PUSHED = datetime(2026, 12, 21, 16, 2, 0, tzinfo=timezone.utc)
T0 = time.time()

with report(NAME) as r:
    import boto3
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    ready = False
    while time.time() - T0 < 30 * 60:
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            ready = True
            break
        time.sleep(30)
    if not ready:
        r.fail("deploy did not land")
        sys.exit(1)
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    doc = None
    while time.time() - t1 < 10 * 60:
        try:
            if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                time.sleep(6)
                raw = s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read()
                doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(10)
    if not doc or doc.get("version") != "1.0.1":
        r.fail("no 1.0.1 document: %s" % (doc or {}).get("version"))
        sys.exit(1)
    r.log("CONCLUSION: %s" % doc["conclusion"]["text"])
    bad = []
    for t in doc["topics"]:
        rows = t["engines"]
        r.log("%s %s %s: %s" % (t["id"], t["label"], t["grade"], " | ".join("#%d %s %s w%s" % (e["rank"], e["grade"], e["name"][:40], e["w"]) for e in rows[:6])))
        seen_unweighted = False
        for e in rows:
            if (e.get("w") or 0) > 0 and seen_unweighted:
                bad.append(t["id"])
                break
            if not (e.get("w") or 0) > 0:
                seen_unweighted = True
    if bad:
        r.fail("weighted readings not first in %s" % bad)
        sys.exit(1)
    r.ok("decision desk 1.0.1 live: readings that carry weight lead every topic, %s readings graded" % doc["counts"]["readings"])
