"""ops 13407 - justhodl-decision-desk 1.0.2 adds the brain check's tested rules (data/brain-check.json by_topic, derived fields
only, never note text) as one graded context engine per topic (coordinator relay 2026-12-21 18:36 UTC: Khalid asked for his brain
notes to feed his engines, Final decisions included). Reads by_topic (topic names, rule counts and verdicts only), waits for the
deploy, runs the desk once and reads back the Brain notes rows. Changes nothing else."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_13407_decision_desk_brain_run"
BUCKET, FN, DOC, BRAIN = "justhodl-dashboard-live", "justhodl-decision-desk", "data/decision-desk.json", "data/brain-check.json"
PUSHED = datetime(2026, 12, 21, 18, 35, 0, tzinfo=timezone.utc)
T0 = time.time()


def get_json(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


with report(NAME) as r:
    import boto3
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    r.section("1. brain check's by_topic (counts only)")
    try:
        b = get_json(s3, BRAIN)
        bt = b.get("by_topic") or {}
        r.kv(brain_generated=b.get("generated_at"), brain_version=b.get("version"), topics=len(bt))
        for k, v in sorted(bt.items()):
            v = v or []
            r.log("%s: %d rules (held %d, held_thin %d, on now %d)" % (k, len(v), sum(1 for x in v if x.get("verdict") == "held"),
                  sum(1 for x in v if x.get("verdict") == "held_thin"), sum(1 for x in v if x.get("on_now"))))
    except Exception as e:  # noqa: BLE001
        bt = {}
        r.log("brain-check read failed: %s" % e)
    r.section("2. deploy, run, read back")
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
                doc = get_json(s3, DOC)
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(10)
    if not doc or doc.get("version") != "1.0.2":
        r.fail("no 1.0.2 document: %s" % (doc or {}).get("version"))
        sys.exit(1)
    r.log("CONCLUSION: %s" % doc["conclusion"]["text"])
    rows = []
    for t in doc["topics"]:
        for e in t["engines"]:
            if e.get("name") == "Brain notes":
                rows.append((t["id"], e["grade"], e["lean"], e["rank"], len(t["engines"]), e.get("w")))
    for x in rows:
        r.log("Brain notes on %s: grade %s, leans %s, rank %d of %d, weight %s" % x)
    r.kv(brain_topics=len(rows), readings=doc["counts"]["readings"], by_grade=doc["counts"]["by_grade"])
    if any((x[5] or 0) > 0 for x in rows):
        r.fail("a brain row carries weight")
        sys.exit(1)
    expect = len([k for k, v in bt.items() if v])
    if bt and len(rows) < min(expect, 1):
        r.fail("by_topic has %d topics but no Brain notes row was graded" % expect)
        sys.exit(1)
    r.ok("decision desk 1.0.2 live: Brain notes graded under %d topics (by_topic has %d), never weighted" % (len(rows), len(bt)))
