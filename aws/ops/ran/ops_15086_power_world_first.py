"""World electricity and electric cars 1.0.0 (justhodl-power-world): first run, read back data/power-world.json and one area file.
Writes only the engine's own documents."""
from pathlib import Path
import base64
import gzip
import json
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

FN = "justhodl-power-world"
SINCE = datetime(2026, 12, 30, 14, 53, tzinfo=timezone.utc)

with report("ops_15086_power_world_first") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=620, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for k in range(60):
        try:
            c = lam.get_function(FunctionName=FN)["Configuration"]
            lm = datetime.strptime(c["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if c.get("State") == "Active" and c.get("LastUpdateStatus") == "Successful" and lm >= SINCE:
                break
        except Exception as e:  # noqa: BLE001
            r.log("not deployed yet (%s)" % type(e).__name__)
        time.sleep(20)
    else:
        r.fail("engine not deployed")
        sys.exit(1)
    t0 = time.time()
    out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b'{"force": true}', LogType="Tail")
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    for line in tail.splitlines()[-14:]:
        if line.strip() and not line.startswith(("START", "END", "XRAY")):
            r.log("log: " + line[:300])
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:500]))
    if out.get("FunctionError"):
        r.fail(str(body)[:600])
        sys.exit(1)

    def get(key):
        raw = s3.get_object(Bucket="justhodl-dashboard-live", Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    doc = get("data/power-world.json")
    r.log("read: %s" % doc.get("read"))
    r.log("coverage %s" % doc.get("coverage"))
    for row in doc["countries"][:25]:
        r.log("country %s" % row)
    r.log("countries %d" % len(doc["countries"]))
    for row in doc["ev"][:20]:
        r.log("ev %s" % row)
    r.log("world monthly %d rows, first %s last %s" % (len(doc["world_monthly"]), doc["world_monthly"][:1], doc["world_monthly"][-2:]))
    r.log("world yearly %d rows, first %s last %s" % (len(doc["world_yearly"]), doc["world_yearly"][:1], doc["world_yearly"][-1:]))
    r.log("world fuels last %s" % doc["world_fuels"][-1:])
    r.log("key yearly %s" % {k: (len(v), v[0][0] if v else None) for k, v in doc["key_yearly"].items()})
    r.log("ev world %d rows, last %s fleet %s" % (len(doc["ev_world"]), doc["ev_world"][-2:], doc.get("ev_fleet_world")))
    us = get("data/power-world/a/united-states.json")
    r.log("US file: monthly %d (from %s), yearly %d (from %s), ev %d (from %s)" % (len(us["monthly"]), us["monthly"][0][0] if us["monthly"] else None,
          len(us["yearly"]), us["yearly"][0][0] if us["yearly"] else None, len(us["ev"]), us["ev"][0][0] if us["ev"] else None))
    ok = len(doc["countries"]) >= 60 and len(doc["ev"]) >= 40 and len(doc["world_yearly"]) >= 20
    (r.ok if ok else r.fail)("power world read back: %d countries, %d car rows" % (len(doc["countries"]), len(doc["ev"])))
    if not ok:
        sys.exit(1)
