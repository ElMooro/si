"""ops 7973 - prove justhodl-port-cargo 1.3.3 on a live run: confirm the deployed code carries the throttle retry,
invoke the function once (synchronously), print its result and log tail, then confirm data/port-cargo.json was
rewritten (LastModified, generated_at, version, fetch_status, rows)."""
from pathlib import Path
import base64
import io
import json
import sys
import time
import urllib.request
import zipfile
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-port-cargo"
KEY = "data/port-cargo.json"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, connect_timeout=10, retries={"max_attempts": 0}))
    with report("ops_7973_port_cargo_live_run") as r:
        r.heading("ops 7973 - port-cargo live run")
        cfg = lam.get_function(FunctionName=FN)
        c = cfg["Configuration"]
        r.log("deployed LastModified=%s CodeSha256=%s timeout=%s mem=%s" % (c["LastModified"], c["CodeSha256"], c["Timeout"], c["MemorySize"]))
        with urllib.request.urlopen(cfg["Code"]["Location"], timeout=60) as resp:
            z = zipfile.ZipFile(io.BytesIO(resp.read()))
        store = z.read("cargo_store.py").decode()
        lf = z.read("lambda_function.py").decode()
        has = "THROTTLE_RETRIES" in store and '"version": "1.3.3"' in lf
        (r.ok if has else r.fail)("deployed code carries throttle retry + 1.3.3: %s" % has)
        if not has:
            return
        before = s3.head_object(Bucket=B, Key=KEY)["LastModified"]
        r.log("before: %s LastModified=%s" % (KEY, before.isoformat()))
        t = time.time()
        out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        r.log("invoke %.1fs status=%s FunctionError=%s" % (time.time() - t, out.get("StatusCode"), out.get("FunctionError")))
        r.log("payload: %s" % out["Payload"].read()[:800].decode("utf-8", "replace"))
        for line in base64.b64decode(out.get("LogResult", "")).decode("utf-8", "replace").splitlines()[-20:]:
            r.log("  log: " + line[:300])
        h = s3.head_object(Bucket=B, Key=KEY)
        j = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
        r.log("after: LastModified=%s bytes=%s" % (h["LastModified"].isoformat(), h["ContentLength"]))
        r.log("generated_at=%s version=%s fetch_status=%s n_rows_window=%s n_ports=%s latest_data_date=%s complete_through=%s gaps=%s" % (
            j.get("generated_at"), j.get("version"), j.get("fetch_status"), j.get("n_rows_window"), j.get("n_ports_with_data"),
            j.get("latest_data_date"), j.get("complete_through"), j.get("gaps")))
        fresh = h["LastModified"] > before
        (r.ok if fresh else r.fail)("data/port-cargo.json rewritten: %s (now %s)" % (fresh, datetime.now(timezone.utc).isoformat()))


if __name__ == "__main__":
    main()
