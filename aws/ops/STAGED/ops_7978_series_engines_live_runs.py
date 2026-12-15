"""ops 7978 - start live runs of justhodl-eia-series 1.2.0 and justhodl-provider-series 1.3.0 (memory fixes): check the
deployed zip carries the new version, then invoke each once (Event).  Outcome read by ops 7979."""
from pathlib import Path
import io
import json
import re
import sys
import urllib.request
import zipfile
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
WANT = {"justhodl-eia-series": "1.2.0", "justhodl-provider-series": "1.3.0"}
STATE = {"justhodl-eia-series": "data/warm/eia-series/_state.json", "justhodl-provider-series": "data/warm/provider-series/_state.json"}


def main():
    import time
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_7978_series_engines_live_runs") as r:
        r.heading("ops 7978 - live runs of eia-series 1.2.0 and provider-series 1.3.0")
        for fn, want in WANT.items():
            r.section(fn)
            f = lam.get_function(FunctionName=fn)
            c = f["Configuration"]
            body = urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()
            src = zipfile.ZipFile(io.BytesIO(body)).read("lambda_function.py").decode("utf-8", "replace")
            m = re.search(r'^VERSION = "([^"]+)"', src, re.M)
            got = m.group(1) if m else None
            r.log("deployed VERSION=%s modified=%s memory=%s timeout=%s state=%s" % (got, c.get("LastModified"), c.get("MemorySize"), c.get("Timeout"), c.get("State")))
            if got != want:
                r.fail("%s deployed %s, want %s: not invoking" % (fn, got, want))
                continue
            st = json.loads(s3.get_object(Bucket=B, Key=STATE[fn])["Body"].read())
            lease = float(st.get("lease_until") or 0)
            r.log("state updated_at=%s lease_until=%s (%s)" % (st.get("updated_at"), lease, "held" if lease > time.time() else "free"))
            res = lam.invoke(FunctionName=fn, InvocationType="Event", Payload=json.dumps({}).encode())
            r.ok("invoked %s (Event) at %s -> HTTP %s" % (fn, datetime.now(timezone.utc).isoformat(timespec="seconds"), res.get("StatusCode")))


if __name__ == "__main__":
    main()
