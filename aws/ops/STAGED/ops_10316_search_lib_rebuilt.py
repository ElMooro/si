"""ops 10316 - wait for today's search library rebuild (07:10 UTC) and confirm standard names lead the headline rows.

Khalid, 2026-12-17: US10Y and the like should be "easily findable".  The desktop app's Ctrl+K reads data/search-lib/,
rebuilt daily by justhodl-search-library; the Windows check for "us10y" and "dxy" runs only once today's rebuild is out.
Read-only.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_10316_search_lib_rebuilt") as r:
        for i in range(50):
            h = s3.head_object(Bucket=BUCKET, Key="data/search-lib/manifest.json")
            mod = h["LastModified"].strftime("%Y-%m-%dT%H:%M")
            if mod >= "2026-12-18T07:05":
                break
            time.sleep(30)
        r.log("manifest last modified %s" % mod)
        m = json.loads(s3.get_object(Bucket=BUCKET, Key="data/search-lib/manifest.json")["Body"].read())
        r.log("manifest keys %s" % sorted(m.keys())[:20])
        r.log("generation %s | generated %s" % (m.get("generation"), m.get("generated_at")))
        r.log("counts %s" % json.dumps(m.get("counts") or m.get("by_category") or {})[:400])
        r.log(json.dumps({k: v for k, v in m.items() if k not in ("shards", "split")}, default=str)[:900])
        r.log("✅ read")


if __name__ == "__main__":
    main()
