"""Read-only: since when the stock screener's daily snapshots miss S&P 500 members (the 500-item cut), and whether the same three
were missing each day. Writes nothing."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"

with report("ops_15071_screener_history_trace") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    keys = []
    for prefix in ("screener/snapshots/",):
        tok = None
        while True:
            kw = {"Bucket": B, "Prefix": prefix, "MaxKeys": 1000}
            if tok:
                kw["ContinuationToken"] = tok
            res = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in res.get("Contents", [])]
            if not res.get("IsTruncated"):
                break
            tok = res["NextContinuationToken"]
    keys.sort()
    r.log("%d snapshots, first %s last %s" % (len(keys), keys[:1], keys[-1:]))
    pick = keys[::max(1, len(keys) // 40)] + keys[-5:]
    for k in sorted(set(pick)):
        try:
            raw = s3.get_object(Bucket=B, Key=k)["Body"].read()
            d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            rows = d.get("stocks") if isinstance(d, dict) else d
            syms = {x.get("symbol") for x in rows or [] if isinstance(x, dict)}
            r.log("%s: count %s rows %d XOM %s UNP %s XEL %s" % (k[-15:-5], d.get("count") if isinstance(d, dict) else None, len(syms), "XOM" in syms, "UNP" in syms, "XEL" in syms))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (k, str(e)[:120]))
    r.ok("history read")
    if False:
        sys.exit(1)
