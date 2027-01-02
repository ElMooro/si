"""ops 18621 - READ-ONLY: which published documents shrank or went empty since FMP began to refuse (Jan 1 01:25 UTC), each held against its version before. Sealed."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
LIVE = "justhodl-dashboard-live"
T0 = datetime(2027, 1, 1, 1, 25, tzinfo=timezone.utc)


def main():
    import boto3
    from ops_report import report
    import sealed_report
    s3 = boto3.client("s3", region_name="us-east-1")
    OUT = {"shrank": [], "fine": 0}
    with report("ops_18621_who_lost_data") as r:
        r.heading("ops 18621 - documents that shrank since FMP refuses")
        v = {}
        for p in s3.get_paginator("list_object_versions").paginate(Bucket=LIVE, Prefix="data/", Delimiter="/"):
            for x in p.get("Versions", []):
                v.setdefault(x["Key"], []).append((x["LastModified"], x["Size"], x["VersionId"]))
        for k, x in v.items():
            x.sort(reverse=True)
            new = [y for y in x if y[0] >= T0]
            old = [y for y in x if y[0] < T0]
            if not new or not old:
                continue
            if new[0][1] < 0.8 * old[0][1]:
                OUT["shrank"].append([k, str(new[0][0])[:16], new[0][1], str(old[0][0])[:16], old[0][1], old[0][2], len(new)])
            else:
                OUT["fine"] += 1
        OUT["shrank"].sort(key=lambda x: x[2] / max(1, x[4]))
        r.log("written since 01:25 UTC: %d, of them much smaller: %d" % (len(OUT["shrank"]) + OUT["fine"], len(OUT["shrank"])))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read")


if __name__ == "__main__":
    raise SystemExit(main())
