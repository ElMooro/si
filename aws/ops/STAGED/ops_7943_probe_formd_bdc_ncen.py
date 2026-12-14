#!/usr/bin/env python3
"""ops 7943 - read-only probe: layout of the unread SEC data sets (Form D, BDC, N-CEN) and the derived money-fund docs,
so the consolidation thread can build engines on them. Prints each member's header and 3 sample rows."""
from pathlib import Path
import io
import json
import sys
import zipfile

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7943_probe_formd_bdc_ncen"
B = "justhodl-dashboard-live"


def main():
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7943 - Form D, BDC, N-CEN layouts")
        man = json.loads(s3.get_object(Bucket=B, Key="data/warm/sec-datasets/manifest.json")["Body"].read())
        for st, want in (("formd", "2026q3_d.zip"), ("bdc", "2026_11_bdc.zip"), ("ncen", "2026q3_ncen.zip")):
            f = man["sets"][st]["files"].get(want)
            r.heading("%s %s" % (st, want))
            if not f:
                r.warn("missing")
                continue
            try:
                z = zipfile.ZipFile(io.BytesIO(s3.get_object(Bucket=B, Key=f["key"])["Body"].read()))
            except Exception as e:  # noqa: BLE001
                r.fail("read: %s" % e)
                continue
            for n in z.namelist():
                info = z.getinfo(n)
                r.log("== %s (%d bytes)" % (n, info.file_size))
                if not n.lower().endswith((".tsv", ".txt", ".csv")):
                    continue
                with z.open(n) as fh:
                    for i, line in enumerate(io.TextIOWrapper(fh, encoding="utf-8", errors="replace")):
                        r.log("   " + line.rstrip("\n")[:700])
                        if i >= 3:
                            break
        r.heading("derived money-fund / fund-holdings docs")
        for key in ("data/sec-money-funds.json", "data/sec-fund-holdings.json"):
            try:
                d = json.loads(s3.get_object(Bucket=B, Key=key)["Body"].read())
                r.log("%s keys: %s" % (key, list(d)[:40]))
                r.log("   " + json.dumps(d)[:1500])
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (key, e))
        r.heading("other sets in the manifest")
        for st, v in man["sets"].items():
            ks = sorted(v.get("files", {}))
            r.log("%s: %d files %s .. %s" % (st, len(ks), ks[:1], ks[-1:]))
    sys.exit(0)


if __name__ == "__main__":
    main()
