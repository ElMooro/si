#!/usr/bin/env python3
"""ops 7949 - read only: why most SEC BDC data-set files give no loans to justhodl-private-markets. Opens 2025q2,
2026_05 and 2026_08 from the bank, lists each zip's members, and for soi.tsv counts rows by the filter that drops them
and prints a few rows of the key columns. Writes nothing; ends green."""
from pathlib import Path
import csv
import io
import json
import sys
import zipfile
from collections import Counter

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"
KEYS = ["adsh", "ddate", "qtrs", "period", "form", "Industry Sector Axis", "Investment, Identifier Axis", "Investment Type Axis",
        "Investment Owned, Cost", "Investment Owned, Fair Value", "Investment, Basis Spread, Variable Rate"]


def main():
    import boto3
    s3 = boto3.client("s3")
    man = json.loads(s3.get_object(Bucket=B, Key="data/warm/sec-datasets/manifest.json")["Body"].read())
    files = man["sets"]["bdc"]["files"]
    with report("ops_7949_bdc_soi_probe") as r:
        r.heading("ops 7949 - BDC soi.tsv probe")
        for name in ("2025q2_bdc.zip", "2026_05_bdc.zip", "2026_08_bdc.zip"):
            rec = files[name]
            zb = s3.get_object(Bucket=B, Key=rec["key"])["Body"].read()
            zf = zipfile.ZipFile(io.BytesIO(zb))
            r.section(name)
            r.log("members: " + ", ".join("%s (%d)" % (i.filename, i.file_size) for i in zf.infolist()))
            soi = next((n for n in zf.namelist() if n.lower().endswith("soi.tsv")), None)
            if not soi:
                r.log("no soi.tsv")
                continue
            c = Counter()
            shown = 0
            with zf.open(soi) as fh:
                rd = csv.reader(io.TextIOWrapper(fh, encoding="utf-8", errors="replace"), delimiter="\t", quoting=csv.QUOTE_NONE)
                head = next(rd)
                ix = {k: (head.index(k) if k in head else None) for k in KEYS}
                r.log("key column positions " + json.dumps(ix))
                for row in rd:
                    c["rows"] += 1
                    g = lambda k: (row[ix[k]].strip() if ix[k] is not None and ix[k] < len(row) else "")  # noqa: E731
                    if g("ddate") != g("period"):
                        c["ddate!=period"] += 1
                    if not g("Investment, Identifier Axis"):
                        c["no identifier"] += 1
                    if not g("Investment Owned, Cost"):
                        c["no cost"] += 1
                    if not g("Investment Owned, Fair Value"):
                        c["no fair value"] += 1
                    if g("Industry Sector Axis"):
                        c["has industry"] += 1
                    if g("Investment, Identifier Axis") and g("Investment Owned, Cost") and shown < 4:
                        r.log("row " + json.dumps({k: g(k)[:60] for k in KEYS}))
                        shown += 1
                    if c["rows"] <= 3:
                        r.log("first rows " + json.dumps({k: g(k)[:60] for k in KEYS}))
            r.log("counts " + json.dumps(c))
    sys.exit(0)


if __name__ == "__main__":
    main()
