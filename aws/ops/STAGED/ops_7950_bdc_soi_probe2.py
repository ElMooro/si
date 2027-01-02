#!/usr/bin/env python3
"""ops 7950 - read only: in the older SEC BDC files, where do the loans' cost and fair value sit? For 2025q2 and 2026_05,
parse soi.tsv with and without quote handling, count non-empty columns on rows that name an investment, and show the
num.tsv tags for one filing's investment values. Writes nothing; ends green."""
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


def main():
    import boto3
    csv.field_size_limit(10 ** 8)
    s3 = boto3.client("s3")
    man = json.loads(s3.get_object(Bucket=B, Key="data/warm/sec-datasets/manifest.json")["Body"].read())
    files = man["sets"]["bdc"]["files"]
    with report("ops_7950_bdc_soi_probe2") as r:
        r.heading("ops 7950 - BDC values probe")
        for name in ("2025q2_bdc.zip", "2026_05_bdc.zip"):
            zf = zipfile.ZipFile(io.BytesIO(s3.get_object(Bucket=B, Key=files[name]["key"])["Body"].read()))
            r.section(name)
            for mode in ("none", "minimal"):
                with zf.open("soi.tsv") as fh:
                    kw = {"quoting": csv.QUOTE_NONE} if mode == "none" else {"quotechar": '"'}
                    rd = csv.reader(io.TextIOWrapper(fh, encoding="utf-8", errors="replace"), delimiter="\t", **kw)
                    head = next(rd)
                    ii = head.index("Investment, Identifier Axis")
                    nz, widths, n, sample = Counter(), Counter(), 0, None
                    for row in rd:
                        widths[len(row)] += 1
                        if ii < len(row) and row[ii].strip():
                            n += 1
                            for j, v in enumerate(row):
                                if v.strip() and j < len(head):
                                    nz[head[j]] += 1
                            if sample is None and n > 50:
                                sample = {head[j]: v[:50] for j, v in enumerate(row) if v.strip() and j < len(head)}
                r.log("%s quoting: header %d columns, row widths %s, %d investment rows" % (mode, len(head), dict(widths.most_common(4)), n))
                r.log("   non-empty columns: " + json.dumps(nz.most_common(30)))
                r.log("   sample row: " + json.dumps(sample)[:1500])
            # num.tsv tags with the most values for the first filing in sub.tsv
            with zf.open("datasets/num.tsv") as fh:
                rd = csv.reader(io.TextIOWrapper(fh, encoding="utf-8", errors="replace"), delimiter="\t", quoting=csv.QUOTE_NONE)
                h = next(rd)
                r.log("num.tsv columns: %s" % h)
                tags = Counter()
                for k, row in enumerate(rd):
                    if k > 3000000:
                        break
                    tags[row[h.index("tag")]] += 1
                r.log("num.tsv top tags: " + json.dumps([t for t in tags.most_common(40)]))
    sys.exit(0)


if __name__ == "__main__":
    main()
