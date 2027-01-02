#!/usr/bin/env python3
"""ops 7264 - read only, re-runnable: what the warehouse holds for the BTP-Bund spread, and how current each piece is.

The repo board's histories (daily and monthly spread, the two yields), the bond war room's own BTP-Bund entry, and any
official-yields folder in the warehouse. The histories travel in this report as a DATA block; nothing is written.
"""
from pathlib import Path
import base64
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7264_btp_bund_sources"
BUCKET = "justhodl-dashboard-live"
IDS = ("D_BTP_BUND_D", "D_BTP_BUND", "DE10Y_BBK", "DE10Y_TE", "IT10Y_TE", "IRLTLT01ITM156N", "IRLTLT01DEM156N")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    cut = {}
    with report(NAME) as r:
        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7264 - what the warehouse holds for BTP-Bund (read only)")
        r.section("1. the repo board's histories")
        for sid in IDS:
            try:
                h = read("data/repo-history/%s.json" % sid)
                d, v = h.get("dates") or [], h.get("values") or []
                cut[sid] = {"label": h.get("label"), "dates": d, "values": v}
                r.log("%-18s %d points %s .. %s; last five %s | %s" % (sid, len(d), d[0] if d else None, d[-1] if d else None, list(zip(d[-5:], v[-5:])), clean(h.get("label"))[:90]))
            except Exception as e:  # noqa: BLE001
                r.log("%-18s not read: %s" % (sid, type(e).__name__))

        r.section("2. the bond war room's BTP-Bund")
        try:
            doc = read("data/bond-warroom.json")
            found = []

            def walk(node, path, depth=0):
                if isinstance(node, dict):
                    name = str(node.get("name") or node.get("label") or node.get("id") or "")
                    if re.search(r"BTP|Italy", name) and len(found) < 14:
                        small = {k: (v if not isinstance(v, (dict, list)) else ("{%d}" % len(v) if isinstance(v, dict) else "[%d]" % len(v))) for k, v in node.items()}
                        found.append((path, small, node))
                    if depth < 7:
                        for k, v in node.items():
                            walk(v, path + "/" + str(k), depth + 1)
                elif isinstance(node, list) and depth < 7:
                    for i, v in enumerate(node[:3000]):
                        walk(v, path + "[%d]" % i, depth + 1)
            walk(doc, "")
            r.log("generated %s" % doc.get("generated_at"))
            for path, small, node in found:
                r.log("    %s: %s" % (path[:70], clean(json.dumps(small))[:420]))
                for key in ("history", "series", "points", "hist", "obs"):
                    pts = node.get(key)
                    if isinstance(pts, list) and pts:
                        r.log("        %s: %d points, first %s, last %s" % (key, len(pts), str(pts[0])[:60], str(pts[-1])[:60]))
                        if "BTP-Bund" in json.dumps(small) and "bw_btp_bund" not in cut:
                            cut["bw_btp_bund"] = {"path": path, "key": key, "points": pts}
        except Exception as e:  # noqa: BLE001
            r.log("not read: %s %s" % (type(e).__name__, clean(str(e))[:120]))

        r.section("3. folders of official yields in the warehouse")
        for prefix in ("data/warm/official-yields/", "data/warm/bundesbank/", "data/warm/ecb/", "data/official-yields", "data/warm/te/", "data/warm/gov-yields/", "data/warm/sovereign-yields/"):
            try:
                rows, n = [], 0
                for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix, PaginationConfig={"MaxItems": 400}):
                    for o in page.get("Contents") or []:
                        n += 1
                        if re.search(r"IT|ital|btp|DE|bund|germ", o["Key"][len(prefix):], re.I) and len(rows) < 24:
                            rows.append("%s %s %s" % (o["Key"][len(prefix):], o["LastModified"].strftime("%m-%d"), format(o["Size"], ",")))
                r.log("%s %d objects%s; Italy / Germany: %s" % (prefix, n, "+" if n >= 400 else "", clean("; ".join(rows))[:900]))
            except Exception as e:  # noqa: BLE001
                r.log("%s not listed: %s" % (prefix, type(e).__name__))
        body = gzip.compress(json.dumps(cut, separators=(",", ":")).encode(), 9)
        text = base64.b64encode(body).decode()
        r.lines.append("<!-- DATA btp-bund-cut.json.gz %d bytes" % len(body))
        r.lines.extend(text[i:i + 160] for i in range(0, len(text), 160))
        r.lines.append("DATA-END -->")


if __name__ == "__main__":
    main()
