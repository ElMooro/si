#!/usr/bin/env python3
"""ops 7347 - read only: after the Korea trade bank's own run with reader edition 3 (1.2.0), what regions do the
releases it read again hold, and where do August 2024 and August 2026 stand?

Khalid, 2026-12-10: "Finish what claude was working on justhodl.ai keep working on the last task claude was working on"

Reads only the bank's own files in S3 (no request to the ministry, no invocation). Re-runnable.
"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-korea-trade" / "source"))
NAME = "ops_7347_korea_regions_after_reread"


def main():
    import boto3
    from ops_report import report
    import lambda_function as engine
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7347 - regions after the bank's own run read months again (read only)")
        state = engine.get_json(s3, engine.STATE) or {}
        held = engine.get_json(s3, engine.RELEASES) or {}
        doc = engine.get_json(s3, engine.DOCUMENT) or {}
        releases, listing, tried = held.get("releases") or {}, held.get("listing") or {}, state.get("tried") or {}
        r.section("the run")
        r.log("state: %s" % json.dumps({k: state.get(k) for k in ("at", "version", "requests", "read", "months", "newest")}, ensure_ascii=False))
        r.log("asked: %s" % json.dumps(doc.get("asked"), ensure_ascii=False)[:2000])
        ran = str(state.get("at") or "") >= "2026-12-14T03:20:00Z" and state.get("version") == "1.2.0"
        (r.ok if ran else r.fail)("the run after 2026-12-14 03:20 UTC was made by 1.2.0: %s" % ran)
        r.section("regions month by month")
        for month in sorted(releases):
            rel = releases[month] or {}
            regs = rel.get("regions") or []
            r.log("%s: reader %s, items %d, regions %d" % (month, rel.get("reader"), len(rel.get("items") or []), len(regs)))
        nine = []
        for month in ("2023-07", "2023-08", "2023-09"):
            rel = releases.get(month) or {}
            regs = rel.get("regions") or []
            r.log("%s regions: %s" % (month, json.dumps(regs, ensure_ascii=False)[:1500]))
            nine.append(len(regs) >= 9)
        (r.ok if all(nine) else r.fail)("July to September 2023 hold 9 regions: %s" % nine)
        readers = sorted({str((releases[m] or {}).get("reader")) for m in releases})
        r.log("reader editions held: %s" % readers)
        r.section("august 2024 and august 2026")
        for month in ("2024-08", "2026-08"):
            r.log("%s: listed %s, read %s, tried %s" % (month, month in listing, month in releases, json.dumps(tried.get(month), ensure_ascii=False)))
        r.log("listed %d, read %d, not read %s" % (len(listing), len(releases), sorted(m for m in listing if m not in releases)))


if __name__ == "__main__":
    main()
