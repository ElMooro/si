#!/usr/bin/env python3
"""ops 7345 - read only: did the Korea trade bank's own run, with the mended reader (1.1.0, reader edition 2), read the
older releases?

Khalid, 2026-12-10: "Finish what claude was working on justhodl.ai keep working on the last task claude was working on"

The bank was redeployed 2026-12-10 20:20 UTC (commit a93e3b7b): it reads the older and annual layouts, and a month an
older reader tried four times is tried again once the reader changes. Its next own run is 03:20 UTC by its schedule.
This reads only the bank's own files in S3 (no request to the ministry, no invocation) and says, month by month, what
the run read. Re-runnable; run it after 03:35 UTC.
"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-korea-trade" / "source"))
NAME = "ops_7345_korea_mended_reader_own_run_proof"
AFTER = "2026-12-11T03:20:00Z"


def main():
    import boto3
    from ops_report import report
    import lambda_function as engine
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7345 - the Korea trade bank's own run with the mended reader (read only)")
        state = engine.get_json(s3, engine.STATE) or {}
        held = engine.get_json(s3, engine.RELEASES) or {}
        doc = engine.get_json(s3, engine.DOCUMENT) or {}
        releases, listing, tried = held.get("releases") or {}, held.get("listing") or {}, state.get("tried") or {}
        r.section("the run")
        r.log("state: %s" % json.dumps({k: state.get(k) for k in ("at", "version", "requests", "read", "months", "newest")}, ensure_ascii=False))
        ran = str(state.get("at") or "") >= AFTER and state.get("version") == "1.1.0"
        (r.ok if ran else r.fail)("the run after %s was made by 1.1.0: %s" % (AFTER, ran))
        r.section("the months")
        unread = sorted(m for m in listing if m not in releases)
        r.log("listed %d, read %d, not read %d: %s" % (len(listing), len(releases), len(unread), unread))
        for month in unread:
            note = tried.get(month) or {}
            r.log("not read %s: tries %s by reader %s - %s" % (month, note.get("n"), note.get("reader", "1"), note.get("why") or ""))
        older = [m for m in releases if m <= "2025-05" or m == "2025-12"]
        r.log("older or annual months now read: %d %s" % (len(older), sorted(older)))
        for month in sorted(releases):
            rel = releases[month] or {}
            chips = rel.get("chips") or {}
            r.log("%s: exports %s (%s%%), chips %s (%s%%), items %d, regions %d, from %s" % (
                month, rel.get("exports_usd_bn"), rel.get("exports_yoy_pct"), chips.get("usd_bn"),
                chips.get("yoy_pct"), len(rel.get("items") or []), len(rel.get("regions") or []), rel.get("read_from")))
        (r.ok if older else r.fail)("older layouts read by the bank's own run: %d" % len(older))
        r.section("the reading")
        r.log("reading: %s" % json.dumps({k: doc.get(k) for k in ("month", "months_behind", "stale", "months_read", "months_listed_not_read", "problems")}, ensure_ascii=False)[:3000])
        r.log("chips now: %s" % json.dumps(doc.get("chips"), ensure_ascii=False))
        history = doc.get("history") or []
        r.log("history months: %d (%s .. %s)" % (len(history), (history[0] or {}).get("m") if history else None, (history[-1] or {}).get("m") if history else None))


if __name__ == "__main__":
    main()
