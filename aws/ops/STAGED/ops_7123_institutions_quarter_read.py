#!/usr/bin/env python3
"""ops 7123 - what the 13F quarter on the site says: the names bought and sold most, the funds, the managers (READ-ONLY).

Reads data/institutions.json (the desk's own document) and one ticker's file, and prints the top of its boards - what
Khalid is told in words after a new quarter is published. It changes nothing and starts nothing. Re-runnable.
"""
from pathlib import Path
import gzip
import json
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7123_institutions_quarter_read"
LIVE = "justhodl-dashboard-live"


def bn(x):
    x = x or 0
    return "%s$%.1fbn" % ("-" if x < 0 else "+", abs(x) / 1e9)


def main():
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def get(key):
        raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    with report(NAME) as r:
        d = get("data/institutions.json")
        r.heading("7123 - the 13F quarter on the site: %s against %s (version %s, written %s)" % (d.get("period"), d.get("prior"), d.get("version"), d.get("generated_at")))
        t = d.get("totals") or {}
        r.log("managers %s (%s in both quarters); held $%.2ftn; bought $%.2ftn, sold $%.2ftn, net %s; stocks net %s, ETFs net %s; new listings $%.0fbn, gone $%.0fbn" % (
            t.get("managers"), t.get("managers_in_both"), (t.get("value_usd") or 0) / 1e12, (t.get("bought_usd") or 0) / 1e12, (t.get("sold_usd") or 0) / 1e12, bn(t.get("net_usd")),
            bn(t.get("stocks_net_usd")), bn(t.get("etfs_net_usd")), (t.get("new_listings_value_usd") or 0) / 1e9, (t.get("gone_value_usd") or 0) / 1e9))
        b = d.get("boards") or {}
        for name in ("bought", "sold", "etfs_bought", "etfs_sold"):
            rows = b.get(name) or []
            r.log("%-12s %s" % (name, [(s.get("t"), bn(s.get("net")), "%s holders" % s.get("h")) for s in rows[:10]]))
        for name in ("holders_up", "holders_down", "new_listings", "gone"):
            rows = b.get(name) or []
            r.log("%-12s %s" % (name, [(s.get("t"), (s.get("h") or 0) - (s.get("hb") or 0) if name.startswith("holders") else "$%.1fbn" % ((s.get("val") or s.get("valb") or 0) / 1e9)) for s in rows[:8]]))
        sec = sorted((d.get("sectors") or {}).values(), key=lambda g: -(g.get("net") or 0))
        r.log("sectors by net: %s" % [(g.get("name"), bn(g.get("net"))) for g in sec])
        m = d.get("managers") or {}
        r.log("managers bought most: %s" % [(x.get("name"), bn(x.get("net"))) for x in (m.get("bought_most") or [])[:6]])
        r.log("managers sold most:   %s" % [(x.get("name"), bn(x.get("net"))) for x in (m.get("sold_most") or [])[:6]])
        for tk in ("XOM", "ANET", "NVDA"):
            try:
                doc = get("data/institutions/t/%s.json" % tk)
                q = doc.get("quarters") or doc.get("history") or []
                r.log("%s: %d quarters on file (%s to %s)" % (tk, len(q), (q[0] or {}).get("period") if q and isinstance(q[0], dict) else (q[0][0] if q else None),
                                                           (q[-1] or {}).get("period") if q and isinstance(q[-1], dict) else (q[-1][0] if q else None)))
            except Exception as exc:             # noqa: BLE001
                r.log("%s: not read (%s)" % (tk, type(exc).__name__))
        r.kv(read_only=True, period=d.get("period"))


if __name__ == "__main__":
    main()
