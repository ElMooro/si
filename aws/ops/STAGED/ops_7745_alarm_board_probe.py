#!/usr/bin/env python3
"""ops 7745 - read-only probe for the alarm board (auctions, liquidity, black swan, stress).

Khalid, 2026-12-13: side bar blocks for Treasury auctions, liquidity, black swan and stress that flash and explain
why against past crises. This probe looks at what the warehouse already holds:
  A. the auction bank since 1996 (row shape, date range, fields present by year)
  B. FRED series as the site's resolver serves them (counts, first and last)
  C. the public documents the board would read
Read-only. No key is logged.
"""
from pathlib import Path
import gzip
import json
import sys
import urllib.parse
import urllib.request
from collections import Counter

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7745_alarm_board_probe"
BUCKET = "justhodl-dashboard-live"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
SERIES = ["WSHOSHO", "WALCL", "WRESBAL", "RRPONTSYD", "WTREGEN", "WSHOTSL", "WSHOMCB", "TREAST",
          "BAMLH0A0HYM2", "BAMLH0A0HYM2SYTW", "BAMLH0A3HYC", "BAMLH0A3HYCSYTW", "BAMLC0A0CM", "BAMLC0A0CMSYTW", "BAMLC0A4CBBB",
          "STLFSI4", "NFCI", "VIXCLS", "T10Y3M", "SOFR", "IORB", "DFF", "DTB3", "TEDRATE", "BAMLEMCBPIOAS"]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7745 - alarm board probe (read-only)")
        r.section("A. auction bank")
        for key in ("data/warm/treasury-auctions/history-full.json.gz", "data/warm/treasury-auctions/history.json.gz"):
            try:
                raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                if isinstance(doc, dict):
                    r.ok("%s dict keys %s" % (key, list(doc.keys())[:20]))
                    rows = doc.get("rows") or doc.get("data") or doc.get("auctions") or doc.get("records")
                    if rows is None:
                        vals = list(doc.values())
                        rows = vals if vals and isinstance(vals[0], dict) else []
                else:
                    rows = doc
                r.ok("%s rows %d" % (key, len(rows)))
                if rows:
                    r.ok("first row: %s" % json.dumps(rows[0])[:1800])
                    r.ok("last row: %s" % json.dumps(rows[-1])[:1800])
                    dk = next((k for k in ("auction_date", "auctionDate", "date", "d") if k in rows[0]), None)
                    years = Counter(str(x.get(dk))[:4] for x in rows if isinstance(x, dict))
                    r.ok("by year: %s" % dict(sorted(years.items())))
                    for f in ("bid_to_cover_ratio", "btc", "primary_dealer_accepted", "pd", "indirect_bidder_accepted", "indirect",
                              "high_yield", "avg_med_yield", "median_yield", "security_type", "type", "security_term", "term"):
                        have = Counter(str(x.get(dk))[:4] for x in rows if isinstance(x, dict) and x.get(f) not in (None, "", "null"))
                        if have:
                            r.ok("field %s present: first year %s, years %d" % (f, min(have), len(have)))
            except Exception as e:  # noqa: BLE001
                r.fail("%s: %s" % (key, e))
        r.section("B. FRED series via the resolver")
        for sid in SERIES:
            try:
                url = RESOLVER + "/series?id=" + urllib.parse.quote("fred:" + sid)
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-AlarmBoard/1.0"}), timeout=60) as resp:
                    doc = json.loads(resp.read())
                obs = doc.get("obs") or doc.get("bars") or []
                r.ok("%s: %d obs, first %s, last %s" % (sid, len(obs), obs[0] if obs else None, obs[-1] if obs else None))
            except Exception as e:  # noqa: BLE001
                r.fail("%s: %s" % (sid, e))
        r.section("C. documents")
        for key in ("data/plumbing-gauges.json", "data/ciss-sovereign.json", "data/early-warning.json", "data/canary-warroom.json"):
            try:
                doc = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
                if key.endswith("plumbing-gauges.json"):
                    r.ok("plumbing headline %s" % json.dumps(doc.get("headline"))[:900])
                    r.ok("plumbing levels %s" % json.dumps(doc.get("levels"))[:600])
                    r.ok("plumbing combined %s" % json.dumps(doc.get("combined"))[:900])
                    g = doc.get("gauges") or []
                    r.ok("gauge[0] %s" % json.dumps(g[0] if isinstance(g, list) and g else g)[:1500])
                elif key.endswith("ciss-sovereign.json"):
                    c = doc.get("countries")
                    r.ok("countries type %s len %d sample %s" % (type(c).__name__, len(c or []), json.dumps(c[0] if isinstance(c, list) else list((c or {}).items())[:1])[:1500]))
                    r.ok("euro_area %s" % json.dumps(doc.get("euro_area"))[:900])
                    r.ok("episodes %s" % json.dumps(doc.get("episodes"))[:600])
                    r.ok("world_ciss %s" % json.dumps(doc.get("world_ciss"))[:600])
                elif key.endswith("early-warning.json"):
                    r.ok("flags %s" % json.dumps(doc.get("flags"))[:1200])
                    r.ok("counts %s" % json.dumps(doc.get("counts"))[:400])
                else:
                    r.ok("master %s" % json.dumps(doc.get("master"))[:900])
                    r.ok("firing %s" % json.dumps(doc.get("firing"))[:900])
            except Exception as e:  # noqa: BLE001
                r.fail("%s: %s" % (key, e))


if __name__ == "__main__":
    main()
