#!/usr/bin/env python3
"""ops 7587 - read only: where the newest Treasury auction results are, for justhodl-treasury-buyers.

FiscalData's auctions_query stops at 2026-10-22 and treasury-buyers' TreasuryDirect call came back with no rows.
  1. the auction desk's own 3-year bank (data/warm/treasury-auctions/history.json.gz): newest records and their fields
  2. TreasuryDirect TA_WS securities/auctioned with two header sets: status, size, rows, newest auction, sample keys
Nothing is written. No key is logged.
"""
from pathlib import Path
import gzip
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7587_auction_sources_probe"
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7587 - newest Treasury auction results: the desk's bank and TreasuryDirect (read only)")
        r.section("1. the auction desk's 3-year bank")
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="data/warm/treasury-auctions/history.json.gz")["Body"].read()
            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            recs = doc.get("records") or {}
            vals = sorted([v for v in recs.values() if isinstance(v, dict)], key=lambda v: str(v.get("auction_date")))
            r.kv(records=len(vals), as_of=doc.get("as_of"), newest=vals[-1].get("auction_date") if vals else None)
            withres = [v for v in vals if v.get("total_accepted")]
            r.log("with results: %d, newest %s" % (len(withres), withres[-1].get("auction_date") if withres else None))
            if withres:
                r.log("fields: %s" % sorted(withres[-1].keys()))
                for v in withres[-4:]:
                    r.log("  %s" % {k: v.get(k) for k in ("auction_date", "issue_date", "type", "term", "cusip", "total_accepted", "pd", "direct", "indirect", "noncompetitive_accepted", "soma", "src")})
        except Exception as e:  # noqa: BLE001
            r.warn("desk bank: %s" % str(e)[:300])
        r.section("2. TreasuryDirect")
        for label, hdr in (("json accept", {"User-Agent": "JustHodl/1.0", "Accept": "application/json"}),
                           ("browser", {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept": "*/*"})):
            for q in ("?format=json&days=66", "?format=json"):
                url = "https://www.treasurydirect.gov/TA_WS/securities/auctioned" + q
                try:
                    with urllib.request.urlopen(urllib.request.Request(url, headers=hdr), timeout=40) as resp:
                        body = resp.read()
                        ct = resp.headers.get("Content-Type")
                    try:
                        rows = json.loads(body)
                    except Exception:  # noqa: BLE001
                        rows = None
                    n = len(rows) if isinstance(rows, list) else None
                    newest = max([str(x.get("auctionDate")) for x in rows if isinstance(x, dict)] or ["none"]) if n else None
                    withres = sum(1 for x in rows if isinstance(x, dict) and str(x.get("totalAccepted") or "").strip()) if n else None
                    r.log("%s %s: %d bytes, %s, rows %s, with totalAccepted %s, newest %s" % (label, q, len(body), ct, n, withres, newest))
                    if n:
                        r.log("  keys: %s" % sorted(rows[0].keys())[:80])
                        r.log("  first: %s" % {k: rows[0].get(k) for k in ("auctionDate", "securityType", "securityTerm", "totalAccepted", "indirectBidderAccepted", "somaAccepted")})
                    elif body:
                        r.log("  body starts: %r" % body[:160])
                except Exception as e:  # noqa: BLE001
                    r.warn("%s %s: %s" % (label, q, str(e)[:200]))


if __name__ == "__main__":
    main()
