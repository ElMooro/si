#!/usr/bin/env python3
"""ops 9050 - read-only probe. data/auction-crisis.json shows regime UNAVAILABLE: its newest auction is
2026-10-22 although the auction desk (TreasuryDirect) has results through 2026-12-16. This asks
fiscaldata auctions_query for its newest rows and TreasuryDirect for the last 60 days, from Actions,
and reads the crisis engine's last log lines. Changes nothing.
"""
from pathlib import Path
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9050_auction_source_probe"
FD = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query"
TD = "https://www.treasurydirect.gov/TA_WS/securities/auctioned?format=json&days=60"


def get(url):
    req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "justhodl-ops-probe/1.0",
                                               "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.status, json.loads(resp.read())


def main():
    from ops_report import report
    with report(NAME) as r:
        r.section("fiscaldata newest rows")
        try:
            st, body = get(FD + "?sort=-auction_date&page[size]=8&fields=auction_date,security_term,cusip,high_yield,high_investment_rate,bid_to_cover_ratio,record_date")
            r.log(f"status {st} total-count {body.get('meta', {}).get('total-count')}")
            for row in body.get("data", []):
                r.log(json.dumps(row))
            st, body = get(FD + "?filter=auction_date:gte:2026-10-23&page[size]=5&sort=-auction_date&fields=auction_date,security_term,cusip,bid_to_cover_ratio")
            r.log(f"after Oct 22: total-count {body.get('meta', {}).get('total-count')}")
            for row in body.get("data", []):
                r.log(json.dumps(row))
            st, body = get(FD + "?filter=auction_date:eq:2026-10-22&fields=auction_date,security_term,cusip,high_yield,bid_to_cover_ratio,primary_dealer_accepted")
            for row in body.get("data", []):
                r.log("oct22 " + json.dumps(row))
            r.ok("fiscaldata read")
        except Exception as e:
            r.log(f"fiscaldata failed {type(e).__name__}: {str(e)[:200]}")
        r.section("TreasuryDirect last 60 days")
        try:
            st, rows = get(TD)
            dates = sorted({x.get("auctionDate", "")[:10] for x in rows})
            r.log(f"status {st} rows {len(rows)} first {dates[:1]} last {dates[-1:]}")
            if rows:
                r.log("keys " + ",".join(sorted(rows[0].keys()))[:1500])
            r.ok("treasurydirect read")
        except Exception as e:
            r.log(f"treasurydirect failed {type(e).__name__}: {str(e)[:200]}")
        r.section("crisis engine log")
        try:
            import boto3
            logs = boto3.client("logs", region_name="us-east-1")
            g = "/aws/lambda/justhodl-auction-crisis-detector"
            s = logs.describe_log_streams(logGroupName=g, orderBy="LastEventTime", descending=True, limit=1)["logStreams"]
            if s:
                ev = logs.get_log_events(logGroupName=g, logStreamName=s[0]["logStreamName"], limit=40)["events"]
                for e in ev[-30:]:
                    r.log(e["message"].strip()[:300])
            r.ok("log read")
        except Exception as e:
            r.log(f"log read failed {type(e).__name__}: {str(e)[:200]}")


if __name__ == "__main__":
    main()
