#!/usr/bin/env python3
"""ops 7588 - read only: TreasuryDirect TA_WS securities/auctioned now answers rows whose auctionDate and totalAccepted are
empty (ops 7587). What do its rows carry now? Every non-empty field of three rows, every key name, and the same for
FiscalData's newest auctions_query rows. Nothing is written."""
from pathlib import Path
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7588_treasurydirect_schema_probe"


def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl/1.0", "Accept": "application/json"}), timeout=40) as resp:
        return json.loads(resp.read())


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7588 - TreasuryDirect and FiscalData auction rows, field by field (read only)")
        for path in ("auctioned?format=json&days=20", "search?format=json&dateFieldName=auctionDate&startDate=11/20/2026&endDate=12/12/2026",
                     "Bill?format=json", "auctioned?format=json&type=Note&days=40"):
            r.section("TreasuryDirect " + path)
            try:
                rows = get("https://www.treasurydirect.gov/TA_WS/securities/" + path)
                rows = rows if isinstance(rows, list) else [rows]
                r.log("rows %d" % len(rows))
                keys = sorted({k for x in rows if isinstance(x, dict) for k in x})
                r.log("all keys (%d): %s" % (len(keys), keys))
                filled = {k: sum(1 for x in rows if isinstance(x, dict) and x.get(k) not in (None, "")) for k in keys}
                r.log("keys filled in every row: %s" % [k for k, v in filled.items() if v == len(rows)])
                for x in rows[:3]:
                    r.log("  row: %s" % json.dumps({k: v for k, v in x.items() if v not in (None, "")})[:2500])
            except Exception as e:  # noqa: BLE001
                r.warn("%s: %s" % (path, str(e)[:300]))
        r.section("FiscalData auctions_query, newest")
        try:
            body = get("https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query?sort=-auction_date&page%5Bsize%5D=5")
            for x in body.get("data") or []:
                r.log("  %s" % json.dumps({k: v for k, v in x.items() if v not in (None, "", "null")})[:1500])
            body = get("https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query?sort=-record_date&page%5Bsize%5D=3")
            for x in body.get("data") or []:
                r.log("  by record date: %s" % {k: x.get(k) for k in ("record_date", "auction_date", "security_term", "total_accepted")})
        except Exception as e:  # noqa: BLE001
            r.warn("fiscaldata: %s" % str(e)[:300])


if __name__ == "__main__":
    main()
