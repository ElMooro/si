#!/usr/bin/env python3
"""ops 8480 - read-only probe: what FMP's batch crypto and commodity quotes return, and the CMC listing the bank keeps.

Khalid, 2026-12-16: "In market cap - s&p500 treemap you should also add etf, commodities, crypto, bonds to each their own
heatmap". Before the commodity and crypto maps lean on live quotes, check the fields FMP answers with.
"""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import gzip, json, sys, urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_8480_live_quotes_probe"
B = "justhodl-dashboard-live"


def main():
    from ops_report import report
    from managed_secret import managed_secret
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    with report(NAME) as r:
        r.heading("ops 8480 - live quote probe")
        for path in ("batch-crypto-quotes?short=false", "batch-commodity-quotes?short=false",
                     "batch-quote?symbols=BTCUSD,ETHUSD,GCUSD,CLUSD"):
            r.section(path.split("?")[0])
            try:
                url = "https://financialmodelingprep.com/stable/%s&apikey=%s" % (path, key)
                j = json.loads(urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl"}), timeout=40).read())
                n = len(j) if isinstance(j, list) else 0
                r.ok("%s rows" % n)
                if isinstance(j, list):
                    for q in j[:3]:
                        r.log(json.dumps(q)[:600])
                    for want in ("BTCUSD", "ETHUSD", "SOLUSD", "GCUSD", "CLUSD", "NGUSD", "ZCUSX", "SBUSX"):
                        q = next((x for x in j if x.get("symbol") == want), None)
                        if q:
                            r.log("%s %s" % (want, json.dumps(q)[:500]))
                else:
                    r.log(json.dumps(j)[:500])
            except Exception as e:
                r.fail("%s: %s" % (path, str(e)[:200]))
        r.section("CMC listing in the bank")
        for back in range(0, 3):
            day = (datetime.now(timezone.utc) - timedelta(days=back)).date().isoformat()
            k = "data/warm/provider-bank/cmc/listings-latest/daily/%s.json.gz" % day
            try:
                o = s3.get_object(Bucket=B, Key=k)
                doc = json.loads(gzip.decompress(o["Body"].read()))
                rows = doc.get("data") if isinstance(doc, dict) else doc
                r.ok("%s %d rows, written %s" % (k, len(rows), o["LastModified"].isoformat()))
                r.log("top keys %s" % (list(doc.keys()) if isinstance(doc, dict) else "list"))
                x = rows[0]
                r.log(json.dumps({k2: v for k2, v in x.items() if k2 != "tags"})[:900])
                r.log("tags %s" % x.get("tags")[:40])
                for c in rows[:40]:
                    r.log("%s %s %s" % (c.get("symbol"), c.get("cmc_rank"), [t for t in (c.get("tags") or []) if isinstance(t, str)][:25]))
                break
            except Exception as e:
                r.log("%s: %s" % (k, str(e)[:100]))


if __name__ == "__main__":
    main()
