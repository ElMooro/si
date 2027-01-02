"""ops 15804 - the months of 2008-2014 and early 2017 that ops 15801 kept nothing for (Khalid Dec 23 03:47 UTC, bond baskets).

Read-only towards everything but this task's own working folder: BlackRock's dated holdings of EMB and EMHY for those months,
every row with a price kept as it came (name, country, sector, class, coupon, maturity, price, yield, duration, value), and the
count of rows by sector and class, so that the reader can be put right.  About one request a second."""
import collections
import gzip
import importlib.util
import json
import pathlib
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-em-baskets/source"))
import eb_core as C  # noqa: E402
import eb_holdings as H  # noqa: E402

spec = importlib.util.spec_from_file_location("ops15801", next((ROOT / "aws/ops/STAGED").glob("ops_15801_*.py")))
O = importlib.util.module_from_spec(spec)
spec.loader.exec_module(O)
KEEP = ("issueName", "isin", "cusip", "countryOfRisk", "sectorName", "assetClass", "couponRate", "maturityDate", "unitPrice", "yieldToMaturity", "modifiedDuration", "duration", "marketValue", "parValue", "currencyCode")


def main():
    import boto3
    from ops_report import report
    s3, t0 = boto3.client("s3", "us-east-1"), time.time()
    with report("ops_15804_em_baskets_holes") as r:
        for fund, spans in (("EMB", (("2008-09", "2014-12"), ("2017-01", "2017-06"))), ("EMHY", (("2012-04", "2014-12"), ("2017-01", "2017-06"))), ("LEMB", (("2012-01", "2012-02"),))):
            ms = [m for a, b in spans for m in C.months_between(a, b)]
            got = {}

            def one(m):
                d = O.last_weekday(m)
                for k in range(5):
                    x = d - timedelta(days=k)
                    if x.weekday() > 4 or time.time() - t0 > 900:
                        continue
                    try:
                        p = json.loads(O.ask(H.url(fund, x.isoformat()), gap=0.8))["componentsByNameMap"]["holdings"]["containersByNameMap"]["all"]["dataPointsByNameMap"]
                    except Exception as ex:  # noqa: BLE001
                        got[m] = {"day": x.isoformat(), "err": repr(ex)[:120]}
                        return
                    cols = {q: ((p.get(q) or {}).get("value") if isinstance((p.get(q) or {}).get("value"), list) else []) for q in KEEP}
                    n = len(cols["issueName"])
                    if n:
                        got[m] = {"day": x.isoformat(), "asOf": (p.get("asOfDate") or {}).get("value"), "rows": [[cols[q][i] if i < len(cols[q]) else None for q in KEEP] for i in range(n)]}
                        return
                got.setdefault(m, {"day": d.isoformat(), "err": "no rows"})
            with ThreadPoolExecutor(4) as ex:
                list(ex.map(one, ms))
            s3.put_object(Bucket=O.BUCKET, Key=O.DEV + "holes_%s.json.gz" % fund, Body=gzip.compress(json.dumps({"cols": KEEP, "m": got}).encode()), ContentType="application/gzip", CacheControl="no-cache")
            for m in sorted(got):
                g = got[m]
                rows = g.get("rows") or []
                c = collections.Counter("%s/%s" % (x[4], x[5]) for x in rows)
                r.log("%s %s %s asOf %s rows %d priced %d %s %s" % (fund, m, g["day"], g.get("asOf"), len(rows), sum(1 for x in rows if x[8]), dict(c.most_common(5)), g.get("err") or ""))
        r.ok("done in %.0f s" % (time.time() - t0))


if __name__ == "__main__":
    main()
