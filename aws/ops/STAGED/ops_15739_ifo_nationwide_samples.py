#!/usr/bin/env python3
"""ops 15739 - takes one wrongly matched row (Mongolia, manufacturing) out of the watchlist map, map backed up first; then read-only: how the ifo Institute's and Nationwide's free workbooks are laid out, and a few FRED values for blank watchlist rows."""
import json
import pathlib
import re
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-national-stats/source"))
UA = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl personal research; statistics reader)"}


def get(u):
    return urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=40).read(20_000_000)


def main():
    import boto3
    import xlrd
    from ns_read import xlsx_rows
    from ops_report import report
    with report("ops_15739_ifo_nationwide_samples") as r:
        import importlib.util as iu
        import time
        P = iu.spec_from_file_location("p79", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
        p = iu.module_from_spec(P)
        P.loader.exec_module(p)
        s3 = boto3.client("s3", region_name="us-east-1")
        cur = json.loads(s3.get_object(Bucket=p.BUCKET, Key=p.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=p.BUCKET, Key="data/backups/alias-map-before-15739-%d.json" % time.time(), Body=json.dumps(cur).encode(), ContentType="application/json")
        out = cur["map"].pop("ECONOMICS:MNMPRYY", None)
        if out:
            s3.put_object(Bucket=p.BUCKET, Key=p.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.log("taken out: %s" % json.dumps(out))
        for f in ("Germany", "Manufacturing", "Construction", "Services"):
            try:
                b = get("https://www.ifo.de/sites/default/files/facts/vintage/%s-ifo-vintage.xlsx" % f)
                for s in ("Climate", "Situation", "Expect"):
                    R = xlsx_rows(b, s)
                    r.log("%s %s rows %d head %s .. %s | first %s | last %s" % (f, s, len(R), R[0][:3], R[0][-2:], [R[1][0], R[1][-1]], [[x[0], x[-1]] for x in R[-3:]]))
            except Exception as e:  # noqa: BLE001
                r.log("%s %s %s" % (f, type(e).__name__, str(e)[:200]))
        for f in ("monthly", "quarterly", "uk-house-price-since-1952", "uk-house-prices-adjusted-for-inflation"):
            try:
                b = get("https://www.nationwidehousepriceindex.co.uk/media/hpi/download/" + f)
                if b[:2] == b"PK":
                    R = xlsx_rows(b)
                elif b[:4] == b"\xd0\xcf\x11\xe0":
                    w = xlrd.open_workbook(file_contents=b)
                    r.log("%s sheets %s" % (f, w.sheet_names()))
                    R = [w.sheet_by_index(0).row_values(i) for i in range(w.sheet_by_index(0).nrows)]
                else:
                    r.log("%s %s" % (f, b[:300]))
                    continue
                r.log("%s rows %d" % (f, len(R)))
                for x in R[:9] + R[-3:]:
                    r.log("   %s" % str(x[:9])[:400])
            except Exception as e:  # noqa: BLE001
                r.log("%s %s %s" % (f, type(e).__name__, str(e)[:200]))
        key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]
        for q in ("Real Value Added by Industry: Transportation and Warehousing", "Real Value Added by Industry: Private Services-Producing Industries", "Consumer Price Index for All Urban Consumers: Transportation in U.S. City Average"):
            try:
                x = json.loads(get("https://api.stlouisfed.org/fred/series/search?search_text=%s&limit=8&file_type=json&api_key=%s" % (urllib.request.quote(q), key)))
                for s in x["seriess"]:
                    o = json.loads(get("https://api.stlouisfed.org/fred/series/observations?series_id=%s&file_type=json&sort_order=desc&limit=3&api_key=%s" % (s["id"], key)))["observations"]
                    r.log("%s | %s | %s %s | %s" % (s["id"], s["title"], s["units_short"], s["seasonal_adjustment_short"], [(v["date"], v["value"]) for v in o]))
            except Exception as e:  # noqa: BLE001
                r.log("%s %s" % (q, re.sub(r"api_key=\w+", "", str(e))[:200]))
        r.ok("done")


if __name__ == "__main__":
    main()
