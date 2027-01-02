#!/usr/bin/env python3
"""ops 17400 - READ-ONLY at every source.  First look for the Fed Treasury buying engine (Khalid Dec 24 14:21 UTC: "how much
they bought that day whats their current total purchases and whats their futures planned purchases"): the New York Fed's
operation announcements, results by security, purchase schedule files, holdings by security and the older weekly holdings
record.  Working files for this task only (data/fed-buying/_dev/).  Prints no keys."""
import gzip
import pathlib
import re
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET, DEV = "justhodl-dashboard-live", "data/fed-buying/_dev/"
UA = {"User-Agent": "JustHodl-research/1.0", "Accept-Encoding": "gzip"}
API = "https://markets.newyorkfed.org/api"
NY = "https://www.newyorkfed.org"
MED = NY + "/medialibrary/media/markets/treasury-securities-schedule"
JOBS = {
    "page": NY + "/markets/domestic-market-operations/monetary-policy-implementation/treasury-securities/treasury-securities-operational-details",
    "cur_csv": MED + "/current-schedule.csv", "cur_pdf": MED + "/current-schedule.pdf",
    "cur_xlsx": MED + "/current-schedule.xlsx",
    "past_pdf": MED + "-past/HTPC_0915_1014_2026.pdf",
    "ann": API + "/tsy/all/announcements/summary/latest.json", "ann_d": API + "/tsy/all/announcements/details/latest.json",
    "opsd": API + "/tsy/all/operations/details/latest.json", "res": API + "/tsy/all/results/details/latest.json",
    "last2": API + "/tsy/all/results/details/last/2.json",
    "wam": API + "/soma/tsy/wam/all/asof/2026-12-16.json",
    "soma_tsy": API + "/soma/tsy/get/all/asof/2026-12-16.json", "soma_bills": API + "/soma/tsy/get/bills/asof/2026-12-16.json",
    "faq": NY + "/markets/treasury-reinvestments-purchases-faq",
    "fr_rag": "https://fred.stlouisfed.org/graph/fredgraph.csv?id=RAGSOTBO", "fr_treast": "https://fred.stlouisfed.org/graph/fredgraph.csv?id=TREAST",
    "fr_walcl": "https://fred.stlouisfed.org/graph/fredgraph.csv?id=WALCL", "fr_res": "https://fred.stlouisfed.org/graph/fredgraph.csv?id=WRESBAL",
}
for y in range(2005, 2027):
    JOBS["det_%d" % y] = API + "/tsy/all/results/details/search.json?startDate=%d-01-01&endDate=%d-12-31" % (y, y)


def ask(u):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=90) as r:
            b = r.read()
            return r.status, gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
    except Exception as ex:  # noqa: BLE001
        return repr(ex)[:150], b""


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    with report("ops_17400_fed_buying_probe") as r:
        with ThreadPoolExecutor(5) as ex:
            for k, (st, b) in zip(JOBS, ex.map(ask, JOBS.values())):
                txt = b.decode("latin-1")
                r.log("%s %s %d | %s" % (k, st, len(b), re.sub(r"\s+", " ", txt[:200])))
                if b:
                    s3.put_object(Bucket=BUCKET, Key=DEV + k + ".json", Body=gzip.compress(b, 6), ContentType="application/json", ContentEncoding="gzip", CacheControl="no-cache")
                if k in ("page", "faq"):
                    r.log(sorted(set(re.findall(r'href="([^"]*(?:schedule|tsy|treasury)[^"]*)"', txt, re.I)))[:40])
        r.ok("done")


if __name__ == "__main__":
    main()
