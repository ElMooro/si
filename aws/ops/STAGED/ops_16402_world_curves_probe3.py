#!/usr/bin/env python3
"""ops 16402 - READ-ONLY at every source.  Third look for the world yield curves engine (Khalid Dec 23 19:31 UTC): a UK 3-month
rate that is still published, Hong Kong's 10-year after 2015, and any daily history of European yields the system already
keeps.  Working files for this task only (data/world-curves/_dev/).  Prints no keys."""
import gzip
import pathlib
import re
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET, DEV = "justhodl-dashboard-live", "data/world-curves/_dev/"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}
BOE = "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/1970&Dateto=now&SeriesCodes=%s&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N"
HK = "https://api.hkma.gov.hk/public/"
JOBS = {
    "boe_bill": BOE % "IUMAAJNB,IUMAVTBA", "boe_bill_d": BOE % "IUDAJNB", "boe_ib": BOE % "IUMAAMIJ,IUDSOIA",
    "hk_gb1": HK + "gov-bond/instit-bond-price-yield-daily?segment=Benchmark&pagesize=1000",
    "hk_gb2": HK + "market-data-and-statistical-information/gov-bond/instit-bond-price-yield-daily?segment=Benchmark&pagesize=1000",
    "hk_gb3": HK + "hksar-gov-bond/instit-bond-price-yield-daily?segment=Benchmark&pagesize=1000",
    "hk_gb4": HK + "gov-bond/tender-result?pagesize=1000",
    "hk_gb5": HK + "market-data-and-statistical-information/monthly-statistical-bulletin/gov-bond/instit-bond-price-yield-monthly?segment=Benchmark&pagesize=1000",
    "hk_gb6": HK + "market-data-and-statistical-information/monthly-statistical-bulletin/efbn/govbond-yield-endperiod?pagesize=1000",
    "hk_doc": "https://apidocs.hkma.gov.hk/documentation/market-data-and-statistical-information/monthly-statistical-bulletin/",
    "snb_day": "https://data.snb.ch/api/cube/rendeiduebd/data/csv/en?dimSel=D0(CHF)",
    "boc": "https://www.bankofcanada.ca/valet/observations/BD.CDN.2YR.DQ.YLD,BD.CDN.5YR.DQ.YLD,BD.CDN.10YR.DQ.YLD,BD.CDN.LONG.DQ.YLD/csv?start_date=2001-01-01",
}
WANT = re.compile(r"(IT|FR|ES|PT|GR|DE|GB|HK|ID|TR)(10|02|03)Y", re.I)


def ask(u):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=60) as r:
            b = r.read()
            return r.status, gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
    except Exception as ex:  # noqa: BLE001
        return repr(ex)[:150], b""


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    with report("ops_16402_world_curves_probe3") as r:
        with ThreadPoolExecutor(6) as ex:
            for k, (st, b) in zip(JOBS, ex.map(ask, JOBS.values())):
                txt = b.decode("latin-1")
                r.log("%s %s %d | %s | %s" % (k, st, len(b), txt[:260].replace("\n", " / "), txt[-200:].replace("\n", " / ")))
                if b:
                    s3.put_object(Bucket=BUCKET, Key=DEV + "p3_" + k + ".json", Body=gzip.compress(b, 6), ContentType="application/json", ContentEncoding="gzip", CacheControl="no-cache")
                if k == "hk_doc":
                    r.log(sorted(set(re.findall(r'href="([^"]*bond[^"]*)"', txt, re.I)))[:30])
        pre = set()
        for root in ("", "data/", "data/warm/"):
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=root, Delimiter="/"):
                pre |= {x["Prefix"] for x in page.get("CommonPrefixes") or []}
        tv = [p for p in pre if re.search(r"tv|bars|series-cache|yield|bond|sovereign|rates", p, re.I)]
        r.log("places: %s" % sorted(tv))
        for p in sorted(tv):
            hit, n = [], 0
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=p, PaginationConfig={"MaxItems": 40000}):
                for o in page.get("Contents") or []:
                    n += 1
                    if WANT.search(o["Key"].split("/")[-1]):
                        hit.append((o["Key"], o["Size"], o["LastModified"].strftime("%Y-%m-%d")))
            if hit:
                r.log("%s %d files, %d match: %s" % (p, n, len(hit), hit[:14]))
        r.ok("done")


if __name__ == "__main__":
    main()
