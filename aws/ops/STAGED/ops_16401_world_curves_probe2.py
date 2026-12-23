#!/usr/bin/env python3
"""ops 16401 - READ-ONLY at every source.  Second look for the world yield curves engine (Khalid Dec 23 19:31 UTC): the Bank of
Spain's tables of government yields by country, the exact warehouse series to read, the Bank of England's daily curve since
1979 and Australia's older daily yields.  Working files for this task only (data/world-curves/_dev/).  Prints no keys."""
import base64
import gzip
import io
import json
import pathlib
import re
import subprocess
import sys
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl", "xlrd"], check=True)
BUCKET, DEV = "justhodl-dashboard-live", "data/world-curves/_dev/"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}
BDE = "https://www.bde.es/webbe/es/estadisticas/compartido/datos/csv/"
JOBS = {"bde_" + x: BDE + x + ".csv" for x in ("be2632", "be2633", "be2634", "be2635", "be2636", "ti_1_3")}
JOBS.update({"bdeU_" + x: BDE + x.upper() + ".csv" for x in ("be2633", "ti_1_3")})
JOBS.update({
    "snb_new": "https://data.snb.ch/api/cube/rendoblid/dimensions/en", "snb_eidg": "https://data.snb.ch/api/cube/rendeiduebd/data/csv/en", "snb_eidg_m": "https://data.snb.ch/api/cube/rendeiduebm/data/csv/en",
    "estat_m": "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/irt_lt_mcby_m?format=TSV&compressed=false",
    "dk_day": "https://api.statbank.dk/v1/data/DNRENTD/CSV?lang=en&delimiter=Semicolon&INSTRUMENT=*&LAND=DK&OPGOER=E&Tid=*",
})
PICK = {"ns-riksbank": r"GVB|SETB3M", "ns-singapore": r"^M700071\.(10|13|15|18|19|20)$", "ns-taiwan": r"^EG43M01\.(20|2|4)$|^EG41M01", "ns-south-africa": r"^(CMJD00[34]A|MMRD203A)$",
        "ns-norges-bank": r"^GOVT_(GENERIC_RATES|ZEROCOUPON)\.B\.", "ns-rba": r"^FCMYGBAG\d+D?$", "ns-israel": r"^ZC_TSB_ZND", "ns-imf-money": r"GSTBILY|S13BOND|MMRT|_RT_PT_A_PT\.M$", "ns-denmark": r"^MPK3", "ns-peru": r"^PD31895MM$"}


def ask(u):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=100) as r:
            b = r.read()
            return r.status, gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
    except Exception as ex:  # noqa: BLE001
        return repr(ex)[:150], b""


def boe_book(raw):
    """{day: {maturity in years: spot yield}} of one workbook of the nominal curve"""
    import openpyxl
    wb, out = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True), {}
    name = next((n for n in wb.sheetnames if re.search(r"spot curve", n, re.I) and "short" not in n.lower()), None)
    if not name:
        return out
    mats = None
    for row in wb[name].iter_rows(values_only=True):
        if row and str(row[0]).strip().lower().startswith("years"):
            mats = {i: float(v) for i, v in enumerate(row) if isinstance(v, (int, float))}
        elif mats and row and hasattr(row[0], "year"):
            q = {("%g" % m): round(float(row[i]), 4) for i, m in mats.items() if m in (1, 2, 3, 5, 7, 10, 15, 20, 25, 30) and i < len(row) and isinstance(row[i], (int, float))}
            if q:
                out[row[0].strftime("%Y-%m-%d")] = q
    return out


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")

    def put(name, b):
        s3.put_object(Bucket=BUCKET, Key=DEV + name + ".json", Body=gzip.compress(b, 6), ContentType="application/json", ContentEncoding="gzip", CacheControl="no-cache")

    def get(k):
        raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
        return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    with report("ops_16401_world_curves_probe2") as r:
        with ThreadPoolExecutor(6) as ex:
            for k, (st, b) in zip(JOBS, ex.map(ask, JOBS.values())):
                r.log("%s %s %d" % (k, st, len(b)))
                if b:
                    put("t_" + k, b)
        out = {}
        for slug, rx in PICK.items():
            d = json.loads(get("data/warm/natstats/%s/series.json.gz" % slug))
            rows = d["series"] if isinstance(d, dict) and "series" in d else d
            it = rows.values() if isinstance(rows, dict) else rows
            q = [x for x in it if re.search(rx, str(x.get("id")))]
            out[slug] = q if slug != "ns-imf-money" else [{**x, **{k: v[:2] + v[-2:] for k, v in x.items() if isinstance(v, list)}} for x in q]
            r.log("%s %d of %d; keys %s" % (slug, len(q), len(rows), list(q[0]) if q else None))
        put("nat", json.dumps(out).encode())
        for k in ("data/warm/treasury-par/curve.json.gz", "data/warm/oecd/cycle/DF_FINMARK.csv.gz", "data/carry-trade/history.json", "data/warm/snb/catalog.json.gz", "data/warm/bis/cycle/WS_CBPOL_M.csv.gz"):
            put("k_" + k.split("/")[-1].split(".")[0], get(k))
        fred = []
        for p in ("data/warm/fred", "data/fred", "data/series-cache/FRED"):
            q = s3.list_objects_v2(Bucket=BUCKET, Prefix=p, MaxKeys=60)
            fred += [o["Key"] for o in q.get("Contents") or []]
        r.log("fred files: %s" % fred[:40])
        gb = {}
        for k in ("data/warm/boe-full/curves/glcnominalddata.zip", "data/warm/boe-full/curves/latest-yield-curve-data.zip"):
            z = zipfile.ZipFile(io.BytesIO(s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()))
            for n in z.namelist():
                if re.search(r"nominal", n, re.I) and n.lower().endswith("xlsx"):
                    try:
                        q = boe_book(z.read(n))
                    except Exception as ex:  # noqa: BLE001
                        r.warn("%s %s" % (n, repr(ex)[:100]))
                        continue
                    gb.update(q)
                    r.log("%s: %d days %s %s" % (n, len(q), min(q) if q else None, max(q) if q else None))
        put("gb", json.dumps(gb).encode())
        import xlrd
        st, b = ask("https://www.rba.gov.au/statistics/tables/xls-hist/f02dhist.xls")
        wb = xlrd.open_workbook(file_contents=b)
        sh = wb.sheet_by_index(0)
        rows = [[str(c.value) if c.ctype != 3 else xlrd.xldate_as_datetime(c.value, wb.datemode).strftime("%Y-%m-%d") for c in sh.row(i)] for i in range(sh.nrows)]
        put("rba", json.dumps(rows).encode())
        r.log("rba %s rows; first %s" % (len(rows), rows[:12]))
        r.ok("done")


if __name__ == "__main__":
    main()
