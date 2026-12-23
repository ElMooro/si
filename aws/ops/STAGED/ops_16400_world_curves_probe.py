#!/usr/bin/env python3
"""ops 16400 - READ-ONLY at every source.  Inputs for the world yield curves engine (Khalid Dec 23 19:31 UTC: "Add another
engine for yield curves it should cover all important yields curves worlwide ... history dating back to at least 1996").

  A. what the warehouse already holds: official yields, Treasury curve, central bank banks, OECD, BIS, IMF
  B. asks each official publisher once for the older and longer histories
Answers are kept in working files for this task only (data/world-curves/_dev/).  Prints no keys."""
import gzip
import json
import pathlib
import re
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET, DEV = "justhodl-dashboard-live", "data/world-curves/_dev/"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}
BUBA = "https://api.statistiken.bundesbank.de/rest/data/"
BDE = "https://www.bde.es/webbe/es/estadisticas/compartido/datos/csv/"
JOBS = {
    # Germany: Svensson zero curve, monthly from 1972 and daily from 1997
    **{"buba_m_%s" % n: BUBA + "BBSIS/M.I.ZST.ZI.EUR.S1311.B.A604.R%sXX.R.A.A._Z._Z.A?format=csv" % n for n in ("01", "02", "05", "10", "20", "30")},
    **{"buba_d_%s" % n: BUBA + "BBSIS/D.I.ZST.ZI.EUR.S1311.B.A604.R%sXX.R.A.A._Z._Z.A?format=csv" % n for n in ("01", "02", "05", "10", "30")},
    **{"buba_par_%s" % n: BUBA + "BBSIS/D.I.ZAR.ZI.EUR.S1311.B.A604.R%sXX.R.A.A._Z._Z.A?format=csv&lastNObservations=5" % n for n in ("02", "10")},
    # Euro area
    "ecb_yc_aaa": "https://data-api.ecb.europa.eu/service/data/YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_3M+SR_1Y+SR_2Y+SR_5Y+SR_10Y+SR_30Y?format=csvdata&detail=dataonly",
    "ecb_yc_all": "https://data-api.ecb.europa.eu/service/data/YC/B.U2.EUR.4F.G_N_C.SV_C_YM.SR_2Y+SR_10Y+SR_30Y?format=csvdata&detail=dataonly",
    "ecb_irs": "https://data-api.ecb.europa.eu/service/data/IRS/M..L.L40.CI.0000..N.Z?format=csvdata&detail=dataonly",
    "ecb_fm_bb_m": "https://data-api.ecb.europa.eu/service/data/FM/M...4F.BB..?format=csvdata&detail=dataonly",
    "ecb_fm_bb_all": "https://data-api.ecb.europa.eu/service/data/FM/....BB..?format=csvdata&detail=serieskeysonly",
    "eurostat_day": "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/irt_lt_mcby_d?format=TSV&compressed=false",
    "eurostat_gby": "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/irt_lt_gby10_d?format=TSV&compressed=false",
    # Spain's central bank: catalogues of its rate tables
    "bde_cat_ti": BDE + "catalogo_ti.csv", "bde_cat_be": BDE + "catalogo_be.csv", "bde_cat_si": BDE + "catalogo_si.csv",
    # UK
    "boe_iadb": "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/1970&Dateto=now&SeriesCodes=IUDSNZC,IUDMNZC,IUDLNZC,IUDSNPY,IUDMNPY,IUDLNPY&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N",
    "boe_zip_m": "https://www.bankofengland.co.uk/-/media/boe/files/statistics/yield-curves/glcnominalmonthedata.zip",
    "boe_zip_d": "https://www.bankofengland.co.uk/-/media/boe/files/statistics/yield-curves/glcnominalddata.zip",
    "boe_zip_now": "https://www.bankofengland.co.uk/-/media/boe/files/statistics/yield-curves/latest-yield-curve-data.zip",
    # Switzerland, Norway, Denmark
    "snb_d": "https://data.snb.ch/api/cube/rendoblid/data/csv/en", "snb_m": "https://data.snb.ch/api/cube/rendoblim/data/csv/en", "snb_x": "https://data.snb.ch/api/cube/rendoeidglfzm/data/csv/en",
    "norges_gen": "https://data.norges-bank.no/api/data/GOVT_GENERIC_RATES/B..GBON+TBIL.?format=csv&startPeriod=1980-01-01&locale=en",
    "norges_gen2": "https://data.norges-bank.no/api/data/GOVT_GENERIC_RATES/?format=csv&startPeriod=1980-01-01&locale=en",
    "norges_flows": "https://data.norges-bank.no/api/dataflow/all?format=sdmx-json",
    "dk_d": "https://api.statbank.dk/v1/tableinfo/DNRENTD?format=JSON&lang=en", "dk_m": "https://api.statbank.dk/v1/tableinfo/DNRENTM?format=JSON&lang=en",
    # Canada, Australia, New Zealand
    "boc_zero": "https://www.bankofcanada.ca/valet/groups/bond_yields_benchmark/json", "boc_groups": "https://www.bankofcanada.ca/valet/lists/groups/json",
    "boc_bench": "https://www.bankofcanada.ca/valet/observations/BD.CDN.2YR.DQ.YLD,BD.CDN.5YR.DQ.YLD,BD.CDN.10YR.DQ.YLD,BD.CDN.LONG.DQ.YLD/csv",
    "statcan_0122": "https://www150.statcan.gc.ca/n1/tbl/csv/10100122-eng.zip", "statcan_0145": "https://www150.statcan.gc.ca/n1/tbl/csv/10100145-eng.zip",
    "rba_f2d_hist": "https://www.rba.gov.au/statistics/tables/xls-hist/f02dhist.xls", "rba_f2m_hist": "https://www.rba.gov.au/statistics/tables/xls-hist/f02hist.xls",
    "rba_f2": "https://www.rba.gov.au/statistics/tables/csv/f2-data.csv", "rba_f21": "https://www.rba.gov.au/statistics/tables/csv/f2.1-data.csv",
    "rbnz_m": "https://www.rbnz.govt.nz/-/media/project/sites/rbnz/files/statistics/series/b/b2/hb2-monthly.xlsx",
    # Japan
    "mof_all": "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/historical/jgbcme_all.csv",
    # OECD: every country's long, 3-month and overnight rates
    "oecd_fin": "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_FINMARK,4.0/.M.IRLT+IR3TIB+IRSTCI.PA.....?format=csvfile&dimensionAtObservation=AllDimensions",
    # BIS policy rates, every country since 1946
    "bis_pol": "https://stats.bis.org/api/v1/data/WS_CBPOL/M./all?format=csv&startPeriod=1980-01", "bis_pol_d": "https://stats.bis.org/api/v1/data/WS_CBPOL/D./all?format=csv&lastNObservations=2",
    # IMF: government bond yields and bills, every country
    "imf_bond": "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,MFS_IR/.S13BOND_RT_PT_A_PT.M", "imf_bill": "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,MFS_IR/.GSTBILY_RT_PT_A_PT.M",
    # Asia
    "em_cn_us": "https://datacenter-web.eastmoney.com/api/data/v1/get?reportName=RPTA_WEB_TREASURYYIELD&columns=ALL&sortColumns=SOLAR_DATE&sortTypes=1&pageNumber=1&pageSize=20",
    "chinabond": "https://yield.chinabond.com.cn/cbweb-pbc-web/pbc/historyQuery?startDate=2006-03-01&endDate=2006-12-31&gjqx=0&qxId=2c9081e50a2f9606010a3068cae70001&locale=cn_ZH",
    "singstat": "https://tablebuilder.singstat.gov.sg/api/table/resourceid?isTestApi=true&keyword=government%20securities&searchoption=all",
    "singstat_t": "https://tablebuilder.singstat.gov.sg/api/table/tabledata/M700071",
    "hkma_d": "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/efbn/efbn-indicative-pricing-daily?pagesize=5",
    "hkma_m": "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/efbn/efbn-yield-endperiod?pagesize=1000",
    "hkma_i": "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/efbn/indicative-price-yield-endperiod?pagesize=1000",
    # Others
    "bportugal": "https://bpstat.bportugal.pt/data/v1/domains/?lang=EN", "bop_series": "https://bpstat.bportugal.pt/data/v1/search/?lang=EN&query=treasury%20bonds%20yield%2010%20years",
    "cbr_gcurve": "https://www.cbr.ru/eng/hd_base/zcyc_params/zcyc/?UniDbQuery.Posted=True&UniDbQuery.From=01.01.2003&UniDbQuery.To=31.12.2026",
    "bcb_7806": "https://api.bcb.gov.br/dados/serie/bcdata.sgs.7806/dados?formato=json&dataInicial=01/01/1999&dataFinal=31/12/2005",
    "akk": "https://www.akk.hu/statistics/market-data/benchmark-yields", "bof": "https://www.suomenpankki.fi/en/statistics/data-and-charts/interest-rates/",
    "nbb_flows": "https://nsidisseminate-stat.nbb.be/rest/data/BE2,DF_IROLOBE,1.0/all?format=csvfile&startPeriod=1980",
    "boi_zero": "https://edge.boi.gov.il/FusionEdgeServer/sdmx/v2/data/dataflow/BOI.STATISTICS/BIR_MRKT_99/1.0/?format=csv&startperiod=1996-01-01",
    "riks_groups": "https://api.riksbank.se/swea/v1/Series",
}


def ask(url, cap=60_000_000, timeout=120, headers=None):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=dict(UA, **(headers or {}))), timeout=timeout) as r:
            b = r.read(cap)
            if b[:2] == b"\x1f\x8b":
                b = gzip.decompress(b)
            return {"s": r.status, "ct": (r.headers.get("Content-Type") or "")[:60], "n": len(b)}, b
    except Exception as ex:  # noqa: BLE001
        x = ""
        try:
            x = ex.read(300).decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            pass
        return {"s": getattr(ex, "code", None) or type(ex).__name__, "e": (str(ex) + " " + x)[:300]}, b""


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")

    def put(name, b, ct="application/json"):
        s3.put_object(Bucket=BUCKET, Key=DEV + name + ".json", Body=gzip.compress(b, 6), ContentType=ct, ContentEncoding="gzip", CacheControl="no-cache")

    def doc(k):
        raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    def keys(prefix, cap=4000):
        out, tok = [], None
        while len(out) < cap:
            q = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, **({"ContinuationToken": tok} if tok else {}))
            out += [[o["Key"], o["Size"], o["LastModified"].date().isoformat()] for o in q.get("Contents") or []]
            tok = q.get("NextContinuationToken")
            if not tok:
                break
        return out

    with report("ops_16400_world_curves_probe") as r:
        r.heading("A. the warehouse")
        inv = {}
        for p in ("data/warm/official-yields/", "data/warm/natstats/", "data/warm/treasury-par/", "data/warm/bis/", "data/warm/oecd/", "data/warm/boe", "data/warm/carry", "data/carry-trade/", "data/yield-curve", "data/warm/ecb", "data/warm/snb", "data/warm/mof", "data/warm/bundesbank"):
            inv[p] = keys(p, 1500)
            r.log("%s: %d files" % (p, len(inv[p])))
        put("inv", json.dumps(inv).encode())
        rx, hits = re.compile(r"yield|bond|bund|treasury|gilt|interest rate|zero.?coupon|interbank|deposit rate", re.I), {}
        for k, _n, _d in inv["data/warm/natstats/"]:
            if not k.endswith("series.json.gz"):
                continue
            try:
                d = doc(k)
            except Exception as ex:  # noqa: BLE001
                r.warn("%s %s" % (k, repr(ex)[:80]))
                continue
            rows = d.get("series") if isinstance(d, dict) else d
            it = rows.items() if isinstance(rows, dict) else enumerate(rows or [])
            got = []
            for sid, x in it:
                nm = json.dumps({a: b for a, b in x.items() if isinstance(b, (str, int))}, ensure_ascii=False) if isinstance(x, dict) else str(x)[:200]
                if rx.search(nm):
                    pts = next((v for v in x.values() if isinstance(v, list) and len(v) > 3), []) if isinstance(x, dict) else []
                    got.append([sid, nm[:300], len(pts), pts[0] if pts else None, pts[-1] if pts else None])
            if got:
                hits[k] = got
                r.log("%s: %d of %d" % (k, len(got), len(rows or [])))
        put("natstats_hits", json.dumps(hits, default=str).encode())
        r.heading("B. publishers")

        def one(kv):
            k, u = kv
            v, b = ask(u, headers={"User-Agent": "JustHodl/1.0", "Accept": "application/xml"} if k.startswith("imf") else None)
            if b:
                if b[:2] == b"PK" or k.endswith("hist"):
                    import base64
                    b = json.dumps({"b64": base64.b64encode(b).decode()}).encode()
                put("s_" + k, b)
            return k, v
        with ThreadPoolExecutor(6) as ex:
            res = dict(ex.map(one, JOBS.items()))
        for k, v in res.items():
            r.log("%s %s %s %s" % (k, v["s"], v.get("ct"), v.get("n") or v.get("e")))
        put("results", json.dumps(res).encode())
        r.ok("done")


if __name__ == "__main__":
    main()
