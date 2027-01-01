"""Read only: which central banks abroad answer with their own overnight and three-month rates."""
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor
sys.path[:0] = [os.getcwd() + "/scripts/boom_signs", os.getcwd() + "/aws/shared"]
import requests
import store as S
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36"}
U = {
 "ecb estr": "https://data-api.ecb.europa.eu/service/data/EST/B.EU000A2X2A25.WT?format=csvdata&detail=dataonly&lastNObservations=3",
 "ecb eonia": "https://data-api.ecb.europa.eu/service/data/FM/D.U2.EUR.4F.MM.EONIA.HSTA?format=csvdata&detail=dataonly&lastNObservations=2",
 "ecb euribor": "https://data-api.ecb.europa.eu/service/data/FM/M.U2.EUR.RT.MM.EURIBOR3MD_.HSTA?format=csvdata&detail=dataonly&lastNObservations=3",
 "ecb dfr": "https://data-api.ecb.europa.eu/service/data/FM/D.U2.EUR.4F.KR.DFR.LEV?format=csvdata&detail=dataonly&lastNObservations=2",
 "buba euribor d": "https://api.statistiken.bundesbank.de/rest/data/BBIG1/D.D0.EUR.MMKT.EURIBOR.M03.BID._Z?format=csv&lastNObservations=3",
 "buba euribor m": "https://api.statistiken.bundesbank.de/rest/data/BBIG1/M.D0.EUR.MMKT.EURIBOR.M03.BID._Z?format=csv&lastNObservations=3",
 "boe": "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Dec/2026&Dateto=now&SeriesCodes=IUDSOIA,IUDBEDR,IUDVCDA,IUDSNKA&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N",
 "boj api": "https://www.stat-search.boj.or.jp/api/v1/getDataCode?format=csv&lang=en&db=FM01&code=STRDCLUCON&startDate=202612",
 "snb": "https://data.snb.ch/api/cube/snbgwdzid/data/csv/en?fromDate=2026-12-20",
 "snb m": "https://data.snb.ch/api/cube/zimoma/data/csv/en?fromDate=2026-09",
 "snb lz": "https://data.snb.ch/api/cube/snboffzisa/data/csv/en?fromDate=2026-09",
 "boc": "https://www.bankofcanada.ca/valet/observations/AVG.INTWO,V39079,V122541,CDN.AVG.1Y.AVG/csv?recent=3",
 "boc2": "https://www.bankofcanada.ca/valet/observations/group/TBILL_ALL/csv?recent=2",
 "boc3": "https://www.bankofcanada.ca/valet/lists/groups/json",
 "rba": "https://www.rba.gov.au/statistics/tables/csv/f1-data.csv",
 "rbah": "https://www.rba.gov.au/statistics/tables/csv/f1.1-data.csv",
 "riksbank": "https://api.riksbank.se/swea/v1/Observations/SEDP3MSTIBORDELAYC/2026-12-15/2026-12-31",
 "swestr": "https://api.riksbank.se/swestr/v1/all/SWESTR?fromDate=2026-12-22",
 "riks tb": "https://api.riksbank.se/swea/v1/Observations/SETB3MBENCHC/2026-12-15/2026-12-31",
 "norges": "https://data.norges-bank.no/api/data/SHORT_RATES/B..?format=csv&lastNObservations=1&locale=en",
 "hkma": "https://api.hkma.gov.hk/public/market-data-and-statistical-bulletin/monthly-statistical-bulletin/er-ir/hk-interbank-ir-daily?segment=hibor.fixing&pagesize=2&sortby=end_of_day&sortorder=desc",
 "hkma m": "https://api.hkma.gov.hk/public/market-data-and-statistical-bulletin/monthly-statistical-bulletin/er-ir/hk-interbank-ir-endperiod?segment=hibor.fixing&pagesize=2",
 "bcb": "https://api.bcb.gov.br/dados/serie/bcdata.sgs.1178/dados/ultimos/3?formato=json",
 "shibor": "https://www.chinamoney.com.cn/ags/ms/cm-u-bk-shibor/ShiborHis?lang=en&startDate=2026-12-20&endDate=2026-12-31",
 "mas": "https://eservices.mas.gov.sg/api/action/datastore/search.json?resource_id=9a0bf149-308c-4bd2-832d-76c8e6cb47ed&limit=2&sort=end_of_day%20desc",
 "cnb": "https://www.cnb.cz/en/financial-markets/money-market/pribor/fixing-of-interest-rates-on-interbank-deposits-pribor/year.txt?year=2026",
 "nzl": "https://www.rbnz.govt.nz/-/media/project/sites/rbnz/files/statistics/series/b/b2/hb2-daily.xlsx",
 "dnk": "https://api.statbank.dk/v1/data/DNRENTD/CSV?lang=en&INSTRUMENT=*&LAND=DK&OPGOER=E&Tid=(1)",
 "bdi": "https://infostat.bancaditalia.it/",
 "ust bills": "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/2026/all?type=daily_treasury_bill_rates&field_tdr_date_value=2026&page&_format=csv",
 "nyfed eff": "https://markets.newyorkfed.org/api/rates/all/latest.json",
 "boi": "https://edge.boi.gov.il/FusionEdgeServer/sdmx/v2/data/dataflow/BOI.STATISTICS/TELBOR/1.0?format=csv&lastNObservations=1",
 "oecd": "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_KEI@DF_KEI,4.0/..IR3TIB.PA.....?startPeriod=2026-10&dimensionAtObservation=AllDimensions&format=csvfile",
 "oecd2": "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_FINMARK,4.0/.M.IR3TIB+IRSTCI.PA.....?startPeriod=2026-10&dimensionAtObservation=AllDimensions&format=csvfile",
}


def go(k):
    try:
        r = requests.get(U[k], headers=UA, timeout=40)
        t = r.content[:900] if "xlsx" in U[k] else r.text
        if k == "boc3":
            t = str(re.findall(r'"([A-Za-z_0-9]*(?:CORRA|MMKT|MONEY|TBILL|REPO|OVERNIGHT)[A-Za-z_0-9]*)"', t, re.I)[:30])
        n = len(t)
        s = (str(t[:60]) if isinstance(t, bytes) else (t if n < 1500 else t[:800] + " ..... " + t[-700:]))
        if k.startswith("oecd"):
            s = str(n) + " " + t[:400] + "\n" + " ".join(sorted({x.split(",")[3] for x in t.splitlines()[1:] if x.count(",") > 4}))[:900]
        return "=== %s %s %d\n%s" % (k, r.status_code, n, s)
    except Exception as e:  # noqa: BLE001
        return "=== %s ERR %s" % (k, str(e)[:150])


with ThreadPoolExecutor(12) as ex:
    for x in ex.map(go, U):
        print(x)
s = S.s3()
for p in ("data/warm/boj-full/", "data/warm/banxico/", "data/warm/sec-datasets/derived/nmfp/", "data/warm/te-yields/", "data/warm/snb/", "data/warm/boe/"):
    r = s.list_objects_v2(Bucket=S.BUCKET, Prefix=p, MaxKeys=400)
    c = r.get("Contents", [])
    print("##", p, r["KeyCount"], r.get("IsTruncated"), [x["Key"][len(p):] for x in c][:60 if "nmfp" not in p else 200])
m = S.doc("data/warm/sec-datasets/derived/nmfp/2012-06.json.gz") if True else None
print({k: (v if k in ("by_type", "holdings") else "") for k, v in m.items()})
