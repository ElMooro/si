#!/usr/bin/env python3
"""ops 18001 - which publisher addresses answer a plain request, and what they look like (read-only, nothing stored)."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)", "Accept": "*/*"}
U = """
bea_m https://apps.bea.gov/national/Release/TXT/NipaDataM.txt
bea_q https://apps.bea.gov/national/Release/TXT/NipaDataQ.txt
bea_a https://apps.bea.gov/national/Release/TXT/NipaDataA.txt
bea_reg https://apps.bea.gov/national/Release/TXT/SeriesRegister.txt
bls_cu https://download.bls.gov/pub/time.series/cu/cu.data.1.AllItems
bls_ln https://download.bls.gov/pub/time.series/ln/ln.data.1.AllData
nfci https://www.chicagofed.org/-/media/publications/nfci/nfci-data-series-csv.csv
nfci2 https://api.data.chicagofed.org/NFCI/nfci-data-series-csv.csv
cfnai https://api.data.chicagofed.org/CFNAI/cfnai-data-series-csv.csv
nfcipage https://www.chicagofed.org/research/data/nfci/current-data
pmms https://www.freddiemac.com/pmms/docs/PMMS_history.csv
pmmsx https://www.freddiemac.com/pmms/docs/historicalweeklydata.xlsx
claims https://oui.doleta.gov/unemploy/claims.asp
claims2 https://oui.doleta.gov/unemploy/wkclaims/report.asp
mbos https://www.philadelphiafed.org/-/media/FRBP/Assets/Surveys-And-Data/MBOS/Historical-Data/Data-Series/bos_history.csv?sc_lang=en
empire https://www.newyorkfed.org/medialibrary/media/survey/empire/data/esms_seasonallyadjusted_allseries.csv
tmos https://www.dallasfed.org/~/media/Documents/research/surveys/tmos/documents/index_sa.xls
wei https://www.dallasfed.org/-/media/documents/research/wei/weekly-economic-index.xlsx
kcfsi https://www.kansascityfed.org/data-and-trends/kansas-city-financial-stress-index/
clevexp https://www.clevelandfed.org/indicators-and-data/inflation-expectations
sca http://www.sca.isr.umich.edu/files/tbmics.csv
sca2 http://www.sca.isr.umich.edu/files/tbmpx1px5.csv
epu https://www.policyuncertainty.com/media/All_Daily_Policy_Data.csv
gepu https://www.policyuncertainty.com/media/Global_Policy_Uncertainty_Data.xlsx
kimw https://www.federalreserve.gov/data/yield-curve-tables/feds200533.csv
gsw https://www.federalreserve.gov/data/yield-curve-tables/feds200628.csv
gswt https://www.federalreserve.gov/data/yield-curve-tables/feds200805.csv
nber https://data.nber.org/data/cycles/business_cycle_dates.json
bts https://data.bts.gov/resource/bw6n-ddqk.csv?$limit=5
bts2 https://data.bts.gov/resource/crem-w557.csv?$limit=5
hqm https://home.treasury.gov/data/treasury-coupon-issues-and-corporate-bond-yield-curve/corporate-bond-yield-curve
realtor https://econdata.s3-us-west-2.amazonaws.com/Reports/Core/RDC_Inventory_Core_Metrics_Country_History.csv
gdpnow https://www.atlantafed.org/-/media/documents/cqer/researchcq/gdpnow/GDPTrackingModelDataAndForecasts.xlsx
oecd_fin https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_FINMARK,4.0/USA.M.IRLT.PA.....?format=csvfile&startPeriod=2026-01
oecd_cli https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_CLI,4.1/USA.M......?format=csvfile&startPeriod=2026-01
ecb https://data-api.ecb.europa.eu/service/data/FM/D.U2.EUR.4F.KR.DFR.LEV?format=csvdata&lastNObservations=3
ecb_ilm https://data-api.ecb.europa.eu/service/data/ILM/W.U2.C.T000000.Z5.Z01?format=csvdata&lastNObservations=3
bis_eer https://stats.bis.org/api/v1/data/WS_EER/M.R.B.US/all?lastNObservations=3&format=csv
bis_tc https://stats.bis.org/api/v1/data/WS_TC/Q.CN.P.A.M.770.A/all?lastNObservations=3&format=csv
boe https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Dec/2026&Dateto=now&SeriesCodes=IUDSOIA&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N
boj https://www.stat-search.boj.or.jp/ssi/mtshtml/bs01_m_1_en.html
eia https://www.eia.gov/dnav/pet/hist_xls/RWTCd.xls
fhfa https://www.fhfa.gov/hpi/download/monthly/hpi_master.csv
census_rs https://www.census.gov/econ_getzippedfile/?programCode=MARTS
ustbill https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/2026/all?type=daily_treasury_bill_rates&field_tdr_date_value=2026&page&_format=csv
frb_h15 https://www.federalreserve.gov/datadownload/Output.aspx?rel=H15&filetype=zip
frb_h41 https://www.federalreserve.gov/datadownload/Output.aspx?rel=H41&filetype=zip
imfpcps https://www.imf.org/external/datamapper/api/v1/indicators
phil_rt https://www.philadelphiafed.org/surveys-and-data/real-time-data-research/real-time-data-set-full-time-series-history
""".strip().splitlines()


def one(line):
    k, u = line.split(" ", 1)
    t0 = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=50) as r:
            b = r.read(300000)
            n = r.headers.get("Content-Length")
            return k, "%s %s bytes, modified %s, %.1fs" % (r.status, n or ">=%d" % len(b), r.headers.get("Last-Modified"), time.time() - t0), b
    except Exception as e:  # noqa: BLE001
        return k, "%s %s" % (type(e).__name__, str(e)[:120]), b""


def main():
    from ops_report import report
    with report("ops_18001_publisher_probe") as r:
        r.section("answers")
        with ThreadPoolExecutor(12) as ex:
            for k, s, b in ex.map(one, U):
                r.log("**%s** %s" % (k, s))
                if b[:2] in (b"PK", b"\xd0\xcf"):
                    continue
                t = b.decode("utf-8", "replace")
                if "<html" in t[:3000].lower() or "<!doctype" in t[:300].lower():
                    links = sorted(set(re.findall(r'(?:href|action|src)="([^"]+\.(?:csv|xlsx?|zip|json|txt|asp)[^"]*)"', t, re.I)))
                    r.lines.append("    links: " + " ; ".join(links)[:1500])
                else:
                    r.lines.append("    " + t[:420].replace("\n", " / ").replace("\r", ""))


if __name__ == "__main__":
    main()
