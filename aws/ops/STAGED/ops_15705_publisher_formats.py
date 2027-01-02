"""ops 15705 - how four publishers want to be asked (India's MOSPI, Bank of Israel, Peru's central bank, Argentina's series, Pacific CPI).  Read only."""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

import boto3

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from ops_report import report  # noqa: E402

U = {"India cpi": "https://api.mospi.gov.in/api/cpi/getCPIIndex?base_year=2012&series=Current&year=2025&sector_code=3&limit=100&page=1&Format=JSON",
     "India cpi states": "https://api.mospi.gov.in/api/cpi/getCPIIndex?base_year=2012&series=Current&year=2025&sector_code=3&state_code=99&limit=100&page=2&Format=JSON",
     "India cpi 2024": "https://api.mospi.gov.in/api/cpi/getCPIIndex?base_year=2024&series=Current&year=2026&sector_code=3&limit=50&page=1&Format=JSON",
     "India iip": "https://api.mospi.gov.in/api/iip/getIIPMonthly?base_year=2011-12&type=General&year=2025&limit=50&page=1&Format=JSON",
     "India iip 22": "https://api.mospi.gov.in/api/iip/getIIPMonthly?base_year=2022-23&type=General&year=2026&limit=50&page=1&Format=JSON",
     "India wpi": "https://api.mospi.gov.in/api/wpi/getWpiRecords?base_year=2011-12&year=2025&limit=50&page=1&Format=JSON",
     "Peru en": "https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PN01271PM-PN00025MM/json/2026-1/2026-3/ing",
     "Peru en2": "https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PN01271PM/json/2026-1/2026-3/en",
     "Argentina meta": "https://apis.datos.gob.ar/series/api/series/?ids=148.3_INIVELNAL_DICI_M_26,145.3_INGNACUAL_DICI_M_38,145.3_INGNACNAL_DICI_M_15,143.3_NO_PR_2004_A_21,143.3_NO_PR_2004_A_31,74.3_IET_0_M_16,74.3_IIT_0_M_25&limit=2&sort=desc&metadata=simple",
     "Pacific cpi": "https://stats-nsi-stable.pacificdata.org/rest/data/SPC,DF_CPI/all?lastNObservations=1",
     "Malaysia list": "https://api.data.gov.my/data-catalogue?id=interest_rates&limit=2",
     "ISR v1": "https://edge.boi.gov.il/FusionEdgeServer/sdmx/v2/data/dataflow/BOI.STATISTICS/BR/1.0?lastNObservations=1&format=csv",
     "ISR v1 star": "https://edge.boi.gov.il/FusionEdgeServer/sdmx/v2/data/dataflow/BOI.STATISTICS/BR/1.0/*?lastNObservations=1&format=csv"}
FL = "PRI LBM NA BOP FTR MNF ECON_IND MAG BTS_7 EXR DEBT_AGG ZCM PS CONS REV TLB ENR EXS".split()
s3 = boto3.client("s3", region_name="us-east-1")


def get(u, cap=3_000_000, acc="*/*"):
    t = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (compatible; JustHodl personal research; statistics reader)", "Accept": acc}), timeout=45) as h:
            b = h.read(cap)
            return "%s %d bytes %.1fs" % (h.status, len(b), time.time() - t), b.decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return "HTTP %s" % e.code, e.read(600).decode("utf-8", "replace")
    except Exception as e:
        return "%s %s" % (type(e).__name__, str(e)[:100]), ""


with report("15705_publisher_formats") as r:
    r.heading("ops 15705 publisher formats")
    keep = {}
    for k, u in U.items():
        st, b = get(u, acc="application/vnd.sdmx.data+csv;version=1.0.0;labels=both" if "pacific" in u else "*/*")
        r.log("%s: %s" % (k, st))
        r.log("    " + re.sub(r"\s+", " ", b)[:900])
        time.sleep(.7)
    for f in FL:
        st, b = get("https://edge.boi.gov.il/FusionEdgeServer/sdmx/v2/data/dataflow/BOI.STATISTICS/%s/1.0/?lastNObservations=1&format=csv" % f, 6_000_000)
        keep[f] = b
        r.log("%s: %s, %d lines, %s" % (f, st, b.count("\n"), b[:260].replace("\n", " // ")))
        time.sleep(.7)
    s3.put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/boi.json", Body=json.dumps(keep, ensure_ascii=False).encode(), ContentType="application/json", CacheControl="no-store")
    r.ok("done")
