"""ops 8003 - read-only: official sources for the blank 2-year and other government yields in Khalid's watchlist.

Hong Kong (HKMA Exchange Fund Notes yields, free API), Switzerland (SNB rendoblim), New Zealand (RBNZ B2),
UK (BoE), China (ChinaBond), Singapore (MAS); each source's latest value is shown next to TradingView's.
Also retries the 6 CSI index ids that timed out in ops 7999 through the data proxy.
"""
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
URLS = [
    "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/er-ir/efbn-yield-daily?pagesize=2",
    "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/er-ir/efbn-yield-daily?pagesize=2&sortby=end_of_day&sortorder=desc",
    "https://api.hkma.gov.hk/public/market-data-and-statistics/daily-monetary-statistics/daily-figures-efbn?pagesize=2",
    "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/er-ir/efbn-yield-endperiod?pagesize=2&segment=hk.efn",
    "https://data.snb.ch/api/cube/rendoblim/data/csv/en",
    "https://www.rbnz.govt.nz/-/media/project/sites/rbnz/files/statistics/series/b/b2/hb2-daily.xlsx",
    "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Dec/2026&Dateto=now&SeriesCodes=IUDSNPY,IUDMNPY&CSVF=TN&UsingCodes=Y",
    "https://yield.chinabond.com.cn/cbweb-mn/yc/searchYc?xyzSelect=txy&&workTimes=&&dxbj=0&&qxll=0,&&yqqxN=N&&yqqxK=K&&ycDefIds=2c9081e50a2f9606010a3068cae70001&&wrjxCBFlag=0&&locale=en_US",
    "https://eservices.mas.gov.sg/api/action/datastore/search.json?resource_id=9a0bf149-308c-4bd2-832d-76c8e6cb47ed&limit=2",
]
TV_IDS = ["TVC:HK02Y", "TVC:HK03Y", "TVC:HK10Y", "TVC:HK01MY", "TVC:HK20Y", "TVC:CH02Y", "TVC:NZ02Y", "TVC:GB02Y",
          "TVC:CN02Y", "TVC:SG02Y", "TVC:KR02Y"]
CSI_RETRY = ["SSE:000948", "SSE:930606", "SSE:931479", "SSE:931695", "SSE:H11080", "SSE:H11085"]


def main():
    from ops_report import report
    spec = importlib.util.spec_from_file_location("p7987", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(P)
    with report("ops_8003_more_official_yields_probe") as r:
        tv = P.tv_scan(TV_IDS)
        for t in TV_IDS:
            r.log("TV %s %s" % (t, tv.get(t)))
        for u in URLS:
            try:
                b = P.http(u, timeout=60)
                r.log("OK %s -> %d bytes: %s" % (u[:110], len(b), b[:900]))
            except Exception as e:  # noqa: BLE001
                r.log("ERR %s -> %s %s" % (u[:110], type(e).__name__, str(e)[:120]))
            time.sleep(1)
        for t in CSI_RETRY:
            r.log("csi %s %s" % (t, P.chart_accepts(t)[:2]))
        r.ok("probe ran")


if __name__ == "__main__":
    main()
