from common import *
# banks and listings
ls("data/warm/fmp-bank/profile-bulk/", tail=True, n=5); ls("data/warm/fmp-bank/eod-bulk/", tail=True, n=5); ls("data/warm/fmp-bank/etf-holder-bulk/", tail=True, n=5)
ls("data/warm/fmp/etf-info/", tail=True, n=5); ls("data/warm/fmp/etf-holdings/", tail=True, n=5); ls("data/warm/fmp/batch-mutualfund-quotes/", tail=True, n=5); ls("data/warm/fmp/etf-list/", tail=True, n=5)
ls("sharadar-bank/sfp/d/", tail=True, n=5); ls("asset-performance-bank/", tail=True, n=5); ls("etf-price-bank/"); ls("data/warm/", "/", 300); ls("", "/", 400)
for k in ("data/bofa-heat.json", "data/asset-performance.json", "data/world-data/index.json"): save(k)
import collections
def last(p):
    r = [o for q in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=p) for o in q.get("Contents", [])]; return max(r, key=lambda o: o["LastModified"])["Key"]
t = json.loads(raw("sharadar-bank/tickers.json.gz")); print(type(t), list(t)[:10] if isinstance(t, dict) else t[:2])
put("s3/sh_tickers_head.json", raw("sharadar-bank/tickers.json.gz")[:6000]); put("s3/sh_msfp_head.json", raw("sharadar-bank/m/sfp.json.gz")[:6000])
b = raw(last("data/warm/fmp-bank/profile-bulk/")); print("profile", len(b)); put("s3/profile_head.txt", b[:4000])
r = fmp("company-screener", isFund="true", isEtf="false", country="US", limit=10000); print("screener fund", len(r), r[:2] if isinstance(r, list) else r); put("fmp/screener_fund.json", r)
r = fmp("company-screener", isFund="true", exchange="NYSE,NASDAQ,AMEX", limit=10000); print("screener fund listed", len(r)); put("fmp/screener_fund_listed.json", r)
for n, u in (("mf", "https://www.sec.gov/files/company_tickers_mf.json"), ("co", "https://www.sec.gov/files/company_tickers.json"), ("ex", "https://www.sec.gov/files/company_tickers_exchange.json")):
    try: x = get(u, SEC); print("SEC", n, len(x)); put("web/sec_%s.json" % n, x)
    except Exception as e: print("SEC", n, str(e)[:100])
try: x = get("https://www.sec.gov/data-research/sec-markets-data/mutual-fund-prospectus-riskreturn-summary-data-sets", SEC); print(re.findall(rb'href="([^"]+\.zip)"', x)[:80])
except Exception as e: print("RR", e)
