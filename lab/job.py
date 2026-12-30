import sys, os, json, gzip, re, urllib.request, urllib.parse, io, zipfile, csv, time
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, "aws/shared")
import boto3
from botocore.config import Config
OUT = sys.argv[1]; B = "justhodl-dashboard-live"
s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48))
def raw(k):
    try: b = s3.get_object(Bucket=B, Key=k)["Body"].read()
    except Exception as e: print("MISSING", k, str(e)[:90]); return None
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
def save(k):
    b = raw(k)
    if b is None: return
    p = os.path.join(OUT, "s3", k.replace("/", "__")); os.makedirs(os.path.dirname(p), exist_ok=True)
    open(p, "wb").write(b); print("saved", k, len(b))
def ls(p, delim=None, n=60):
    kw = {"Bucket": B, "Prefix": p, "MaxKeys": 1000}
    if delim: kw["Delimiter"] = delim
    r = s3.list_objects_v2(**kw)
    print("LS", p, "trunc" if r.get("IsTruncated") else "", [x["Prefix"] for x in r.get("CommonPrefixes", [])][:n], [(o["Key"][len(p):], o["Size"]) for o in r.get("Contents", [])][:n])
KEYS = """data/etf-universe/funds.json data/etf-holdings/funds.json data/etf-holdings/stocks.json data/etf-holdings/f/XCCC.json data/etf-holdings/f/HYG.json data/etf-holdings/f/JNK.json
data/warm/etf-universe/holdings/XCCC.json.gz data/warm/etf-universe/holdings/HYG.json.gz data/warm/etf-universe/holdings/SPHY.json.gz data/warm/etf-universe/profiles.json.gz
data/warm/etf-bank/holdings/HYG.json.gz data/fund-owners/funds.json data/fund-owners.json data/sec-fund-holdings.json data/cef-discount.json
data/theme-heat.json data/theme-heat/lookup.json data/theme-heat/etfs.json data/opportunity-finder.json data/opportunity-finder/signals.json data/best-trades.json data/combined-score.json data/regime-board.json data/asset-picker.json
data/buy-check/screener.json data/risk-reward.json data/stock-order.json data/etf-universe/f/XCCC.json data/etf-holdings/s/NVDA.json data/etf-holdings.json data/etf-universe.json data/warm/sec-datasets/manifest.json
data/investor-styles.json data/decision-desk.json data/tool-verdicts.json data/data-providers.json data/etf-issuers.json data/warm/etf-issuers/manifest.json data/warm/etf-bank/manifest.json data/massive-standin.json""".split()
with ThreadPoolExecutor(12) as ex: list(ex.map(save, KEYS))
ls("sec-datasets/raw/", "/"); ls("sec-datasets/raw/nport/"); ls("sec-datasets/raw/ncen/"); ls("sec-datasets/raw/bdc/"); ls("data/warm/fmp-bank/", "/", 200); ls("data/warm/fmp/", "/", 200); ls("sharadar-bank/", "/"); ls("sharadar-bank/m/"); ls("sharadar-bank/sfp/", "/")
from managed_secret import managed_secret
K = managed_secret(("FMP_KEY",), ("/justhodl/fmp/api-key",))
def fmp(path, **q):
    q["apikey"] = K
    try:
        with urllib.request.urlopen("https://financialmodelingprep.com/stable/" + path + "?" + urllib.parse.urlencode(q), timeout=40) as r: d = json.loads(r.read())
    except Exception as e: d = {"_err": re.sub("apikey=[^&\\s]+", "", str(e))[:200]}
    n = path.replace("/", "_") + "_" + str(q.get("symbol") or q.get("query") or q.get("name") or "x")
    os.makedirs(OUT + "/fmp", exist_ok=True); json.dump(d, open(OUT + "/fmp/%s.json" % n, "w"))
    print("FMP", n, len(d) if isinstance(d, list) else d, json.dumps(d[0])[:900] if isinstance(d, list) and d else "")
for s in ("XCCC", "PHK", "HYG", "PDI", "CCC", "CCCS", "SPY"): fmp("profile", symbol=s)
for s in ("XCCC", "HYG", "PHK", "EWJ"): fmp("etf/info", symbol=s)
for s in ("XCCC", "EWJ", "PHK"): fmp("etf/country-weightings", symbol=s)
for s in ("EWJ", "PHK"): fmp("etf/sector-weightings", symbol=s)
fmp("etf/holdings", symbol="PHK"); fmp("etf/holdings", symbol="XCCC"); fmp("search-name", query="CCC"); fmp("search-symbol", query="CCC")
for s in ("XPHKX", "XPDIX", "PHK", "XCCC"): fmp("historical-price-eod/light", symbol=s)
fmp("historical-price-eod/dividend-adjusted", symbol="PHK"); fmp("dividends", symbol="PHK"); fmp("quote", symbol="XPHKX")
def web(name, url, hdr=None, data=None):
    try:
        rq = urllib.request.Request(url, headers=hdr or {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"}, data=data)
        with urllib.request.urlopen(rq, timeout=40) as r: b = r.read(); print("WEB", name, r.status, r.headers.get("Content-Type"), len(b))
        os.makedirs(OUT + "/web", exist_ok=True); open(OUT + "/web/" + name, "wb").write(b[:12_000_000])
    except Exception as e: print("WEB", name, str(e)[:200])
web("yahoo_xphkx.json", "https://query1.finance.yahoo.com/v8/finance/chart/XPHKX?period1=0&period2=1798700000&interval=1mo")
for pid, n in (("239565", "hyg"),):
    for comp in ("holdings", "exposureBreakdowns", "keyFundFacts", "all", "portfolioCharacteristics", "creditRatings"):
        web("ishares_%s_%s.json" % (n, comp), "https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v2/get-product-data?appType=PRODUCT_PAGE&appSubType=ISHARES&targetSite=us-ishares&locale=en_US&portfolioId=%s&userType=individual&component=%s" % (pid, comp))
web("ishares_screener.json", "https://www.ishares.com/us/product-screener/product-screener-v3.1.jsn?dcrPath=/templatedata/config/product-screener-v3/data/en/us-ishares/ishares-product-screener-backend-config&siteEntryPassthrough=true")
web("bondbloxx_xccc.html", "https://bondbloxxetf.com/bondbloxx-ccc-rated-usd-high-yield-corporate-bond-etf/")
