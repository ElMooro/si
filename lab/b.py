from common import *
# iShares rating splits + FMP holdings of rated funds
scr = json.loads(get("https://www.ishares.com/us/product-screener/product-screener-v3.1.jsn?dcrPath=/templatedata/config/product-screener-v3/data/en/us-ishares/ishares-product-screener-backend-config&siteEntryPassthrough=true"))
put("web/ishares_screener.json", scr)
fi = [(k, v["localExchangeTicker"], v["fundName"]) for k, v in scr.items() if v.get("aladdinAssetClass") == "Fixed Income"]
print("ishares fixed income", len(fi))
def one(x):
    pid, t, n = x
    try:
        d = json.loads(get("https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v2/get-product-data?appType=PRODUCT_PAGE&appSubType=ISHARES&targetSite=us-ishares&locale=en_US&portfolioId=%s&userType=individual&component=exposureBreakdowns" % pid))
        c = d["componentsByNameMap"]["exposureBreakdowns"]["containersByNameMap"]
        o = {}
        for k, v in c.items():
            dp = v["dataPointsByNameMap"]; o[k] = {a: b.get("value") for a, b in dp.items()}
        return t, n, o
    except Exception as e: return t, n, str(e)[:100]
t0 = time.time()
with ThreadPoolExecutor(6) as ex: R = list(ex.map(one, fi))
print("ishares", round(time.time() - t0), sum(isinstance(r[2], dict) and "rating" in r[2] for r in R)); put("web/ishares_ratings.json", R)
rated = "XCCC XB XBB XHYC XHYD XHYE XHYF XHYH XHYI XHYT HYG JNK USHY SJNK SPHY HYLB HYDB ANGL FALN BKLN SRLN SHYG PHB HYGH HYS BBB LQDB HYBB HYBL HYFI HYGV BSJR BSJS IBHF IBHG FLHY GHYB HYLS".split()
def h(t): return t, fmp("etf/holdings", symbol=t)
with ThreadPoolExecutor(8) as ex: H = dict(ex.map(h, rated))
for t, v in H.items(): print(t, len(v), v[0].get("updatedAt") if isinstance(v, list) and v else v)
put("fmp/rated_holdings.json", H)
