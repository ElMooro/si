import urllib.request, urllib.error, time
def get(u):
    try:
        r=urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"Mozilla/5.0","Accept":"*/*"}),timeout=40); b=r.read(); return r.status,len(b),b[:420].decode("latin-1")
    except urllib.error.HTTPError as e: return e.code,0,e.read()[:200]
    except Exception as e: return type(e).__name__,0,str(e)[:100]
base="https://marketdata.theocc.com/volume-query?reportDate=%s&format=csv&volumeQueryType=O&symbolType=%s&symbol=%s&reportType=%s&accountType=ALL&productKind=%s&porc=BOTH"
for d in ("20261231","20240628","20200318","20170505","20120301","20081010","20000301"):
    print(d,get(base%(d,"U","SPX","D","OSTK" if 0 else "ALL"))); time.sleep(1.5)
print(get(base%("20261201","U","SPX","M","ALL"))); print(get(base%("20261231","O","SPXW","D","ALL")))
for u in ("https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/spxpc.csv","https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/indexpcarchive.csv","https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/indexpc.csv","https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/totalpc.csv","https://cdn.cboe.com/data/us/options/market_statistics/daily/2026-12-31_daily_options","https://cdn.cboe.com/data/us/options/market_statistics/daily/2019-10-08_daily_options","https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/spxpcarchive.csv"):
    print(u[-45:],get(u)); time.sleep(1)
