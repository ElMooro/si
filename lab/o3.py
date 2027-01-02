from common import *
import urllib.request, urllib.error, time, datetime as dt, csv, io
from concurrent.futures import ThreadPoolExecutor
def get(u,n=3):
    for i in range(n):
        try: return urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"Mozilla/5.0"}),timeout=40).read()
        except urllib.error.HTTPError as e:
            if e.code in (403,404): return None
        except Exception: time.sleep(2)
    return None
B0="https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/"
for f in ("spxpc","indexpcarchive","indexpc"):
    b=get(B0+f+".csv").decode("latin-1"); open(OUT+"/%s.csv"%f,"w").write(b); L=b.splitlines(); print("##",f,len(L)); print("\n".join(L[1:5])); print("\n".join(L[-2:]))
d=json.loads(get("https://cdn.cboe.com/data/us/options/market_statistics/daily/2026-12-31_daily_options")); print(list(d)); print(json.dumps({k:v for k,v in d.items() if "SPX" in k or "INDEX" in k.upper()})[:1500])
days=[]; x=dt.date(2019,10,7)
while x<=dt.date(2026,12,31):
    if x.weekday()<5: days.append(x.isoformat())
    x+=dt.timedelta(1)
def one(z):
    b=get("https://cdn.cboe.com/data/us/options/market_statistics/daily/%s_daily_options"%z)
    if not b: return z,None
    try: j=json.loads(b)
    except Exception: return z,None
    return z,{k:v for k,v in j.items() if k!="ratios" and ("SPX" in k.upper() or "INDEX" in k.upper() or k=="SUM OF ALL PRODUCTS")}
t=time.time()
with ThreadPoolExecutor(5) as ex: got=dict(ex.map(one,days))
json.dump(got,open(OUT+"/daily.json","w")); print(len(days),sum(v is not None for v in got.values()),round(time.time()-t),[k for k,v in got.items() if v is None][:30])
print(ls("bogus/",1)); b=js("asset-returns-bank/%5EGSPC.json.gz"); json.dump(b.get("px") or b["rows"],open(OUT+"/spx.json","w"))
