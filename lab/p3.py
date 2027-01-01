from common import *
import urllib.request,time,datetime as D
from concurrent.futures import ThreadPoolExecutor
m=js("data/fundamental-census-matrix.json"); T=m["tickers"]; sp=js("data/screen/bars/sp-w.json"); print("in matrix not pack",set(x.replace("-",".") for x in T)-set(sp["names"]),"pack not matrix",set(sp["names"])-set(x.replace("-",".") for x in T)); print("names AAPL",sp["names"]["AAPL"],"bars",str(sp["bars"]["AAPL"])[:400])
g=js("sharadar-bank/sp500.json"); print("sp500 doc",{k:str(v)[:160] for k,v in g.items()}); cur=g.get("current"); print(len(cur), set(x.replace("-",".") for x in cur)^set(x.replace("-",".") for x in T))
print(ls("sharadar-bank/daily/",6),ls("sharadar-bank/m/",20),ls("sharadar-bank/sf1/",5))
def get(u,ua="Mozilla/5.0"):
    r=urllib.request.Request(u,headers={"User-Agent":ua,"Accept-Encoding":"gzip"})
    b=urllib.request.urlopen(r,timeout=30).read(); return gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b
for ua in ("research-client/1.0","equity research reader"):
    try: x=json.loads(get("https://data.sec.gov/submissions/CIK0000773840.json",ua)); print("SEC ok",ua,len(x["filings"]["recent"]["form"]),x["filings"]["recent"].keys())
    except Exception as e: print("SEC",ua,e)
idx=js("data/xbrl-fundamentals-index.json")["tickers"]
cik={}
for t in T:
    i=idx.get(t) or idx.get(t.replace("-",".")) or idx.get(t.replace(".","-"))
    if i: cik[t]=i["cik"]
print("no cik",[t for t in T if t not in cik])
TAGS=("RevenueRemainingPerformanceObligation","ContractWithCustomerLiability","ContractWithCustomerLiabilityCurrent","DeferredRevenueCurrent","UnbilledContractsReceivable","ContractualObligation")
def one(t):
    try: f=js("data/xbrl-raw/CIK%010d.json"%cik[t])["facts"]
    except Exception as e: return t,{"err":str(e)[:60]}
    o={}
    for ns,fs in f.items():
        for k,v in fs.items():
            if k in TAGS[:3] or "acklog" in k or ("rder" in k and "ecorder" not in k and "order" in k.lower() and "stockholder" not in k.lower() and "shareholder" not in k.lower() and "holder" not in k.lower() and "border" not in k.lower()):
                for u,r in v["units"].items():
                    by={}
                    for x in sorted(r,key=lambda x:x.get("filed","")): by[(x.get("start"),x["end"])]=(x["val"],x["filed"],x["form"])
                    o[k+"|"+u]=[[*k2,*v2] for k2,v2 in sorted(by.items(),key=lambda z:z[0][1])][-9:]
    return t,o
with ThreadPoolExecutor(12) as ex: R=dict(ex.map(one,[t for t in T if t in cik]))
json.dump(R,open(OUT+"/rpo.json","w"))
from collections import Counter
print(Counter(k for v in R.values() for k in v).most_common(30))
# Yahoo weekly
def y(t):
    s=t.replace(".","-"); u="https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=-2208988800&period2=%d&interval=1wk&events=split"%(s,time.time())
    for a in range(3):
        try:
            r=json.loads(get(u))["chart"]["result"][0]; q=r["indicators"]["quote"][0]
            return t,{"ts":r["timestamp"],"c":q["close"],"l":q["low"],"s":r.get("events",{}).get("splits"),"tz":r["meta"].get("gmtoffset"),"first":r["meta"].get("firstTradeDate")}
        except Exception as e: err=str(e)[:80]; time.sleep(1+a*2)
    return t,{"err":err}
t0=time.time()
with ThreadPoolExecutor(5) as ex: Y=dict(ex.map(y,T))
print("yahoo",time.time()-t0,"bad",{t:v["err"] for t,v in Y.items() if "err" in v}, "AAPL n",len(Y["AAPL"].get("ts",[])))
json.dump(Y,gzip.open(OUT+"/yahoo.json.gz","wt")); json.dump(sp,gzip.open(OUT+"/spw.json.gz","wt")); json.dump(m,gzip.open(OUT+"/matrix.json.gz","wt")); json.dump(js("data/screen/bars/sp-d.json"),gzip.open(OUT+"/spd.json.gz","wt")); json.dump(cik,open(OUT+"/cik.json","w"))
