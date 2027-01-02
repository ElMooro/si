"""months before 1998 of the names still listed today (Yahoo's monthly bars, free): the only way to hold the setup against the 1998 crisis"""
import sys,time,json,gzip; sys.path[:0]=["lab"]
import urllib.request, urllib.error
from common import *
from concurrent.futures import ThreadPoolExecutor
T0=time.time(); tk=js("sharadar-bank/tickers.json.gz"); C={n:i for i,n in enumerate(tk["columns"])}
N=sorted({r[C["ticker"]] for r in tk["rows"] if r[C["table"]]=="SEP" and (r[C["firstpricedate"]] or "")<"1998-01-10" and r[C["isdelisted"]]=="N" and "Common Stock" in (r[C["category"]] or "")}); print(len(N))
UA={"User-Agent":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36"}
def one(t):
    u="https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=0&period2=1104537600&interval=1mo&events=split"%t.replace(".","-")
    for k in range(4):
        try:
            r=json.loads(urllib.request.urlopen(urllib.request.Request(u,headers=UA),timeout=25).read())["chart"]["result"][0]; q=r["indicators"]["quote"][0]; a=r["indicators"]["adjclose"][0]["adjclose"]
            return t,[[time.strftime("%Y-%m",time.gmtime(s+43200))]+[None if x is None else float("%.6g"%x) for x in (q["open"][i],q["high"][i],q["low"][i],q["close"][i],a[i],q["volume"][i])] for i,s in enumerate(r["timestamp"])]
        except urllib.error.HTTPError as e:
            if e.code in(404,400): return t,None
            time.sleep(4*(k+1))
        except Exception as e: time.sleep(2)
    return t,None
with ThreadPoolExecutor(6) as p: R=dict(p.map(one,N))
ok={t:v for t,v in R.items() if v}; print(len(ok),"answered",round(time.time()-T0)); gzip.open(OUT+"/old.json.gz","wt").write(json.dumps(ok)); print({t:v[0][0] for t,v in list(ok.items())[:10]})
