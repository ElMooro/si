"""months before 1998 of the names still listed, from bars already in the store (chart's daily bars, FMP's stored histories): no outside call"""
import time,json,gzip,sys; sys.path[:0]=["lab"]
from common import *
from concurrent.futures import ThreadPoolExecutor
T0=time.time(); tk=js("sharadar-bank/tickers.json.gz"); C={n:i for i,n in enumerate(tk["columns"])}
N=sorted({r[C["ticker"]] for r in tk["rows"] if r[C["table"]]=="SEP" and (r[C["firstpricedate"]] or "")<"1998-01-10" and r[C["isdelisted"]]=="N" and "Common Stock" in (r[C["category"]] or "")}); print(len(N))
for k in ("data/warm/tv-bars/universe/US__KO.json.gz","data/warm/fmp/historical-price-eod-full/KO.json.gz"):
    try: print(k,shape(js(k))[:900])
    except Exception as e: print(k,repr(e)[:120])
def bars(t):
    out={}
    for src,k in (("tv","data/warm/tv-bars/universe/US__%s.json.gz"),("fmp","data/warm/fmp/historical-price-eod-full/%s.json.gz")):
        try: d=js(k%t)
        except Exception: continue
        b=d.get("bars") if isinstance(d,dict) else None
        if b: r=[(time.strftime("%Y-%m-%d",time.gmtime(x[0]+43200 if x[0]<1e11 else x[0]/1000+43200)),*x[1:6]) for x in b if x[0]<(1.07e9 if x[0]<1e11 else 1.07e12)]
        else:
            q=d.get("rows") or d.get("data") or d.get("historical") if isinstance(d,dict) else d
            if not q: continue
            if isinstance(q[0],dict): r=sorted((x["date"][:10],x.get("open"),x.get("high"),x.get("low"),x.get("close"),x.get("volume")) for x in q if x["date"]<"2004")
            else: print("odd",t,src,str(q[0])[:100]); continue
        out[src]=r
    return t,out
with ThreadPoolExecutor(32) as p: R=dict(p.map(bars,N))
print("read %.0fs"%(time.time()-T0))
for s in("tv","fmp"):
    f=[v[s][0][0] for v in R.values() if v.get(s)]; print(s,len(f),"before 1995:",sum(x<"1995" for x in f),"before 1990:",sum(x<"1990" for x in f))
def months(r):
    o={}
    for d,a,h,l,c,v in r:
        if not c: continue
        m=o.setdefault(d[:7],[d[:7],a or c,h or c,l or c,c,c,0]); m[2]=max(m[2],h or c); m[3]=min(m[3],l or c); m[4]=m[5]=c; m[6]+=v or 0
    return list(o.values())
old={}; 
for t,v in R.items():
    b=min((x for x in v.values() if x),key=lambda r:r[0][0],default=None)
    if b and b[0][0]<"1996": old[t]=months(b)
# held against Sharadar's own split-adjusted months since 1998: the share of names whose month moves agree
gzip.open(OUT+"/old.json.gz","wt").write(json.dumps(old)); print("names",len(old),{t:(v[0][0],len(v)) for t,v in list(old.items())[:8]})
