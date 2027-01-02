import sys,time; sys.path[:0]=["lab"]
from common import *
from concurrent.futures import ThreadPoolExecutor
d=js("data/khalid-bases.json"); R=[dict(zip(d["cols"],r)) for r in d["rows"]]
T=[x for x in R if x["st"] in("held","testing","breakout") and x["k"] in("stock","etf")]
def one(x):
    o={}
    for n,k in(("tv","data/warm/tv-bars/universe/US__%s.json.gz"),("full","data/warm/polygon-full/eod/%s.json.gz"),("eod","data/warm/us-equities-daily/%s.json.gz")):
        try: q=js(k%x["t"]); b=q.get("bars") or q.get("rows") or q.get("results"); b=b[-1]; 
        except Exception: continue
        if isinstance(b,dict): o[n]=(str(b.get("date") or b.get("t"))[:13],b.get("close") or b.get("c"))
        else: o[n]=(time.strftime("%m-%d",time.gmtime(b[0]/(1000 if b[0]>1e11 else 1)+21600)) if not isinstance(b[0],str) else b[0][5:10],b[4])
    return x["t"],x["px"],o
with ThreadPoolExecutor(16) as p:
    for a in p.map(one,T): print(a)
