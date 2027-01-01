from common import *
import sys,os,re,time,urllib.request
from concurrent.futures import ThreadPoolExecutor
b=js("filing-words-bank/v1/calls.json.gz"); print({k:(type(v).__name__,len(v) if hasattr(v,"__len__") else v,str(v)[:200]) for k,v in b.items()})
try: key=boto3.client("ssm",region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key",WithDecryption=True)["Parameter"]["Value"]
except Exception as e: print("ssm",str(e)[:120]); key=None
T=js("data/fundamental-census-matrix.json")["tickers"]; D_=b["dates"]; print(str(D_.get("CAT"))[:300])
W=re.compile(r"\b(orders?|backlog|bookings?|book-to-bill|order book|awards?)\b",re.I); N=re.compile(r"\d")
size=[0]
def one(t):
    v=D_.get(t) or D_.get(t.replace(".","-")); 
    if not v: return t,None
    L=v.get("list") if isinstance(v,dict) else v
    try:
        x=sorted([y for y in L if isinstance(y,(list,dict))],key=lambda y:str(y.get("date") if isinstance(y,dict) else [z for z in y if isinstance(z,str)][0]))[-1]
        y,q=(x["fiscalYear"],x["quarter"]) if isinstance(x,dict) else [z for z in x if isinstance(z,int)][:2]
        r=urllib.request.Request("https://financialmodelingprep.com/stable/earning-call-transcript?symbol=%s&year=%s&quarter=%s&apikey=%s"%(t,y,q,key),headers={"Accept-Encoding":"gzip"})
        d=urllib.request.urlopen(r,timeout=40).read(); size[0]+=len(d); d=json.loads(gzip.decompress(d) if d[:2]==b"\x1f\x8b" else d)[0]
        s=re.split(r"(?<=[.?!])\s+",d["content"]); hit=[(i,z) for i,z in enumerate(s) if W.search(z) and N.search(z)]
        return t,{"date":d["date"],"y":y,"q":q,"n":len(s),"hit":[(i,z[:420]) for i,z in hit][:40]}
    except Exception as e: return t,{"err":re.sub(r"apikey=\S+","",repr(e))[:150],"x":str(L)[:120]}
if key:
    with ThreadPoolExecutor(5) as ex: R=dict(ex.map(one,T))
    json.dump(R,gzip.open(OUT+"/calls.json.gz","wt")); print("bytes",size[0],"err",[(t,v) for t,v in R.items() if v and "err" in v][:5],"none",[t for t,v in R.items() if not v])
