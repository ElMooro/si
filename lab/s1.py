"""live documents: every row that reads like a buy of a named stock or fund"""
from common import *
import re, collections, time, datetime
from concurrent.futures import ThreadPoolExecutor
now=datetime.datetime.now(datetime.timezone.utc)
ks=[]
pg=s3.get_paginator("list_objects_v2")
for d in pg.paginate(Bucket=B,Prefix="data/",Delimiter="/"):
    ks+=[(o["Key"],o["Size"],o["LastModified"]) for o in d.get("Contents",[])]
    subs=[x["Prefix"] for x in d.get("CommonPrefixes",[])]
    SUB=globals().setdefault("SUB",[]); SUB+=subs
skip=("data/warm/","data/backups/","data/evidence/","data/library/","data/search-lib/","data/desktop/","data/etf-holdings/","data/history/")
def sub(p):
    r=s3.list_objects_v2(Bucket=B,Prefix=p,Delimiter="/",MaxKeys=60)
    return [(o["Key"],o["Size"],o["LastModified"]) for o in r.get("Contents",[])], [x["Prefix"] for x in r.get("CommonPrefixes",[])]
subs2=[]
with ThreadPoolExecutor(32) as ex:
    for (p,(a,b)) in zip([x for x in SUB if x not in skip], ex.map(sub,[x for x in SUB if x not in skip])):
        ks+=a; subs2+=b
ks=[k for k in ks if k[0].endswith(".json")]
json.dump([(k,s,str(m)[:16]) for k,s,m in ks],open(OUT+"/keys.json","w")); json.dump([SUB,subs2],open(OUT+"/subs.json","w"))
fresh=[k for k in ks if (now-k[2]).days<=21 and k[1]<40e6]
print("docs",len(ks),"fresh",len(fresh),"MB",sum(k[1] for k in fresh)/1e6)
V=re.compile(r"\b(buy|buys|buying|accumulate|overweight|go long|long|enter|add|ready|favou?r|top pick|actionable|armed|fire|trigger|own|bullish|best)\b",re.I)
K=re.compile(r"(buy|pick|long|ready|top|best|favor|idea|candidate|setup|opportun|enter|action|armed|lean)",re.I)
T=re.compile(r"^[A-Z]{1,5}([.-][A-Z]{1,2})?$")
TK=("ticker","symbol","t","sym","tk","asset","id","name")
def walk(x,path,acc,depth=0):
    if depth>9: return
    if isinstance(x,dict):
        tk=next((x[k] for k in TK if isinstance(x.get(k),str) and T.match(x[k])),None)
        if tk:
            acc["rows"][path]+=1
            for k,v in x.items():
                if isinstance(v,str) and len(v)<60 and V.search(v): acc["vals"][(path,k,v[:50])]+=1
                elif isinstance(v,(bool,)) and K.search(k): acc["vals"][(path,k,str(v))]+=1
        keyt=[k for k in list(x)[:40] if T.match(str(k))]
        many=len(x)>8 and len(keyt)>0.7*min(len(x),40)
        if many: acc["keyed"][path]+=len(x)
        for k,v in x.items(): walk(v,path+(".*" if many else "."+str(k)),acc,depth+1)
    elif isinstance(x,list):
        if x and all(isinstance(q,str) and T.match(q) for q in x[:12]): acc["lists"][path]+=len(x)
        for v in x[:3000]: walk(v,path+"[]",acc,depth+1)
def one(k):
    try: d=json.loads(raw(k[0]))
    except Exception as e: return k[0],{"err":type(e).__name__}
    acc={n:collections.Counter() for n in ("rows","vals","keyed","lists")}
    try: walk(d,"",acc)
    except RecursionError: pass
    return k[0],{"size":k[1],"mod":str(k[2])[:16],"engine":(d.get("engine") or d.get("source_engine") or "") if isinstance(d,dict) and isinstance(d.get("engine"),str) else "", "rows":acc["rows"].most_common(40),"keyed":acc["keyed"].most_common(10),"lists":[l for l in acc["lists"].most_common(40) if K.search(l[0])],"vals":[[*a,n] for a,n in acc["vals"].most_common(150)]}
t0=time.time(); res={}
import multiprocessing as mp
with mp.Pool(8) as p:
    for k,r in p.imap_unordered(one,sorted(fresh,key=lambda k:-k[1]),chunksize=4): res[k]=r
json.dump(res,open(OUT+"/survey.json","w"))
print("seconds",time.time()-t0,"with rows",sum(1 for r in res.values() if r.get("rows") or r.get("keyed")),"with vals",sum(1 for r in res.values() if r.get("vals")))
