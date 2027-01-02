from common import *
import re, collections, datetime, multiprocessing as mp
import copp_gate_docs as D
now=datetime.datetime.now(datetime.timezone.utc)
ks=[]
for p in ("data/",):
    for d in s3.get_paginator("list_objects_v2").paginate(Bucket=B,Prefix=p,Delimiter="/"): ks+=[(o["Key"],o["Size"]) for o in d.get("Contents",[]) if o["Key"].endswith(".json") and (now-o["LastModified"]).days<=10 and o["Size"]<40e6]
for p in ("data/ticker-views/","data/signals/","signals/","screener/","portfolio/","equity-research/","intelligence/","decisions/"):
    ks+=[(o["Key"],o["Size"]) for o in s3.list_objects_v2(Bucket=B,Prefix=p,MaxKeys=6).get("Contents",[]) if o["Key"].endswith(".json")]
ks=[k for k in ks if k[0] not in D.DOCS]
F=("verdict","action","side","direction","recommendation","signal","call","stance","rating","lean","read","tier","position","do","trade","what_to_do","bias","decision","setup")
T=("trade_ticket","trade_tickets","recommended_trade","trade_plan","trade","trades","ticket","tickets","trade_idea","trade_ideas")
def walk(x,path,a,d=0):
    if d>9: return
    if isinstance(x,dict):
        t=D.ticker(x)
        for f in F:
            v=x.get(f)
            if isinstance(v,str) and D.BUY.match(v): a[("L",path,f)].append((t,v))
        for f in T:
            if isinstance(x.get(f),(dict,list,str)) and x[f]: a[("T",path,f)].append((t,json.dumps(x[f])[:170]))
        for k,v in x.items(): walk(v,path+"."+(str(k) if len(x)<40 else "*"),a,d+1)
    elif isinstance(x,list):
        for v in x[:1500]: walk(v,path+"[]",a,d+1)
def one(k):
    try: d=json.loads(raw(k[0]))
    except Exception as e: return k[0],None
    a=collections.defaultdict(list); walk(d,"",a); return k[0],{q:(len(v),v[0]) for q,v in a.items()}
with mp.Pool(6) as p:
    for k,a in p.imap_unordered(one,ks,chunksize=8):
        if a: print("#",k," ".join("%s:%s.%s*%d %s"%(*q,n,str(v)[:130]) for q,(n,v) in list(a.items())[:6]))
