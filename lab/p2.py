"""clean monthly bars of every US stock and fund, dumps and recoveries, market values, why names left, fund share counts, other markets"""
import sys,os,time,io,json,bisect
sys.path[:0]=["lab","main/scripts/khalid_ind","main/aws/lambdas/justhodl-where-to-hide/source"]
import numpy as np, common, tape, multiprocessing as mp
from common import *
from concurrent.futures import ThreadPoolExecutor
T0=time.time(); say=lambda *a:print(*a,round(time.time()-T0),flush=True)
def listing(p):
    out=[]
    for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B,Prefix=p): out+=[(o["Key"],o["Size"]) for o in pg.get("Contents") or []]
    return out
# ---- other banks: shapes, and the small ones whole
for p in ("asset-returns-bank/","market-cycle-bank/","world-indices-bank/","crypto-lab-bank/","data/warm/commodity-monitor/","data/warm/etf-bank/ledger/","data/warm/bis-xru/"):
    L=listing(p); print(p,len(L),sum(x[1] for x in L),L[:5])
    if L: print(shape(js(L[0][0]))[:900])
def grab(p,f):
    L=[k for k,_ in listing(p) if k.endswith(".gz") or k.endswith(".json")]
    with ThreadPoolExecutor(16) as ex: d=dict(zip(L,ex.map(raw,L)))
    import gzip; 
    with gzip.open(OUT+"/"+f,"wt") as g: json.dump({k[len(p):]:json.loads(v) for k,v in d.items()},g)
    say(f,len(d))
for p,f in (("asset-returns-bank/","ar.json.gz"),("market-cycle-bank/v1/","mc.json.gz"),("world-indices-bank/","wi.json.gz"),("data/warm/commodity-monitor/","cm.json.gz")):
    try: grab(p,f)
    except Exception as e: print(f,repr(e)[:200])
# ---- fund share counts at month ends
fl={}
for k,_ in listing("data/warm/etf-bank/ledger/"):
    d=js(k); src=d.get("source"); n=0
    for t,f in d["funds"].items():
        rows=[x for x in f.get("rows") or [] if x[0]]
        if len(rows)<2: continue
        last={}
        for x in sorted(rows): last[x[0][:7]]=x
        fl.setdefault(src,{})[t]=[f.get("name"),list(last.values())]; n+=1
    say("ledger",k,n)
json.dump(fl,__import__("gzip").open(OUT+"/flows.json.gz","wt"))
# ---- why names left
a=js("sharadar-bank/actions.json.gz"); print(a.get("columns"),a["rows"][0]); import collections
print(collections.Counter(r[1] for r in a["rows"]).most_common(40))
json.dump([r for r in a["rows"] if r[1] not in("dividend","split","adrratiosplit","tickerchangefrom","spunofffrom")],__import__("gzip").open(OUT+"/left.json.gz","wt"))
# ---- falls of the S&P 500
L=listing("market-cycle-bank/v1/"); print([k for k,_ in L][:12])
import wh_core as W
def rows_of(d):
    r=d.get("rows") if isinstance(d,dict) else d
    return [(x[0],x[1]) for x in r]
spx=None
for k in ("market-cycle-bank/v1/live-SPX.json.gz","market-cycle-bank/v1/SPX.json.gz"):
    try: spx=rows_of(js(k)); break
    except Exception as e: print(k,repr(e)[:150])
if spx is None:
    d=js("fallen-giants-bank/v1/px.json.gz")["^GSPC"]; print("weekly only"); spx=None
if spx:
    spx=sorted(x for x in spx if x[1]); CR=[c for c in W.crises(spx,"1997-01-01") ]; print(len(CR),[(c["name"],c["d"],c["low"],c["fall"],c["back"]) for c in CR])
    CR5=[c for c in W.crises(spx,"1997-01-01",7.0)]; print("7%",len(CR5)); CR=CR5
SD=[d for d,_ in spx]; SC=dict(spx); json.dump({"cr":CR,"spx":spx},open(OUT+"/spx.json","w"))
# ---- cleaning one name's days
def clean(z,fund):
    z={k:v.copy() for k,v in z.items()}; c=z["c"]; n=len(c)
    if n<3: return z,0,0
    r=np.ones(n); r[1:]=c[1:]/c[:-1]; fix=step=0; d=z["d"]; z["sv"]=d/c
    for i in np.nonzero((r>1.8)|(r<1/1.8))[0]:
        i=int(i); q=c[i]/c[i-1]
        if not(q>1.8 or q<1/1.8): continue
        was=max(1.0,float(np.median(d[max(0,i-60):i])))
        if i<n-1 and d[i]<5*was and 0.7<c[i+1]/c[i-1]<1.43:          # one wrong price between two that agree
            for k in "ohlca": z[k][i]=z[k][i-1]
            fix+=1; continue
        if (q>3 or q<1/3) and d[i]<3*max(1.0,float(np.median(d[max(0,i-21):i]))):   # a share count nobody recorded
            for k in "ohlca": z[k][:i]*=q
            z["sv"][:i]/=q; step+=1
    # wrong highs and lows of a day: no more than 60% away from the day's open and close
    hi=np.maximum(z["o"],c)*1.6; lo=np.minimum(z["o"],c)/1.6; z["h"]=np.minimum(z["h"],hi); z["l"]=np.maximum(z["l"],lo)
    return z,fix,step
G={}
def one(t):
    g,z=G["N"][t]; z,fix,step=clean(z,G["fund"]); L=len(z["c"]); m=G["mi"][g:g+L]; f=np.r_[0,np.nonzero(np.diff(m))[0]+1]; e=np.r_[f[1:],L]-1
    bad=tape.faults(z["a"]).astype(float); c=z["c"]; a=z["a"]; sv=z.get("sv",z["d"]/c)
    R={"o":z["o"][f],"h":np.maximum.reduceat(z["h"],f),"l":np.minimum.reduceat(z["l"],f),"c":c[e],"a":a[e],"ao":(z["o"]*a/c)[f],"v":np.add.reduceat(sv,f),"d":np.add.reduceat(z["d"],f),"n":(e-f+1),"z":np.add.reduceat((z["d"]>0).astype(float),f),"b":np.maximum.reduceat(bad,f),"m":m[f]}
    ep=np.full((len(G["ep"]),5),np.nan)
    for j,(p,q,u,s0,s1,s2) in enumerate(G["ep"]):              # places of the top, the low, 63 sessions on; the S&P's own closes there
        if p<g or p>=g+L: continue
        q_=min(q,g+L-1); u_=min(u,g+L-1)
        w=a[p-g:q_-g+1]; ep[j,0]=a[q_-g]/a[p-g]-1; ep[j,1]=w.min()/a[p-g]-1
        if q<g+L: ep[j,2]=a[u_-g]/a[q-g]-1; x=np.nonzero(a[q-g:]>=a[p-g])[0]; ep[j,3]=x[0] if len(x) else 9999
        ep[j,4]=(z["d"][p-g:q_-g+1]>0).mean()
    return t,g,R,ep.astype(np.float32),fix,step
def bank(kind):
    days,N=tape.load(kind=kind,procs=4); say(kind,len(N))
    M=sorted({d[:7] for d in days}); ix={m:i for i,m in enumerate(M)}; G.update(N=N,fund=kind=="sfp",mi=np.array([ix[d[:7]] for d in days]))
    at=lambda d:bisect.bisect_right(days,d)-1; G["ep"]=[]
    for c in CR:
        p,q=at(c["d"]),at(c["low"]); G["ep"].append((p,q,min(q+63,len(days)-1),0,0,0) if p>=0 else (10**9,)*6)
    with mp.get_context("fork").Pool(4) as P: res=P.map(one,sorted(N),chunksize=64)
    cols={k:np.concatenate([r[2][k] for r in res]).astype(np.float32) for k in res[0][2]}
    ep=np.stack([r[3] for r in res]); print(kind,"fixed",sum(r[4] for r in res),"steps",sum(r[5] for r in res))
    b=io.BytesIO(); np.savez_compressed(b,names=np.array([r[0] for r in res]),i0=np.array([G["mi"][r[1]] for r in res]),cnt=np.array([len(r[2]["c"]) for r in res]),months=np.array(M),last=np.array(days[-1]),ep=ep,**cols)
    open(OUT+"/m-%s.npz"%kind,"wb").write(b.getvalue()); s3.put_object(Bucket=B,Key="khalid-base-bank/v1/lab/m-%s.npz"%kind,Body=b.getvalue(),CacheControl="no-store"); say(kind,"MB",len(b.getvalue())/1e6)
    return days
days=bank("sep"); bank("sfp")
# ---- market values at month ends ($ millions)
ends={}
for d in days: ends[d[:7]]=d
def mv(d):
    try: return d,json.loads(raw("sharadar-bank/daily/d/%s/%s.json.gz"%(d[:4],d)))
    except Exception: return d,{}
x=js("sharadar-bank/daily/d/2026/2026-12-31.json.gz"); print("daily",list(x.items())[:2],len(x))
with ThreadPoolExecutor(16) as ex: V=dict(ex.map(mv,ends.values()))
names=sorted({t for v in V.values() for t in v}); ni={t:i for i,t in enumerate(names)}; ms=sorted(ends); A=np.full((len(names),len(ms)),np.nan,np.float32)
for j,m in enumerate(ms):
    for t,v in V[ends[m]].items():
        if v and v[0]: A[ni[t],j]=v[0]
np.savez_compressed(OUT+"/mcap.npz",names=np.array(names),months=np.array(ms),v=A); say("mcap",A.shape,np.isfinite(A).mean())
