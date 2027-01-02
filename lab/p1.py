"""daily files -> monthly bars of every US stock and of SPY, kept private; hands back the monthly bank, sealed"""
import sys,os,time,io,json
sys.path[:0]=["lab","main/scripts/khalid_ind","main/scripts/explosive","main/aws/lambdas/justhodl-explosive/source"]
import numpy as np, common, tape
from common import *
T0=time.time()
for p in ("sharadar-bank/","explosive-bank/v1/","khalid-tape-bank/v1/"): print(p,ls(p,40,"/"))
print(ls("sharadar-bank/sep/d/2026/2026-12-2",20)); print(ls("sharadar-bank/daily/d/2026/2026-12-3",5))
tk=js("sharadar-bank/tickers.json.gz"); print(tk["columns"],len(tk["rows"])); json.dump(tk,open(OUT+"/tickers.json","w"))
C={n:i for i,n in enumerate(tk["columns"])}
print([r for r in tk["rows"] if r[C["ticker"]]=="ESOA"])
x=js("sharadar-bank/sf1/t/ESOA.json.gz"); print("SF1",shape(x)[:1500]); json.dump(x,open(OUT+"/esoa_sf1.json","w"))
def months(kind):
    days,N=tape.load(kind=kind,procs=4); print(kind,"names",len(N),"days",len(days),round(time.time()-T0),flush=True)
    M=sorted({d[:7] for d in days}); mi=np.array([M.index(d[:7]) for d in days]); cols={k:[] for k in "ohlcavnmxyb"}; names=[];i0=[];n=[]
    keep={"SPY"} if kind=="sfp" else None
    daily={}
    for t in sorted(N):
        if keep and t not in keep: continue
        g,z=N[t]; L=len(z["c"]); m=mi[g:g+L]; f=np.r_[0,np.nonzero(np.diff(m))[0]+1]; e=np.r_[f[1:],L]-1
        bad=tape.faults(z["a"]); r=np.ones(L); r[1:]=z["c"][1:]/z["c"][:-1]
        cols["o"].append(z["o"][f]); cols["h"].append(np.maximum.reduceat(z["h"],f)); cols["l"].append(np.minimum.reduceat(z["l"],f)); cols["c"].append(z["c"][e]); cols["a"].append(z["a"][e])
        cols["v"].append(np.add.reduceat(z["d"]/z["c"],f)); cols["n"].append(e-f+1); cols["m"].append(m[f]); cols["x"].append(np.maximum.reduceat(r,f)); cols["y"].append(np.minimum.reduceat(r,f)); cols["b"].append(np.maximum.reduceat(bad.astype(float),f))
        cols.setdefault("d",[]).append(np.add.reduceat(z["d"],f)); cols.setdefault("z",[]).append(np.add.reduceat((z["d"]>0).astype(float),f))
        names.append(t); i0.append(int(m[0])); n.append(len(f))
        if t in("ESOA","SPY","MNST","NVDA"): daily[t]=dict(i0=g,**{k:z[k] for k in "ohlcad"})
    out={k:np.concatenate(v).astype(np.float32) for k,v in cols.items()}; out.update(names=np.array(names),i0=np.array(i0),cnt=np.array(n),months=np.array(M),last=np.array(days[-1]))
    b=io.BytesIO(); np.savez_compressed(b,**out); open(OUT+"/m-%s.npz"%kind,"wb").write(b.getvalue()); print(kind,"rows",len(out["c"]),"MB",len(b.getvalue())/1e6,round(time.time()-T0),flush=True)
    b=io.BytesIO(); np.savez_compressed(b,days=np.array(days),**{t+"_"+k:np.asarray(v) for t,x in daily.items() for k,v in x.items()}); open(OUT+"/d-%s.npz"%kind,"wb").write(b.getvalue())
months("sep"); months("sfp")
