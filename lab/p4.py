"""as-of sales and share counts of every US company at each month end, from the filings as first reported (the day each was filed)"""
import sys,time,json,io; sys.path[:0]=["lab"]
import numpy as np, multiprocessing as mp
from common import *
T0=time.time()
M=["%d-%02d"%(y,m) for y in range(1997,2027) for m in range(1,13)][11:]
import calendar; END=[m+"-%02d"%calendar.monthrange(int(m[:4]),int(m[5:]))[1] for m in M]
def days(a,b): 
    from datetime import date; return (date.fromisoformat(b)-date.fromisoformat(a)).days
def one(t):
    try: d=json.loads(raw("sharadar-bank/sf1/t/%s.json.gz"%t.replace("/","_")))
    except Exception: return t,None
    Q=sorted((v.get("datekey") or "9",k,v.get("revenue"),v.get("sharesbas"),v.get("netinc"),v.get("reportperiod") or k,v.get("sharefactor") or 1) for k,v in (d.get("quarters") or {}).items())
    Y=sorted((v.get("datekey") or "9",k,v.get("revenue"),v.get("sharesbas"),v.get("netinc"),v.get("reportperiod") or k,v.get("sharefactor") or 1) for k,v in (d.get("years") or {}).items())
    o=np.full((4,len(M)),np.nan,np.float32)
    for j,e in enumerate(END):
        q={x[1]:x for x in Q if x[0]<=e}; y={x[1]:x for x in Y if x[0]<=e}
        ks=sorted(q)
        if len(ks)>=8 and days(ks[-1],e)<200 and 600<days(ks[-8],ks[-1])<680:
            a=[q[k][2] for k in ks[-4:]]; b=[q[k][2] for k in ks[-8:-4]]
            if None not in a and None not in b and sum(b)>0: o[0,j]=sum(a)/sum(b)-1; o[1,j]=sum(a)
            n=[q[k][4] for k in ks[-4:]]
            if None not in n: o[2,j]=sum(n)
        else:
            ks=sorted(y)
            if len(ks)>=2 and days(ks[-1],e)<500 and 330<days(ks[-2],ks[-1])<400 and y[ks[-1]][2] is not None and (y[ks[-2]][2] or 0)>0: o[0,j]=y[ks[-1]][2]/y[ks[-2]][2]-1; o[1,j]=y[ks[-1]][2]; o[2,j]=y[ks[-1]][4] if y[ks[-1]][4] is not None else np.nan
    return t,o
if __name__=="__main__":
    tk=js("sharadar-bank/tickers.json.gz"); C={n:i for i,n in enumerate(tk["columns"])}; N=sorted({r[C["ticker"]] for r in tk["rows"] if r[C["table"]]=="SEP" and "Common Stock" in (r[C["category"]] or "")}); print(len(N)); x=js("sharadar-bank/sf1/t/ESOA.json.gz"); print({k:(list(v)[:3] if isinstance(v,dict) else v) for k,v in x.items()})
    with mp.Pool(24) as p: res=p.map(one,N,chunksize=32)
    res=[r for r in res if r[1] is not None]; A=np.stack([r[1] for r in res]); print(len(res),np.isfinite(A[:,0]).sum(),round(time.time()-T0))
    b=io.BytesIO(); np.savez_compressed(b,names=np.array([r[0] for r in res]),months=np.array(M),v=A[:,:3]); open(OUT+"/sales.npz","wb").write(b.getvalue()); print(len(b.getvalue())/1e6)
