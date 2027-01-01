from common import *
from concurrent.futures import ThreadPoolExecutor as X
mx=js("data/fundamental-census-matrix.json"); T=mx["tickers"]; C=mx["cols"]
def one(t):
    try: return t,js("data/stock-compare/t/%s.json"%t)
    except Exception as e: return t,{}
with X(24) as ex: R=dict(ex.map(one,T))
for t in ("FIX","SNDK"): print(t,json.dumps(R[t].get("metrics")), {k:C[k][T.index(t)] for k in C if "revenue" in k or "eps" in k or "fcf" in k})
print(shape(R["FIX"])[:3000])
def cmp(a,b,name):
    g=[]
    for j,t in enumerate(T):
        m=(R[t].get("metrics") or {}); x=m.get(a); y=C[b][j]
        if x is not None and y is not None: g.append((round(x-y,1),t,round(x,1),round(y,1)))
    g.sort(); print(name,len(g),"median",g[len(g)//2][0],"over 15:",sum(abs(q[0])>15 for q in g)); print(g[:14]); print(g[-14:])
cmp("rev_ttm_yoy","revenue_yoy_pct","sales"); 
print([ (t,C["eps_ttm"][j],C["eps_yoy_pct"][j],(R[t].get("metrics") or {}).get("eps_ttm"),(R[t].get("metrics") or {}).get("eps_q_yoy")) for j,t in enumerate(T) if (C["eps_yoy_pct"][j] or 0)<-100][:40])
