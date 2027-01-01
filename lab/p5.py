from common import *
d=js("data/sp500.json")
for k in ("growth","balance","quality","forward","yield"): print(k,{a:(v.get("agg"),v.get("median"),v.get("unit")) if isinstance(v,dict) else v for a,v in d[k].items()})
print(d["member_fields"])
m=js("data/fundamental-census-matrix.json"); print([k for k in m["metrics"] if k not in m["cols"]], m["metrics"][-30:])
i=m["tickers"].index("NKE"); print({k:m["cols"][k][i] for k in m["metrics"][-34:]})
so=js("data/stock-order.json")["caps_musd"]; r=js("data/warm/sec-ratios/latest.json.gz")["tickers"]
import statistics as S
rows=[]
for j,t in enumerate(m["tickers"]):
    c=so.get(t) or so.get(t.replace("-",".")); q=r.get(t) or r.get(t.replace("-",".")) or {}
    g=lambda k:m["cols"][k][j]
    pe=c*1e6/g("net_income_ttm") if c and (g("net_income_ttm") or 0)>0 else None; ps=c*1e6/g("revenue_ttm") if c and g("revenue_ttm") else None
    rows.append((t,c,g("mcap") and g("mcap")/1e6,pe,q.get("priceToEarningsRatioTTM"),ps,q.get("priceToSalesRatioTTM"),q.get("marketCap") and q["marketCap"]/1e6))
def cmp(a,b,n):
    v=[(x[0],x[a],x[b],x[a]/x[b]-1) for x in rows if x[a] and x[b] and x[b]>0]; off=[y for y in v if abs(y[3])>.15]
    print(n,len(v),"median gap",S.median(abs(y[3]) for y in v),"off>15%",len(off),[(y[0],round(y[1],1),round(y[2],1)) for y in off][:45])
cmp(1,2,"cap now vs matrix"); cmp(1,7,"cap vs sec"); cmp(3,4,"pe vs sec"); cmp(5,6,"ps vs sec")
print("nocap",[x[0] for x in rows if not x[1]])
json.dump({t:js("data/stock-compare/t/%s.json"%t)["metrics"] for t in ("NKE","BA","ORCL")},open(OUT+"/sc.json","w")); print(open(OUT+"/sc.json").read()[:1500])
print(shape(js("data/whats-hot.json"))[:600] if 0 else "")
