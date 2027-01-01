from common import *
m=js("data/fundamental-census-matrix.json")
i=m["tickers"].index("NKE"); print("metrics"); print(json.dumps({k:[m["cols"][k][i],sum(v is not None for v in m["cols"][k])] for k in m["metrics"]}))
d=js("data/sp500.json"); print("SP members type",type(d["members"]),{k:(v if not isinstance(v,(dict,list)) else (len(v),str(v)[:600])) for k,v in d["members"].items()} if isinstance(d["members"],dict) and "AAPL" not in d["members"] else (len(d["members"]),d["members"]["AAPL"])); print([k for k in d])
print({k:str(v)[:500] for k,v in d.items() if "col" in k.lower() or k=="member_cols"})
W=js("data/strength-wide.json"); print({k:str(v)[:700] for k,v in W.items()})
meta=js("explosive-bank/v1/meta.json"); print(len(meta["days"]),meta["days"][0],meta["days"][-1],meta["shards"],meta["reload"])
# RPO in raw facts for members
from concurrent.futures import ThreadPoolExecutor
idx=js("data/xbrl-fundamentals-index.json"); print("idx",shape(idx)[:1500])
k=[x[0] for x in ls("data/xbrl-raw/",5)]; print(k)
g=js(k[0]); print(shape(g)[:1500])
