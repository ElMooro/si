from common import *
import collections
T=json.loads(raw("sharadar-bank/tickers.json.gz")); print(shape(T)[:1500]); R=T.get("rows",T) if isinstance(T,dict) else T
print(type(R),len(R)); print(R[:2] if isinstance(R,list) else list(R.items())[:2])
for k in ("data/etf-universe.json","data/smart-money-footprints/etfs.json","data/screen/funds.json"):
    d=js(k); print("=====",k); print(shape(d)[:2500])
g=js("asset-returns-bank/%5EGSPC.json.gz"); print("== GSPC",{k:(v if not hasattr(v,"__len__") or len(v)<80 else len(v)) for k,v in g.items()}, g["rows"][-6:], (g.get("px") or [])[-3:])
o=js("data/warm/occ/days.json.gz"); print("== occ",shape(o)[:3000])
ser=js("data/warm/occ/series.json.gz"); print("== occ ser",shape(ser)[:2500])
json.dump({"tickers":R if isinstance(R,list) else R},open(OUT+"/tickers.json","w"))
json.dump(js("data/smart-money-footprints/etfs.json"),open(OUT+"/etfs.json","w"))
json.dump(o,open(OUT+"/occ_days.json","w"))
json.dump(js("data/screen/funds.json"),open(OUT+"/funds.json","w"))
json.dump(js("data/etf-universe.json"),open(OUT+"/etfu.json","w"))
