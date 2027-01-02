from common import *
d=json.loads(raw("data/best-setups.json")); 
for k,v in d.items():
    if k not in("fabric_research",) and not (isinstance(v,list) and v and isinstance(v[0],dict)): print("bs",k,json.dumps(v,default=str)[:300])
d=json.loads(raw("data/floor-audit.json"));
for k,v in d.items():
    if k not in("tickers","screen"): print("fa",k,json.dumps(v,default=str)[:260])
print(json.dumps(d["tickers"]["BTBT"])[:3000])
d=json.loads(raw("data/decision-desk.json")); print(json.dumps(d["conclusion"])[:6000]); print([ (t["id"],t.get("call"),t.get("label")) for t in d["topics"]])
d=json.loads(raw("data/buy-check/screener.json")); print({k:v for k,v in d["head"].items() if k!="pass_counts"}); print(d["notes"])
d=json.loads(raw("data/stock-xray.json")); print(json.dumps(d["cards"]["FCN"])[:900]); print({k:v[:2] for k,v in d["boards"].items()}); import collections; print(collections.Counter(str(c.get("setup")) for c in d["cards"].values()))
d=json.loads(raw("data/upside-theses.json")); print(d["top_ranked"][:2])
