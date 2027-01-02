from common import *
d=json.loads(raw("data/combined-score.json")); print(d.get("copp")); print(d.get("line"),d.get("headline"),[k for k in d]); print([ (r.get("t"),r.get("name"),r.get("read"),r.get("copp")) for r in d["board"] if r.get("read")=="buy" or (r.get("copp")or{}).get("was")])
k=json.loads(raw("data/katlin.json")); print(k.get("copp")); 
import collections
print({a:collections.Counter(r.get("tier") for r in v) for a,v in k.get("panels",{}).items()})
print([(r.get("ticker"),r.get("tier"),r.get("copp"),r.get("asset_class")) for v in k["panels"].values() for r in v if r.get("tier") in("READY","KATLIN_PRIME")])
