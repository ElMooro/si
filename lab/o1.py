from common import *
for k in ("data/warm/occ/days.json.gz","data/warm/occ/series.json.gz"):
    d=js(k); print("##",k,shape(d)[:2600])
print(ls("data/warm/occ/",30)); print(ls("gamma-vol-bank/",12,"/"),ls("gamma-vol-bank/chains/",5))
for k in ("data/put-call-ratio.json","data/cboe-pcr.json","data/options-flow.json","data/occ-volume.json","data/dealer-gamma.json","data/gamma-vol.json","data/spx-drop-box.json"):
    try: print("##",k,shape(js(k))[:900])
    except Exception as e: print(k,"missing")
