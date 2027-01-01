from common import *
p="data/warm/fmp/analyst-estimates-annual/"
for x in ls(p,8,"/"): print(x)
for x in ls(p+"ADBE",5)+ls(p+"data/",5)+ls(p+"A/",5): print(x)
k=[x[0] for x in ls(p,8) if isinstance(x,tuple)]
if k:
    d=js(k[0]); print(shape(d)[:2500])
    for s in ("ADBE","NKE","BA"):
        kk=k[0].replace(k[0].split("/")[-1].split(".")[0],s)
        try: print(s,kk,json.dumps(js(kk))[:3500])
        except Exception as e: print(s,kk,str(e)[:100])
