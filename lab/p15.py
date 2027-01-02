import sys; sys.path[:0]=["lab"]
from common import *
d=js("data/khalid-bases.json"); R=[dict(zip(d["cols"],r)) for r in d["rows"]]
T=[x for x in R if x["st"] in("held","testing","breakout") and x["k"] in("stock","etf")]
k=[x for x in ls("data/warm/us-eod/grouped/2026/",400) if isinstance(x,tuple)][-3:]; print(k)
g=js("data/warm/us-eod/grouped/2026/2026-12-31.json.gz"); q=g.get("results") or g.get("rows") or g; print(str(q)[:300])
m={}
for r in (q if isinstance(q,list) else []):
    if isinstance(r,dict): m[r.get("T") or r.get("t")]=r.get("c")
    else: m[r[0]]=r[4]
n=[(x["t"],x["px"],m.get(x["t"])) for x in T]; ok=[a for a in n if a[2] and abs(a[1]/a[2]-1)<.005]; print(len(n),"agree",len(ok),"differ",[a for a in n if a[2] and abs(a[1]/a[2]-1)>=.005],"missing",[a[0] for a in n if not a[2]])
