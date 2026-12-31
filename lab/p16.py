import sys,os,json
sys.path[:0]=[os.getcwd()+"/scripts/new_orders",os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/aws/shared"]
O=sys.argv[1]
import store as S, sources as X, run as R
from concurrent.futures import ThreadPoolExecutor
old=S.doc("data/new-orders.json")
with ThreadPoolExecutor(8) as q: got=dict(zip(X.FEEDS,q.map(X.load,X.FEEDS)))
m=X.get_market(got["market"]); print("months changed", sum(1 for k in m if k.startswith("px:") for t in m[k] if got["market"].get(k,{}).get(t)!=m[k][t]), {k:max(m[k]) for k in m if k.startswith("px:")})
got["market"]=m
fake=lambda n:(lambda o:got[n])
X.FEEDS.update({n:(fake(n),)+X.FEEDS[n][1:] for n in X.FEEDS})
D,state,freq=X.everything(lambda *a:None,write=False)
doc,h,i=R.build(D,state,freq,S.doc("data/tv-watchlists.json"),X.barometer,S.doc("data/forward-orders.json"),R.stocks)
def cmp(a,b,p=""):
    if isinstance(a,dict) and isinstance(b,dict):
        for k in a: cmp(a[k],b.get(k),p+"/"+str(k))
    elif isinstance(a,list) and isinstance(b,list) and len(a)==len(b):
        for n,(x,y) in enumerate(zip(a,b)): cmp(x,y,p+"/"+str(n))
    elif a!=b: print(p,str(a)[:160],"->",str(b)[:160])
cmp(old,doc)
