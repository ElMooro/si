from common import *
print(ls("auction-lab-bank/",50)); print(ls("data/auction-lab/",50))
d=js("data/auction-desk.json"); 
for k in ("by_term","auctions"): 
    v=d.get(k); print(k, {a:(len(b),b[-1]) for a,b in list(v.items())[:12]} if isinstance(v,dict) else len(v))
print({k:(type(v).__name__,len(v) if hasattr(v,"__len__") else v) for k,v in d.items()})
p=js("data/nyfed-primary-dealer.json"); print(shape(p)[:3500])
q=js("data/auction-lab.json"); print(shape(q)[:3500])
for k,_,_ in ls("auction-lab-bank/",50):
    try: x=js(k); print("##",k,shape(x)[:900])
    except Exception as e: print(k,repr(e)[:80])
