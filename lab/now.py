import sys, json, re, os, gzip, time
sys.path[:0]=["scripts/watch_barometers","aws/shared","scripts/boom_signs"]
import store as ST
import numpy as np, io
out=sys.argv[1]
import feeds
tv=ST.get("data/tv-watchlists.json")
known=ST.get("watch-barometers/v1/names.json.gz",ST.PRIVATE) or {}
bank=feeds.Bank.load()
idx=ST.get("data/watch-barometers.json")
L=[]
for l in tv["lists"]:
    L.append({"id":str(l["id"]),"n":l.get("name"),"c":l.get("color"),"s":l.get("symbols"),"k":[k for k in l if k!="symbols"]})
want=set()
ID={"93882750","93882793","122734796","102730374","107444083","122734615","113661471","154288008"}
hit=[l for l in L if l["id"] in ID or re.search(r"order|backlog",str(l["n"]),re.I)]
for l in hit: want|=set(l["s"])
for l in L:
    for s in l["s"]:
        if re.search(r"order|backlog",known.get(s,"")+" "+str(bank.m.get(s,{}).get("name")),re.I): want.add(s)
        elif re.match(r"ECONOMICS:..(NO|MNO|FO|DGO|MO|DGOED|DGOET|NODXA|FOET|MOYY|FOYY|NOYY|MNOYY|MNOMM|.*NO)$",s): want.add(s)
want={s for s in want if s and not s.startswith("###")}
# a formula's own legs too
import grid as G
for s in list(want):
    if G.is_expr(s):
        try: want|=set(G.legs(G.parse(s)))
        except Exception as e: print("legs",s,e)
H={}
for s in sorted(want):
    h=bank.h.get(s)
    H[s]={"tv":known.get(s),"m":bank.m.get(s),"in":[l["n"] or l["id"] for l in L if s in (l["s"] or [])][:8]}
    if h: H[s]["d"]=[G.iso(int(x)) for x in h[0]]; H[s]["v"]=[float(x) for x in h[1]]
json.dump({"hit":hit,"H":H,"names":[(l["id"],l["n"],len(l["s"] or [])) for l in L],"at":tv.get("generated_at")},open(out+"/p1.json","w"))
print(len(hit),len(want),len(H))
import importlib.util
spec=importlib.util.spec_from_file_location("bstore","scripts/boom_signs/store.py"); S=importlib.util.module_from_spec(spec); spec.loader.exec_module(S)
json.dump(json.loads(S.kept("phys.json")),open(out+"/phys.json","w"))
z=np.load(io.BytesIO(S.kept("panel.npz")),allow_pickle=False) if True else None
np.savez_compressed(out+"/panel.npz",**{k:z[k] for k in z.files if k in ("months","inds","ret","ret_eq","sp","firms","part","day","sales_yoy","mcap")})
print("panel",z.files)
def fred(path,**q):
    try: return S.fred(path,**q)
    except Exception as e: print("fred",path,q,e); return {}
F={}
for off in (0,1000,2000):
    F["r%d"%off]=[(x["id"],x["title"],x["units_short"],x["frequency_short"],x["seasonal_adjustment_short"],x["observation_start"],x["observation_end"]) for x in fred("release/series",release_id=95,limit=1000,offset=off).get("seriess",[])]
for t in ("new orders","order books","unfilled orders","backlog orders","machinery orders","manufacturers orders durable advance"):
    r=[]
    for off in (0,1000,2000):
        q=fred("series/search",search_text=t,limit=1000,offset=off).get("seriess",[])
        r+=[(x["id"],x["title"],x["units_short"],x["frequency_short"],x["seasonal_adjustment_short"],x["observation_start"],x["observation_end"]) for x in q]
        if len(q)<1000: break
    F["s:"+t]=r; print(t,len(r))
json.dump(F,open(out+"/fred.json","w"))
