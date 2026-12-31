import sys, json, re, os, gzip, time, io, csv, traceback
sys.path[:0]=["scripts/watch_barometers","aws/shared","scripts/boom_signs"]
import numpy as np, importlib.util, urllib.request
out=sys.argv[1]
spec=importlib.util.spec_from_file_location("bstore","scripts/boom_signs/store.py"); S=importlib.util.module_from_spec(spec); spec.loader.exec_module(S)
def step(f):
    t=time.time()
    try: f()
    except Exception as e: print("FAIL",f.__name__,type(e).__name__,str(e)[:300]); traceback.print_exc(limit=2)
    print(f.__name__,"%.0fs"%(time.time()-t))
def panel():
    z=np.load(io.BytesIO(S.raw(S.ROOT+"panel.npz")),allow_pickle=False)
    print(z.files)
    np.savez_compressed(out+"/panel.npz",**{k:z[k] for k in ("months","inds","ret","ret_eq","sp","firms","part","day","mcap","sales_yoy") if k in z.files})
def fred():
    F={}
    for off in (0,1000,2000,3000):
        q=S.fred("release/series",release_id=95,limit=1000,offset=off).get("seriess",[])
        F["r%d"%off]=[(x["id"],x["title"],x["units_short"],x["frequency_short"],x["seasonal_adjustment_short"],x["observation_start"],x["observation_end"]) for x in q]
        if len(q)<1000: break
    json.dump(F,open(out+"/fred.json","w")); print({k:len(v) for k,v in F.items()})
def lib():
    I=S.doc("data/library/x/index.json"); print(str(I)[:600])
    ps=I.get("providers") or I
    ps=list(ps) if isinstance(ps,dict) else [p.get("slug") or p.get("id") for p in ps]
    H={}
    from concurrent.futures import ThreadPoolExecutor
    def one(p):
        try:
            d=S.raw("data/library/x/%s/list.json.gz"%p).decode()
            r=json.loads(d); r=r.get("rows") or r.get("series") or r
            return p,[x for x in r if re.search(r"\border|backlog|受注|commandes|pedidos",json.dumps(x,ensure_ascii=False),re.I)],len(r)
        except Exception as e: return p,str(e)[:80],0
    with ThreadPoolExecutor(12) as ex:
        for p,h,n in ex.map(one,ps):
            H[p]=h; print(p,n,len(h) if isinstance(h,list) else h)
    json.dump(H,open(out+"/lib.json","w"),ensure_ascii=False)
def docs():
    D={}
    for k in ("data/warm/early-warning/machinery-orders.json.gz","data/early-warning/machinery-orders.json","data/taiwan-moea.json","data/forward-orders.json","data/backlog.json","data/industry-cycle.json","data/industry-cycle/history.json","data/manufacturing.json","data/manufacturing/history.json","data/official-orders.json","data/world-confidence.json"):
        try:
            b=S.raw(k); print(k,len(b)); D[k]=json.loads(b) if len(b)<9e6 else None
        except Exception as e: print(k,str(e)[:80])
    json.dump(D,open(out+"/docs.json","w"))
def oecd():
    u="https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_BTS,4.0/..OB+OI+XR.PB.C.....?startPeriod=1955&dimensionAtObservation=AllDimensions&format=csvfile"
    b=S.web(u,240); print(len(b)); open(out+"/oecd.csv","wb").write(b)
def moea():
    sys.path.insert(0,"aws/lambdas/justhodl-taiwan-moea/source")
    for k in S.s3().list_objects_v2(Bucket=S.BUCKET,Prefix="data/taiwan-moea").get("Contents",[]): print(k["Key"],k["Size"],k["LastModified"])
    for k in S.s3().list_objects_v2(Bucket=S.BUCKET,Prefix="data/warm/taiwan-moea").get("Contents",[]): print(k["Key"],k["Size"],k["LastModified"])
for f in (panel,fred,docs,moea,oecd,lib): step(f)
