import sys, json, re, os, gzip, time, io, csv, traceback, urllib.request, urllib.parse
sys.path[:0]=["aws/shared","scripts/boom_signs","aws/lambdas/justhodl-taiwan-moea/source"]
import importlib.util
out=sys.argv[1]
spec=importlib.util.spec_from_file_location("bstore","scripts/boom_signs/store.py"); S=importlib.util.module_from_spec(spec); spec.loader.exec_module(S)
UA={"User-Agent":"Mozilla/5.0 (JustHodl research)"}
def web(u,data=None,h=None,t=60):
    r=urllib.request.Request(u,data=data,headers={**UA,**(h or {})})
    with urllib.request.urlopen(r,timeout=t) as f: return f.read()
def step(f):
    t=time.time()
    try: f()
    except Exception as e: print("FAIL",f.__name__,type(e).__name__,str(e)[:300])
    print("--",f.__name__,"%.0fs"%(time.time()-t),flush=True)
def china():
    b=web("https://www.stats.gov.cn/english/PressRelease/202612/t20261201_1965979.html").decode("utf8","replace"); print(len(b)); t=re.sub(r"<[^>]+>"," ",b); i=t.find("New Order"); print(re.sub(r"\s+"," ",t[i-600:i+1500])[:1500])
    open(out+"/cn.html","w").write(b)
    l=web("https://www.stats.gov.cn/english/PressRelease/").decode("utf8","replace"); print(len(l),re.findall(r'href="([^"]+)"[^>]*>\s*Purchasing[^<]*',l)[:5]); open(out+"/cnlist.html","w").write(l)
def dbn():
    b=web("https://api.db.nomics.world/v22/datasets/NBS?limit=5"); print(b[:300])
    b=json.loads(web("https://api.db.nomics.world/v22/search?q=new+order+index+manufacturing&limit=20")); print(json.dumps(b)[:1500])
def dbn2():
    b=json.loads(web("https://api.db.nomics.world/v22/series/NBS/M_A0B01?limit=30&observations=1")); 
    for x in b["series"]["docs"]: print(x["series_code"],x["series_name"],x["period"][0],x["period"][-1],x["value"][-1])
def canada():
    H={"Content-Type":"application/json"}
    m=json.loads(web("https://www150.statcan.gc.ca/t1/wds/rest/getCubeMetadata",json.dumps([{"productId":16100047}]).encode(),H))[0]["object"]
    for d in m["dimension"]: print(d["dimensionPositionId"],d["dimensionNameEn"],[(x["memberId"],x["memberNameEn"]) for x in d["member"]][:14])
def ons():
    r=json.loads(S.raw("data/library/x/ns-uk-ons/list.json.gz")); r=r.get("rows") or r
    for x in r:
        if re.search(r"construct|new work",x[1],re.I): print(x[0],x[1][:140],x[4:8])
def ons2():
    b=web("https://www.ons.gov.uk/businessindustryandtrade/constructionindustry/datasets/newordersintheconstructionindustry").decode("utf8","replace"); print(re.findall(r'href="([^"]+(?:xlsx?|csv))"',b)[:10])
def moea():
    import lambda_function as L
    print([n for n in dir(L) if not n.startswith("_")][:60])
def sweden():
    b=json.loads(web("https://api.scb.se/OV0104/v1/doris/en/ssd/NV/NV0501/")); print(b)
def finland():
    b=json.loads(web("https://pxdata.stat.fi/PXWeb/api/v1/en/StatFin/teul/")); print(b)
def norway():
    b=json.loads(web("https://data.ssb.no/api/v0/en/table/?query=new%20orders")); print(json.dumps(b)[:1500])
def swiss():
    b=web("https://www.pxweb.bfs.admin.ch/api/v1/en/?query=orders"); print(b[:800])
def denmark():
    b=json.loads(web("https://api.statbank.dk/v1/tables?format=JSON&lang=en")); print([ (x["id"],x["text"],x["lastPeriod"] if "lastPeriod" in x else x.get("latestPeriod")) for x in b if re.search("order",x["text"],re.I)])
def spain():
    b=json.loads(web("https://servicios.ine.es/wstempus/js/EN/TABLAS_OPERACION/IEP")) ; print(json.dumps(b)[:1500])
def istat():
    b=web("https://esploradati.istat.it/SDMXWS/rest/dataflow/IT1?detail=allstubs",t=50).decode("utf8","replace"); print([x for x in re.findall(r'id="([^"]+)"[^>]*>(?:.{0,300}?)<common:Name xml:lang="en">([^<]*[Oo]rder[^<]*)<',b,re.S)][:20])
from concurrent.futures import ThreadPoolExecutor
for f in (china,dbn2,canada,ons,ons2,moea,sweden,finland,norway,swiss,denmark,spain,istat): step(f)
