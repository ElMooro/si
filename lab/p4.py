import sys,os,json,re,io,time,gzip,traceback,urllib.request,urllib.parse
sys.path[:0]=[os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/scripts/watch_barometers",os.getcwd()+"/aws/shared"]
from concurrent.futures import ThreadPoolExecutor
import store as S
O=sys.argv[1] if len(sys.argv)>1 else "out"; os.makedirs(O,exist_ok=True)
def put(n,b):
    open(O+"/"+n,"wb").write(b if isinstance(b,bytes) else json.dumps(b).encode())
def job(f):
    t=time.time()
    try: r=f(); print(f.__name__,"ok",r,"%.0fs"%(time.time()-t))
    except Exception as e: print(f.__name__,"FAIL",str(e)[:200],"%.0fs"%(time.time()-t))
B="https://www.stats.gov.cn/english/PressRelease/"
def china():
    U="""201201/t20120101_72110 201212/t20121204_72229 201401/t20140102_493515 201501/t20150104_662879 201601/t20160105_1300090 201701/t20170104_1449789 201801/t20180103_1569401 201901/t20190103_1642836 202001/t20200102_1720899 202101/t20210104_1812005 202201/t20220104_1825846 202301/t20230106_1891506 202401/t20240115_1946561 202411/t20241115_1957434 202511/t20251103_1961770 202612/t20261201_1965979""".split()
    out={}
    def g(u):
        try: out[u]=S.web(B+u+".html",60,tries=2).decode("utf8","replace")
        except Exception as e: out[u]="ERR "+str(e)[:80]
    with ThreadPoolExecutor(5) as p: list(p.map(g,U))
    try: out["news"]=S.web("https://www.stats.gov.cn/english/NewsEvents/201202/t20120206_26567.html",60,tries=2).decode("utf8","replace")
    except Exception as e: out["news"]="ERR"+str(e)[:80]
    put("china.json",out); return {k[:18]:len(v) for k,v in out.items()}
def cnlist():
    out={}
    def g(i):
        try: out[i]=S.web(B+("index.html" if i==0 else "index_%d.html"%i),60,tries=2).decode("utf8","replace")
        except Exception as e: out[i]="ERR "+str(e)[:80]
    with ThreadPoolExecutor(5) as p: list(p.map(g,range(34)))
    L=[]
    for i,h in out.items():
        for m in re.finditer(r'href="([^"]+)"[^>]*>\s*([^<]*Purchasing[^<]*)',h): L.append((i,m.group(1),m.group(2).strip()))
    put("cnlinks.json",L); return len(L)
def canada():
    q=[{"productId":16100047,"coordinate":"1.%d.2.%d.0.0.0.0.0.0"%(m,n),"latestN":700} for m in (1,2,3) for n in (1,2)]
    r=urllib.request.Request("https://www150.statcan.gc.ca/t1/wds/rest/getDataFromCubePidCoordAndLatestNPeriods",data=json.dumps(q).encode(),headers={"Content-Type":"application/json","User-Agent":"Mozilla/5.0"})
    b=urllib.request.urlopen(r,timeout=90).read(); put("canada.json",b); return len(b)
def uk():
    b=S.web("https://www.ons.gov.uk/file?uri=/businessindustryandtrade/constructionindustry/datasets/newordersintheconstructionindustry/current/bulletindataset7.xlsx"); put("uk.xlsx",b); return len(b)
def finland():
    u="https://statfin.stat.fi/PXWeb/api/v1/en/StatFin/teul/"
    L=json.loads(S.web(u)); put("fi_list.json",L)
    m=[x["id"] for x in L if "14mi" in x["id"]][0]
    put("fi_meta.json",S.web(u+m)); return m
def sweden():
    u="https://api.scb.se/OV0104/v1/doris/en/ssd/NV/NV0501/"
    L=json.loads(S.web(u)); out={"top":L}
    for x in L:
        if x["type"]=="l":
            y=json.loads(S.web(u+x["id"])); out[x["id"]]=y; time.sleep(.5)
            for z in y:
                if z["type"]=="t":
                    try: out[z["id"]]=json.loads(S.web(u+x["id"]+"/"+z["id"])); time.sleep(.5)
                    except Exception as e: out[z["id"]]=str(e)
    put("se.json",out); return {k:len(v) for k,v in out.items()}
def taiwan():
    sys.path.insert(0,os.getcwd()+"/aws/lambdas/justhodl-taiwan-moea/source")
    import importlib.util as iu
    s=iu.spec_from_file_location("tw",os.getcwd()+"/aws/lambdas/justhodl-taiwan-moea/source/lambda_function.py"); m=iu.module_from_spec(s); s.loader.exec_module(m)
    t=m.fetch_csv(m.F_EXPORT_ORDERS); put("tw.csv",t.encode()); return len(t)
def buba():
    out={}
    for k in ("BBDE1.M.DE.Y.AEA1.A2P300000.F.C.I21.L","BBDE1.M.DE.Y.AEB1.A2P300000.F.C.I21.L","BBDE1.M.DE.Y.AEB5.A2P300000.F.C.I21.L","BBDE1.M.DE.Y.AEA1.P2XF00000.B2.C.I21.A","BBDE1.M.DE.Y.AEA1.P2XF00000.F.C.I21.L"):
        f,r=k.split(".",1)
        try: b=S.web("https://api.statistiken.bundesbank.de/rest/data/%s/%s?format=csv&lang=en"%(f,r),60); out[k]=b.decode("utf8","replace")
        except Exception as e: out[k]="ERR "+str(e)[:100]
    put("buba.json",out); return {k:(len(v),v[:60]) for k,v in out.items()}
def fred():
    ids="AMTMNO DGORDER NEWORDER ADXTNO ADXDNO AMXTNO ATCGNO ACDGNO ACOGNO A34SNO ADEFNO AITINO ANDENO AMNMNO SOANDI NOCDFSA066MSFRBPHI NOFDFSA066MSFRBPHI NOCDISA066MSFRBNY NOBNDIF066MSFRBPHI USREC PCUOMFGOMFG WPUDUR0211 INDPRO IPMAN MANEMP PPIACO WPU03 CP SP500 DGORDER".split()
    ids+=["A%sS%s"%(a,b) for a in ("31","32","33","34","35","36","37") for b in ("NO","UO","VS","TI")]+["AMTM"+x for x in ("UO","VS","TI")]+["AMDM"+x for x in ("NO","UO","VS","TI")]
    out={}
    for i in dict.fromkeys(ids):
        try: o=S.fred("series/observations",series_id=i,observation_start="1910-01-01")["observations"]; out[i]={x["date"]:float(x["value"]) for x in o if x["value"] not in (".","")}
        except Exception as e: out[i]=str(e)[:60]
    put("fred.json",out); return {k:v for k,v in out.items() if isinstance(v,str)}
def vintages():
    out={}
    for i in ("AMTMNO","DGORDER","NEWORDER"):
        o=[];off=0
        d=S.fred("series/observations",series_id=i,observation_start="1992-01-01",realtime_start="1992-01-01",realtime_end="9999-12-31",output_type=4)["observations"]
        out[i]=d
    put("vint.json",out); return {k:(len(v),v[:1]) for k,v in out.items()}
def sp():
    import jh_pass
    out={}
    for s in ("^SP500TR","^GSPC"):
        d=json.loads(S.web("https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?symbol=%s&range=max&interval=1d"%urllib.parse.quote(s),90)); out[s]=d
    put("sp.json",out); return {k:str(v)[:150] for k,v in out.items()}
def idx():
    s=open("aws/lambdas/justhodl-world-confidence/source/cf_build.py").read()
    ns={}; m=re.search(r"INDEX = \{.*?\}",s,re.S).group(0); exec(m,ns); out={}
    def g(kv):
        try: out[kv[0]]=json.loads(S.raw("data/warm/fmp/historical-price-eod-full/%s.json.gz"%kv[1]))
        except Exception as e: out[kv[0]]=str(e)[:60]
    with ThreadPoolExecutor(8) as p: list(p.map(g,ns["INDEX"].items()))
    P={}
    for k,v in out.items():
        if isinstance(v,list) and v:
            w={}
            for x in sorted(v,key=lambda x:x["date"]): w[x["date"][:7]]=x.get("close")
            P[k]=w
        else: P[k]=str(v)[:80]
    put("idx.json",P); return {k:(min(v),len(v)) if isinstance(v,dict) else v for k,v in P.items()}
def surveys():
    import feeds
    b=feeds.Bank() if hasattr(feeds,"Bank") else None
    return [x for x in dir(b) if not x.startswith("_")][:30]
with ThreadPoolExecutor(6) as p: list(p.map(job,[china,cnlist,canada,uk,finland,sweden,taiwan,buba,fred,sp,idx,surveys]))
job(vintages)
