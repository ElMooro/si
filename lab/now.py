import sys,os,json,re,time,urllib.parse
sys.path[:0]=[os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/scripts/watch_barometers",os.getcwd()+"/aws/shared"]
from concurrent.futures import ThreadPoolExecutor
import store as S
O=sys.argv[1]; os.makedirs(O,exist_ok=True)
def put(n,b): open(O+"/"+n,"wb").write(b if isinstance(b,bytes) else json.dumps(b).encode())
def job(f):
    t=time.time()
    try: print(f.__name__,"ok",str(f())[:900],"%.0fs"%(time.time()-t))
    except Exception as e: print(f.__name__,"FAIL",str(e)[:200])
def cbi():
    out={}
    for u in ("https://www.cbi.org.uk/media-centre/","https://www.cbi.org.uk/media-centre/articles/","https://www.cbi.org.uk/robots.txt","https://www.cbi.org.uk/sitemap.xml","https://www.cbi.org.uk/media-centre/articles/manufacturing-output-decline-eases-in-three-months-to-december-cbi-industrial-trends-survey/","https://www.cbi.org.uk/search/?q=industrial+trends+survey"):
        try: out[u]=S.web(u,40,tries=1).decode("utf8","replace")
        except Exception as e: out[u]="ERR "+str(e)[:80]
    put("cbi.json",out); return {k[-40:]:(len(v),v[:60]) for k,v in out.items()}
def se():
    import urllib.request
    b="https://api.scb.se/OV0104/v1/doris/en/ssd/NV/NV0501/"; out={}
    for t,c,s,n in (("NV0501A/IndOrd2010M","NV0501BD","SNI2007","B+C"),("NV0501C/IndOrd2000M","NV0501E3","SNI2002","C+D")):
        q={"query":[{"code":"Marknad","selection":{"filter":"item","values":["TOTALA","HEMMA","EXPORT"]}},{"code":s,"selection":{"filter":"item","values":[n]}},{"code":"ContentsCode","selection":{"filter":"item","values":[c]}}],"response":{"format":"json"}}
        r=urllib.request.Request(b+t,data=json.dumps(q).encode(),headers={"Content-Type":"application/json","User-Agent":"Mozilla/5.0"})
        out[t]=json.loads(urllib.request.urlopen(r,timeout=60).read().decode("utf-8-sig"))
    put("se.json",out); return {k:(len(v["data"]),v["data"][-1]) for k,v in out.items()}
def fi():
    import urllib.request
    q={"query":[{"code":"toimiala_17_20220818","selection":{"filter":"item","values":["C","24-30"]}},{"code":"contentscode","selection":{"filter":"item","values":["teul-Alkuperainen","teul-Kausitasoitettu","teul-muutosprosentti"]}}],"response":{"format":"json"}}
    r=urllib.request.Request("https://statfin.stat.fi/PXWeb/api/v1/en/StatFin/teul/14mi.px",data=json.dumps(q).encode(),headers={"Content-Type":"application/json","User-Agent":"Mozilla/5.0"})
    d=json.loads(urllib.request.urlopen(r,timeout=60).read().decode("utf-8-sig")); put("fi.json",d); return len(d["data"]),d["data"][-3:],d["columns"]
def yidx():
    import jh_pass
    M={"USA":"^GSPC","CAN":"^GSPTSE","MEX":"^MXX","BRA":"^BVSP","GBR":"^FTSE","DEU":"^GDAXI","FRA":"^FCHI","ITA":"FTSEMIB.MI","NLD":"^AEX","ESP":"^IBEX","CHE":"^SSMI","DNK":"^OMXC25","AUT":"^ATX","BEL":"^BFX","POL":"WIG20.WA","FIN":"^OMXH25","SWE":"^OMX","TUR":"XU100.IS","JPN":"^N225","CHN":"000001.SS","IDN":"^JKSE","KOR":"^KS11","IND":"^BSESN","NOR":"OSEBX.OL","NZL":"^NZ50","AUS":"^AORD","TWN":"^TWII","IRL":"^ISEQ","PRT":"PSI20.LS","GRC":"GD.AT","CHL":"^IPSA","HUN":"^BUX.BD","CZE":"FPXAA.PR","ZAF":"^J203.JO"}
    out={}
    def g(kv):
        try:
            d=json.loads(S.web("https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?symbol=%s&range=max&interval=1mo"%urllib.parse.quote(kv[1]),60,tries=2)); w={}
            for b in d.get("bars") or []:
                w[time.strftime("%Y-%m",time.gmtime(b["time"]+43200))]=b["close"]
            out[kv[0]]=w
        except Exception as e: out[kv[0]]=str(e)[:60]
    with ThreadPoolExecutor(6) as p: list(p.map(g,M.items()))
    put("yidx.json",out); return {k:(min(v),len(v)) if isinstance(v,dict) and v else v for k,v in out.items()}
def buba():
    k="data/warm/natstats/ns-germany-bundesbank/"
    r=S.s3().list_objects_v2(Bucket=S.BUCKET,Prefix=k,MaxKeys=1000); ks=[(x["Key"],x["Size"]) for x in r.get("Contents",[])]
    out={}
    def g(q):
        try: d=S.doc(q[0])
        except Exception: return
        s=json.dumps(d)
        for m in re.finditer(r'BBDE1\.M\.DE\.Y\.AE[AB]\d\.[A-Z0-9]+\.[A-Z0-9]+\.C\.I21\.[AL]',s): out.setdefault(m.group(0),q[0])
    with ThreadPoolExecutor(8) as p: list(p.map(g,ks))
    put("buba.json",{"keys":ks,"hit":out}); return len(ks),sorted(out)[:60]
def bank():
    import feeds
    b=feeds.Bank(); b.load() if callable(getattr(b,"load",None)) else None
    out={t:{"d":[int(x) for x in b.h[t][0]],"v":[float(x) for x in b.h[t][1]],"m":b.m.get(t)} for t in ("ECONOMICS:USMNO","ECONOMICS:USNMNO","ECONOMICS:TWNO","ECONOMICS:JPMO","ECONOMICS:USDFMNORDI","ECONOMICS:USKFNORDI") if t in b.h}
    ks=[t for t in b.h if "NORD" in t or "ORDER" in t.upper()]; put("bank.json",out); return ks[:60],list(out)
with ThreadPoolExecutor(7) as p: list(p.map(job,[cbi,se,fi,yidx,buba,bank]))
