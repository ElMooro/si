from common import *
import urllib.request,time,re,html,threading
from concurrent.futures import ThreadPoolExecutor
m=js("data/fundamental-census-matrix.json"); T=m["tickers"]; idx=js("data/xbrl-fundamentals-index.json")["tickers"]
def ck(t): i=idx.get(t) or idx.get(t.replace("-",".")) or idx.get(t.replace(".","-")); return i["cik"]
lock=threading.Lock(); nxt=[0.0]; N=[0]
def get(u):
    for a in range(3):
        with lock:
            w=max(0,nxt[0]-time.time()); nxt[0]=max(nxt[0],time.time())+0.13
        time.sleep(w); N[0]+=1
        try:
            b=urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"research-client/1.0","Accept-Encoding":"gzip"}),timeout=30).read()
            return gzip.decompress(b) if b[:2]==b"\x1f\x8b" else b
        except Exception as e: err=e; time.sleep(1+2*a)
    raise err
def text(b):
    s=b.decode("utf-8","replace"); s=re.sub(r"(?is)<(script|style).*?</\1>"," ",s); s=re.sub(r"(?i)</(p|div|tr|li|h\d)>|<br[^>]*>","\n",s); s=re.sub(r"(?i)</t[dh]>"," | ",s); s=html.unescape(re.sub(r"<[^>]+>","",s)); s=s.replace("\xa0"," ")
    return [re.sub(r"[ \t]+"," ",x).strip(" |") for x in s.split("\n") if x.strip(" |\t")]
KEY=re.compile(r"\b(orders?|backlog|bookings?|book-to-bill|awards?|new business|signings?)\b",re.I)
def one(t):
    try:
        c=ck(t); r=json.loads(get("https://data.sec.gov/submissions/CIK%010d.json"%c))["filings"]["recent"]
        k=[i for i in range(len(r["form"])) if r["form"][i]=="8-K" and "2.02" in (r["items"][i] or "")]
        if not k: return t,{"none":1}
        i=k[0]; acc=r["accessionNumber"][i].replace("-",""); base="https://www.sec.gov/Archives/edgar/data/%d/%s/"%(c,acc)
        f=[x["name"] for x in json.loads(get(base+"index.json"))["directory"]["item"]]
        h=[x for x in f if re.search(r"\.html?$",x) and not re.search(r"index|^R\d+",x)]
        e=[x for x in h if re.search(r"99|ex-?9|press|release|earn",x,re.I) and x!=r["primaryDocument"][i]] or [x for x in h if x!=r["primaryDocument"][i]]
        out=[]; 
        for x in e[:2]:
            L=text(get(base+x)); out+= [l[:900] for l in L if KEY.search(l)][:60]
        return t,{"day":r["filingDate"][i],"rep":r["reportDate"][i],"url":base,"ex":e[:4],"all":h[:8],"lines":out}
    except Exception as e: return t,{"err":repr(e)[:150]}
t0=time.time()
with ThreadPoolExecutor(8) as ex: R=dict(ex.map(one,T))
json.dump(R,gzip.open(OUT+"/orders.json.gz","wt")); print(N[0],time.time()-t0,"err",{t:v for t,v in R.items() if "err" in v or "none" in v or not v.get("ex")})
