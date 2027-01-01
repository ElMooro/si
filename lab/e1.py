import sys,os,json,gzip,time
sys.path[:0]=["lab/src","main/aws/shared"]; sys.path.insert(0,"lab")
import lambda_function as L, common
t=time.time(); s3=common.s3
class W:                                  # everything may be read; only the private new bank is written
    def __getattr__(s,n): return getattr(s3,n)
    def put_object(s,**k):
        if k["Key"].startswith(L.BANK): return s3.put_object(**k)
        raise RuntimeError("no write")
w=W(); rec=json.load(open("lab/record.json")) if os.path.exists("lab/record.json") else {}
g0=L.get
L.get=lambda s,k,d=None: rec if k=="data/fallen-giants/record.json" else g0(s,k,d)
# keep the private bank between tries
orig=L.closes
px={}
def closes(*a):
    r=orig(*a); px["v"]=r[0]; return r
L.closes=closes
oc=L.calls
def calls(s,b,T,limit=600):
    r=oc(s,b,T,limit); px["c"]=b; return r
L.calls=calls
od={}
oe=L.estimates
def est(b,*a,**k):
    r=oe(b,*a,**k); od["e"]=b; return r
L.estimates=est
og=L.get
def get(s,k,d=None):
    x=og(s,k,d)
    if k.endswith("v1/orders.json.gz"): od["v"]=x
    return x
L.get=get
doc,docs=L.run(w,True)
for k,v in (("px.json.gz",px["v"]),("orders.json.gz",od["v"])): s3.put_object(Bucket=L.BUCKET,Key=L.BANK+k,Body=gzip.compress(json.dumps(v,separators=(",",":")).encode(),6),ContentType="application/json",CacheControl="no-store")
json.dump(doc,open(common.OUT+"/doc.json","w")); json.dump(docs,gzip.open(common.OUT+"/docs.json.gz","wt"))
json.dump({k:common.js(k) for k in ("data/whats-hot.json",)} if 0 else {},open(common.OUT+"/x.json","w"))
print({k:doc[k] for k in ("as_of","week","counts","check","missing","asked","seconds")})

mx=common.js("data/fundamental-census-matrix.json"); T=mx["tickers"]; i={r[0]:r for r in doc["rows"]}; c=doc["cols"]; K=c.index
a=[]
for j,t in enumerate(T):
    o=mx["cols"]["pe_fwd"][j]; r=i.get(t); pe=mx["cols"]["pe_ttm"][j]; e=mx["cols"]["eps_ttm"][j]
    if o and r and r[K("fpe")] and pe and e and pe*e>0: a.append((round(r[K("fpe")]/(o*r[K("px")]/(pe*e))-1,3),t))
a.sort(); print("fpe vs table",len(a),a[len(a)//2],a[:12],a[-12:], sum(abs(x)>.15 for x,_ in a))
for t in "ADBE CRM NOW NKE ORCL INTC BA PFE UNH SNDK INTU BRK-B VMRK KMB JPM NVDA".split():
    r=i.get(t)
    if r: print(t,{k:r[K(k)] for k in ("px","cap","pe","fpe","eg","sg","peg","ps","sy","ey","ord","dy","sh")},{k:v for k,v in doc["why"][t].items() if k in("pe","fpe","eg","peg")})
import statistics as S
for k in c[4:]:
    v=[(r[K(k)],r[0]) for r in doc["rows"][1:] if isinstance(r[K(k)],(int,float))]
    if v: v.sort(); print(k,len(v),v[0],v[len(v)//2][0],v[-1])
print(len(json.dumps(doc)))
so=common.js("data/stock-order.json")["caps_musd"]; C=mx["cols"]; sr=common.js("data/warm/sec-ratios/latest.json.gz")["tickers"]; out=[]
for j,t in enumerate(T):
    a=so.get(t) or so.get(t.replace("-",".")); n=C["revenue_ttm"][j]/C["revenue_ps_ttm"][j] if C["revenue_ttm"][j] and C["revenue_ps_ttm"][j] else None; r=i.get(t); s_=(sr.get(t) or sr.get(t.replace("-",".")) or {}).get("marketCap")
    if r:
        b=n*r[K("px")] if n else None
        if not a or (b and abs(b/(a*1e6)-1)>.12) or (s_ and a and abs(s_/(a*1e6)-1)>.12): out.append((t,a and round(a/1e3,1),b and round(b/1e9,1),s_ and round(s_/1e9,1),C["mcap"][j] and round(C["mcap"][j]/1e9,1)))
print("CAPS order,shares x price,sec,table",out)
