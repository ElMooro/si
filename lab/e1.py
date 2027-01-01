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
doc,docs=L.run(w,True)
for k,v in (("px.json.gz",px["v"]),): s3.put_object(Bucket=L.BUCKET,Key=L.BANK+k,Body=gzip.compress(json.dumps(v,separators=(",",":")).encode(),6),ContentType="application/json",CacheControl="no-store")
json.dump(doc,open(common.OUT+"/doc.json","w")); json.dump(docs,gzip.open(common.OUT+"/docs.json.gz","wt"))
json.dump({k:common.js(k) for k in ("data/whats-hot.json",)} if 0 else {},open(common.OUT+"/x.json","w"))
print({k:doc[k] for k in ("as_of","week","counts","check","missing","asked","seconds")})
