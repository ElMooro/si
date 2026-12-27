import json,sys,gzip,concurrent.futures as cf,boto3
from botocore.config import Config
out=sys.argv[1]; s3=boto3.client('s3',region_name='us-east-1',config=Config(max_pool_connections=40)); B='justhodl-dashboard-live'
ix=json.load(open('lab/app-index.json')); docs=sorted({d for e in ix['engines'] for d in e.get('docs',[])})
def short(v,depth=0):
    if isinstance(v,str): return v[:220]
    if isinstance(v,(int,float,bool)) or v is None: return v
    if isinstance(v,list): return {'#':len(v),'0':[short(x,depth+1) for x in v[:2]]} if depth<4 else {'#':len(v)}
    if isinstance(v,dict):
        if depth>=4: return {'keys':len(v)}
        k=list(v); o={x[:60]:short(v[x],depth+1) for x in k[:40 if depth<2 else 14]}
        if len(k)>len(o): o['...']=len(k)
        return o
def one(k):
    try:
        r=s3.get_object(Bucket=B,Key=k); n=r['ContentLength']
        if n>30e6: return k,{'size':n,'mod':r['LastModified'].isoformat()},None
        b=r['Body'].read(); b=gzip.decompress(b) if b[:2]==b'\x1f\x8b' else b
        d=json.loads(b); return k,{'size':len(b),'mod':r['LastModified'].isoformat(),'shape':short(d)},b
    except Exception as e: return k,{'error':type(e).__name__+' '+str(e)[:80]},None
full=set(open('lab/full.txt').read().split()); res={}
with cf.ThreadPoolExecutor(32) as ex:
    for k,v,b in ex.map(one,docs+[x for x in full if x not in docs]):
        res[k]=v
        if k in full and b and len(b)<4e6:
            import os; p=out+'/full/'+k; os.makedirs(os.path.dirname(p),exist_ok=True); open(p,'wb').write(b)
json.dump(res,open(out+'/shapes.json','w')); print(len(res),sum('error' in v for v in res.values()))
