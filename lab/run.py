import boto3,sys,json,gzip,os,subprocess,re,time
sys.path.insert(0,'scripts/watch_barometers')
from concurrent.futures import ThreadPoolExecutor
O=sys.argv[1]; S=boto3.client('s3',region_name='us-east-1'); PB='justhodl-ai-857687956942'; B='justhodl-dashboard-live'
def raw(k,b=B):
    x=S.get_object(Bucket=b,Key=k)['Body'].read(); return gzip.decompress(x) if x[:2]==b'\x1f\x8b' else x
# a one-off key so his fresh lists can be handed over sealed
subprocess.run('openssl req -x509 -newkey rsa:2048 -nodes -days 5 -subj /CN=lab -keyout /tmp/k.pem -out %s/cert.pem 2>/dev/null'%O,shell=True,check=True)
S.put_object(Bucket=PB,Key='watch-barometers/v1/lab-key.pem',Body=open('/tmp/k.pem','rb').read())
try: 
    import re as _r
    src=open('aws/lambdas/justhodl-symdir/source/free_lanes.py').read(); root=_r.search(r'^ROOT = "([^"]+)"',src,_r.M).group(1)
    open(O+'/alias.json','wb').write(raw(root+'alias-map.json'))
except Exception as e: print('alias',e)
open(O+'/symbol-map.json','wb').write(raw('data/symbol-map.json'))
import feeds
ids=json.load(open('lab/in2.json'))['ids']
W=feeds.ways(json.loads(raw('data/symbol-map.json')))
r=feeds.Reader(); t0=time.time()
def one(s):
    out=[]
    for c in [s]+([W[s][0]] if s in W else []):
        try:
            d=r.L.fetch_series(c); o=[x for x in d.get('obs') or [] if x[1] is not None]
            out.append([c,d.get('name'),d.get('provider'),d.get('unit'),len(o),o[0][0] if o else None,o[-1] if o else None])
        except Exception as e: out.append([c,'ERR '+type(e).__name__+' '+str(e)[:70]])
    return s,out
with ThreadPoolExecutor(24) as ex: R=dict(ex.map(one,ids))
r.close(); json.dump(R,open(O+'/reads.json','w')); print('reads',len(R),round(time.time()-t0))
P=json.load(open('aws/lambdas/justhodl-national-stats/source/ns_plans.json'))['publishers']
slugs=list(P) if isinstance(P,dict) else [p['slug'] for p in P]
def cat(slug):
    out=[]
    try: doc=json.loads(raw('data/warm/natstats/%s/series.json.gz'%slug))
    except Exception as e: return slug,str(e)[:60]
    for x in doc.get('series') or []:
        o=[z for z in x.get('obs') or [] if z[1] is not None]
        if len(o)>=20: out.append([x.get('id'),(x.get('name') or '')[:130],x.get('unit'),len(o),o[0][0],[[z[0],z[1]] for z in o[-3:]], o[-13][1] if len(o)>13 else None])
    return slug,out
with ThreadPoolExecutor(3) as ex: C=dict(ex.map(cat,slugs))
json.dump(C,open(O+'/natstats.json','w'),ensure_ascii=False); print({k:len(v) for k,v in C.items()})
