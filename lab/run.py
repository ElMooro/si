import sys,json,gzip,boto3,os
O=sys.argv[1]; s3=boto3.client('s3',region_name='us-east-1'); L='justhodl-dashboard-live'; P='justhodl-ai-857687956942'
def get(b,k):
    x=s3.get_object(Bucket=b,Key=k)['Body'].read(); return gzip.decompress(x) if x[:2]==b'\x1f\x8b' and not k.endswith('.gz') else x
def save(b,k): x=get(b,k); open(O+'/'+k.replace('/','__'),'wb').write(x); print(k,len(x),flush=True); return x
ix=json.loads(save(L,'data/watch-barometers.json')); print(ix['generated_at'],ix['counts'],[ (s) for s in ix['signals']][:3])
for k in ('edge','market','names'): save(L,'data/watch-barometers/%s.json'%k)
save(P,'watch-barometers/v1/bank.npz')
from concurrent.futures import ThreadPoolExecutor as T
os.makedirs(O+'/l'); f=lambda x:open(O+'/l/%s.json'%x['id'],'wb').write(get(L,'data/watch-barometers/l/%s.json'%x['id']))
with T(16) as p: print(len(list(p.map(f,ix['lists']))),'lists')
