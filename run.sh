pip install -q numpy boto3 2>&1 | tail -1
python3 - <<'P'
import json,gzip,boto3
s=boto3.client('s3',region_name='us-east-1')
def g(k):
    b=s.get_object(Bucket='justhodl-dashboard-live',Key=k)['Body'].read(); return json.loads(gzip.decompress(b) if b[:2]==b'\x1f\x8b' else b)
d=g('data/explosive/record.json'); print(d['generated_at'],d['as_of'])
for k,p in d['persistence'].items():
    for q in ('top','mid','low'): print(k,q,{e:{a:v[a] for a in('years','mean','middle','spx','lost_half','doubled','beat','stay')} for e,v in p[q].items()})
    print(k,p['years'][-4:]); print(k,p['agreement'],p['balance_again'],p['balance_return'])
print(json.dumps(d['follow'])[:3000])
w=g('data/where-to-hide/record.json')
def walk(o,path=''):
    if isinstance(o,dict):
        for a,v in o.items():
            if a=='late' or a=='ann': print(path+'/'+a,v,{x:o.get(x) for x in('from','to')})
            else: walk(v,path+'/'+a)
walk(w)
P
