import sys,json,gzip,boto3
O=sys.argv[1]; S=boto3.client('s3',region_name='us-east-1'); B='justhodl-dashboard-live'
def raw(k):
    x=S.get_object(Bucket=B,Key=k)['Body'].read(); return json.loads(gzip.decompress(x) if x[:2]==b'\x1f\x8b' else x)
d=raw('data/warm/world-curves/series.json.gz'); s=d.get('series') or d
out=[]
for x in (s if isinstance(s,list) else [dict(v,id=k) if isinstance(v,dict) else {'id':k,'obs':v} for k,v in s.items()]):
    o=x.get('obs') or x.get('points') or []; out.append([x.get('id'),(x.get('name') or '')[:80],len(o),o[0] if o else None,o[-1] if o else None,list(x)[:9]])
json.dump(out,open(O+'/curves.json','w')); print(type(s),len(out),out[:3])
for p in ('data/warm/world-curves/','data/warm/bond-warroom/','data/world-curves','data/history/bond','data/bond-warroom'):
    r=S.list_objects_v2(Bucket=B,Prefix=p); print(p,[(x['Key'],x['Size']) for x in r.get('Contents',[])][:20])
for k in ('data/world-curves.json','data/bond-warroom.json'):
    try: x=raw(k); json.dump(x,open(O+'/'+k.split('/')[-1],'w')); print(k,list(x)[:30])
    except Exception as e: print(k,e)
