import sys,boto3,json,gzip
O=sys.argv[1]; s3=boto3.client('s3'); B='justhodl-dashboard-live'
def rd(k):
    b=s3.get_object(Bucket=B,Key=k)['Body'].read(); return json.loads(gzip.decompress(b) if b[:2]==b'\x1f\x8b' else b)
ks=['data/tv-watchlists.json','data/watch-barometers.json','data/watch-barometers/causes.json','data/watch-barometers/record.json']+['data/watch-barometers/l/%s.json'%i for i in '87717856 68114374 71699273 82604570 91314743 82577015 20077791 117539730'.split()]
for k in ks:
    try: json.dump(rd(k),open(O+'/'+k.replace('/','__'),'w')); print(k,s3.head_object(Bucket=B,Key=k)['LastModified'])
    except Exception as e: print(k,repr(e)[:120])
