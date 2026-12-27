import sys,boto3,json,os,time,gzip
from botocore.config import Config
O=sys.argv[1]; L=boto3.client('lambda',region_name='us-east-1',config=Config(read_timeout=890,retries={'max_attempts':0})); s3=boto3.client('s3')
B='justhodl-dashboard-live'
def rd(k):
    b=s3.get_object(Bucket=B,Key=k)['Body'].read(); return json.loads(gzip.decompress(b) if b[:2]==b'\x1f\x8b' else b)
from concurrent.futures import ThreadPoolExecutor
def go(e):
    t=time.time(); c=L.get_function_configuration(FunctionName='justhodl-'+e)
    r=L.invoke(FunctionName='justhodl-'+e,Payload=b'{}',LogType='Tail'); import base64
    p=r['Payload'].read()[:1500]; print(e,c['LastModified'],r.get('FunctionError'),round(time.time()-t),'s',p.decode()[:900],flush=True)
    if r.get('FunctionError'): print(base64.b64decode(r['LogResult']).decode()[-1500:])
print('bc',rd('data/buy-check.json')['generated_at'],rd('data/buy-check.json')['version'])
for g in (['best-trades'],):
    with ThreadPoolExecutor(3) as x: list(x.map(go,g))
for k in ('data/crisis-score.json','data/canary-warroom.json','data/regime-verdict.json','data/decision-desk.json','data/best-trades.json','data/alarm-board.json','data/buy-check.json','data/watch-barometers/plug.json','data/watch-barometers/plug/crisis-score.json','data/watch-barometers/plug-record.json'):
    try: json.dump(rd(k),open(O+'/'+k.replace('/','__'),'w')); print(k,s3.head_object(Bucket=B,Key=k)['LastModified'])
    except Exception as e: print(k,repr(e)[:90])
