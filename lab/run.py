import sys,os,json,io,gzip,subprocess,resource,threading,time
O=sys.argv[1]; sys.path.insert(0,'scripts/watch_barometers')
import boto3
S=boto3.client('s3',region_name='us-east-1'); PB='justhodl-ai-857687956942'
x=S.get_object(Bucket=PB,Key='watch-barometers/v1/lab-key.pem')['Body'].read()
open('/tmp/k.pem','wb').write(gzip.decompress(x) if x[:2]==b'\x1f\x8b' else x)
subprocess.run('openssl cms -decrypt -binary -inform DER -in lab/names.sealed -inkey /tmp/k.pem -out /tmp/n.gz',shell=True,check=True)
n=open('/tmp/n.gz','rb').read(); print('names',len(json.loads(gzip.decompress(n))))
S.put_object(Bucket=PB,Key='watch-barometers/v1/names.json.gz',Body=n,ContentType='application/json',ContentEncoding='gzip')
import store as ST, daily
def put(key,doc,bucket=ST.BUCKET,max_age=300):
    assert ST.allowed(key,bucket)
    b=doc if isinstance(doc,bytes) else json.dumps(doc,separators=(',',':'),allow_nan=False,ensure_ascii=False).encode()
    p=O+'/'+key.replace('/','__')
    if '/l/' in key: return
    if 'panel' in key: return
    open(p,'wb').write(b); print('kept',key,len(b),flush=True)
ST.put=put
real=ST.private
ST.private=lambda k: None if 'digests' in k else real(k)
def watch():
    t=time.time()
    while 1: time.sleep(20); print('mem GB',round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1e6,2),round(time.time()-t),flush=True)
threading.Thread(target=watch,daemon=True).start()
daily.main(['--again','--quiet'])
