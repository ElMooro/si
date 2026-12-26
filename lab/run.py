import boto3,sys,json,gzip,os,subprocess,time,urllib.request
sys.path[:0]=['scripts/watch_barometers','aws/shared']
O=sys.argv[1]; S=boto3.client('s3',region_name='us-east-1'); PB='justhodl-ai-857687956942'; B='justhodl-dashboard-live'
def raw(k,b=B):
    x=S.get_object(Bucket=b,Key=k)['Body'].read(); return gzip.decompress(x) if x[:2]==b'\x1f\x8b' else x
open('/tmp/k.pem','wb').write(raw('watch-barometers/v1/lab-key.pem',PB))
subprocess.run('openssl cms -decrypt -binary -inform DER -in lab/lists.sealed -inkey /tmp/k.pem -out /tmp/l.json',shell=True,check=True)
new=json.load(open('/tmp/l.json')); assert new['n_lists']==499 and sum(x['n'] for x in new['lists'])==28231
h=S.head_object(Bucket=B,Key='data/tv-watchlists.json'); cur=json.loads(raw('data/tv-watchlists.json')); print('now',cur['generated_at'],cur['n_lists'],{k:h.get(k) for k in ('ContentType','CacheControl','ContentEncoding','Metadata')})
if cur['generated_at']<new['generated_at']:
    S.put_object(Bucket=PB,Key='watch-barometers/v1/tv-watchlists-2026-08-24.json.gz',Body=gzip.compress(json.dumps(cur).encode()))
    S.put_object(Bucket=B,Key='data/tv-watchlists.json',Body=json.dumps(new,ensure_ascii=False).encode(),ContentType='application/json',**({'CacheControl':h['CacheControl']} if h.get('CacheControl') else {}))
    print('saved',json.loads(raw('data/tv-watchlists.json'))['n_lists'])
def shape(k):
    try:
        j=json.loads(raw(k)); s=json.dumps(j)
        if isinstance(j,dict): print(k,len(s),{a:(b if not hasattr(b,'__len__') or len(str(b))<140 else '%s %d %s'%(type(b).__name__,len(b),str(b[:2] if isinstance(b,list) else list(b.items())[:1])[:260])) for a,b in list(j.items())[:12]})
        else: print(k,len(s),str(j[:3])[:400])
    except Exception as e: print(k,'ERR',e)
for k in ('sharadar-bank/m/mcap.json.gz','sharadar-bank/m/sep.json.gz','sharadar-bank/m/sfp.json.gz','sharadar-bank/sp500.json','sharadar-bank/tickers.json.gz'): shape(k)
t=json.loads(raw('sharadar-bank/tickers.json.gz')); c={n:i for i,n in enumerate(t['columns'])}; print(t['columns'])
import collections
I=collections.Counter((r[c['sector']],r[c['industry']]) for r in t['rows'] if r[c['table']]=='SEP'); json.dump(sorted([a+(n,) for a,n in I.items()],key=str),open(O+'/ind.json','w'))
sf={r[c['ticker']]:r[c['name']] for r in t['rows'] if r[c['table']]=='SFP'}; json.dump(sf,open(O+'/sfp.json','w'))
for y in ('2026/','2010/'):
    r=S.list_objects_v2(Bucket=B,Prefix='sharadar-bank/',Delimiter='/'); 
print([p['Prefix'] for p in r.get('CommonPrefixes',[])])
UA={'User-Agent':'JustHodl/1.0'}
for i in ('VXEEMCLS','EVZCLS','VXEWZCLS','IUDSOIA','IR3TIB01EZM156N','DGS20','BAMLH0A0HYM2','WILL5000PR','RECPROUSM156N'):
    try: b=urllib.request.urlopen(urllib.request.Request('https://fred.stlouisfed.org/graph/fredgraph.csv?id='+i,headers=UA),timeout=30).read().decode().strip().split('\n'); print(i,len(b),b[1],b[-1])
    except Exception as e: print(i,'ERR',e)
