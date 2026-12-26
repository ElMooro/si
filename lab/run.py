import sys,os,json,io
O=sys.argv[1]; sys.path.insert(0,'scripts/watch_barometers')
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
daily.main(['--again','--quiet'])
b=None
