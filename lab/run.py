import sys,json
O=sys.argv[1]; sys.path.insert(0,'scripts/watch_barometers')
import store as ST, daily
def put(key,doc,bucket=ST.BUCKET,max_age=300):
    assert ST.allowed(key,bucket)
    b=doc if isinstance(doc,bytes) else json.dumps(doc,separators=(',',':'),allow_nan=False,ensure_ascii=False).encode()
    if '/l/' in key or 'panel' in key: return
    open(O+'/'+key.replace('/','__'),'wb').write(b); print('kept',key,len(b),flush=True)
ST.put=put
daily.main(['--again','--quiet'])
