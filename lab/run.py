import sys,json,time,datetime as D
O=sys.argv[1]; sys.path.insert(0,'scripts/watch_barometers')
import store as ST, daily, feeds, docs, edge, grid as G
def put(key,doc,bucket=ST.BUCKET,max_age=300):
    b=doc if isinstance(doc,bytes) else json.dumps(doc,separators=(',',':'),allow_nan=False,ensure_ascii=False).encode()
    if '/l/' in key: return
    open(O+'/'+key.replace('/','__'),'wb').write(b); print('kept',key,len(b),flush=True)
ST.put=put
tv,lists=daily.load_lists(); groups,cat=daily.catalog(lists); b=feeds.Bank.load(); now=D.datetime.now(D.timezone.utc); today=G.dn(now.date().isoformat())
ev=(ST.get("data/market-events.json") or {}).get("events") or []; fz=json.loads(ST.private(daily.RECORD) or b"{}")
t,fz,out,index,market,fresh=daily.compute(b,lists,cat,fz,ev,today,now.strftime("%Y-%m"),ST.get("watch-barometers/v1/names.json.gz",ST.PRIVATE))
daily.publish(now,groups,lists,fz,out,index,market,fresh,len(t.names),0,tv,{})
