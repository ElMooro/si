import sys,json,os,time,gzip,datetime as D
sys.path.insert(0,'scripts/watch_barometers')
import feeds,daily,docs,grid as G,store as ST,names as N
OUT=sys.argv[1]; t0=time.time()
b=feeds.Bank(); b.read(ST.private('watch-barometers/v1/bank.npz'))
nm={r[0]:r[1] for r in ST.get('data/watch-barometers/names.json')['rows'] if r[1]}
tv,lists=daily.load_lists(); groups,cat=daily.catalog(lists); ev=ST.get('data/market-events.json')['events']; today=G.dn(D.date.today().isoformat())
get=ST.get
t,fr,out,index,market,fresh=daily.compute(b,lists,cat,{},ev,today,D.date.today().isoformat()[:7],nm)
def put(k,d,bucket=None,**kw):
    if bucket==ST.PRIVATE: return
    p=OUT+'/'+k; os.makedirs(os.path.dirname(p),exist_ok=True); open(p,'w').write(json.dumps(d,separators=(',',':'),allow_nan=False,ensure_ascii=False))
ST.put=put; ST.private=lambda k:None
daily.publish(D.datetime.now(D.timezone.utc),groups,lists,fr,out,index,market,fresh,len(t.names),sum(1 for _ in {s for v in lists.values() for s in v[1]}),tv,{})
print('built',round(time.time()-t0,1))
