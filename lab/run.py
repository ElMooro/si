import sys,os,json,time
O=sys.argv[1]; sys.path.insert(0,'scripts/watch_barometers')
import datetime as D, feeds,daily,stands,grid as G,store as ST,model as M
ST.put=lambda *a,**k: None
t0=time.time(); b=feeds.Bank.load(); tv,lists=daily.load_lists()
rows=sorted({s for _,v in lists.values() for s in v}); today=(D.date.today()-G.EPOCH).days
ids={s for s in rows if not G.is_expr(s)}|{k for s in rows if G.is_expr(s) for k in G.legs(G.parse(s))}|set(M.CORE)
like=stands.table(ids)
for _ in range(3):
    like.update(stands.table(ids)); ids=ids|{k for s in ids if s in like and len(b.h.get(s,((),()))[0])<52 for k in stands.legs(like[s][1],G)}
ids=sorted(ids); b.state['extra']=today; 
print('yearly',feeds.yearly(b,ids,today),round(time.time()-t0),flush=True)
print('extra',feeds.extra(b,[s for s in ids if s in('TVC:RU10','TVC:RU10Y')],today),round(time.time()-t0),flush=True)
print('read',feeds.refresh(b,ids,today,budget=300),round(time.time()-t0),flush=True)
src={k for l in stands.SECOND.strip().split('\n') for k in stands.legs(l.split(None,2)[2],G)}
print('blank sources',sorted(k for k in src if len(b.h.get(k,((),))[0])<52),flush=True)
open(O+'/watch-barometers__v1__bank.npz','wb').write(b.bytes())
