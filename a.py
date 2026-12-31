import json,sys,os,re,urllib.request,io
sys.path.insert(0,'si/scripts/watch_barometers')
import store as ST
O='out/'
tv=ST.get('data/tv-watchlists.json')
print({k:(v if not isinstance(v,(list,dict)) else len(v)) for k,v in tv.items()})
L=[l for l in tv['lists'] if re.search(r'lead|LEI|CLI',json.dumps(l)[:200000]) and (re.search('lead',l.get('name','')+str(l.get('title','')),re.I) or sum(bool(re.match(r'ECONOMICS:..(LEI|CLI)$',s)) for s in l.get('symbols',[]))>0)]
for l in L: print(l.get('id'),l.get('name'),len(l.get('symbols',[])),[s for s in l['symbols'] if re.search('LEI$|CLI$|SLIND|LOLITO|lead',s)][:80])
json.dump(L,open(O+'lists.json','w'))
for i in ['107443051']:
    d=ST.get('data/watch-barometers/l/%s.json'%i); json.dump(d,open(O+'LEAD.json','w'))
ix=ST.get('data/watch-barometers.json'); json.dump(ix,open(O+'index.json','w'))
for k in ['data/sp500-direction.json','data/trend-turns.json','data/recession-odds.json','data/world-confidence.json','data/oecd-cli.json','data/global-cycle.json','data/global-business-cycle.json','data/symbol-map.json','data/boom-signs.json','data/canary-record.json']:
    d=ST.get(k); print(k, None if d is None else (len(json.dumps(d)), list(d)[:40] if isinstance(d,dict) else ''))
    if d is not None and k!='data/symbol-map.json': json.dump(d,open(O+k.replace('/','~'),'w'))
print(ST.names('watch-barometers/v1/',ST.PRIVATE)[:60])
for n in ST.names('data/cycle/')[:50]: print(n)
