import sys,json; O=sys.argv[1]; sys.path.insert(0,'scripts/watch_barometers')
import store as ST
from concurrent.futures import ThreadPoolExecutor as T
def f(k):
    d=ST.get('data/watch-barometers'+k)
    json.dump(d,open(O+'/'+(k.strip('/').replace('/','_') or 'index.json').replace('.json','',1).rstrip('.')+('.json' if not k.endswith('.json') or k!='.json' else ''),'w')); return d
for k in ('.json','/names.json','/edge.json','/topics.json','/market.json'): f(k)
N=ST.get('data/watch-barometers/names.json'); print('live',N['live'],'of',N['n'],'missing',N['n']-N['live'],'named',N['named'])
import collections
print(collections.Counter(N['why'][r[7]] for r in N['rows'] if not r[6]).most_common())
E=ST.get('data/watch-barometers/edge.json'); print([(x['page'],x['topic'] and (x['topic']['id'],x['topic'].get('adds'))) for x in E['engines']])
D=ST.get('data/watch-barometers.json'); print({k:D.get(k) for k in ('counts','live','total')}); 
P=ST.get('data/watch-barometers/topics.json'); print([(t['id'],t['now'],t['v']) for t in P['topics']])
