import sys,json,os,collections; O=sys.argv[1]; sys.path.insert(0,'scripts/watch_barometers')
import store as ST
from concurrent.futures import ThreadPoolExecutor as T
os.makedirs(O+'/data/watch-barometers/l',exist_ok=True)
def f(k):
    d=ST.get('data/'+k); open(O+'/data/'+k,'w').write(json.dumps(d)); return d
D=f('watch-barometers.json'); N=f('watch-barometers/names.json'); E=f('watch-barometers/edge.json'); P=f('watch-barometers/topics.json'); f('watch-barometers/market.json'); f('watch-barometers/crash.json')
with T(16) as x: list(x.map(lambda i:f('watch-barometers/l/%s.json'%i['id']),D['lists']))
print('live',N['live'],'of',N['n'],'missing',N['n']-N['live'],'named',N['named'])
print('why',collections.Counter(N['why'][r[7]] for r in N['rows'] if not r[6]).most_common())
print('adds',[(x['page'],x['topic']['id']) for x in E['engines'] if (x.get('topic') or {}).get('adds')])
print('topics',[(t['id'],t['now'],t['v'],t['n']) for t in P['topics']],len(P['pages'])); print('vd',collections.Counter(x['vd'] for x in D['lists']),[x['n'] for x in D['lists'] if x['vd']=='before'])
open(O+'/bank.npz','wb').write(ST.private('watch-barometers/v1/bank.npz'))
