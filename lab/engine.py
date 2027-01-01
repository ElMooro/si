import sys, json, gzip, time, collections
sys.path[:0] = ['lab/src', 'aws/shared']
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
import lambda_function as L, wh_press as P, wh_build as B
from datetime import datetime, timezone, timedelta
from pathlib import Path
OUT = Path(sys.argv[1])
if __name__ == '__main__':
    c = L.s3(); last = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat(); t = time.time()
    have = {o['Key'].split('/')[-1][:10] for pg in c.get_paginator('list_objects_v2').paginate(Bucket=L.BUCKET, Prefix=L.BANK + 'press/') for o in pg.get('Contents', [])}
    need = [d for d in L.days_back(last, L.SPAN) if d not in have]; print('need', len(need))
    with ProcessPoolExecutor(8) as pool:
        for d in need:
            parts = list(pool.map(P.fetch, P.stamps(d))); doc = {'day': d, 'files': sum(p is not None for p in parts), 'rows': P.one_day(parts)}
            L.keep(c, 'press/' + d + '.json.gz', doc); print(d, doc['files'], len(doc['rows']), round(time.time() - t), flush=True)
    keys = [o['Key'] for pg in c.get_paginator('list_objects_v2').paginate(Bucket=L.BUCKET, Prefix='data/retail-research/outputs/') for o in pg.get('Contents', [])]; print('reddit files', len(keys))
    days = {}; tot = collections.Counter()
    def one(k):
        try: return L.read(c, k)
        except Exception as e: print(k, e)
    with ThreadPoolExecutor(16) as p:
        for d in p.map(one, keys):
            if not d: continue
            at = ((d.get('collection') or {}).get('completed_at') or '')
            r = B.reddit_day(d)
            for x in ((d.get('communities') or {}).get('all-stocks') or {}).get('rows') or []: tot[x['symbol']] += x.get('mentions') or 0
            if r and at and (at[:10] not in days or days[at[:10]][0] < at): days[at[:10]] = (at, r)
    bank = L.read(c, L.BANK + 'reddit.json.gz', {'days': {}})
    for d, (a, r) in days.items(): bank['days'].setdefault(d, r)
    L.keep(c, 'reddit.json.gz', bank); print('reddit days', len(bank['days']), min(bank['days']), max(bank['days']), [(k, v['n']) for k, v in sorted(bank['days'].items())][-10:])
    json.dump(tot.most_common(700), open(OUT / 'reddit-total.json', 'w'))
    print(L.run({}))
    for k in (L.OUT, L.HIST): (OUT / k.replace('/', '__')).write_text(json.dumps(L.read(c, k)))
    L2 = L.read(c, L.BANK + 'counts.json.gz'); json.dump(L2, open(OUT / 'counts.json', 'w'))
