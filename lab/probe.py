import sys, json, collections
sys.path.insert(0, 'lab/src')
from concurrent.futures import ThreadPoolExecutor
import lambda_function as L
c = L.s3(); u = L.read(c, 'data/etf-universe/funds.json'); F = [dict(zip(u['columns'], r)) for r in u['rows']]
F = [f for f in F if f['current'] and not f['lev'] and f['w5']]
pre = None
for p in ('data/warm/etf-universe/', 'data/warm/etfs/', 'data/etf-universe/'):
    r = c.list_objects_v2(Bucket=L.BUCKET, Prefix=p + 'holdings/', MaxKeys=2).get('Contents')
    if r: pre = p + 'holdings/'; break
print(pre, len(F)); W = {'AZO', 'PH', 'CASY', 'MSCI', 'HCA'}; out = collections.defaultdict(list); odd = []
def one(f):
    try: return f, L.read(c, pre + f['t'] + '.json.gz')
    except Exception as e: return f, None
with ThreadPoolExecutor(32) as pool:
    for f, d in pool.map(one, F):
        if not d: continue
        tot = 0
        for r in d['rows']:
            tot += abs(r[2] or 0)
            if r[0] in W and r[2]: out[r[0]].append((round(f['w5'] * r[2] / 1e8, 1), f['t'], r[1], r[2], r[3], r[4], f['w5'], f['aum'], d['source'], d['as_of']))
        if tot > 400: odd.append((f['t'], round(tot), d['source'], f['w5']))
for k, v in out.items(): print(k, round(sum(x[0] for x in v)), sorted(v, key=lambda x: -abs(x[0]))[:3])
print('weights over 400%', len(odd), odd[:40])
