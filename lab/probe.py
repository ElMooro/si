import sys, json, re, time, urllib.request
sys.path[:0] = ['lab/src', 'aws/shared']
import lambda_function as L
from datetime import datetime, timezone
c = L.s3(); d = L.read(c, L.OUT)
def get(u):
    return json.loads(urllib.request.urlopen(urllib.request.Request(u, headers={'User-Agent': 'Mozilla/5.0'}), timeout=20).read())
print('== prices against Yahoo: ours / theirs, one week, one month')
for t in ['SPY', 'BUG', 'ENOR', 'NTSK', 'RPD', 'XOM', 'MU', 'SOXX']:
    try:
        r = get(f'https://query1.finance.yahoo.com/v8/finance/chart/{t}?range=3mo&interval=1d')['chart']['result'][0]; q = r['indicators']['quote'][0]['close']; days = [datetime.fromtimestamp(x, timezone.utc).strftime('%m-%d') for x in r['timestamp']]
        p = [(a, b) for a, b in zip(days, q) if b]; i = [k for k, x in enumerate(p) if x[0] == '12-31'][0]; w = 100 * (p[i][1] / p[i - 5][1] - 1); m = 100 * (p[i][1] / p[i - 21][1] - 1)
        o = next((x for l in [[d['bench']], d['hot']['etfs'], d['hot']['stocks']] for x in l if x['t'] == t), None) or next((dict(t=t, w=x['chg'], m=None) for io in ('in', 'out') for k in ('etfs', 'stocks') for x in d['flows'][k]['w'][io] if x['t'] == t), {})
        print(t, 'week', o.get('w'), round(w, 2), 'month', o.get('m'), round(m, 2), p[i])
    except Exception as e: print(t, 'ERR', str(e)[:100])
    time.sleep(0.5)
print('== Reddit, ApeWisdom now against our newest day')
a = get('https://apewisdom.io/api/v1.0/filter/all-stocks/page/1')['results'][:12]; rb = L.read(c, L.BANK + 'reddit.json.gz')['days']; n = max(rb); print(n, [(x['ticker'], x['mentions'], rb[n]['m'].get(L.B.canon(x['ticker']))) for x in a])
print('== headlines counted again by plain words')
days = L.days_back(d['mentions']['to'], 7); T = [t for x in days for _, t, _ in L.read(c, L.BANK + f'press/{x}.json.gz')['rows']]; print(len(T), d['mentions']['headlines'])
ours = {r['k']: r['news'] for k in ('stocks', 'themes') for r in d['mentions'][k]['top'] + d['mentions'][k]['jump']}
for k, rx in {'NVDA': r'nvidia|\bNVDA\b|jensen huang', 'PANW': r'palo alto networks|\bPANW\b', 'MU': r'micron', 'USAR': r'usa rare earth|\bUSAR\b', 'cyber': r'cyber ?-?(security|attack)|ransom|hacker|data breach', 'bitcoin': r'bitcoin|\bBTC\b', 'copper': r'copper'}.items(): print(k, ours.get(k), sum(bool(re.search(rx, t, re.I)) for t in T))
print('== fund money worked out again: shares today less shares before, times price')
for t in ['SOXX', 'XLF', 'IWM', 'QQQ', 'BUG', 'SPYM']:
    f = L.read(c, f'data/etf-universe/f/{t}.json'); s = f['series'][-6:]; o = next((x['flow'] for io in ('in', 'out') for x in d['flows']['etfs']['w'][io] if x['t'] == t), None) or next((x['flow_w'] for x in d['hot']['etfs'] if x['t'] == t), None)
    print(t, o, round((s[-1][2] - s[0][2]) * s[-1][3]), s[0][0], s[-1][0], 'shares', s[0][2], s[-1][2], f['src'])
