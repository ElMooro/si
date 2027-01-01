"""Which free counts of mentions answer, and what they hold."""
import urllib.request, time, boto3
UA = {'User-Agent': 'Mozilla/5.0 (compatible; personal research)'}
def get(u, n=2_000_000):
    t = time.time()
    try:
        r = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=25); b = r.read(n); return r.status, len(b), round(time.time() - t, 1), b
    except Exception as e: return 'ERR', type(e).__name__ + ' ' + str(e)[:120], round(time.time() - t, 1), b''
for u in ['https://apewisdom.io/api/v1.0/filter/all-stocks/page/1', 'https://apewisdom.io/api/v1.0/filter/all-crypto/page/1', 'https://api.stocktwits.com/api/2/trending/symbols.json',
          'https://api.stocktwits.com/api/2/streams/symbol/NVDA.json', 'http://data.gdeltproject.org/gdeltv2/lastupdate.txt']:
    a = get(u); print(u, a[:3], a[3][:900].decode('utf8', 'replace')); print()
s3 = boto3.client('s3', 'us-east-1')
def ls(p, n=40):
    r = s3.list_objects_v2(Bucket='justhodl-dashboard-live', Prefix=p, MaxKeys=n); print(p, [(o['Key'], o['Size'], str(o['LastModified'])[:16]) for o in r.get('Contents', [])])
for p in ['data/warm/apewisdom', 'data/retail', 'data/news', 'data/hot', 'data/stocktwits', 'data/attention', 'data/buzz', 'data/gdelt', 'data/theme', 'data/etf-universe', 'data/screen', 'data/moves', 'data/movers', 'data/whats']: ls(p)
