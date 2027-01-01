import sys, os, json, gzip, time, urllib.parse
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, 'aws/shared')
import jh_pass, boto3, requests
OUT = sys.argv[1]; os.makedirs(OUT + '/s3', exist_ok=True); os.makedirs(OUT + '/px', exist_ok=True)
P = 'https://justhodl-data-proxy.raafouis.workers.dev/'
B = 'justhodl-dashboard-live'
s3 = boto3.client('s3', region_name='us-east-1')
plan = json.load(open('lab/plan.json'))
def px(path):
    u = P + path; t = time.time()
    try:
        r = requests.get(u, headers={**jh_pass.headers(u), 'Origin': 'https://justhodl.ai'}, timeout=90)
        name = urllib.parse.quote(path, safe='')
        open(OUT + '/px/' + name, 'wb').write(r.content)
        return '%s %s %d b %.1f s' % (r.status_code, path, len(r.content), time.time() - t)
    except Exception as e: return 'ERR %s %s' % (path, type(e).__name__)
def doc(k):
    try:
        raw = s3.get_object(Bucket=B, Key=k)['Body'].read()
        if raw[:2] == b'\x1f\x8b': raw = gzip.decompress(raw)
        f = OUT + '/s3/' + k; os.makedirs(os.path.dirname(f), exist_ok=True); open(f, 'wb').write(raw)
        return 'ok  %s %d' % (k, len(raw))
    except Exception as e: return 'ERR %s %s' % (k, str(e)[:100])
def ls(pre):
    out, tok = [], {}
    try:
        for _ in range(3):
            r = s3.list_objects_v2(Bucket=B, Prefix=pre, **tok)
            out += ['%s %d %s' % (o['Key'], o['Size'], o['LastModified'].strftime('%m-%d %H:%M')) for o in r.get('Contents', [])]
            if not r.get('IsTruncated'): break
            tok = {'ContinuationToken': r['NextContinuationToken']}
    except Exception as e: out.append('ERR ' + str(e)[:100])
    return pre, out
with ThreadPoolExecutor(8) as p:
    for l in p.map(px, plan['px']): print(l)
    for l in p.map(doc, plan['s3']): print(l)
    json.dump(dict(p.map(ls, plan['ls'])), open(OUT + '/ls.json', 'w'), indent=0)
