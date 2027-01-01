import boto3, json, zipfile, io, urllib.request, time, re, collections, sys
s3 = boto3.client('s3', 'us-east-1'); B = 'justhodl-dashboard-live'
OUT = sys.argv[1]
def pages(p, most=6):
    tok = None; n = 0; out = []
    for _ in range(most):
        r = s3.list_objects_v2(Bucket=B, Prefix=p, **({'ContinuationToken': tok} if tok else {})); out += r.get('Contents', []); tok = r.get('NextContinuationToken')
        if not tok: break
    return out, bool(tok)
r = s3.list_objects_v2(Bucket=B, Prefix='data/retail-research', Delimiter='/'); print(r.get('CommonPrefixes'), len(r.get('Contents', [])))
for p in ['data/retail-research/', 'data/retail-sentiment-research/', 'data/evidence/retail']:
    l, more = pages(p); by = collections.Counter(o['Key'].rsplit('/', 1)[0] for o in l); print(p, len(l), more, by.most_common(8), min([str(o['LastModified']) for o in l] or ['-']), max([str(o['LastModified']) for o in l] or ['-']))
h = json.loads(s3.get_object(Bucket=B, Key='data/retail-attention-history.json')['Body'].read()); open(OUT + '/rah.json', 'w').write(json.dumps(h))
v = s3.list_object_versions(Bucket=B, Prefix='data/retail-sentiment.json', MaxKeys=60); print('versions', len(v.get('Versions', [])), [str(x['LastModified'])[:16] for x in v.get('Versions', [])][-1:])
t = time.time(); us = [l.split()[2] for l in urllib.request.urlopen('http://data.gdeltproject.org/gdeltv2/lastupdate.txt').read().decode().splitlines()]
raw = urllib.request.urlopen(us[2]).read(); z = zipfile.ZipFile(io.BytesIO(raw)); txt = z.read(z.namelist()[0]).decode('utf8', 'replace'); ls = txt.splitlines(); print(us[2], len(raw), len(txt), len(ls), round(time.time() - t, 1))
T = []
for l in ls:
    f = l.split('\t'); m = re.search(r'<PAGE_TITLE>(.*?)</PAGE_TITLE>', f[-1]); T.append([f[3], m.group(1) if m else None])
print(sum(1 for x in T if x[1]), collections.Counter(x[0] for x in T).most_common(30)); json.dump(T, open(OUT + '/gkg.json', 'w'))
for d in ['20261230150000', '20261229180000', '20261103150000']:
    t = time.time()
    try: raw = urllib.request.urlopen(f'http://data.gdeltproject.org/gdeltv2/{d}.gkg.csv.zip').read(); z = zipfile.ZipFile(io.BytesIO(raw)); txt = z.read(z.namelist()[0]).decode('utf8', 'replace'); T = [[l.split('\t')[3], (re.search(r'<PAGE_TITLE>(.*?)</PAGE_TITLE>', l) or [0, None])[1]] for l in txt.splitlines()]; print(d, len(raw), len(T), round(time.time() - t, 1)); json.dump(T, open(f'{OUT}/gkg-{d}.json', 'w'))
    except Exception as e: print(d, e)
