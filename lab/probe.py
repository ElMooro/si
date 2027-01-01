import io, json, re, sys, time, zipfile, urllib.request, collections
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
OUT = sys.argv[1]
R = re.compile(r'<PAGE_TITLE>(.*?)</PAGE_TITLE>')
def one(d):
    for k in range(3):
        try:
            raw = urllib.request.urlopen(f'http://data.gdeltproject.org/gdeltv2/{d}.gkg.csv.zip', timeout=40).read(); z = zipfile.ZipFile(io.BytesIO(raw)); o = []
            for l in z.read(z.namelist()[0]).decode('utf8', 'replace').splitlines():
                f = l.split('\t', 5); m = R.search(l)
                if m and len(f) > 4: o.append([f[3], m.group(1), f[4]])
            return d, len(raw), o
        except Exception as e: err = str(e)
    return d, 0, err
if __name__ == '__main__':
    t = time.time()
    for day in ['20261216', '20261230']:
        ds = [f'{day}{h:02d}{m:02d}00' for h in range(24) for m in (0, 15, 30, 45)]
        with ProcessPoolExecutor(8) as p: res = list(p.map(one, ds))
        bad = [r[0] + ' ' + str(r[2])[:60] for r in res if isinstance(r[2], str)]; rows = [x for r in res if not isinstance(r[2], str) for x in r[2]]
        print(day, sum(r[1] for r in res) / 1e6, 'MB', len(rows), 'titles', 'bad', bad[:5], len(bad), round(time.time() - t))
        json.dump(rows, open(f'{OUT}/day-{day}.json', 'w'))
