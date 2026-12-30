from common import *
import jh_pass
P = "https://justhodl-data-proxy.raafouis.workers.dev"
for s in ("XPHKX", "XPDIX", "XGABX", "XADEX", "XHYTX", "PHK"):
    for base in (P,):
        try:
            u = base + "/yf-ohlc?symbol=%s&range=5y&interval=1d" % s
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=40) as r: d = json.loads(r.read())
            print(s, str(d)[:200], "...", str(d)[-200:])
        except Exception as e: print(s, str(e)[:200])
r = fmp("quote", symbol="XPHKX"); print("fmp quote", r)
for s in ("^PHK-NV", "XPHKX", "PHK-NAV"): print(s, str(fmp("quote", symbol=s))[:200])
ls("data/warm/etf-history/", tail=True, n=4); ls("data/warm/etf-assets/", tail=True, n=4); ls("data/warm/etf-universe/holdings/", tail=True, n=3); ls("risk-engine-bank/", tail=True, n=4)
t0 = time.time(); ks = [o["Key"] for q in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix="data/warm/etf-universe/holdings/") for o in q.get("Contents", [])]
def rd(k):
    b = raw(k)
    try: return k.split("/")[-1][:-8], json.loads(b)
    except Exception: return k, None
with ThreadPoolExecutor(32) as ex: H = dict(ex.map(rd, ks))
print("holdings read", len(H), round(time.time() - t0)); k = "NVDL"; print(str(H.get("HYG"))[:600]); print(str(H.get("NVDL"))[:900]); print(str(H.get("EWZ"))[:900])
out = {}
for t, d in H.items():
    if not d: continue
    c = d.get("columns") or []; L = d.get("rows") or []
    try: ix = [c.index(x) for x in ("ticker", "name", "weight_pct", "class", "us")]
    except ValueError: print("cols", t, c); continue
    L = [[r[i] for i in ix] for r in L]; L = [x for x in L if x[2] and abs(x[2]) >= 0.02]; L.sort(key=lambda x: -abs(x[2])); out[t] = {"a": d.get("as_of"), "r": [[x[0], (x[1] or "")[:28] if not x[0] or not x[4] else 0, round(x[2], 3), x[3]] for x in L[:3000]]}
b = json.dumps(out, separators=(",", ":")).encode(); g = gzip.compress(b, 6); print("compact", len(b), len(g)); open(OUT + "/hold.json.gz", "wb").write(g)
