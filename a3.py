# read-only: daily histories of every row (and every part of a spread) of his risk lists
import json, gzip, os, sys, time, re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
sys.path[:0] = ["si/scripts/watch_barometers", "si/aws/lambdas/justhodl-risk-on-off/source", "si/aws/shared"]
import feeds, grid as G, store as ST, stands
import lambda_function as E
T0 = time.time(); ids = json.load(open("rows.json")); W = feeds.ways(ST.get("data/symbol-map.json"))
S = E.Sources(E.client(), datetime.now(timezone.utc)); R = feeds.Reader(); net = R.net
US = feeds.US; out = {}; m = {}
import urllib.request
def job(s):
    u = US.match(s); best = None
    way = W.get(s)
    for c in ([way[0]] if way else []) + [s]:
        try:
            d = R.L.fetch_series(c); o = [(str(a)[:10], float(v)) for a, v in d.get("obs") or [] if v is not None]
            if len(o) > 20 and not feeds.another_thing(s, d.get("name")) and not feeds.stranger(s, d.get("name"), d.get("provider")):
                if best is None or (o[0][0] < best[0][0][0] and o[-1][0] >= best[0][-1][0][:7]): best = (o, {"via": c, "name": str(d.get("name"))[:80], "p": d.get("provider"), "unit": d.get("unit"), "mode": feeds.mode_of(s, d.get("name"), way[1] if way and c == way[0] else None)})
        except Exception as ex: m.setdefault("err", {})[s + "|" + c] = repr(ex)[:80]
    return s, best
with ThreadPoolExecutor(16) as p:
    for s, b in p.map(job, ids):
        if b: out[s] = b
print("ERR", list(m.get("err", {}).items())[:60]); R.close(); print("directory", len(ids), len(out), round(time.time() - T0), flush=True)
def yh(s):
    t = US.match(s).group(2).replace(".", "-")
    for k in range(2):
        try: return s, S.yahoo(t)
        except Exception as ex: err = str(ex)[:50]; time.sleep(1)
    return s, err
us = [s for s in ids if US.match(s)]
Y = {}
with ThreadPoolExecutor(6) as p:
    for s, r in p.map(yh, us):
        if isinstance(r, str): m.setdefault("yerr", {})[s] = r
        else: Y[s] = r
print("yahoo", len(us), len(Y), round(time.time() - T0), {k: v for k, v in list(m.get("yerr", {}).items())[:80]})
json.dump({"dir": out, "yahoo": Y}, gzip.open("out/d/rows.json.gz", "wt")); print({k: (b[0][0][0], b[0][-1][0], len(b[0])) for k, b in list(out.items())[:20]})
