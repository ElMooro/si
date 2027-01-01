import json, gzip, sys
from concurrent.futures import ThreadPoolExecutor
sys.path[:0] = ["si/scripts/watch_barometers", "si/aws/shared"]
import feeds
R = feeds.Reader(); R.online = True; out = {}
ids = ["bisfx:%s:USD:D" % c for c in "CLP PKR ISK IDR PHP MAD HUF ILS RON PEN KRW TWD SGD INR SEK NOK DKK HKD THB MYR CZK PLN TRY BRL MXN ZAR COP RUB".split()] + ["COT:097741_F_L_NCNL", "COT:097741_F_NCNL", "cftc:legacy:097741:noncomm_net", "TVC:JXY", "TVC:MOVE", "INDEX:CPC"]
def f(i):
    try:
        d = R.L.fetch_series(i); return i, [(str(a)[:10], float(v)) for a, v in d["obs"] if v is not None]
    except Exception as ex: return i, repr(ex)[:200]
with ThreadPoolExecutor(6) as p:
    for i, o in p.map(f, ids):
        if isinstance(o, str): print("NO", i, o)
        else: out[i] = o; print(i, o[0], o[-1], len(o))
json.dump(out, gzip.open("out/d/bis.json.gz", "wt"))
