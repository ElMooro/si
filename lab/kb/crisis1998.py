"""The 1998 crisis, once: the long record starts on December 31, 1997, and a base needs three years before it.  So for 1998 the setup is held against
older monthly prices of the stocks that are still listed today (Yahoo).  Companies that are gone are NOT in it, which flatters every figure, for the
setup and for similar stocks alike; the page says so.  Writes the private khalid-base-bank/v1/crisis-1998.json.gz, which record.py adds to its table.
    python3 scripts/khalid_bases/crisis1998.py [file with the prices already fetched]"""
import json
import os
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.join(ROOT, "aws", "shared")]
import numpy as np  # noqa: E402

import copp_gate as G  # noqa: E402
import kb_core as K  # noqa: E402
import kb_double as W2  # noqa: E402
import record as R  # noqa: E402
from kb_store import BANK, Store  # noqa: E402

FIRST, LAST, FROM, TO = 1980, 2003, "1998-01", "1998-12"


def fetch(s):
    import urllib.error
    import urllib.request
    from concurrent.futures import ThreadPoolExecutor
    tk = s.js("sharadar-bank/tickers.json.gz")
    i = {n: k for k, n in enumerate(tk["columns"])}
    names = sorted({r[i["ticker"]] for r in tk["rows"] if r[i["table"]] == "SEP" and (r[i["firstpricedate"]] or "9") < "1998-01-10" and r[i["isdelisted"]] == "N" and "Common Stock" in (r[i["category"]] or "")})

    def one(t):
        u = "https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=0&period2=1104537600&interval=1mo&events=split" % t.replace(".", "-")
        for k in range(3):
            try:
                q = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36"})
                d = json.loads(urllib.request.urlopen(q, timeout=20).read())["chart"]["result"][0]
                p, a = d["indicators"]["quote"][0], d["indicators"]["adjclose"][0]["adjclose"]
                return t, [[time.strftime("%Y-%m", time.gmtime(x + 43200)), p["open"][j], p["high"][j], p["low"][j], p["close"][j], a[j], p["volume"][j]] for j, x in enumerate(d["timestamp"])]
            except urllib.error.HTTPError as e:
                if e.code in (400, 404):
                    break
                time.sleep(3 * (k + 1))
            except Exception:  # noqa: BLE001
                time.sleep(1)
        return t, None
    with ThreadPoolExecutor(6) as ex:
        return {t: v for t, v in ex.map(one, names) if v}


def dense(old):
    months = ["%d-%02d" % (y, m) for y in range(FIRST, LAST + 1) for m in range(1, 13)]
    ix = {m: j for j, m in enumerate(months)}
    names = sorted(t for t, v in old.items() if sum(1 for r in v if r[0] < "1995-01" and r[4] and r[6]) >= 24)
    D = {"names": np.array(names), "months": months}
    for k in "o h l c a ao v d n z b".split():
        D[k] = np.full((len(names), len(months)), np.nan, np.float32)
    for i, t in enumerate(names):
        for m, o, h, lo, c, a, v in old[t]:
            j = ix.get(m)
            if j is None or not c or not a or not lo or not h:
                continue
            for k, x in zip("o h l c a ao v d n z b".split(), (o or c, h, lo, c, a, (o or c) * a / c, v or 0, (v or 0) * c, 21, 21 if v else 0, 0)):
                D[k][i, j] = x
    good = np.isfinite(D["c"])
    D["i0"], D["cnt"] = good.argmax(1), np.array([len(months) - g[::-1].argmax() - g.argmax() for g in good])
    return D


def main(file=None):
    import gzip
    s = Store()
    old = json.load(gzip.open(file)) if file else fetch(s)
    D = K.prep(dense(old))
    M, T = D["months"], len(D["months"])
    print(len(old), "answered,", len(D["names"]), "old enough")
    F = R.forward(D, {})
    key = R.groups(D, np.ones(len(D["names"]), bool), np.zeros(D["c"].shape, bool))
    P = R.peers(F, key)
    spx = {}
    f = s.js(BANK + "falls.json.gz")
    for d, p in f["spx"]:
        spx[d[:7]] = p
    sp = np.array([spx.get(m, np.nan) for m in M])
    S = {h: np.r_[sp[h:] / sp[:-h] - 1, np.full(h, np.nan)] for h in R.AHEAD}
    t = R.Test.__new__(R.Test)                                     # the same row of figures as the long test
    t.D, t.T, t.F, t.key, t.P, t.S, t.months = D, T, F, key, P, S, M
    t.worst_spy = np.array([np.nanmin(sp[j + 1:j + 13]) / sp[j] - 1 if j + 13 <= T else np.nan for j in range(T)])
    E = K.breakouts(D, K.bases(D), K.RULES, np.ones(len(D["names"]), bool))
    for e in E:
        e["first"], e["held"], e["fail"] = K.after(D, e)
    sw = G.switches(f["spx"])
    dx = s.js("asset-returns-bank/DX-Y.NYB.json.gz")
    dw = G.switches([(r[0], r[1]) for r in dx.get("px") or dx["rows"] if r[1]])

    def state(x, m):
        past = [q for q in x if q[0][:7] <= m]
        return past[-1][1] if past else None
    own = K.copp(D["c"])
    own = own > K.lag(own, 1)

    def four(x):                                                   # its sector's fund didn't exist before December 1998: three of the four rules
        return state(sw, M[x[1]]) == "r" and state(dw, M[x[1]]) == "f" and bool(own[x[0], x[1]])

    def two(x):
        c = D["c"][x[0], :x[1] + 1]
        r = [v for v in c if np.isfinite(v)]
        return len(r) > 12 and W2.at(W2.F.double_bottoms([float(v) for v in r]), len(r) - 1)[0] == W2.DONE
    i, j, rows = M.index(FROM), M.index(TO), []
    for lab, ev in (("breakout", [(e["a"], e["b"], e) for e in E]), ("held", [(e["a"], h, e) for e in E for h in e["held"]])):
        v = [x for x in ev if i <= x[1] <= j]
        rows.append(dict(crisis="1998", stage=lab, note="only stocks still listed today", all=t.stat(v, 5), open=t.stat([x for x in v if four(x)], 5), double=t.stat([x for x in v if two(x)], 5), single=t.stat([x for x in v if not two(x)], 5)))
    doc = {"rows": rows, "names": len(D["names"]), "made": time.strftime("%Y-%m-%d")}
    print(json.dumps(doc))
    s.put(BANK + "crisis-1998.json.gz", doc, private=True)
    return doc


if __name__ == "__main__":
    main(*sys.argv[1:2])
