"""The 1998 crisis, once: the long record starts on December 31, 1997, and a base needs three years before it.  So for 1998 the setup is held against
the older monthly returns of the stocks still listed today that the Season engine already keeps (from 1988, closes with dividends, no volume and no
highs or lows).  Companies that are gone are NOT in it, which flatters every figure, for the setup and for similar stocks alike, and the breakout's
volume is unknown; the page says both.  Writes the private khalid-base-bank/v1/crisis-1998.json.gz, which record.py adds to its table.  No outside call.
    python3 scripts/khalid_bases/crisis1998.py"""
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

FIRST, LAST, FROM, TO = 1987, 2003, "1998-01", "1998-12"


def months_of(s):
    """{ticker: (first month as year * 12 + month - 1, its monthly returns in percent)} of the Season bank"""
    out = {}
    for n in range(48):
        for t, b in s.js("season-bank/v1/b/%02d.json.gz" % n)["t"].items():
            if b.get("k0") and b.get("r"):
                out[t] = (b["k0"], b["r"])
    return out


def dense(old):
    months = ["%d-%02d" % (y, m) for y in range(FIRST, LAST + 1) for m in range(1, 13)]
    names = sorted(t for t, (k, r) in old.items() if k < 1995 * 12)
    D = {"names": np.array(names), "months": months}
    for k in "o h l c a ao v d n z b".split():
        D[k] = np.full((len(names), len(months)), np.nan, np.float32)
    for i, t in enumerate(names):
        k0, r = old[t]
        j0, p = k0 - FIRST * 12, 100.0
        line = [(j0 - 1, p)]
        for q, x in enumerate(r):
            if x is None or not np.isfinite(x):
                break
            p *= 1 + x / 100
            line.append((j0 + q, p))
        for j, x in line:
            if 0 <= j < len(months):
                for k in "ohlca":
                    D[k][i, j] = x
                D["ao"][i, j], D["v"][i, j], D["d"][i, j], D["n"][i, j], D["z"][i, j], D["b"][i, j] = x, 0, 1e9, 21, 21, 0
    good = np.isfinite(D["c"])
    D["i0"], D["cnt"] = good.argmax(1), np.array([len(months) - g[::-1].argmax() - g.argmax() for g in good])
    return D


def main():
    s = Store()
    old = months_of(s)
    D = K.prep(dense(old))
    M, T = D["months"], len(D["months"])
    print(len(old), "names,", len(D["names"]), "old enough")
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
        rows.append(dict(crisis="1998", stage=lab, note="only stocks still listed today, breakout volume not known", all=t.stat(v, 5), open=t.stat([x for x in v if four(x)], 5), double=t.stat([x for x in v if two(x)], 5), single=t.stat([x for x in v if not two(x)], 5)))
    for r in rows:                                                 # a handful of months: no measure of certainty
        for k in ("all", "open", "double", "single"):
            r[k] = {a: b for a, b in r[k].items() if a not in ("t12", "t24")}
    doc = {"rows": rows, "names": len(D["names"]), "made": time.strftime("%Y-%m-%d")}
    print(json.dumps(doc))
    s.put(BANK + "crisis-1998.json.gz", doc, private=True)
    return doc


if __name__ == "__main__":
    main()
