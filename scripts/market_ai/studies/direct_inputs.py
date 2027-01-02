#!/usr/bin/env python3
"""study - does reading FRED's numbers from their own publishers change what the market AI learns from or predicts (Khalid,
2026-12-24)? Reads everything twice, once from FRED alone and once from the publishers with FRED beside them, and compares every
reading and every laid-out column, 1993-2010 and the unseen years 2011+ apart. Writes nothing; prints ids, dates and counts."""
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts/market_ai"))
import numpy as np


def main():
    import features as X
    import series as Q
    import sources
    keep, t = {}, time.time()
    real = sources.S.get
    sources.S.get = lambda key, *a, **k: keep.setdefault(key, real(key, *a, **k)) if "warm/direct" not in key else real(key, *a, **k)
    raw, ask = {}, sources.fred

    def once(sid, key, **k):
        q = (sid, tuple(sorted(k.items())))
        if q not in raw:
            raw[q] = ask(sid, key, **k)
        return raw[q]
    sources.fred = once
    out = {}
    for on in (False, True):
        sources.DIRECT_ON = on
        out[on] = sources.load(lambda s: print("  ", s) if "fred" in str(s).lower() else None)
        print("direct %s: %d series, %.0f s" % (on, len(out[on][0]), time.time() - t), flush=True)
        print("  said:", [n for n in out[on][2] if "readings" not in n][:12], flush=True)
        for s in ("ICSA", "CCSA"):
            try:
                print("  %s: %s" % (s, [(len(p), p[0], p[-1], w) for p, w in [sources.both(s, sources.fred_key())]]), flush=True)
            except Exception as ex:  # noqa: BLE001
                print("  %s: %s %s" % (s, type(ex).__name__, str(ex)[:80].split("api_key")[0]), flush=True)
    a, b = out[False][0], out[True][0]
    print("only in one:", sorted(set(a) ^ set(b)))
    own = [k for k in b if "beside" in b[k].source]
    print("%d of %d FRED readings now come from their publisher" % (len(own), sum(1 for k in a if k.startswith("fred:") and a[k].source != "FRED vintages")))
    for k in sorted(a):
        if k in b and (len(a[k].t) != len(b[k].t) or not np.allclose(a[k].v, b[k].v, rtol=1e-9)):
            x, y = dict(zip(a[k].t, a[k].v)), dict(zip(b[k].t, b[k].v))
            d = [q for q in x if q in y and abs(x[q] - y[q]) > 1e-9 * max(1, abs(x[q]))]
            print("%s | %s | FRED %d to %s | both %d to %s | %d shared days differ, largest %.4g, last %s" % (
                k, b[k].source, len(x), Q.ds(a[k].t[-1]), len(y), Q.ds(b[k].t[-1]), len(d), max([abs(x[q] - y[q]) for q in d] + [0]), Q.ds(max(d)) if d else "-"))
    day = max(p[-1][0] for p in out[True][1].values() if p[-1][0] <= time.strftime("%Y-%m-%d"))
    days = X.with_newest(X.grid(day))
    (xa, na), (xb, nb) = X.layout(a, days), X.layout(b, days)
    print("columns: FRED alone %d, with the publishers %d, only in one %s" % (len(na), len(nb), sorted(set(na) ^ set(nb))[:12]))
    both = [n for n in na if n in set(nb)]
    A, B = xa[:, [na.index(n) for n in both]], xb[:, [nb.index(n) for n in both]]
    gap = np.where(np.isfinite(A) & np.isfinite(B), np.abs(A - B), np.where(np.isfinite(A) == np.isfinite(B), 0, 9.0))
    cut = Q.dn("2011-01-01")
    for nm, m in (("1993-2010", days < cut), ("2011 on, unseen", (days >= cut) & (days < days[-1])), ("today", days == days[-1])):
        g = gap[m]
        print("%s: %d of %d cells differ by over 0.001, largest %.4g" % (nm, int((g > 1e-3).sum()), g.size, g.max() if g.size else 0))
    worst = sorted(((float(gap[:, i].max()), int((gap[:, i] > 1e-3).sum()), both[i]) for i in range(len(both))), reverse=True)[:25]
    for w in worst:
        if w[0] > 1e-3:
            print("  %s largest %.3g on %d days" % (w[2], w[0], w[1]))
    print("%.0f s" % (time.time() - t))


if __name__ == "__main__":
    main()
