"""Every US stock since 1998, one row a stock: monthly return, size, dollars traded, what it reported (dated by filing) and what its insiders did.
Private: boom-signs-bank/v1/stocks.npz (licensed rows, never leaves the bank)."""
import io
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np

sys.path[:0] = [os.path.dirname(os.path.abspath(__file__))]
import panel as P  # noqa: E402
import store as S  # noqa: E402
from industries import SAME  # noqa: E402

FEATS = ("sales_yoy", "sales_faster", "gross_margin_chg", "op_margin_chg", "stock_less_sales", "assets_yoy", "capex_yoy", "shares_yoy", "sales_yield", "profit", "cash_less_profit", "margin")


def feats(q, M):
    """months x features from the quarters known then"""
    f = {n: i for i, n in enumerate(P.FIELDS)}
    g = lambda n, s: q[:, s, f[n]]  # noqa: E731
    with np.errstate(all="ignore"):
        rev, r1, r2, r3 = (np.where(g("revenue", s) > 0, g("revenue", s), np.nan) for s in range(4))
        A = np.where(g("assets", 0) > 0, g("assets", 0), np.nan)
        o = [rev / r2 - 1, (rev / r2) - (r1 / r3), g("gp", 0) / rev - g("gp", 2) / r2, g("ebit", 0) / rev - g("ebit", 2) / r2, g("inventory", 0) / g("inventory", 2) - rev / r2,
             A / g("assets", 2) - 1, np.abs(g("capex", 0)) / np.abs(g("capex", 2)) - 1, g("sharesbas", 0) / g("sharesbas", 2) - 1, 4 * rev / (M * 1e6), 4 * g("netinc", 0) / A,
             4 * (g("ncfo", 0) - g("netinc", 0)) / A, g("ebit", 0) / rev]
    x = np.stack(o, -1)
    x[~np.isfinite(x)] = np.nan
    return np.clip(x, -5, 50)


def main(log=print):
    t0 = time.time()
    tk = S.doc("sharadar-bank/tickers.json.gz")
    c = {n: i for i, n in enumerate(tk["columns"])}
    who = {x[c["ticker"]]: SAME.get(x[c["industry"]], x[c["industry"]]) for x in tk["rows"] if x[c["table"]] == "SEP" and str(x[c["category"]]).startswith(P.KEEP) and x[c["industry"]] not in P.SKIP}
    names_ = {x[c["ticker"]]: x[c["name"]] for x in tk["rows"] if x[c["table"]] == "SEP"}
    sep, cap, spy, months, part, day = P.market()
    at, nm = {m: i for i, m in enumerate(months)}, len(months)
    names = sorted(t for t in who if t in sep and t in cap)
    inds = sorted({who[t] for t in names})
    px, M, V = (np.full((len(names), nm), np.nan) for _ in range(3))
    for i, t in enumerate(names):
        for m, v in sep[t].items():
            if m in at and v and v[1] and v[1] > 0:
                px[i, at[m]], V[i, at[m]] = v[1], (v[2] or 0)
        for m, v in cap[t].items():
            if m in at and v and v[1]:
                M[i, at[m]] = v[1]
    del sep, cap
    use = np.nanmax(np.where(np.isnan(M), 0, M), 1) >= 150
    names, px, M, V = [n for n, u in zip(names, use) if u], px[use], M[use], V[use]
    R = np.full_like(px, np.nan)
    R[:, 1:] = np.clip(px[:, 1:] / px[:, :-1] - 1, -.98, 4)
    log("%d stocks ever worth $150 million or more, %.0f s" % (len(names), time.time() - t0))
    X = np.full((len(names), nm, len(FEATS)), np.nan, np.float16)

    def fin(i):
        try:
            q = P.quarters(S.doc("sharadar-bank/sf1/t/%s.json.gz" % names[i].replace("/", "_")), at, nm)
            return i, None if q is None else feats(q, M[i])
        except Exception:  # noqa: BLE001
            return i, None
    row = {t: i for i, t in enumerate(names)}
    B, L = np.zeros((len(names), nm), np.float32), np.zeros((len(names), nm), np.float32)

    def ins(m):
        try:
            d = S.doc("sharadar-bank/sf2/m/%s.json.gz" % m)
        except Exception:  # noqa: BLE001
            return m, None
        k = {n: i for i, n in enumerate(d["columns"])}
        return m, [(x[k["ticker"]], x[k["transactioncode"]], x[k["transactionvalue"]], x[k["ownername"]]) for x in d["rows"] if x[k["transactioncode"]] in ("P", "S")]
    with ThreadPoolExecutor(48) as ex:
        a = ex.map(fin, range(len(names)))
        b = ex.map(ins, [m for m in months if m >= "2008-01"])
        for i, q in a:
            if q is not None:
                X[i] = q
        n = 0
        for m, q in b:
            who_ = set()
            for t, code, v, o in q or ():
                if t in row and v and abs(v) >= 5000:
                    (B if code == "P" else L)[row[t], at[m]] += (o, t, code) not in who_       # people, not dollars
                    who_.add((o, t, code))
                    n += 1
    log("statements and %d insider trades read, %.0f s" % (n, time.time() - t0))
    sp = np.array([np.nan] + [spy[q][1] / spy[p][1] - 1 for p, q in zip(months, months[1:])])
    ix = {k: i for i, k in enumerate(inds)}
    b = io.BytesIO()
    np.savez_compressed(b, title=np.array([str(names_.get(t) or t) for t in names]), months=np.array(months), names=np.array(names), inds=np.array(inds), g=np.array([ix[who[t]] for t in names], np.int16), sp=sp, R=R.astype(np.float32), M=M.astype(np.float32),
                        V=V.astype(np.float32), X=X, buyers=B.astype(np.float16), sellers=L.astype(np.float16))
    S.s3().put_object(Bucket=S.BUCKET, Key=S.ROOT + "stocks.npz", Body=b.getvalue(), CacheControl="no-store")
    log("kept %.0f MB, %.0f s" % (len(b.getvalue()) / 1e6, time.time() - t0))


def load():
    z = np.load(io.BytesIO(S.s3().get_object(Bucket=S.BUCKET, Key=S.ROOT + "stocks.npz")["Body"].read()))
    return {k: z[k] for k in z.files}


def by_industry(z, inds):
    """industry signs that need single stocks: share near their one-year high, share above their ten-month average, insiders buying against selling"""
    R, M = z["R"].astype(float), z["M"]
    px = np.exp(np.nancumsum(np.log1p(np.nan_to_num(R)), 1))
    px[np.isnan(R)] = np.nan
    ok = M >= P.FLOOR
    hi = np.stack([np.nanmax(px[:, max(0, t - 11):t + 1], 1) if t else px[:, 0] for t in range(px.shape[1])], 1)
    avg = np.stack([np.nanmean(px[:, max(0, t - 9):t + 1], 1) for t in range(px.shape[1])], 1)
    age = np.cumsum(~np.isnan(R), 1)
    near, up = np.where(ok & (age >= 12), px >= .95 * hi, np.nan), np.where(ok & (age >= 12), px >= avg * (1 - 1e-9), np.nan)          # a price that stands still equals its average on every machine, whatever the rounding
    roll = lambda A, n: np.stack([A[:, max(0, t - n + 1):t + 1].sum(1) for t in range(A.shape[1])], 1)  # noqa: E731
    B, L = roll(z["buyers"].astype(float), 3), roll(z["sellers"].astype(float), 3)
    old = [str(x) for x in z["inds"]]
    out = {k: np.full((R.shape[1], len(inds)), np.nan) for k in ("near_high", "above_average", "insiders_buying")}
    first = [str(m) for m in z["months"]].index("2008-06")
    for j, n in enumerate(inds):
        if str(n) in old:
            k = z["g"] == old.index(str(n))
            if k.sum() >= 4:
                c = ok[k].sum(0)
                for nme, A in (("near_high", near), ("above_average", up)):
                    out[nme][:, j] = np.where(c >= 4, np.nanmean(A[k], 0), np.nan)
                b, s = (B[k] * ok[k]).sum(0), (L[k] * ok[k]).sum(0)
                v = np.where(c >= 4, (b + 1) / (b + s + 2), np.nan)
                v[:first] = np.nan
                out["insiders_buying"][:, j] = v
    return out
