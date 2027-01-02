"""Every US industry as its stocks lived it since 1998: month by month, companies that no longer trade included.

From the private Sharadar bank (his personal subscription; nothing licensed leaves it, only industry sums and averages): month-end closes with
dividends, market values and statements as first reported, each counted from the day after it became public.
Keeps boom-signs-bank/v1/panel.npz: months x industries, one layer a measure."""
import io
import math
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import numpy as np

sys.path[:0] = [os.path.dirname(os.path.abspath(__file__))]
import store as S  # noqa: E402
from industries import SAME  # noqa: E402

KEEP = ("Domestic Common", "ADR Common", "Canadian Common")
SKIP = {"Shell Companies", "None", None, ""}
FLOOR = 50.0            # millions of dollars of market value at the start of the month
CAP = 0.20              # the most one company may weigh in its industry
MIN_FIRMS = 4
FIELDS = ("revenue", "cor", "gp", "ebit", "inventory", "capex", "assets", "sharesbas", "receivables", "netinc", "ncfo", "rnd", "debt")


def months_between(a, b):
    y, m, out = int(a[:4]), int(a[5:7]), []
    while "%04d-%02d" % (y, m) <= b[:7]:
        out.append("%04d-%02d" % (y, m))
        y, m = (y, m + 1) if m < 12 else (y + 1, 1)
    return out


def newest(kind):
    y = date.today().year
    for q in (y, y - 1):
        k = [o["Key"] for pg in S.s3().get_paginator("list_objects_v2").paginate(Bucket=S.BUCKET, Prefix="sharadar-bank/%s/d/%d/" % (kind, q)) for o in pg.get("Contents") or []]
        if k:
            return max(k)
    raise RuntimeError("no day files of " + kind)


def market():
    """(stock prices, market values, S&P 500 fund, months, how much of the last month has passed): {ticker: {month: [day, close, dollars]}}.

    The month-end files are rewritten once a month, on about the 2nd.  The month after their last whole one is filled from the newest day file: that
    close against the last month-end's, with the splits and payouts since then counted."""
    docs = {k: S.doc("sharadar-bank/m/%s.json.gz" % k) for k in ("sep", "sfp", "mcap")}
    sep, sfp, cap = (docs[k]["t"] for k in ("sep", "sfp", "mcap"))
    known = docs["sep"]["as_of"][:10]
    months = [m for m in months_between("1997-12", max(sfp["SPY"])) if m < known[:7]]
    last, now = months[-1], months_between(months[-1], "2100-01")[1]
    act = {}
    for d, a, t, _, v, *_x in S.doc("sharadar-bank/actions.json.gz")["rows"]:
        if d and d > known and v and a in ("split", "adrratiosplit", "dividend", "spinoffdividend"):
            act.setdefault(t, []).append((d, a, float(v)))
    kd = newest("sep")
    day = kd[-18:-8]
    for src, dst in ((S.doc(kd), sep), (S.doc(newest("sfp")), sfp)):
        for t, r in src.items():
            p = (dst.get(t) or {}).get(last)
            if not p or not p[1] or r[3] is None or r[3] <= 0:
                continue
            base = p[1]
            for d, a, v in act.get(t, ()):
                if d <= day:
                    if "split" in a:
                        base /= v
                    elif v < .9 * r[3]:
                        base *= 1 - v / (r[3] + v)
            dst[t][now] = [day, r[3], r[3] * (r[4] or 0)]
            dst[t][last] = [p[0], base, p[2]]
            f = base / p[1]
            if abs(f - 1) > 1e-9:
                for m in dst[t]:
                    if m < last:
                        dst[t][m] = [dst[t][m][0], dst[t][m][1] * f] + list(dst[t][m][2:])
    for t, r in S.doc(newest("daily")).items():
        if r and r[0] and t in cap:
            cap[t][now] = [day, r[0]]
    gone = (date.fromisoformat(day) - date.fromisoformat(sfp["SPY"][last][0])).days
    return sep, cap, sfp["SPY"], months + [now], min(1., max(0.03, gone / 30.4)), day


def capped(w, cap=CAP):
    """weights that sum to one with none above the cap (or equal ones when there are too few names)"""
    w = w / w.sum()
    cap = max(cap, 1.0 / len(w))
    for _ in range(30):
        over = w > cap + 1e-12
        if not over.any():
            break
        room = 1 - cap * over.sum()
        rest = w[~over].sum()
        w = np.where(over, cap, w * (room / rest if rest > 0 else 0))
    return w


def quarters(doc, at, nm):
    """(months x fields) of the latest quarter known at each month's end, the same a year and half a year before, and its age"""
    q = []
    for cd, r in sorted((doc.get("quarters") or {}).items()):
        dk, end = str((r or {}).get("datekey") or "")[:10], str((r or {}).get("reportperiod") or cd)[:10]
        if len(dk) != 10 or len(end) != 10:
            continue
        try:
            e = date.fromisoformat(end)
            lag = (date.fromisoformat(dk) - e).days
        except ValueError:
            continue
        if 0 <= lag <= 200:
            q.append((e, dk[:7], [r.get(f) for f in FIELDS]))
    if len(q) < 5:
        return None
    ends = [x[0].toordinal() for x in q]
    V = np.array([[np.nan if v is None else float(v) for v in x[2]] for x in q])
    out = np.full((nm, 4, len(FIELDS)), np.nan)          # now, 2 quarters ago, 4 quarters ago, 6 quarters ago
    known = [at.get(x[1], -1 if x[1] < min(at) else nm) for x in q]
    for i in range(len(q)):
        a = max(0, known[i] + (0 if known[i] >= 0 else 1))           # public during month m: counted at that month's end
        for m in range(a, min(nm, a + 7)):
            back = [i]
            for days in (182, 365, 547):
                j = [k for k in range(i) if abs(ends[i] - ends[k] - days) <= 25]
                back.append(j[-1] if j else None)
            for s, j in enumerate(back):
                out[m, s] = V[j] if j is not None and known[j] <= m else np.nan
    return out


def main(log=print):
    t0 = time.time()
    tk = S.doc("sharadar-bank/tickers.json.gz")
    c = {n: i for i, n in enumerate(tk["columns"])}
    who = {}
    for x in tk["rows"]:
        if x[c["table"]] == "SEP" and str(x[c["category"]]).startswith(KEEP) and x[c["industry"]] not in SKIP:
            who[x[c["ticker"]]] = SAME.get(x[c["industry"]], x[c["industry"]])
    sep, cap, spy, months, part, day = market()
    at, nm = {m: i for i, m in enumerate(months)}, len(months)
    names = sorted(t for t in who if t in sep and t in cap)
    inds = sorted({who[t] for t in names})
    ix = {k: i for i, k in enumerate(inds)}
    log("stocks %d, industries %d, months %d (%s to %s), %.0f s" % (len(names), len(inds), nm, months[0], months[-1], time.time() - t0))
    P, M = np.full((len(names), nm), np.nan), np.full((len(names), nm), np.nan)
    for i, t in enumerate(names):
        for m, v in sep[t].items():
            if m in at and v and v[1] and v[1] > 0:
                P[i, at[m]] = v[1]
        for m, v in cap[t].items():
            if m in at and v and v[1]:
                M[i, at[m]] = v[1]
    del sep, cap                                       # two gigabytes nothing below reads
    R = np.full_like(P, np.nan)
    R[:, 1:] = np.clip(P[:, 1:] / P[:, :-1] - 1, -0.98, 3.0)
    g = np.array([ix[who[t]] for t in names])
    big = M >= FLOOR
    J = len(inds)
    out = {k: np.full((nm, J), np.nan) for k in ("ret", "ret_eq", "firms", "mcap", "gone")}
    for m in range(1, nm):
        ok = big[:, m - 1] & ~np.isnan(R[:, m])
        for j in range(J):
            k = np.nonzero(ok & (g == j))[0]
            out["firms"][m, j] = len(k)
            if len(k) >= MIN_FIRMS:
                out["ret"][m, j] = float((capped(M[k, m - 1]) * R[k, m]).sum())
                out["ret_eq"][m, j] = float(R[k, m].mean())
                out["mcap"][m, j] = float(M[k, m - 1].sum())
    sp = np.array([np.nan] + [spy[b][1] / spy[a][1] - 1 if a in spy and b in spy else np.nan for a, b in zip(months, months[1:])])
    log("prices done, %.0f s" % (time.time() - t0))

    ever = np.nanmax(np.where(np.isnan(M), 0, M), axis=1) >= FLOOR
    todo = [i for i in range(len(names)) if ever[i]]

    def fin(i):
        try:
            return i, quarters(S.doc("sharadar-bank/sf1/t/%s.json.gz" % names[i].replace("/", "_")), at, nm)
        except Exception:  # noqa: BLE001 - a stock without statements only leaves the sums
            return i, None
    f = {n: q for q, n in enumerate(FIELDS)}
    Q = np.full((len(names), nm, 4, len(FIELDS)), np.nan, np.float32)
    with ThreadPoolExecutor(64) as ex:
        n = 0
        for i, q in ex.map(fin, todo):
            if q is not None:
                Q[i], n = q, n + 1
    log("statements of %d of %d stocks, %.0f s" % (n, len(todo), time.time() - t0))
    A = {}

    def pair(name, fa, fb=None, sa=0, sb=2, w=None):
        """industry sum of a field now over the same companies' sum before"""
        L = np.full((nm, J), np.nan)
        x, y = Q[:, :, sa, f[fa]], Q[:, :, sb, f[fb or fa]]
        for m in range(nm):
            ok = big[:, m] & ~np.isnan(x[:, m]) & ~np.isnan(y[:, m])
            if fa not in ("inventory", "capex", "rnd"):
                ok &= (y[:, m] > 0)
            for j in range(J):
                k = ok & (g == j)
                if k.sum() >= MIN_FIRMS:
                    a, b = float(np.abs(x[k, m]).sum()), float(np.abs(y[k, m]).sum())
                    if b > 0:
                        L[m, j] = a / b - 1
        A[name] = L
        return L

    pair("sales_yoy", "revenue")
    pair("sales_yoy_2q", "revenue", sa=1, sb=3)
    pair("inv_yoy", "inventory")
    pair("capex_yoy", "capex")
    pair("assets_yoy", "assets")
    pair("recv_yoy", "receivables")
    pair("rnd_yoy", "rnd")

    def share(name, num, den, back):
        """industry ratio now minus the same companies' ratio before"""
        L = np.full((nm, J), np.nan)
        for m in range(nm):
            a, b, a0, b0 = (Q[:, m, s, f[v]] for s, v in ((0, num), (0, den), (back, num), (back, den)))
            ok = big[:, m] & ~np.isnan(a) & ~np.isnan(b) & ~np.isnan(a0) & ~np.isnan(b0) & (b > 0) & (b0 > 0)
            for j in range(J):
                k = ok & (g == j)
                if k.sum() >= MIN_FIRMS:
                    L[m, j] = float(a[k].sum() / b[k].sum() - a0[k].sum() / b0[k].sum())
        A[name] = L
    share("gross_margin_chg", "gp", "revenue", 2)
    share("op_margin_chg", "ebit", "revenue", 2)
    share("capex_to_sales_chg", "capex", "revenue", 2)

    def middle(name, fn):
        L = np.full((nm, J), np.nan)
        with np.errstate(all="ignore"):
            v = fn()
        v[~np.isfinite(v) | ~big] = np.nan
        for m in range(nm):
            for j in range(J):
                x = v[g == j, m]
                x = x[~np.isnan(x)]
                if len(x) >= MIN_FIRMS:
                    L[m, j] = float(np.median(x)) if not name.startswith("breadth") else float(np.mean(x > 0))
        A[name] = L
    s_, sh = f["revenue"], f["sharesbas"]
    middle("sales_mid", lambda: Q[:, :, 0, s_] / Q[:, :, 2, s_] - 1)
    middle("breadth_faster", lambda: (Q[:, :, 0, s_] / Q[:, :, 2, s_]) - (Q[:, :, 1, s_] / Q[:, :, 3, s_]))
    middle("breadth_growing", lambda: Q[:, :, 0, s_] / Q[:, :, 2, s_] - 1)
    middle("shares_mid", lambda: np.clip(Q[:, :, 0, sh] / Q[:, :, 2, sh] - 1, -.5, 2))
    middle("inv_minus_sales_mid", lambda: Q[:, :, 0, f["inventory"]] / Q[:, :, 2, f["inventory"]] - Q[:, :, 0, s_] / Q[:, :, 2, s_])
    middle("sales_yield", lambda: 4 * Q[:, :, 0, s_] / (M * 1e6))
    middle("breadth_profit", lambda: Q[:, :, 0, f["netinc"]].copy())
    bank = {"months": np.array(months), "inds": np.array(inds), "sp": sp, "part": np.array(part), "day": np.array(day)}
    bank.update({k: v.astype(np.float32) for k, v in dict(out, **A).items() if k != "gone"})
    b = io.BytesIO()
    np.savez_compressed(b, **bank)
    S.s3().put_object(Bucket=S.BUCKET, Key=S.ROOT + "panel.npz", Body=b.getvalue(), CacheControl="no-store")
    log("kept %.1f MB, %.0f s" % (len(b.getvalue()) / 1e6, time.time() - t0))
    return bank


def load():
    z = np.load(io.BytesIO(S.s3().get_object(Bucket=S.BUCKET, Key=S.ROOT + "panel.npz")["Body"].read()))
    return {k: z[k] for k in z.files}


if __name__ == "__main__":
    main()
