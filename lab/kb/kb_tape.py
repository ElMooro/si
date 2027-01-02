"""Days into months (pure): the packed monthly bank, and the day files since its last day on top of it.

A bank = names, i0 (place of the first month), cnt (months), months, last (its newest day) and one value a name and month for each of kb_core.COLS:
o h l c in today's share count, a and ao with dividends added back, v shares, d dollars, n sessions, z sessions with a trade, b data fault,
x the biggest one-day step up (1 = none), w the last five sessions' high over their low, less one, g the name's own Copp by the shared rule
(aws/shared/copp_gate.py) with the last finished week of the month: 1 rising, 0 falling, blank = no reading, dw and dm its double bottom on weeks and on months (kb_double):
0 none, 1 forming, 2 finished within 26 bars."""
import numpy as np

import kb_core as K

LAST_HL = 5


def steady(z):
    """wrong prices out of one name's days: a lone price between two that agree, a share count nobody recorded, a day's high or low far off"""
    z = {k: v.astype(np.float64).copy() for k, v in z.items()}
    c, d, n = z["c"], z["d"], len(z["c"])
    z["sv"] = d / c
    if n >= 3:
        r = np.ones(n)
        r[1:] = c[1:] / c[:-1]
        for i in np.nonzero((r > 1.8) | (r < 1 / 1.8))[0]:
            i = int(i)
            q = c[i] / c[i - 1]
            if not (q > 1.8 or q < 1 / 1.8):
                continue
            if i < n - 1 and d[i] < 5 * max(1.0, float(np.median(d[max(0, i - 60):i]))) and .7 < c[i + 1] / c[i - 1] < 1.43:
                for k in "ohlca":
                    z[k][i] = z[k][i - 1]
            elif (q > 3 or q < 1 / 3) and d[i] < 3 * max(1.0, float(np.median(d[max(0, i - 21):i]))):
                for k in "ohlca":
                    z[k][:i] *= q
                z["sv"][:i] /= q
    z["h"] = np.minimum(z["h"], np.maximum(z["o"], c) * 1.6)
    z["l"] = np.maximum(z["l"], np.minimum(z["o"], c) / 1.6)
    return z


def months_of(z, m, bad):
    """one name's days (o h l c a d sv) and the month each is in -> its monthly columns"""
    n = len(m)
    f = np.r_[0, np.nonzero(np.diff(m))[0] + 1]
    e = np.r_[f[1:], n] - 1
    a, c = z["a"], z["c"]
    step = np.ones(n)
    step[1:] = a[1:] / a[:-1]
    near = np.array([z["h"][max(0, q - LAST_HL + 1):q + 1].max() / max(1e-9, z["l"][max(0, q - LAST_HL + 1):q + 1].min()) - 1 for q in e])
    return {"m": m[f], "o": z["o"][f], "h": np.maximum.reduceat(z["h"], f), "l": np.minimum.reduceat(z["l"], f), "c": c[e], "a": a[e], "ao": (z["o"] * a / c)[f],
            "v": np.add.reduceat(z["sv"], f), "d": np.add.reduceat(z["d"], f), "n": (e - f + 1).astype(float), "z": np.add.reduceat((z["d"] > 0).astype(float), f),
            "b": np.maximum.reduceat(bad.astype(float), f), "x": np.maximum.reduceat(step, f), "w": near}


def own_copp(days, closes, m):
    """the shared Copp rule on one name's closes (day numbers), read at the end of each of its months"""
    import copp_gate as G
    out = np.full(len(np.unique(m)), np.nan)
    wk = G.weekly(list(zip(days.tolist(), closes.tolist())))
    c = G.copp(wk)
    if not c:
        return out
    st = G.states([v for _, v in c])
    fri = np.array([d + 4 for d, _ in c])
    e = np.r_[np.nonzero(np.diff(m))[0], len(m) - 1]
    k = np.searchsorted(fri, days[e], side="right") - 1
    for j, i in enumerate(k):
        if i >= 0 and st[i] and days[e[j]] - fri[i] < 12:
            out[j] = 1.0 if st[i] == "r" else 0.0
    return out


def falls(a, d, first, spans):
    """for each fall of the S&P 500 (places of its top and low): change from top to low, sessions until the old level was back (9999 = never), share
    of its sessions with a trade; blank where the name wasn't there on the first day"""
    out = np.full((len(spans), 3), np.nan, np.float32)
    n = len(a)
    for j, (p, q) in enumerate(spans):
        if p < first or p >= first + n:
            continue
        s, e = p - first, min(q, first + n - 1) - first
        out[j, 0], out[j, 2] = a[e] / a[s] - 1, (d[s:e + 1] > 0).mean()
        if q < first + n:
            k = np.nonzero(a[q - first:] >= a[s])[0]
            out[j, 1] = k[0] if len(k) else 9999
    return out


def pack(rows, months, last):
    """[(name, monthly columns)] -> a bank"""
    return dict({k: np.concatenate([r[k] for _, r in rows]).astype(np.float32) for k in K.COLS + ["m"]}, names=np.array([t for t, _ in rows]),
                i0=np.array([int(r["m"][0]) for _, r in rows]), cnt=np.array([len(r["m"]) for _, r in rows]), months=np.array(months), last=np.array(last))


def since(rows, day, last):
    """splits, payouts and new tickers dated after the bank and up to the newest day file"""
    splits, pays, new = {}, {}, {}
    for d, a, t, _, v, contra, *_x in rows:
        if day < d <= last:
            if a in ("split", "adrratiosplit") and v:
                splits.setdefault(t, []).append((d, float(v)))
            elif a in ("dividend", "spinoffdividend") and v:
                pays.setdefault(t, {})
                pays[t][d] = pays[t].get(d, 0.0) + float(v)
            elif a == "tickerchangefrom" and contra and contra != t:
                new[t] = contra
    return splits, pays, new


def extend(D, days, tail, splits, pays, renames):
    """D = dense bank up to its last day; tail = {day: {ticker: [open, high, low, close, shares, close with dividends, close as traded]}} for the days
    after it.  Changes D in place: closes the running month, opens new ones."""
    at = {t: i for i, t in enumerate(D["names"])}
    for new, old in renames.items():
        if old in at and new not in at and days and new in tail[days[-1]]:
            i = at.pop(old)
            at[new] = i
            D["names"] = np.array([new if j == i else x for j, x in enumerate(D["names"])])
    first_new = len(D["months"])
    for m in sorted({d[:7] for d in days} - set(D["months"])):
        D["months"].append(m)
        for k in (k for k in K.COLS if k in D):
            D[k] = np.concatenate([D[k], np.full((len(D["names"]), 1), np.nan, np.float32)], 1)
    col = {m: j for j, m in enumerate(D["months"])}
    for t, i in at.items():
        last = np.nonzero(np.isfinite(D["c"][i, :first_new]))[0]
        if not len(last):
            continue
        last = last[-1]
        sp = [(d, v) for d, v in splits.get(t, ()) if d <= (days[-1] if days else "")]
        f = float(np.prod([v for _, v in sp])) if sp else 1.0
        if f != 1:
            for k in "o h l c a ao".split():
                D[k][i] /= f
            D["v"][i] *= f
        p, a = float(D["c"][i, last]), float(D["a"][i, last])
        hl = []
        for d in days:
            r, j = tail[d].get(t), col[d[:7]]
            traded = r is not None and r[3] and r[3] > 0
            if traded:
                left = float(np.prod([v for q, v in sp if q > d])) if sp else 1.0
                px = (r[6] if len(r) > 6 and r[6] else r[3]) / left
                g = px / r[3]
                o, h, l, sh = (r[0] or r[3]) * g, (r[1] or r[3]) * g, (r[2] or r[3]) * g, (r[4] or 0) / g
                h, l = max(h, o, px), min(l, o, px)
                pay = pays.get(t, {}).get(d, 0.0)
                step = px / (p - pay if 0 < pay < .9 * p else p)
                h, l = min(h, 1.6 * max(o, px)), max(l, min(o, px) / 1.6)
            else:
                o = h = l = px = p
                sh, step = 0.0, 1.0
            a2 = a * step
            hl.append((h, l))
            if not np.isfinite(D["c"][i, j]):
                D["o"][i, j], D["h"][i, j], D["l"][i, j], D["ao"][i, j] = o, h, l, o * a2 / px
                for k in "v d n z b".split():
                    D[k][i, j] = 0
                D["x"][i, j] = 1
            D["h"][i, j], D["l"][i, j] = max(D["h"][i, j], h), min(D["l"][i, j], l)
            D["c"][i, j], D["a"][i, j] = px, a2
            D["v"][i, j] += sh
            D["d"][i, j] += sh * px
            D["n"][i, j] += 1
            D["z"][i, j] += 1 if sh > 0 else 0
            D["x"][i, j] = max(D["x"][i, j], step)
            D["w"][i, j] = max(q[0] for q in hl[-LAST_HL:]) / max(1e-9, min(q[1] for q in hl[-LAST_HL:])) - 1 if len(hl) >= LAST_HL else max(D["w"][i, j] if np.isfinite(D["w"][i, j]) else .1, h / l - 1)
            p, a = px, a2
    return D
