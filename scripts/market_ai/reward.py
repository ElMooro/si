"""reward - where the most can be made for the least danger, across every kind of market, with the record of ranking them that way.

(Khalid, 2026-12-27: "best risk to reward markets"; 2026-12-17: "biggest gains smallest risk in all asset classes".)

Danger is measured by the average of the worst tenth of four-week outcomes, sized to how much the market swings now. What may be
gained is what a market in that place on the list went on to earn, learned from earlier years only. The way of ranking is chosen on
2003-2010 and judged on the years since."""
from __future__ import annotations

import numpy as np

import learn as L
import series as Q

HZ, YH, TOP = 28, 28 / 365.0, 5
WAYS = {"its long record": (1, 0, 0), "its trend": (0, 1, 0), "the AI's order": (0, 0, 1), "record and trend": (1, 1, 0), "record and AI": (1, 0, 1), "trend and AI": (0, 1, 1), "all three": (1, 1, 1)}


def zs(x):
    with np.errstate(all="ignore"):
        return (x - np.nanmean(x, 0)) / (np.nanstd(x, 0) + 1e-9)


def danger(std, days, cls):
    """[markets x weeks]: the average of the worst tenth of four-week outcomes, in units of its own swings, from earlier years only;
    a short record leans on its class."""
    yr, out = L.years(days), np.full(std.shape, np.nan)
    for Y in range(2000, int(yr.max()) + 1):
        tr = days + HZ < Q.dn("%d-01-01" % Y)
        te = yr == Y
        if not te.any():
            continue
        tail = lambda v: float(np.mean(np.sort(v)[:max(1, len(v) // 10)])) if len(v) >= 40 else None  # noqa: E731
        for c in set(cls):
            m = [i for i, k in enumerate(cls) if k == c]
            pool = std[m][:, tr]
            pc = tail(pool[np.isfinite(pool)])
            for i in m:
                v = std[i, tr]
                v = v[np.isfinite(v)]
                o = tail(v)
                a = o if pc is None else pc if o is None else (len(v) * o + 200 * pc) / (len(v) + 200)
                if a is not None:
                    out[i, te] = min(a, -.8)
    return out


def record(std_x, days):
    """a market's average four-week pay over bills for its swings, earlier years only, pulled toward the average of all."""
    out, yr = np.full(std_x.shape, np.nan), L.years(days)
    for Y in range(2000, int(yr.max()) + 1):
        tr, te = days + HZ < Q.dn("%d-01-01" % Y), yr == Y
        x = std_x[:, tr]
        n = np.isfinite(x).sum(1)
        with np.errstate(all="ignore"):
            m = np.nanmean(x, 1)
            a = np.nanmean(x)
        k = 520.0                                                          # ten years of weeks weigh as much as the average of all
        out[:, te] = ((n * np.nan_to_num(m) + k * a) / (n + k))[:, None]
    return out


def learned(score, std_x, days):
    """what a place on the list went on to earn (in units of swings) and how often it beat bills, from earlier years -> two arrays."""
    yr, e, p = L.years(days), np.full(score.shape, np.nan), np.full(score.shape, np.nan)
    for Y in range(2003, int(yr.max()) + 1):
        tr, te = days + HZ < Q.dn("%d-01-01" % Y), yr == Y
        s, y = score[:, tr], std_x[:, tr]
        ok = np.isfinite(s) & np.isfinite(y)
        if ok.sum() < 1500:
            continue
        s, y = s[ok], np.clip(y[ok], -4, 4)
        b = float(((s - s.mean()) * (y - y.mean())).sum() / ((s - s.mean()) ** 2).sum()) * .5         # half of what the past shows: such leads shrink
        a = y.mean()
        la, lb = L.logit((s - s.mean()) / (s.std() + 1e-9), (y > 0).astype(float), 200.0)
        e[:, te] = a + max(b, 0) * (score[:, te] - s.mean())
        p[:, te] = 1 / (1 + np.exp(-(la + lb * (score[:, te] - s.mean()) / (s.std() + 1e-9))))
    return e, p


def paper(score, loss, ret_x, days, lo, hi):
    """the first five of the list, each holding the same danger, four weeks at a time, against every market held the same way."""
    yr, a, b, t = L.years(days), [], [], []
    for off in range(4):
        for i in range(off, len(days), 4):
            if not lo <= yr[i] <= hi:
                continue
            ok = np.flatnonzero(np.isfinite(score[:, i]) & np.isfinite(loss[:, i]) & np.isfinite(ret_x[:, i]))
            if len(ok) < 12:
                continue
            f = lambda z: float((ret_x[z, i] / loss[z, i]).sum() / (1 / loss[z, i]).sum())  # noqa: E731
            a.append(f(ok[np.argsort(-score[ok, i], kind="mergesort")[:TOP]]))
            b.append(f(ok))
            t.append(i)
    if len(a) < 100:
        return None
    o = np.argsort(t, kind="mergesort")
    a, b, tt = np.array(a)[o], np.array(b)[o], np.array(t)[o]

    def st(x):
        w = []
        for off in range(4):
            c = np.cumprod(1 + x[(tt % 4) == off])
            w.append(float((c / np.maximum.accumulate(np.append(1, c))[1:] - 1).min()))
        return {"y": float((1 + x.mean()) ** 13 - 1), "sd": float(x.std() * np.sqrt(13)), "sharpe": float(x.mean() / max(x.std(), 1e-9) * np.sqrt(13)), "worst": float(np.mean(w)), "bad": float(np.mean(np.sort(x)[:len(x) // 10]))}
    g = a * (b.std() / max(a.std(), 1e-12)) - b
    return {"n": len(a), "list": st(a), "all": st(b), "luck": L.boot(g, 8)}


def parts(ids, own, vol, fwd, bill, days, cls, ai):
    """everything the ranking needs: own = assets.own()'s readings, ai = the AI's order, each year by a version that had not seen it."""
    ret_x = fwd - bill * YH
    std, std_x = fwd / (vol * np.sqrt(YH)), ret_x / (vol * np.sqrt(YH))
    dg = danger(std, days, cls)
    base = [zs(record(std_x, days)), zs(own[:, :, 3]), zs(ai)]
    loss = -dg * vol * np.sqrt(YH)

    def score(w):
        s = sum(k * np.nan_to_num(z) for k, z in zip(w, base)) / sum(w)
        ok = np.isfinite(loss)
        for k, z in zip(w, base):
            ok = ok & (np.isfinite(z) if k else True)
        return np.where(ok, s, np.nan)
    return {"ret_x": ret_x, "std_x": std_x, "loss": loss, "score": score, "danger": dg}


def study(pt, days):
    out = {}
    for k, w in WAYS.items():
        s = pt["score"](w)
        out[k] = {"dev": paper(s, pt["loss"], pt["ret_x"], days, 2003, L.UNSEEN - 1), "unseen": paper(s, pt["loss"], pt["ret_x"], days, L.UNSEEN, 2100)}
    return out


def choose(st):
    ok = {k: v for k, v in st.items() if v["dev"]}
    return max(ok, key=lambda k: ok[k]["dev"]["list"]["sharpe"]) if ok else "record and trend"


SHOWN = "gain for the danger"


def ratio(pt, way, vol, bill, days):
    """[markets x days]: what may be gained in four weeks, bills included, for each part of the likely loss: the order the page shows."""
    e, _ = learned(pt["score"](WAYS[way]), pt["std_x"], days)
    return (e * vol * np.sqrt(YH) + bill * YH) / pt["loss"]


def board(ids, names, cls, pt, vol, days, way, bill_now):
    """today's list: what may be gained and lost in four weeks on each market, best first."""
    s = pt["score"](WAYS[way])
    e, p = learned(s, pt["std_x"], days)
    out = []
    for i, a in enumerate(ids):
        if not (np.isfinite(s[i, -1]) and np.isfinite(e[i, -1])):
            continue
        sw = vol[i, -1] * np.sqrt(YH)
        z = pt["std_x"][i][np.isfinite(pt["std_x"][i])]
        up = np.sort(z)[-max(1, len(z) // 10):].mean()
        gain, loss = float(e[i, -1] * sw + bill_now * YH), float(pt["loss"][i, -1])
        out.append({"id": a, "name": names[a], "cls": cls[i], "score": round(float(s[i, -1]), 3), "gain": round(gain, 4), "loss": round(-loss, 4), "good": round(float(up * sw), 4), "odds": round(float(p[i, -1]), 4), "ratio": round(gain / loss, 3), "swings": round(float(vol[i, -1]), 4)})
    return sorted(out, key=lambda r: -r["ratio"])
