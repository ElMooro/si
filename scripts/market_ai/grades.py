"""grades - every published prediction checked once, on the day its outcome is known, and never changed afterwards."""
from __future__ import annotations

import numpy as np

import assets as A
import features as F
import series as Q
import stocks as K
import targets as T

HS = (28, 91)


def macro(P, calls, done):
    """done: {'id|day': row}. A row: [day, odds published, usual odds, plain rival's odds, what happened, {recipe: odds}]."""
    days = np.array([Q.dn(c["as_of"]) for c in calls], dtype=np.int64)
    if not len(days):
        return 0
    ts = {t["id"]: t for t in T.macro_targets(dict(P, days=days))}
    n = 0
    for i, c in enumerate(calls):
        for m in c["macro"]:
            k, t = "%s|%s" % (m["id"], c["as_of"]), ts.get(m["id"])
            if k in done or t is None or not np.isfinite(t["y"][i]):
                continue
            done[k] = [c["as_of"], m["odds"], m["base"], m.get("rival"), int(t["y"][i]), m.get("trial") or {}]
            n += 1
    return n


def markets(P, calls, done):
    """order: did the markets called strongest do best? bands: how many of ten outcomes fell inside?"""
    n, last = 0, Q.dn(P["as_of"])
    for c in calls:
        d = Q.dn(c["as_of"])
        for h in HS:
            k = "assets%d|%s" % (h, c["as_of"])
            if k in done or d + h > last:
                continue
            r = {a["id"]: F.fwd(P["px"][a["id"]], np.array([d]), h)[0] for a in c["assets"] if a["id"] in P["px"]}
            a = [x for x in c["assets"] if np.isfinite(r.get(x["id"], np.nan))]
            if len(a) < 12:
                continue
            v = np.array([r[x["id"]] for x in a])
            s, m = np.array([x["score"] for x in a]), np.array([x["momentum"] if x["momentum"] is not None else np.nan for x in a])
            rk = lambda z: np.argsort(np.argsort(z))  # noqa: E731
            top = np.argsort(-s)[:len(a) // 3]
            b = [x["bands"].get(str(h)) for x in a]
            inside = [lo <= y <= hi for (lo, hi), y in ((z, y) for z, y in zip(b, v) if z)]
            f = np.isfinite(m)
            done[k] = [c["as_of"], round(float(np.corrcoef(rk(s), rk(v))[0, 1]), 3), round(float(v[top].mean()), 4), round(float(v.mean()), 4),
                       round(float(np.corrcoef(rk(m[f]), rk(v[f]))[0, 1]), 3) if f.sum() > 11 else None, int(sum(inside)), len(inside)]
            z = np.array([np.nan if x.get("frozen") is None else x["frozen"] for x in a], float)
            if np.isfinite(z).all():                                     # the copy from the first day, graded beside it
                done[k].append(round(float(np.corrcoef(rk(z), rk(v))[0, 1]), 3))
            n += 1
    return n


def names(kind, bank, day, since, private, done):
    """private: [(as_of, {"names": [...], "score": [...], "momentum": [...], "group": [...]})]. Group averages only; never one name's price."""
    n = 0
    for as_of, doc in private:
        for h in HS:
            k = "%s%d|%s" % (kind, h, as_of)
            to = Q.dn(as_of) + h
            if k in done or to > Q.dn(day) or not doc:
                continue
            px, _, had = K.prices_on(bank, doc["names"], [as_of, Q.ds(to)], since)
            r, got = px[:, 1] / px[:, 0] - 1, had[-1]
            gone = np.isfinite(px[:, 0]) & ~np.isfinite(px[:, 1])
            out = {}
            for g in sorted(set(doc["group"])) + (["all"] if len(set(doc["group"])) > 1 else []):
                i = np.array([a for a in range(len(r)) if np.isfinite(r[a]) and (g == "all" or doc["group"][a] == g)], dtype=int)
                if len(i) < 30:
                    continue
                s, mo = np.array(doc["score"], float)[i], np.array([np.nan if x is None else x for x in doc["momentum"]], float)[i]
                q, o, u = max(5, len(i) // 5), np.argsort(-s), np.argsort(-np.nan_to_num(mo, nan=-9))
                rk = lambda z: np.argsort(np.argsort(z))  # noqa: E731
                out[g] = {"n": len(i), "top": round(float(r[i][o[:q]].mean()), 4), "low": round(float(r[i][o[-q:]].mean()), 4), "all": round(float(r[i].mean()), 4),
                          "momentum": round(float(r[i][u[:q]].mean()), 4), "order": round(float(np.corrcoef(rk(s), rk(r[i]))[0, 1]), 3),
                          "beat": round(float(np.mean(r[i][o[:q]] > np.median(r[i]))), 3), "ways": {}}
                for w, v in (doc.get("ways") or {}).items():               # every way of picking on trial, graded beside the one in use
                    z = np.array([np.nan if x is None else x for x in v], float)[i]
                    f = np.isfinite(z)
                    if f.sum() >= 30:
                        out[g]["ways"][w] = round(float(np.corrcoef(rk(z[f]), rk(r[i][f]))[0, 1]), 3)
            if out:
                done[k] = [as_of, got, int(gone.sum()), out]
                n += 1
    return n


def summary(done):
    """-> what the page shows: per prediction, graded days and the average miss of the published odds, the usual odds and the rival."""
    out, live = {}, {}
    for k, r in done.items():
        i = k.split("|")[0]
        if isinstance(r[-1], dict) and not i.startswith(("stocks", "funds")):
            z = out.setdefault(i, {"days": 0, "miss": 0.0, "usual": 0.0, "rival": 0.0, "happened": 0})
            y = r[4]
            z["days"] += 1
            z["happened"] += y
            z["miss"] += (r[1] - y) ** 2
            z["usual"] += (r[2] - y) ** 2
            z["rival"] += ((r[3] if r[3] is not None else r[2]) - y) ** 2
            for q, p in r[5].items():
                g = live.setdefault(i, {}).setdefault(q, [0.0, 0])
                g[0] += (p - y) ** 2
                g[1] += 1
    for z in out.values():
        for k in ("miss", "usual", "rival"):
            z[k] = round(z[k] / z["days"], 4)
    return out, {i: {q: (a / n, n) for q, (a, n) in v.items()} for i, v in live.items()}


def ways(done, kind, h):
    """{way of picking: (average order over its graded days, days)} for one kind and horizon, on the whole group."""
    z = {}
    for k, r in done.items():
        if k.startswith("%s%d|" % (kind, h)):
            for w, v in ((r[3].get("all") or {}).get("ways") or {}).items():
                z.setdefault(w, []).append(v)
    return {w: (float(np.mean(v)), len(v)) for w, v in z.items()}
