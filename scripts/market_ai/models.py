"""models - a taught version written down as plain numbers, so that every version ever used can be kept, compared and run again."""
from __future__ import annotations

import base64

import numpy as np

GROUPS = {"prices": "Market prices", "rates": "Interest rates", "credit": "Credit spreads", "volatility": "Volatility", "funding": "Funding, repo and auctions", "money": "Central bank money",
          "macro": "The economy, as first reported", "engines": "JustHodl's own scores", "positioning": "Positioning", "world": "World markets", "earnings": "Earnings", "insiders": "Insiders and buyers",
          "web": "News and the web", "brain": "Your brain notes"}


def _b(x):
    return base64.b64encode(np.asarray(x, dtype=np.float32).tobytes()).decode()


def _f(x):
    return np.frombuffer(base64.b64decode(x), dtype=np.float32).astype(np.float64)


def pack(f, names):
    """names: one text a column, 'reading|transform'."""
    if hasattr(f, "parts"):
        return {"k": "blend", "parts": [pack(g, names) for g in f.parts], "sc": f.sc}
    if hasattr(f, "booster"):
        return {"k": "trees", "n": [names[i] for i in f.ix], "m": f.booster.model_to_string()}
    return {"k": "line", "n": list(names), "w": _b(f.w), "mu": _b(f.mu), "b": f.ym}


def _take(doc, X, ix):
    """the columns the version was taught on; a reading that has gone since counts as missing."""
    out = np.full((len(X), len(doc["n"])), np.nan)
    for j, n in enumerate(doc["n"]):
        i = ix.get(n)
        if i is not None:
            out[:, j] = X[:, i]
    return out


def run(doc, X, ix):
    if doc["k"] == "blend":
        return np.mean([(run(p, X, ix) - m) / s for p, (m, s) in zip(doc["parts"], doc["sc"])], axis=0)
    Z = _take(doc, X, ix)
    if doc["k"] == "trees":
        import lightgbm as lgb
        return lgb.Booster(model_str=doc["m"]).predict(Z.astype(np.float32))
    return (np.nan_to_num(Z) - _f(doc["mu"])) @ _f(doc["w"]) + doc["b"]


def why(doc, x, ix):
    """how much each reading pushed one day's score, up or down -> {column name: push}."""
    out = {}
    if doc["k"] == "blend":
        for p, (_, s) in zip(doc["parts"], doc["sc"]):
            for n, v in why(p, x, ix).items():
                out[n] = out.get(n, 0) + v / s / len(doc["parts"])
        return out
    Z = _take(doc, x[None, :], ix)
    if doc["k"] == "trees":
        import lightgbm as lgb
        c = lgb.Booster(model_str=doc["m"]).predict(Z.astype(np.float32), pred_contrib=True)[0][:-1]
    else:
        c = ((np.nan_to_num(Z) - _f(doc["mu"])) * _f(doc["w"]))[0]
    return {n: float(v) for n, v in zip(doc["n"], c) if v}


MOVE = {"level": "", "chg28": ", 4-week change", "chg91": ", 3-month change", "chg364": ", change on a year"}


def leaned(push, ser, top=5):
    """-> {"groups": [[name, share of the whole push, net direction]], "readings": [[plain name, direction]]}."""
    g, tot = {}, sum(abs(v) for v in push.values()) or 1.0
    r = {}
    for n, v in push.items():
        sid, k = n.rsplit("|", 1)
        s = ser.get(sid)
        q = GROUPS.get(s.group if s is not None else "", "Other")
        a = g.setdefault(q, [0.0, 0.0])
        a[0] += abs(v)
        a[1] += v
        nm = (s.name if s is not None else sid) + MOVE.get(k, "")
        r[nm] = r.get(nm, 0) + v
    return {"groups": [[q, round(a / tot, 3), 1 if b > 0 else -1] for q, (a, b) in sorted(g.items(), key=lambda z: -z[1][0])][:8],
            "readings": [[n, 1 if v > 0 else -1] for n, v in sorted(r.items(), key=lambda z: -abs(z[1]))[:top]]}
