"""edge - do his lists add anything to an engine's own reading? Khalid, 2026-12-26: "implement those finding into all my different engines
where needed to enhance them". The lists whose record held are joined into two scores: the push toward an S&P 500 fall of 10% or more
within 26 weeks, and toward a stronger S&P 500 over 13. Each engine's own published history is then tested with and without that score,
every day anew: fitted before 2011, judged since. Only an engine the score helps in both periods is told so (data/watch-barometers/edge.json,
read by the alarm board and by the line jh-watch-edge.js puts on the engine's page). Its own score is never changed by this."""
from __future__ import annotations

import datetime as D
import re

import numpy as np

import grid as G
import model as M
import record as R
import topics

KEY = "data/watch-barometers/edge.json"
# page, the engine's name, its history, the column that is its headline reading, what that reading is, the topic of his lists it speaks about
ENGINES = [
    ("alarm-board", "Alarm board", "data/alarm-board-history.json", "blocks.black_swan.signs_on", "early signs on", "fall"),
    ("crisis-score", "Crisis score", "data/crisis-scorecard-history.json", "crisis_score", "crisis score", "fall"),
    ("decisions", "Final decisions", "data/decision-desk/history.json", "topics.spy", "S&P 500 call", "fall"),
    ("regime-verdict", "Regime verdict", "data/regime-verdict/history.json", "axes.risk", "risk reading", "fall"),
    ("combined-score", "Combined score", "data/combined-score/history.json", "assets.SPY[].1", "S&P 500 score", "fall"),
    ("buy-check", "Buy checklist", "data/buy-check/history.json", "gate", "market gate", "fall"),
    ("carry-trade", "Carry trade", "data/carry-trade/history.json", "cols.gauge", "unwind gauge", "fall"),
    ("vol-desk", "Volatility desk", "data/vol-desk/history.json", "weekly[].2", "VIX", "fall"),
    ("quant-tools", "Quant tools", "data/quant-tools/timing.json", "rai", "risk appetite index", "fall"),
    ("systematic-flows", "Systematic flows", "data/systematic-flows/history.json", "cta.cols.SPX", "trend funds' S&P 500 position", "fall"),
    ("regime-board", "Regime board", "data/regime-board/history.json", "readings.nfci", "financial conditions", "fall"),
    ("return-outlook", "Return outlook", "data/return-outlook/history.json", "calls[].2", "one-month call", "fall"),
    ("earnings-growth", "Earnings growth", "data/earnings-growth/history.json", "fields.net", "share of companies growing less falling", "recession"),
    ("smart-money-footprints", "Smart money", "data/smart-money-reads/history.json", "cols.crowd", "crowding reading", "fall"),
    ("ciss", "Systemic stress", "data/ciss-sovereign-history.json", "series.CISS_US.v", "US systemic stress", "fall"),
    ("liquidity", "Liquidity", "data/liquidity-history.json", "weekly.net", "net liquidity", "liquidity"),
    ("unemployment", "Unemployment", "data/unemployment/history.json", "us.UNRATE[].1", "unemployment rate", "recession"),
    ("manufacturing", "Manufacturing", "data/manufacturing/history.json", "world.USA[].1", "US factory confidence", "recession"),
    ("industry-cycle", "Industry cycle", "data/industry-cycle.json", "tide.0.history[].1", "tide", "recession"),
    ("fails-to-deliver", "Fails to deliver", "data/fails-to-deliver/market-history.json", "cols.n10k", "stocks with large fails", "fall"),
    ("em-baskets", "Emerging markets", "data/em-baskets/history.json", "s.EMFX.p[].1", "currency basket", "em"),
    ("fed-buying", "Fed buying", "data/fed-buying/history.json", "share", "share of Treasuries the Fed holds", "yields"),
    ("auctions", "Treasury auctions", "data/auction-lab/history.json", "cols.cov", "auction demand", "yields"),
    ("fx-matrix", "Currency matrix", "data/fx-matrix/history.json", "series.EUR.yc[].1", "euro's change on a year", "euro"),
    ("crypto-pressure", "Crypto pressure", "data/crypto-pressure/history.json", "rows[].1", "pressure reading", "crypto"),
    ("crypto-liquidity", "Stablecoins", "data/stablecoin-supply-history.json", "series[].total", "stablecoin supply", "crypto"),
    ("commodity-monitor", "Commodity monitor", "data/commodity-monitor/history.json", "weekly.CLUSD[].1", "oil price", "oil"),
]
DATED = re.compile(r"^(19|20)\d\d-\d\d(-\d\d)?")


def day(x):
    if isinstance(x, str) and DATED.match(x):
        return G.dn(x[:10] if len(x) >= 10 else x[:7] + "-28")
    return None


def when(k, v):
    """A list of dates under the name k as day numbers, or None: written out, or counted in days since 1970."""
    if day(v[0]) is not None and day(v[-1]) is not None:
        return [day(x) for x in v]
    if k in ("d", "dates", "days", "t", "x", "weeks", "months") and all(isinstance(x, int) and 0 < x < 30000 for x in (v[0], v[-1])) and v[0] < v[-1]:
        return v
    return None


def pick(doc, path):
    """(days, values) of one column. a.b.c names a list beside a list of dates of the same length (looked for on the way up); a.b[].2 names
    the third item of dated rows."""
    if "[]" in path:
        a, c = path.split("[].")
        for k in a.split("."):
            doc = doc[int(k) if isinstance(doc, list) else k]
        q = [(day(r[0]), r[int(c)]) for r in doc if isinstance(r, list) and len(r) > int(c)]
    else:
        up = []
        for k in path.split("."):
            up.append(doc)
            doc = doc[k]
        if isinstance(doc, dict):                                                  # {date: value}
            up, doc = [{"dates": list(doc)}], list(doc.values())
        dates = next((q for o in reversed(up) for k, v in o.items() if isinstance(v, list) and v and v is not doc and len(v) == len(doc) for q in [when(k, v)] if q), None)
        if dates is None:
            raise KeyError("no dates")
        q = list(zip(dates, doc))
    q = sorted((a, float(b)) for a, b in q if a is not None and isinstance(b, (int, float)))
    return np.array([a for a, _ in q]), np.array([b for _, b in q])


def weekly(g, d, v, keep=45):
    out = np.full(g.n, np.nan)
    if len(d):
        i = np.searchsorted(d, g.days, side="right") - 1
        ok = (i >= 0) & (g.days - d[np.maximum(i, 0)] <= keep)
        out[ok] = v[i[ok]]
    return out


def scores(A, V, cat):
    """The lists that hold, joined: {fall|up: (0 to 100 a week, their tags)}."""
    out = {}
    for name, o in (("fall", "fall"), ("up", "spx")):
        L, tags = [], []
        for l, r in A.items():
            if o in (r.get("on") or []) and r["v"] in V.get(l, {}):
                x = V[l][r["v"]][0]
                L.append(M.rank(x if r["tests"][o]["a"][0] > 0 else -x))
                tags.append(l)
        if L:
            with np.errstate(all="ignore"):
                P = np.stack(L)
                n = np.isfinite(P).sum(0)
                out[name] = (np.where(n > 0, np.nansum(P, 0) / np.maximum(n, 1), np.nan), tags)
    return out


def test(g, e, c, y, h, bounds):
    """The engine's reading e and the lists' score c on what followed. None when the shared life is too short."""
    ok = np.isfinite(e) & np.isfinite(c) & np.isfinite(y)
    i = np.flatnonzero(ok)
    if len(i) < 400:
        return None
    cut = G.dn(R.SPLIT)
    if (g.days[i] < cut).sum() < 200:
        cut = g.days[i[len(i) // 2]]
    a, b = i[g.days[i] < cut - 7 * h], i[g.days[i] >= cut]
    if len(a) < 150 or len(b) < 150:
        return None

    def fit(j, X):
        return np.linalg.lstsq(np.column_stack([np.ones(len(j))] + [x[j] for x in X]), y[j], rcond=None)[0]

    def say(w, X, j):
        return np.clip(np.column_stack([np.ones(len(j))] + [x[j] for x in X]) @ w, *bounds)
    t = [R.hac(R.resid(c[j], [e[j]]), R.resid(y[j], [e[j]]), h)[1] for j in (a, b)]
    base = ((y[b] - y[a].mean()) ** 2).sum()
    r = [1 - ((y[b] - say(fit(a, X), X, b)) ** 2).sum() / base for X in ([e], [e, c])]
    adds = bool(min(t) >= 2 and r[1] > max(0, r[0] + .005))       # and together they beat the usual odds since the cut
    out = {"from": int(G.iso(g.days[a[0]])[:4]), "cut": int(G.iso(cut)[:4]), "t": [round(float(x), 1) for x in t], "r": [round(100 * float(x), 1) for x in r], "adds": adds}
    n = g.n - 1
    if np.isfinite(e[n]) and np.isfinite(c[n]):
        out["alone"], out["both"] = (round(float(say(fit(i, X), X, np.array([n]))[0]), 4) for X in ([e], [e, c]))
    return out


def fifths(g, c, y):
    """What followed by fifth of the score, before and since the cut, with the usual outcome."""
    cut, out = G.dn(R.SPLIT), []
    for k in (g.days < cut, g.days >= cut):
        k = k & np.isfinite(c) & np.isfinite(y)
        q = np.minimum(c[k] // 20, 4)
        out.append({"all": round(float(y[k].mean()), 4) if k.any() else None, "q": [[round(float(y[k][q == i].mean()), 4) if (q == i).sum() >= 13 else None, int((q == i).sum())] for i in range(5)]})
    return out


def build(g, S, Y, read, tag, now, C=None):
    """S: scores(); Y: record.outcomes(); read(key) -> document or None; tag: list id -> [tag, name]."""
    doc = {"contract": "watch-edge.v1", "engine": "watch-barometers", "generated_at": now.isoformat(timespec="seconds"), "day": now.date().isoformat(),
           "words": {"fall": "an S&P 500 fall of 10% or more within 26 weeks", "up": "the S&P 500 over the next 13 weeks"}, "engines": []}
    for k, o in (("fall", "fall"), ("up", "spx")):
        if k in S:
            c, ids = S[k]
            y = Y[o][0]
            i = np.flatnonzero(np.isfinite(c))
            f = fifths(g, c, y)
            doc[k] = {"now": round(float(c[-1]), 1) if np.isfinite(c[-1]) else None, "lists": [[l] + tag[l] for l in ids], "fifths": f, "usual": f[1]["all"], "h": Y[o][1],
                      "hist": {"d0": int(g.days[i[0]]), "v": [None if not np.isfinite(x) else int(round(float(x))) for x in c[i[0]:]]} if len(i) else None}
    cache = {}
    outcome = {t[0]: t[5] for t in topics.TOPICS}
    for page, name, key, path, what, topic in ENGINES:
        row = {"page": page, "name": name, "what": what}
        try:
            cache[key] = cache[key] if key in cache else read(key)
            e = weekly(g, *pick(cache[key], path))
            for k, o, bounds in (("fall", "fall", (0.01, .95)), ("up", "spx", (-.3, .3))):
                if k in S:
                    q = test(g, e, S[k][0], Y[o][0], Y[o][1], bounds)
                    if q:
                        row[k] = q
            if topic in (C or {}):                                 # beside the lists that speak about what this engine speaks about
                y, h, _ = Y[outcome[topic]]
                odds = outcome[topic] in ("fall", "recession")
                q = test(g, e, C[topic][2], y, h, (.01, .95) if odds else (float(np.nanmin(y)), float(np.nanmax(y))))
                if q:
                    row["topic"] = dict(q, id=topic)
        except (KeyError, TypeError, IndexError, ValueError) as x:
            row["error"] = type(x).__name__
        doc["engines"].append(row)
    return doc
