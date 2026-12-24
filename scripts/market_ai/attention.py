"""attention - how often people look a company up on Wikipedia, month by month: the web's view of the stocks.

Which article belongs to which ticker comes from Wikidata (its stock exchange listings); views from Wikimedia's open counter,
since July 2015. Numbers only. Kept in the private bucket and added to a month at a time."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import time
import urllib.parse

import numpy as np

import store as S

KEPT = S.PRIV + "web/lookups.json"
LIST = 'SELECT ?t ?a WHERE { ?c p:P414 ?s . ?s ps:P414 ?x ; pq:P249 ?t . VALUES ?x { wd:Q13677 wd:Q82059 wd:Q846626 } FILTER NOT EXISTS { ?s pq:P582 ?e } ?u schema:about ?c ; schema:isPartOf <https://en.wikipedia.org/> ; schema:name ?a . }'
VIEWS = "https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/%s/monthly/%s/%s"


def articles():
    d = json.loads(S.http("https://query.wikidata.org/sparql?format=json&query=" + urllib.parse.quote(LIST), 90, 2))
    out = {}
    for b in d["results"]["bindings"]:
        out.setdefault(b["t"]["value"].strip().upper(), b["a"]["value"])
    return out


def load(names, until, kept=None, log=print, budget=240):
    """names: tickers wanted; until: the last finished month. -> {"map": {ticker: article}, "v": {ticker: {month: views}}}."""
    k = kept or {"map": {}, "v": {}, "mapped": ""}
    t0 = time.time()
    if k.get("mapped", "") < until or not k["map"]:
        try:
            k["map"], k["mapped"] = dict(k["map"], **articles()), until
        except Exception as ex:  # noqa: BLE001
            log("company articles: %s" % type(ex).__name__)
    todo = [t for t in names if t in k["map"] and max(k["v"].get(t) or {"": 0}) < until]

    def one(t):
        have = k["v"].get(t) or {}
        a = max(have) if have else "2015-07"
        if time.time() - t0 > budget:
            return t, None
        try:
            x = json.loads(S.http(VIEWS % (urllib.parse.quote(k["map"][t].replace(" ", "_"), safe=""), a.replace("-", "") + "01", until.replace("-", "") + "28"), 30, 2)).get("items") or []
            time.sleep(0.05)
            return t, {"%s-%s" % (i["timestamp"][:4], i["timestamp"][4:6]): i["views"] for i in x}
        except Exception:  # noqa: BLE001
            return t, None
    with ThreadPoolExecutor(6) as ex:
        n = 0
        for t, v in ex.map(one, todo):
            if v:
                k["v"].setdefault(t, {}).update(v)
                n += 1
    log("lookups: %d companies have an article, %d asked, %d answered" % (len(k["map"]), len(todo), n))
    return k


def features(P, k):
    """{name: [names x months]}: lookups against a year before, and the last month against the quarter before it."""
    import stocks
    ms = P["months"]
    # a finished month's own count is known on its last day; the last column (today) may only use the month before
    use = [m if j < len(ms) - 1 or not P.get("has_today") else stocks.shift(m, -1) for j, m in enumerate(ms)]
    now, yr, q = (np.full(P["ok"].shape, np.nan) for _ in range(3))
    for i, t in enumerate(P["names"]):
        v = k["v"].get(t)
        if not v:
            continue
        g = lambda m: float(v[m]) if v.get(m) else np.nan  # noqa: E731
        for j, m in enumerate(use):
            if m >= "2015-07":
                now[i, j], yr[i, j] = g(m), np.mean([g(stocks.shift(m, -12 - z)) for z in (0, 1, 2)])
                q[i, j] = np.mean([g(stocks.shift(m, -z)) for z in (1, 2, 3)])
    with np.errstate(all="ignore"):
        return {"lookups against a year ago": stocks.rank(np.log(now / yr), P["ok"]), "jump in lookups last month": stocks.rank(np.log(now / q), P["ok"])}
