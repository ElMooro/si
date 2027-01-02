"""topics - his lists put together by what they speak about. Khalid, 2026-12-26: "enrich all my different engines from there. I have spent
years in these watchlists so i trust them a lot". One list alone rarely held up in both test periods; the lists of one subject, each counted
once and none picked for how it did, tell more. Every topic gets one reading (0 to 100, where the average of its lists stands in its own past), its history,
and what followed readings like it before 2011 and since. data/watch-barometers/topics.json is read by the board and by jh-watch-edge.js on
the page of every engine that speaks about the same thing (PAGES)."""
from __future__ import annotations

import json
import re
from pathlib import Path

import numpy as np

import grid as G
import model as M
import record as R

KEY = "data/watch-barometers/topics.json"
CR, FED = ("CR", "TB"), ("GL", "FD")


def about(s, groups=None, alarm=False):
    return lambda c, v: c["k"] == "b" and M.subject(c) == s and (groups is None or c["g"] in groups or (alarm and v == "alarm"))


# id, icon, the question, the answer high, the answer low, what it is tested on, 1 or -1 (high = the subject up or down), its lists, what counts as a hit, 1 when high is bad news
TOPICS = [
    ("fall", "CR", "Is a large fall in stocks near?", "Your crash lists are warning", "Your crash lists are calm", "fall", -1, about("spx", CR, True), "the S&P 500 fell 10% or more within 26 weeks", 1),
    ("stocks", "IX", "Do the signs favor stocks?", "The signs favor stocks", "The signs are against stocks", "spx", 1, about("spx", ("TB", "RO", "BS", "IX")), "the S&P 500 was higher 13 weeks later", 0),
    ("liquidity", "GL", "Is liquidity coming in?", "Liquidity is coming in", "Liquidity is draining", "spx", 1, about("spx", FED), "the S&P 500 was higher 13 weeks later", 0),
    ("breadth", "BS", "Are breadth and mood behind the market?", "Breadth and mood carry the market", "Breadth and mood are weak", "spx", 1, about("spx", ("BS",)), "the S&P 500 was higher 13 weeks later", 0),
    ("recession", "US", "Is a US recession near?", "The economy lists warn of a recession", "The economy lists see no recession", "recession", -1, about("rec"), "a US recession began within a year", 1),
    ("fedrate", "FD", "Are short rates heading up?", "Short rates look set to rise", "Short rates look set to fall", "us2y", 1, about("us2y"), "the US 2-year yield was higher 13 weeks later", 0),
    ("yields", "RT", "Are long yields heading up?", "Long yields look set to rise", "Long yields look set to fall", "us10y", 1, about("us10y"), "the US 10-year yield was higher 13 weeks later", 0),
    ("credit", "CD", "Is credit under stress?", "Credit is under stress", "Credit is calm", "credit", 1, about("credit"), "credit spreads were wider 13 weeks later", 1),
    ("inflation", "IN", "Is inflation heading up?", "Inflation looks set to rise", "Inflation looks set to cool", "cpi", 1, about("cpi"), "US inflation was higher 26 weeks later", 1),
    ("dollar", "DX", "Is the dollar getting stronger?", "The dollar is getting stronger", "The dollar is getting weaker", "dxy", 1, about("dxy"), "the dollar index was higher 13 weeks later", 0),
    ("yen", "FX", "Is the yen falling, and carry trades on?", "The yen is falling and carry trades are on", "The yen is rising and carry trades are closing", "jpy", 1, about("jpy"), "the dollar was higher against the yen 13 weeks later", 0),
    ("euro", "FX", "Is the euro rising?", "The signs favor the euro", "The signs are against the euro", "eur", 1, about("eur"), "the euro was higher 13 weeks later", 0),
    ("gold", "CM", "Do the signs favor gold?", "The signs favor gold", "The signs are against gold", "gold", 1, about("gold"), "gold was higher 13 weeks later", 0),
    ("oil", "CM", "Do the signs favor oil?", "The signs favor oil", "The signs are against oil", "oil", 1, about("oil"), "oil was higher 13 weeks later", 0),
    ("copper", "CM", "Does copper see growth?", "Copper and its miners see growth", "Copper and its miners see a slowdown", "copper", 1, about("copper"), "copper was higher 13 weeks later", 0),
    ("crypto", "CY", "Do the signs favor crypto?", "The signs favor crypto", "The signs are against crypto", "btc", 1, about("btc"), "Bitcoin was higher 13 weeks later", 0),
    ("housing", "HS", "Is US housing getting stronger?", "Housing looks set to pick up", "Housing looks set to slow", "housing", 1, about("housing"), "home building was higher 26 weeks later", 0),
    ("em", "CT", "Is money going into emerging markets?", "Money is going into emerging markets", "Money is leaving emerging markets", "em", 1, about("em"), "emerging-market stocks were higher 13 weeks later", 0),
    ("china", "CT", "Is China getting stronger?", "China looks stronger", "China looks weaker", "china", 1, about("china"), "Shanghai stocks were higher 13 weeks later", 0),
    ("world", "WE", "Is the rest of the world getting stronger?", "The rest of the world looks stronger", "The rest of the world looks weaker", "world", 1, about("world"), "world stocks outside the US were higher 13 weeks later", 0)]

# which topics an engine's page shows, the one it is mostly about first
PAGES = {
    "fall": "alarm-board crisis-score crisis blackswan-watch canaries tail-risk risk-radar risk-monitor risk-desk risk-gate risk-regime risk risk-engine stress systemic-stress global-stress jsi defcon hedge-planner "
            "drawdowns market-extremes top-signals early-signals horizons tail-hedge vol-desk volatility vix-curve vol-regime vol vol-radar vrp dealer-gamma gsi-calibration fragile-states-index geo-risk firm-stress dislocations "
            "vol-target-unwind leverage systematic-flows ciss sell hedge-pnl cross-asset cross-asset-rv analogs episode-compass regime-map",
    "stocks": "regime-verdict combined-score buy-check return-outlook sp500 spx-beaters market-map trend-engine trend-reversal trend-turns bottom-signals bottom capitulation-desk strategist allocator master-allocator cockpit leaders strong "
              "sectors sector-flow sector-tilt market-machine quant-tools smart-beta factor-regime earnings-growth equity-confluence index-movers best-trades asset-compass asset-picker pick-models ma200-radar market-leaders industry-cycle theme-heat "
              "livermore wyckoff-desk accumulation comeback vix-capitulation valuations value-bands predictability ml-predictions global-flow-desk portfolio-engine investor-styles",
    "breadth": "breadth-thrust market-internals sentiment aaii positioning cot-extremes smart-money-footprints retail-flow highs-lows momentum rotation-dashboard rotation-chains industry-rotation short-book dark-pool signal-board",
    "liquidity": "liquidity liq-indicators liquidity-reversal liquidity-capacity global-liquidity global-tide plumbing funding-plumbing repo fed-buying cb-injection central-banks ofr ny-fed nyfed-cmdi eurodollar inflows-outflows money-flow capital-flow "
                 "capital-inflows primary-dealers securities-held-outright stablecoin-flow flow-dates treasury-rehypo auction-crisis",
    "recession": "global-recession us-cycle cycle-clock global-cycle activity-nowcast macro-nowcast nowcast-desk economic-surprise econ-forecasts macro-leads macro-predict unemployment consumer-pulse manufacturing physical-economy "
                 "freight-pulse real-economy-tape us-data-desk regime-board regime bls census boom-board boom-radar boom-stage forward-orders materials-orders inventory-drawdown hiring-velocity financial-conditions quality-cycle capex-pulse econ-calendar macro-data",
    "fedrate": "fedwatch fomc fed-speak dealer-survey yield-curve",
    "yields": "bonds bond-desk bond-map world-curves term-premium auctions treasury-auctions treasury-desk treasury-buyers treasury-noise bond-vol auction-inputs futures-curves global-sovereign cost-of-capital",
    "credit": "credit-desk credit-before-equity cds cds-monitor ice-bofa-indices corpbonds debt-wall debt-due sovereign-stress sovereign-desk fdic-bankfind firm-risk-board private-markets",
    "inflation": "ppi-acceleration fao-food-price-index regime-verdict macro-data",
    "dollar": "dollar dxy dxy-predict dollar-indexes fx-matrix foreign-flows fx-research fifx-vol",
    "yen": "carry-trade yen-carry carry boj-detail",
    "euro": "ecb ecb-detail euro-fragmentation eu-dump-radar switzerland snb-detail",
    "gold": "gold-rotation metals-miners reserves-production",
    "oil": "commodity-monitor eia commodity-map pjm-grid",
    "copper": "commodity-monitor commodity-map metals-miners supply-chain bottleneck-boom",
    "crypto": "crypto-confluence crypto-emergence crypto-liquidity crypto-map crypto-narratives crypto-opportunities crypto-positioning crypto-pressure crypto-risk btc-cycle altseason alts-vs-btc onchain stablecoin-flow",
    "housing": "rents-housing construction-housing housing-predict-future housing-tv-extras fhfa-hpi",
    "em": "em-baskets global-markets world-indices korea-trade taiwan-revenue",
    "china": "china-money apac port-cargo portwatch import-canary",
    "world": "global-markets world-indices global-macro global-cycle macro-rooms physical-trade global-recession"}
EVERY = ("decisions", "start-of-day")                           # these speak about everything


def folded():
    """{a page that was folded: the page it is part of now}, from the site's own list."""
    try:
        F = json.loads((Path(__file__).resolve().parents[2] / "config/folded-pages.json").read_text())["pages"]
    except (OSError, ValueError, KeyError):
        return {}
    name = lambda x: re.sub(r"(/index)?\.html$|/$", "", re.split(r"[?#]", x)[0].strip("/"))  # noqa: E731
    F = {name(a): name(b) for a, b in F.items()}
    out = {}
    for a in F:
        b, n = F[a], 0
        while b in F and F[b] != b and n < 5:
            b, n = F[b], n + 1
        if b and b != a:
            out[a] = b
    return out


def pages():
    """{page: its topics, the one it is mostly about first}. A page that was folded into another gives it its topics, after the page's own."""
    own, late, F = {}, {}, folded()
    for t, p in PAGES.items():
        for x in p.split():
            to = own if x not in F else late
            a = to.setdefault(F.get(x, x), [])
            if t not in a:
                a.append(t)
    out = {x: (own.get(x, []) + [t for t in late.get(x, []) if t not in own.get(x, [])])[:max(4, len(own.get(x, [])))] for x in {**own, **late}}
    for x in EVERY:
        out[x] = [t[0] for t in TOPICS]
    return out


def reading(X, lids, sign):
    """The lists together: each one's place in its own past, turned to the topic's side, averaged, and that average placed in its own past."""
    Z = np.stack([M.rank(X[l] * sign) for l in lids])
    n = np.isfinite(Z).sum(0)
    with np.errstate(all="ignore"):
        c = np.where(n >= max(1, .4 * len(lids)), np.nanmean(np.where(n > 0, Z, 50), 0), np.nan)
    return c, M.rank(c)


def odds(g, r, y, cut):
    """How often the hit followed, by fifth of the reading, before and since the cut: [[usual, n], [[share, n] five times]] twice."""
    out = []
    for k in (g.days < cut, g.days >= cut):
        k = k & np.isfinite(r) & np.isfinite(y)
        q, hit = np.minimum(r[k] // 20, 4), y[k] > 0
        out.append([[round(float(hit.mean()), 3) if k.any() else None, int(k.sum())], [[round(float(hit[q == i].mean()), 3) if (q == i).sum() >= 13 else None, int((q == i).sum())] for i in range(5)]])
    return out


def verdict(o, q):
    """held: the highest fifth beat the lowest by 10 points or more in both periods, and the link was firm in both. leans: by 5 or more, the same way in both."""
    d = [p[1][4][0] - p[1][0][0] if p[1][4][0] is not None and p[1][0][0] is not None else None for p in o]
    if None in d or not q:
        return "short"
    t = q["a"][1], q["b"][1]
    return "held" if min(d) >= .1 and min(t) >= 1.65 else "leans" if min(d) >= .05 and min(t) >= 0 else "no"


def combine(g, X, cat, V, Y, T):
    """{topic: (list ids, average, reading)} for every topic with lists; V: list id -> its view."""
    out = {}
    for t in TOPICS:
        L = [l for l in X if t[7](cat[l], V.get(l))]
        if len(L) >= 2 and t[5] in Y:
            c, r = reading(X, L, t[6])
            r[~np.isfinite(T[t[5]] if t[5] in T else T["spx"])] = np.nan          # no reading of a market that did not trade yet
            out[t[0]] = L, c, r
    return out


CRASH = ("fall", "stocks", "breadth", "liquidity", "recession", "fedrate", "yields", "credit", "housing", "gold", "world", "em")            # subjects that a crash speaks about


def build(g, T, C, Y, index, docs, now, crash=None):
    row, out = {x["id"]: x for x in index}, []
    for t in TOPICS:
        if t[0] not in C:
            continue
        L, c, r = C[t[0]]
        y, h, s = Y[t[5]]
        i = np.flatnonzero(np.isfinite(r))
        if not len(i) or not np.isfinite(r[-1]):
            continue
        q = R.two(g, r, y, h, R.own_path(T, s))
        cut = q["cut"] if q else G.dn(R.SPLIT)
        o = odds(g, r, y, cut)
        at = lambda w: round(float(r[-1 - w]), 1) if np.isfinite(r[-1 - w]) else None
        say = []
        for l in L:
            x = row.get(l) or {}
            if x.get("ans"):
                say.append([l, x["t"], x["n"], x["ans"][2], x["ans"][0]])
        lit = [dict(z["now"], q=z["q"], list=l, ok=z["ok"]) for l in L for z in (docs[l].get("idea") or []) if (z.get("now") or {}).get("lit")]
        seen, one = set(), []
        for z in lit:
            if z["q"] not in seen:
                seen.add(z["q"])
                one.append(z)
        p = T[s]                                                        # the market itself, for the picture: every second week from 1990
        w = np.arange(g.n - 1, max(i[0], int(np.searchsorted(g.days, G.dn("1990-01-01")))) - 1, -2)[::-1]
        p = p if s in M.POINTS or s == "rec" else np.exp(p)
        out.append({"id": t[0], "g": t[1], "q": t[2], "hi": t[3], "lo": t[4], "hit": t[8], "bad": t[9], "o": t[5], "s": s, "sign": t[6], "h": h, "now": at(0), "m": at(4), "y": at(52),
                    "lists": say, "n": len(L), "cut": int(G.iso(cut)[:4]), "from": int(G.iso(g.days[i[0]])[:4]), "odds": o, "v": verdict(o, q), "t": [round(float(q[k][1]), 1) for k in "ab"] if q else None,
                    "crash": (crash or {}).get(t[0]), "own": [round(float(q[k][3]), 1) for k in "ab"] if q else None, "ideas": one,
                    "hist": {"d0": int(g.days[w[0]]), "step": 14, "v": [None if not np.isfinite(r[k]) else int(round(float(r[k]))) for k in w], "p": [None if not np.isfinite(p[k]) else float("%.4g" % p[k]) for k in w]}})
    return {"contract": "watch-topics.v1", "engine": "watch-barometers", "generated_at": now.isoformat(timespec="seconds"), "day": now.date().isoformat(), "topics": out, "pages": pages()}
