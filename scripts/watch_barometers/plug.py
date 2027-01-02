"""plug - his lists inside the engines' own scores. Khalid, 2026-12-27: "Next add all the different findings and warning and predictions and
plug them in the corresponding engines to enhance them and make them better and smarter".

Once a day, for free, every engine whose reading has a long enough past is tested with and without his lists on what followed. The lists' say on
one question is an average of three things, none of them picked for how it did here: the subject's reading (topics.py), all his lists weighted by
how each had done up to the start of that year, and, for a fall in stocks, the share of tickers that had turned on the lists that did better than
luck before the last crash known at the time. It gets a third of the say, the engine keeps two thirds, and the mix is put back on the engine's
own scale, so its lines and bands keep their meaning.

It goes in only where it made the engine better at its own job since 2011, in both halves of those years, with 2008 and Covid left out as well,
and in nine of ten redrawn pasts; the engine must then also beat a coin. It leaves by itself when the gain goes (still()). A figure of one day
a month is only tested on the days it was drawn: read in between, it would lose to anything fresher.

Writes data/watch-barometers/plug.json (engines read it through aws/shared/watch_plug.py), plug/<page>.json (the picture on the engine's page)
and plug-record.json (both readings, every day from 2026-12-27 on: the only test that cannot flatter)."""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np

import edge
import grid as G
import model as M
import record as R
import topics

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "aws/shared"))
import watch_plug as W  # noqa: E402

KEY, DIR, RECORD = W.KEY, "data/watch-barometers/plug/", "data/watch-barometers/plug-record.json"
SHARE, RULES = 1 / 3, 1
SINCE, HALF = "2011-01-01", "2019-01-01"
CRASH = (("2007-04-09", "2009-03-09"), ("2019-08-19", "2020-03-23"))                       # half a year before each top to the low
FALLS = [["2000-03-24", "2002-10-09"], ["2007-10-09", "2009-03-09"], ["2011-04-29", "2011-10-03"], ["2015-05-21", "2016-02-11"], ["2018-09-20", "2018-12-24"],
         ["2020-02-19", "2020-03-23"], ["2022-01-03", "2022-10-12"], ["2025-02-19", "2025-04-08"]]
SCORE, REPLAY = "data/crisis-score.json", "data/crisis-scorecard-history.json"
# id, page, name, its reading in words, its history, the column, 1 when high means more of the outcome, the outcome, what it is to the engine:
# "in" - the engine's own warning or call, the lists go into it; "beside" - the engine measures something, its measure stays, the warning made of
# both stands beside it on the page
ENGINES = [
    ("crisis-score", "crisis-score", "Crisis score", "crisis score", REPLAY, "crisis_score", 1, "fall", "in"),
    ("canaries", "canaries", "Canary war room", "share of canaries firing", "data/canary-record.json", "barometer.months[].per_mechanism", 1, "fall", "in"),
    ("decisions", "decisions", "Final decisions", "S&P 500 call", "data/decision-desk/history.json", "topics.spy", -1, "fall", "in"),
    ("regime-verdict", "regime-verdict", "Regime verdict", "risk reading", "data/regime-verdict/history.json", "axes.risk", -1, "fall", "in"),
    ("smart-money", "smart-money-footprints", "Smart money", "crowding reading", "data/smart-money-reads/history.json", "cols.crowd", 1, "fall", "beside"),
    ("alarm-signs", "alarm-board", "Alarm board", "early signs on", "data/alarm-board-history.json", "blocks.black_swan.signs_on", 1, "fall", "beside"),
    ("alarm-stress", "alarm-board", "Alarm board: stress", "stress score", "data/alarm-board-history.json", "blocks.stress.score", 1, "fall", "beside"),
    ("alarm-liquidity", "alarm-board", "Alarm board: liquidity", "liquidity score", "data/alarm-board-history.json", "blocks.liquidity.score", 1, "fall", "beside"),
    ("carry-trade", "carry-trade", "Carry trade", "unwind gauge", "data/carry-trade/history.json", "cols.gauge", 1, "fall", "beside"),
    ("rai", "quant-tools", "Quant tools: risk appetite", "risk appetite index", "data/quant-tools/timing.json", "rai", -1, "fall", "beside"),
    ("turbulence", "quant-tools", "Quant tools: turbulence", "turbulence", "data/quant-tools/market.json", "turb_pct", 1, "fall", "beside"),
    ("skew", "tail-risk", "Skew", "price of crash insurance", "data/quant-tools/timing.json", "skew_pct", 1, "fall", "beside"),
    ("systemic", "systemic-stress", "Systemic stress", "stress score", REPLAY, "readings.systemic_stress", 1, "fall", "beside"),
    ("eurodollar", "eurodollar", "Eurodollar stress", "stress reading", REPLAY, "readings.eurodollar_stress", 1, "fall", "beside"),
    ("credit-stress", "credit-desk", "Credit stress", "stress reading", REPLAY, "readings.credit_stress", 1, "fall", "beside"),
    ("jsi", "jsi", "JustHodl stress index", "stress index", REPLAY, "readings.jsi_spine", 1, "fall", "beside"),
    ("global-stress", "global-stress", "Global stress", "stress reading", REPLAY, "readings.global_stress", 1, "fall", "beside"),
    ("plumbing", "funding-plumbing", "Funding plumbing", "plumbing stress", REPLAY, "readings.funding_plumbing_fixed", 1, "fall", "beside"),
    ("bank-stress", "stress", "Bank stress", "bank stress score", REPLAY, "readings.bank_stress", 1, "fall", "beside"),
    ("crisis-composite", "crisis", "Crisis composite", "composite", REPLAY, "readings.crisis_composite", 1, "fall", "beside"),
    ("ciss-us", "ciss", "Systemic stress, US", "ECB stress index for the US", "data/ciss-sovereign-history.json", "series.CISS_US.v", 1, "fall", "beside"),
    ("gssi", "sovereign-desk", "Sovereign stress", "stress index", "data/sovereign-gssi.json", "series_weekly[].v", 1, "fall", "beside"),
    ("conditions", "regime-board", "Regime board", "financial conditions", "data/regime-board/history.json", "readings.nfci", 1, "fall", "beside"),
    ("vix", "vol-desk", "Volatility desk", "VIX", "data/vol-desk/history.json", "weekly[].2", 1, "fall", "beside"),
    ("cta", "systematic-flows", "Systematic flows", "trend funds' S&P 500 position", "data/systematic-flows/history.json", "cta.cols.SPX", -1, "fall", "beside"),
    ("outlook-6m", "return-outlook", "Return outlook", "six-month call", "data/return-outlook/history.json", "calls[].4", -1, "fall", "beside"),
    ("buy-check", "buy-check", "Buy checklist", "weighted market rules", "data/buy-check/history.json", "lean", -1, "fall", "beside"),
    ("earnings", "earnings-growth", "Earnings growth", "companies growing less falling", "data/earnings-growth/history.json", "fields.net", -1, "fall", "beside"),
    ("margin", "leverage", "Leverage", "margin debt", "data/leverage-pulse.json", "margin.series[].1", 1, "fall", "beside"),
    ("dix", "dark-pool", "Dark pools", "dark pool buying", "data/dix-history.json", "dix_pct", 1, "spx", "beside"),
    ("outlook-1m", "return-outlook", "Return outlook", "one-month call", "data/return-outlook/history.json", "calls[].2", 1, "spx", "beside"),
    ("fear", "sentiment", "Smart money: fear", "fear gauge", "data/smart-money-reads/history.json", "cols.fear", 1, "spx", "beside"),
    ("turns", "trend-turns", "Trend turns", "markets turning up less down", "data/trend-turns.json", "breadth[].markets", 1, "spx", "beside"),
    ("dd-qqq", "decisions", "Final decisions: Nasdaq", "Nasdaq 100 call", "data/decision-desk/history.json", "topics.qqq", 1, "spx", "beside"),
    ("dd-efa", "decisions", "Final decisions: stocks abroad", "call on stocks abroad", "data/decision-desk/history.json", "topics.efa", 1, "world", "beside"),
    ("dd-eem", "decisions", "Final decisions: emerging markets", "call on emerging markets", "data/decision-desk/history.json", "topics.eem", 1, "em", "beside"),
    ("dd-bonds", "decisions", "Final decisions: bonds", "call on long Treasuries", "data/decision-desk/history.json", "topics.bonds", 1, "-us10y", "beside"),
    ("dd-gold", "decisions", "Final decisions: gold", "gold call", "data/decision-desk/history.json", "topics.gold", 1, "gold", "beside"),
    ("dd-oil", "decisions", "Final decisions: oil", "oil call", "data/decision-desk/history.json", "topics.oil", 1, "oil", "beside"),
    ("dd-copper", "decisions", "Final decisions: copper", "copper call", "data/decision-desk/history.json", "topics.copper", 1, "copper", "beside"),
    ("dd-btc", "decisions", "Final decisions: Bitcoin", "Bitcoin call", "data/decision-desk/history.json", "topics.btc", 1, "btc", "beside"),
    ("rv-inflation", "regime-verdict", "Regime verdict: inflation", "inflation reading", "data/regime-verdict/history.json", "axes.inflation", 1, "cpi", "beside"),
    ("rv-credit", "regime-verdict", "Regime verdict: credit", "credit reading", "data/regime-verdict/history.json", "axes.credit", -1, "credit", "beside"),
    ("rv-rates", "regime-verdict", "Regime verdict: rates", "rates reading", "data/regime-verdict/history.json", "axes.rates", 1, "us10y", "beside"),
    ("world-dev", "world-indices", "World indexes", "markets booming less dumping", "data/world-indices.json", "history.developed.net", 1, "world", "beside"),
    ("world-em", "em-baskets", "Emerging markets", "markets booming less dumping", "data/world-indices.json", "history.emerging.net", 1, "em", "beside"),
    ("btc-band", "onchain", "Bitcoin's cycle band", "cycle band", "data/onchain-ratios.json", "cycle_bands.history_weekly[].1", -1, "btc", "beside")]
# the combined score's markets, a class at a time: one market that happens to do well proves nothing, so a class is judged whole. Bought by the
# score with his lists in it, the top third of the board earned no more (0.04% less a quarter since 2011), so its buys and sells stay its own
CLASSES = {"Stocks abroad": {"EFA": "world", "EWJ": "nikkei", "^N225": "nikkei", "^GDAXI": "world", "^FTSE": "world", "^FCHI": "world", "^GSPTSE": "world", "^AXJO": "world", "^HSI": "hsi"},
           "Emerging markets": {"EEM": "em", "^BVSP": "em", "^KS11": "em"}, "US stocks": {"SPY": "spx", "QQQ": "spx", "IWM": "spx", "MDY": "spx"},
           "US sectors": {k: "spx" for k in "XLK XLF XLV XLY XLP XLI XLE XLU XLB VNQ".split()}, "Bonds": {k: "-us10y" for k in "TLT IEF UST10Y UST30Y TIP LQD".split()},
           "Risky bonds": {"HYG": "-credit", "EMB": "-credit"}, "Metals": {"GLD": "gold", "GCUSD": "gold", "SIUSD": "gold", "HGUSD": "copper"}, "Oil": {"CLUSD": "oil"},
           "Currencies": {"DX-Y.NYB": "dxy", "FX:EUR": "eur", "FX:GBP": "-dxy", "FX:AUD": "-dxy", "FX:CHF": "-dxy", "FX:CAD": "-dxy", "FX:MXN": "-dxy", "FX:JPY": "-jpy"},
           "Coins": {"BTCUSD": "btc", "ETHUSD": "btc"}}
PRICE = {"GCUSD": "GLD", "SIUSD": "SLV", "HGUSD": "CPER", "UST10Y": "IEF", "UST30Y": "TLT", "MDY": "IJH"}
HIT = {"fall": "the S&P 500 falls 10% or more within 26 weeks", "spx": "the S&P 500 is higher 13 weeks later", "world": "stocks outside the US are higher 13 weeks later", "em": "emerging-market stocks are higher 13 weeks later",
       "nikkei": "Japan's stocks are higher 13 weeks later", "hsi": "Hong Kong's stocks are higher 13 weeks later", "btc": "Bitcoin is higher 13 weeks later", "gold": "gold is higher 13 weeks later", "oil": "oil is higher 13 weeks later",
       "copper": "copper is higher 13 weeks later", "us10y": "the 10-year yield is higher 13 weeks later", "credit": "credit spreads are wider 13 weeks later", "cpi": "inflation is higher 26 weeks later", "dxy": "the dollar is higher 13 weeks later",
       "eur": "the euro is higher 13 weeks later", "jpy": "the dollar is higher against the yen 13 weeks later"}


# ---------------------------------------------------------------------------------------------- what the lists say

def learned(g, X, lids, y, h, places):
    """All the lists, each weighted by how it had done on this outcome up to the start of the year: nothing later is known. (say, today's weights)"""
    ok = np.isfinite(places) & np.isfinite(y)[None]
    x, z = np.where(ok, places, 0), np.where(ok, np.where(np.isfinite(y), y, 0)[None], 0)
    n, sx, sy, sxy, sxx, syy = (np.cumsum(q, 1, dtype=np.float64) for q in (ok, x, z, x * z, x * x, z * z))
    with np.errstate(all="ignore"):
        r = (sxy - sx * sy / n) / np.sqrt((sxx - sx * sx / n) * (syy - sy * sy / n))
        t = np.nan_to_num(r * np.sqrt(np.maximum(n / h - 2, 0) / (1 - r * r)), nan=0, posinf=0, neginf=0)
    t[n < 416] = 0
    out, w, year = np.full(g.n, np.nan), np.zeros(len(lids)), None
    for i in range(g.n):
        if g.dates[i][:4] != year:
            year, j = g.dates[i][:4], i - h - 1
            w = np.where(np.abs(t[:, j]) >= 2, t[:, j], 0) if j > 0 else w * 0
        k = (w != 0) & np.isfinite(places[:, i])
        if k.sum() >= 3:
            out[i] = (w[k] * places[k, i]).sum() / np.abs(w[k]).sum()
    return out, w


def turned(c, ids, ix):
    """The share of tickers that had turned on the lists that did better than luck before the crashes known at the time, each ticker on the side
    it took in them: 2008 alone until Covid was over, both since."""
    g, out = c.g, np.full(c.g.n, np.nan)
    if "2008" not in c.at or "Covid" not in c.at:
        return out, []
    end = [min(c.at[k][1] + 18, g.n) for k in ("2008", "Covid")]

    def lucky(l, lead):
        r = np.array([ix[s] for s in ids[l] if s in ix and c.first[ix[s]] != 0], int)
        r = r[np.isfinite(lead[r]) & np.isfinite(c.usual[r])] if len(r) else r
        if len(r) < 8:
            return 0
        e = c.usual[r]
        return ((lead[r] > 0).sum() - e.sum()) / np.sqrt((e * (1 - e)).sum() + 1e-9)
    one = [l for l in ids if lucky(l, c.lead["2008"]) > 1.64]
    two = [l for l in one if lucky(l, c.lead["Covid"]) > 1.64]
    for L, a, b, side in ((one, end[0], end[1], (c.first != 0) & (c.first == c.side)), (two, end[1], g.n, c.side != 0)):
        r = np.array(sorted({ix[s] for l in L for s in ids[l] if s in ix and side[ix[s]]}), int)
        if len(r):
            n = c.known[r, a:b].sum(0)
            out[a:b] = np.where(n >= 5, c.on[r, a:b].sum(0) / np.maximum(n, 1), np.nan)
    return out, two


def says(g, X, A, C, Y, crash, ids):
    """{outcome: (the lists' say, -1 to 1 a week, what it is made of today {list: its push})}, high when the lists see more of the outcome."""
    lids = [l for l in X if not A[l].get("hind")]                 # a list of single stocks was picked by someone who knew which did well
    P = np.stack([M.rank(X[l]) for l in lids]) / 50 - 1
    by, out, share = {}, {}, {}
    for t in topics.TOPICS:
        if t[0] in C:
            by.setdefault(t[5], []).append((C[t[0]][2] / 50 - 1, C[t[0]][0], t[6]))
    rk = lambda x: M.rank(x) / 50 - 1                                   # noqa: E731
    ix = {s: i for i, s in enumerate(crash.t.names)}
    turn, best = turned(crash, ids, ix)
    order = sorted(Y, key=lambda o: o == "spx")                          # the fall comes first: it is part of what is said of the S&P 500
    for o in order:
        y, h, _ = Y[o]
        parts, push = [], []
        for r, L, sign in by.get(o, []):
            parts.append(r)
            push.append({l: float(sign * (M.rank(X[l])[-1] / 50 - 1)) / len(L) for l in L})
        x, w = learned(g, X, lids, np.asarray(y, float), h, P)
        parts.append(rk(x))
        tot = np.abs(w).sum()
        push.append({l: float(w[i] * P[i, -1]) / tot for i, l in enumerate(lids) if w[i] and np.isfinite(P[i, -1])} if tot else {})
        if o in ("fall", "recession"):
            parts.append(rk(turn))
            push.append({l: float(parts[-1][-1]) / len(best) for l in best} if best and np.isfinite(parts[-1][-1]) else {})
        if o == "spx":
            parts.append(-out["fall"])
            push.append({l: -v for l, v in share["fall"].items()})
        S = np.stack(parts)
        n = np.isfinite(S).sum(0)
        with np.errstate(all="ignore"):
            out[o] = np.where(n > 0, np.nansum(S, 0) / np.maximum(n, 1), np.nan)
        live = [p for p, s in zip(push, S) if np.isfinite(s[-1])]
        share[o] = {}
        for p in live:
            for l, v in p.items():
                if v == v:
                    share[o][l] = share[o].get(l, 0) + v / len(live)
    return out, share, {"turned": turn, "lists": best}


# ---------------------------------------------------------------------------------------------- the test

def right(s, y, k, least=13):
    """Of 100 pairs, one with the outcome and one without, how many the reading puts in the right order. 50 is a coin."""
    k = k & np.isfinite(s) & np.isfinite(y)
    a, b = s[k], y[k] > 0
    p, q = int(b.sum()), int((~b).sum())
    if p < least or q < least:
        return np.nan
    _, inv, n = np.unique(a, return_inverse=True, return_counts=True)
    top = np.cumsum(n)
    mid = (top - n + top - 1) / 2                                        # a tie counts half
    return 100 * float(mid[inv][b].sum() - p * (p - 1) / 2) / (p * q)


def spans(d, no):
    late, half = d >= G.dn(SINCE), d >= G.dn(HALF)
    return {"since": late, "one": late & ~half, "two": half, "late_calm": late & no, "calm": no}


def calm(g, d):
    no = np.ones(len(d), bool)
    for a, b in CRASH:
        no &= ~((d >= G.dn(a)) & (d <= G.dn(b)))
    return no


def judge(q, o="fall"):
    """In or out, and why in words. Dozens of three-month calls are tested, so luck alone would pass a few: they need nineteen of twenty redrawn
    pasts, and to beat a coin in both halves."""
    d = lambda k: q[k][1] - q[k][0]                                         # noqa: E731
    if not all(q[k][1] == q[k][1] for k in ("since", "two", "late_calm")):
        return False, "too few outcomes to judge"
    if not q["since"][1] > 51:
        return False, "it stays no better than a coin with them"
    if not (d("since") >= 1.5 and all(d(k) > 0 for k in ("one", "two", "late_calm", "calm") if q[k][1] == q[k][1])):
        return False, "no gain that held in every period"
    call = o not in ("fall", "recession")
    if call and not min(q["one"][1], q["two"][1]) > 50:
        return False, "it was wrong more often than right for years, with them too"
    if q["sure"] < (.95 if call else .9):
        return False, "the gain could be luck"
    return True, "better in every period"


def still(q):
    """A finding that went in stays while it still helps."""
    d = lambda k: q[k][1] - q[k][0]                                         # noqa: E731
    return d("since") >= .5 and not d("two") < -.5 and q["since"][1] > 50.5 and not (q.get("live") and q["live"][2] >= 120 and q["live"][1] < q["live"][0] - 2)


def look(g, d, e, L, y, step, redraw=300):
    """The engine's reading e on days d and the lists' say L, on the outcome y: (own place, with-lists mix, own scale, the periods)."""
    month = step < 26
    e = np.where(np.isfinite(L), e, np.nan)
    p = M.rank(e, 24 if month else 104)
    m = (1 - SHARE) * (p / 50 - 1) + SHARE * L
    q, S = {}, spans(d, calm(g, d))
    for k, s in S.items():
        q[k] = [right(x, y, s & np.isfinite(m), 6 if month else 13) for x in (p, m)]
    j = np.flatnonzero(S["since"] & np.isfinite(m) & np.isfinite(y))
    n = len(j) // step
    q["n"] = len(j)
    if n < 4:
        q["sure"] = 0.0
        return p, m, q
    rng, up = np.random.default_rng(5), []
    for _ in range(redraw):                                               # whole stretches are redrawn, since neighbours share an outcome
        s = np.concatenate([j[a:a + step] for a in rng.integers(0, len(j) - step + 1, n)])
        z = np.ones(len(s), bool)
        a, b = right(p[s], y[s], z, 6), right(m[s], y[s], z, 6)
        if a == a:
            up.append(b > a)
    q["sure"] = round(float(np.mean(up)), 2) if len(up) > redraw / 3 else 0.0
    return p, m, q


def steps(x, n=100):
    x = x[np.isfinite(x)]
    return [float("%.6g" % v) for v in np.quantile(x, np.linspace(0, 1, n + 1))]


def chance(p, y, n=20):
    """How often the outcome followed at each place of 100 (within 12 on both sides), never falling as the place rises."""
    k = np.isfinite(p) & np.isfinite(y)
    a, b = p[k], y[k] > 0
    v, w = [], []
    for c in np.linspace(0, 100, n + 1):
        i = np.abs(a - c) <= 12
        v.append(float(b[i].mean()) if i.sum() >= 13 else float(b.mean()))
        w.append(max(int(i.sum()), 1))
    out = [[x, z, 1] for x, z in zip(v, w)]                              # pool neighbours that run the wrong way
    i = 0
    while i < len(out) - 1:
        if out[i][0] > out[i + 1][0] + 1e-12:
            x, z = out[i], out.pop(i + 1)
            out[i] = [(x[0] * x[1] + z[0] * z[1]) / (x[1] + z[1]), x[1] + z[1], x[2] + z[2]]
            i = max(i - 1, 0)
        else:
            i += 1
    return [round(x[0], 4) for x in out for _ in range(x[2])]


def series(doc, path):
    if path.startswith("barometer.months"):                                # days written as 20260529
        q = sorted((G.dn("%d-%02d-%02d" % (r["day"] // 10000, r["day"] // 100 % 100, r["day"] % 100)), r.get(path.split(".")[-1])) for r in doc["barometer"]["months"])
        q = [(a, float(b)) for a, b in q if isinstance(b, (int, float))]
        return np.array([a for a, _ in q]), np.array([b for _, b in q])
    if path.endswith("[].v"):
        q = [(edge.day(r.get("d") or r.get("date") or r.get("w") or r.get("week")), r.get("v")) for r in doc[path[:-4]]]
        q = sorted((a, float(b)) for a, b in q if a is not None and isinstance(b, (int, float)))
        return np.array([a for a, _ in q]), np.array([b for _, b in q])
    return edge.pick(doc, path)


def out_of(Y, o):
    y, h, _ = Y[o.lstrip("-")]
    return (np.where(np.isfinite(y), -y, np.nan) if o[0] == "-" else y), h


def ahead(price, d, h=3):
    """The market's own move over the next three months, from a monthly price."""
    m = {G.iso(a)[:7]: b for a, b in zip(*price)}

    def later(k):
        y, i = int(k[:4]), int(k[5:7]) + h
        return "%d-%02d" % (y + (i - 1) // 12, (i - 1) % 12 + 1)
    ks = [G.iso(a)[:7] for a in d]
    return np.array([np.log(m[later(k)] / m[k]) if m.get(k, 0) > 0 and m.get(later(k), 0) > 0 else np.nan for k in ks])


def mean_of(Q):
    """One reading of a class: the average of its markets."""
    q = {k: [float(np.nanmean([x[k][i] for x in Q])) if any(x[k][i] == x[k][i] for x in Q) else np.nan for i in (0, 1)] for k in ("since", "one", "two", "late_calm", "calm")}
    return q


def class_sure(rows, step=6, redraw=200):
    """The class redrawn as a whole: the same months for every market."""
    months = sorted({k for r in rows for k in r["k"] if k >= SINCE[:7]})
    rng, up = np.random.default_rng(3), []
    at = [{k: i for i, k in enumerate(r["k"])} for r in rows]
    if len(months) < 4 * step:
        return 0.0
    for _ in range(redraw):
        ks = [months[z] for a in rng.integers(0, len(months) - step + 1, len(months) // step) for z in range(a, a + step)]
        d = []
        for r, ix in zip(rows, at):
            j = np.array([ix[k] for k in ks if k in ix], int)
            if len(j) < 30:
                continue
            z = np.ones(len(j), bool)
            a, b = right(r["p"][j], r["y"][j], z, 6), right(r["m"][j], r["y"][j], z, 6)
            if a == a:
                d.append(b - a)
        if d:
            up.append(np.mean(d) > 0)
    return round(float(np.mean(up)), 2) if up else 0.0


def _r(x, n=1):
    return None if x is None or x != x else round(float(x), n)


def words(q, o):
    a, b = q["since"]
    if a != a or b != b:
        return None
    return "Since 2011 it put %d of 100 pairs in the right order on its own and %d with your lists (50 is a coin)." % (round(a), round(b))


def build(g, X, A, C, Y, crash, ids, read, tag, now, old=None, rec=None):
    """read(key) -> document or None; tag: list id -> [tag, name, what it says]; old: yesterday's plug.json; rec: the live record.
    Returns (plug.json, {page: document}, the live record)."""
    S, share, extra = says(g, X, A, C, Y, crash, ids)
    old = old if (old or {}).get("rules") == RULES else {}
    month, day = now.strftime("%Y-%m"), now.date().isoformat()
    again = (old.get("judged") or "")[:7] != month
    rec = rec if (rec or {}).get("rows") is not None else {"contract": "watch-plug-record.v1", "since": day, "rows": {}}
    cache, T, H, pages = {}, {}, {}, {}

    def doc_of(key):
        if key not in cache:
            cache[key] = read(key)
        return cache[key]

    def top(o, sign):
        """The lists that push hardest, the way the whole pushes first."""
        z = share[o.lstrip("-")]
        f = sign * (-1 if o[0] == "-" else 1)
        L = sorted(((l, f * v) for l, v in z.items() if l in tag), key=lambda a: -abs(a[1]))[:40]
        lean = f * (S[o.lstrip("-")][-1] or 0)
        L = [a for a in L if a[1] * lean > 0][:6] + [a for a in L if a[1] * lean < 0][:2]
        return [[l] + tag[l] + [round(100 * SHARE * v, 1)] for l, v in L]

    def lived(tid, o, f):
        """The two readings as they were written each day from the first day on, on what has followed since: [own, with, days]."""
        R_ = [r for r in rec["rows"].get(tid, [])]
        y, _ = out_of(Y, o)
        i = np.searchsorted(g.days, [r[0] for r in R_], side="right") - 1
        z = np.array([y[k] if 0 <= k < g.n else np.nan for k in i]) if R_ else np.array([])
        k = np.isfinite(z)
        n = int(k.sum())
        if n < 120:
            return [None, None, n]
        a, b = (right(np.array([r[c] for r in R_], float) * f, z, k, 6) for c in (3, 4))
        return [_r(a), _r(b), n] if a == a else [None, None, n]

    def one(tid, page, name, what, d, v, sign, o, kind, q, p, m, y, cls=None, on=None, why=None, names=None):
        L = S[o.lstrip("-")] * (-1 if o[0] == "-" else 1)
        lean = float(L[-1]) * sign
        was = (old.get("targets") or {}).get(tid) or {}
        live = lived(tid, o, sign)
        q["live"] = live if live[0] is not None else None
        if on is None:
            on, why = judge(q, o)
            if not again and was:                                          # judged on the first run of a month; between those it can only leave
                on, why = (bool(was.get("on")) and still(q)), was.get("why") if bool(was.get("on")) == (bool(was.get("on")) and still(q)) else "it stopped helping"
            elif was.get("on") and not on and still(q):
                on, why = True, "it still helps"
        fin = np.isfinite(p) & np.isfinite(m)
        if fin.sum() < 60 or lean != lean:
            return
        # on the engine's own side: high is high for the engine, whatever it means for the outcome
        own = steps(v[fin])
        t = {"page": page, "name": name, "what": what, "kind": kind, "on": bool(on), "why": why, "o": o, "sign": sign, "share": round(SHARE, 4), "lean": round(lean, 4), "own": own, "mix": steps(sign * m[fin]),
             "lists": top(o, sign), "say": words(q, o), "test": {k: [_r(x) for x in q[k]] for k in ("since", "one", "two", "late_calm", "calm")}, "sure": q.get("sure"), "live": live}
        if o == "fall":
            pm = M.rank(np.where(fin, m, np.nan), 24 if len(d) < 700 else 104)
            a, b = chance(p[fin], y[fin]), chance(pm[fin], y[fin])
            if sign < 0:                                                   # the scales run the engine's way
                a, b = a[::-1], b[::-1]
            t["odds"] = {"own": a, "mix": b, "usual": round(float(np.nanmean(y[fin & np.isfinite(y)])), 3), "hit": HIT["fall"]}
        if cls:
            t["class"] = cls
        T[tid] = t
        i = np.flatnonzero(np.isfinite(v))
        if len(i) and g.days[-1] - d[i[-1]] <= 75:
            r = W.turn({"targets": {tid: dict(t, on=True)}, "day": day}, tid, float(v[i[-1]]), places=3)
            if r:
                t["now"] = {k: r[k] for k in ("own", "score", "own_place", "place", "own_odds", "odds") if k in r}
                t["now"]["day"] = G.iso(d[i[-1]])
                x = rec["rows"].setdefault(tid, [])
                row = [int(g.days[-1]) if not x else (now.date() - G.EPOCH).days, r["own"], r["score"], r["own_place"], r["place"], int(bool(on))]
                row[0] = (now.date() - G.EPOCH).days
                if x and x[-1][0] == row[0]:
                    x[-1] = row
                else:
                    x.append(row)
                del x[:-1100]
        H[tid] = (d, p if sign > 0 else 100 - p, M.rank(np.where(fin, sign * m, np.nan), 24 if len(d) < 700 else 104))

    for tid, page, name, what, key, path, sign, o, kind in ENGINES:
        if o.lstrip("-") not in S:
            continue
        try:
            d, v = series(doc_of(key), path)
        except (KeyError, TypeError, IndexError, ValueError, AttributeError):
            continue
        if len(d) < 100:
            continue
        y, h = out_of(Y, o)
        L = S[o.lstrip("-")] * (-1 if o[0] == "-" else 1)
        if np.median(np.diff(d)) > 20:                                    # drawn once a month: only those days count
            i = np.clip(np.searchsorted(g.days, d, side="right") - 1, 0, g.n - 1)
            D_, V_, L_, y_, st = d, v, L[i], y[i], max(6, round(2 * h / 4.35))
        else:
            D_, V_, L_, y_, st = g.days, edge.weekly(g, d, v), L, y, 2 * h
        p, m, q = look(g, D_, V_ * sign, L_, y_, st)
        one(tid, page, name, what, D_, V_, sign, o, kind, q, p, m, y_)
    markets(g, S, doc_of, one, old, again)
    n_in = [k for k, t in T.items() if t["on"] and t["kind"] == "in"]
    doc = {"contract": "watch-plug.v1", "engine": "watch-barometers", "rules": RULES, "generated_at": now.isoformat(timespec="seconds"), "day": day, "judged": day if again else old["judged"], "share": round(SHARE, 4),
           "targets": T, "in": n_in, "tested": len(T), "helped": sum(t["on"] for t in T.values()),
           "say": {o: _r(100 * (S[o][-1] + 1) / 2) for o in S}, "since": rec["since"], "turned": {"now": _r(extra["turned"][-1], 3), "lists": len(extra["lists"])}}
    for tid, t in T.items():
        d, a, b = H[tid]
        k = np.flatnonzero((d >= G.dn("1996-01-01")) & np.isfinite(b))
        if len(d) >= 700:
            k = k[::-2][::-1]
        x = {a_: t[a_] for a_ in ("name", "what", "kind", "on", "why", "o", "sign", "share", "lists", "say", "test", "sure", "live", "now", "class") if a_ in t}
        if t.get("odds"):
            x["usual"] = t["odds"]["usual"]
        if not t.get("class") and len(k) > 60:
            x["hist"] = {"d": [int(z) for z in d[k]], "own": [_r(z, 0) for z in a[k]], "with": [_r(z, 0) for z in b[k]]}
        pages.setdefault(t["page"], {})[tid] = x
    F = topics.folded()
    whole = {}
    for p, v in sorted(pages.items(), key=lambda a: a[0] in F):                # a page that was folded stands on the page it is part of now, after its own
        whole.setdefault(F.get(p, p), {}).update(v)
    pages = {p: dict(contract="watch-plug-page.v1", generated_at=doc["generated_at"], day=day, since=rec["since"], falls=FALLS, hit=HIT, targets=v) for p, v in whole.items()}
    doc["pages"] = sorted(p.replace("/", "-") for p in pages)
    rec.update(day=day, generated_at=doc["generated_at"], columns=["days since 1970", "the engine's own reading", "with his lists", "its place of 100", "with his lists", "1 when they are in its score"])
    return doc, pages, rec


def markets(g, S, doc_of, one, old, again):
    """The combined score's markets."""
    hist = doc_of("data/combined-score/history.json") or {}
    prices = {}
    for key, at in (("data/asset-returns/history.json", "series.%s.m[].1"), ("data/world-indices/history.json", "markets.%s"), ("data/fx-matrix/history.json", "series.%s.m[].1")):
        doc = doc_of(key)
        for a in [a for c in CLASSES.values() for a in c if a not in prices]:
            n = PRICE.get(a, a).replace("FX:", "")
            try:
                node = doc["markets"][n] if at.startswith("markets") else [r[1] for r in doc["series"][n]["m"]]
                if at.startswith("markets"):
                    ds = next(v for k, v in doc.items() if k in ("weeks", "dates", "d") and isinstance(v, list))
                    q = [(edge.day(x) if isinstance(x, str) else x, y) for x, y in zip(ds, node)]
                else:
                    q = [(edge.day(r[0]), r[1]) for r in doc["series"][n]["m"]]
                last = {}
                for x, y in q:
                    if x is not None and isinstance(y, (int, float)):
                        last[G.iso(x)[:7]] = (x, float(y))
                if len(last) > 60:
                    prices[a] = (np.array([x for x, _ in last.values()]), np.array([y for _, y in last.values()]))
            except (KeyError, TypeError, IndexError, ValueError, StopIteration):
                continue
    names = hist.get("names") or {}
    for cls, group in CLASSES.items():
        rows = []
        for a, o in group.items():
            try:
                d, v = edge.pick({"x": hist["assets"][a]}, "x[].1")
            except (KeyError, TypeError, IndexError, ValueError):
                continue
            if a not in prices or o.lstrip("-") not in S or len(d) < 60:
                continue
            i = np.clip(np.searchsorted(g.days, d, side="right") - 1, 0, g.n - 1)
            y = ahead(prices[a], d)
            p, m, q = look(g, d, v, S[o.lstrip("-")][i] * (-1 if o[0] == "-" else 1), y, 6, 1)
            rows.append({"a": a, "o": o, "d": d, "v": v, "p": p, "m": m, "q": q, "y": y, "k": [G.iso(x)[:7] for x in d]})
        if not rows:
            continue
        q = mean_of([r["q"] for r in rows])
        q["sure"] = class_sure(rows)
        on, why = judge(q, "spx")
        was = [t for t in (old.get("targets") or {}).values() if t.get("class") == cls]
        if was and not again:
            on = was[0]["on"] and still(q)
            why = was[0]["why"] if on == was[0]["on"] else "it stopped helping"
        elif was and was[0]["on"] and not on and still(q):
            on, why = True, "it still helps"
        for r in rows:
            q1 = {k: list(x) if isinstance(x, list) else x for k, x in q.items()}
            one("combined-score:" + r["a"], "combined-score", names.get(r["a"], r["a"]), "score", r["d"], r["v"], 1, r["o"], "beside", q1, r["p"], r["m"], r["y"], cls, on, why)
