"""The record of Khalid's buy rule (aws/shared/copp_gate.py): what it cost and what it saved, with only what was known each Friday.

"Never ever should khalid engine or any engine suggest to buy any stock when sp500 index is in a decline in copp", the same for the stock's sector
and the stock itself, and no buys while the dollar rises in Copp (2027-01-02). "Test it against history" always means 1998, 2008 and 2019 on their own.

market      the S&P 500 with dividends (Yahoo ^SP500TR, 1988 on; price only from 1973), held while the rule is open, Treasury bills while it is shut
industries  49 US industries with dividends since 1973 (Kenneth French Data Library, every listed company, gone ones in) in the place of stocks, their
            sector = the 12-industry group. This is the only half that reaches 1998: Copp needs two years of prices, and the stock bank starts in 1998
stocks      every S&P 500 member of each week since 2000, gone companies in (private bank explosive-bank/v1/), sector = the members of that sector
Decided on Friday's close, traded at the close of the next Monday, 0.10% each way. Money without a buy sits in Treasury bills.
Writes data/copp-gate/record.json. Counts and returns of groups only: no licensed row leaves the private bank."""
import csv
import datetime as dt
import gzip
import io
import json
import os
import sys
import time
import urllib.parse
import urllib.request
import zipfile

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "..", "aws", "shared"), os.path.join(HERE, "..", "explosive")]
import copp_gate as G  # noqa: E402
import jh_pass  # noqa: E402,F401
from bank import ROOT, SHARDS, put, raw  # noqa: E402

PROXY = "https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?range=max&interval=1d&nowarehouse=1&symbol="
FRENCH = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/%s_CSV.zip"
COST = 0.001
CRISES = [("1998", "1998-07-17", "1998-08-31", "1999-08-31"), ("2000-02", "2000-09-01", "2002-10-09", "2003-10-09"), ("2008", "2007-10-09", "2009-03-09", "2010-03-09"),
          ("2019-20", "2019-09-16", "2020-03-23", "2021-03-23"), ("2022", "2022-01-03", "2022-10-12", "2023-10-12")]
SPANS = [("1988-1999", "1988-01-04", "1999-12-31"), ("2000-2010", "2000-01-03", "2010-12-31"), ("2011 on", "2011-01-03", "2100-01-01")]
GROUP12 = {"NoDur": "Agric Food Soda Beer Smoke Toys Txtls Clths Books Hshld", "Durbl": "Autos", "Manuf": "Rubbr BldMt Cnstr Steel FabPr Mach ElcEq Aero Ships Guns Boxes Paper LabEq",
           "Enrgy": "Oil Coal", "Chems": "Chems Gold Mines", "BusEq": "Hardw Softw Chips", "Telcm": "Telcm", "Utils": "Util", "Shops": "Whlsl Rtail", "Hlth": "Hlth MedEq Drugs",
           "Money": "Banks Insur RlEst Fin", "Other": "Fun PerSv BusSv Trans Meals Other"}
NUM = G.day_number


def iso(n):
    return (dt.date(1970, 1, 1) + dt.timedelta(days=int(n))).isoformat()


def yahoo(sym):
    q = urllib.request.Request(PROXY + urllib.parse.quote(sym, safe=""), headers={"User-Agent": "justhodl-copp-record", "Accept-Encoding": "gzip"})
    b = urllib.request.urlopen(q, timeout=60).read()
    bars = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b).get("bars") or []
    return [(int(x["time"] // 86400), float(x["close"])) for x in bars if x.get("close")]


def french(name):
    """-> (names, [day number], rows of daily returns in %), the value-weighted table"""
    q = urllib.request.Request(FRENCH % name, headers={"User-Agent": "Mozilla/5.0"})
    z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(q, timeout=90).read()))
    head, days, rows = None, [], []
    for r in csv.reader(io.StringIO(z.read(z.namelist()[0]).decode("latin-1"))):
        r = [x.strip() for x in r]
        if head is None:
            if len(r) > 3 and r[0] == "" and r[1]:
                head = r[1:]
        elif len(r) == len(head) + 1 and len(r[0]) == 8 and r[0].isdigit():
            days.append(NUM("%s-%s-%s" % (r[0][:4], r[0][4:6], r[0][6:])))
            rows.append([float(x) if float(x) > -99 else np.nan for x in r[1:]])
        elif days:
            break                                                     # the equal-weighted table follows
    return head, np.array(days), np.array(rows)


# ------------------------------------------------ the rule on many lines at once -------------------------------------------------
def steps(months):
    return -(-(G._round(months * 30.44) ) // 7)                     # weeks back to the Monday on or before that many months ago


def copp_grid(W):
    """weekly closes, weeks down and names across (nan = none) -> Copp, the same figures as copp_gate.copp on a week without gaps"""
    def back(X, k):
        out = np.full_like(X, np.nan)
        out[k:] = X[:-k]
        miss = np.isnan(out)
        alt = np.full_like(X, np.nan)
        alt[k + 1:] = X[:-k - 1]
        out[miss] = alt[miss]
        return out
    with np.errstate(invalid="ignore", divide="ignore"):
        s = (W / back(W, steps(14)) - 1) * 100 + (W / back(W, steps(11)) - 1) * 100
        tot = 10 * s
        for w in range(1, 10):
            tot = tot + w * back(s, steps(10 - w))
    return tot / 55


def state_grid(C):
    """+1 rising, -1 falling, 0 no reading yet"""
    n, m = C.shape
    out = np.zeros((n, m), np.int8)
    now, run, last = np.zeros(m, np.int8), np.zeros(m, np.int32), np.zeros(m, np.int8)
    for i in range(G.BACK, n):
        ok = ~np.isnan(C[i]) & ~np.isnan(C[i - G.BACK])
        q = np.where(C[i] > C[i - G.BACK], 1, -1).astype(np.int8)
        run = np.where(ok, np.where(q == last, run + 1, 1), 0)
        last = np.where(ok, q, 0).astype(np.int8)
        now = np.where(~ok, 0, np.where(run >= G.FRIDAYS, q, now)).astype(np.int8)
        out[i] = now
    return out


def weekly_of(days, V):
    """daily levels (days x names) -> (Mondays, last level of each week)"""
    mon = days - (days + 3) % 7
    last = np.flatnonzero(np.append(mon[1:] != mon[:-1], True))
    weeks = np.arange(mon[last[0]], mon[last[-1]] + 1, 7)
    W = np.full((len(weeks),) + V.shape[1:], np.nan)
    W[(mon[last] - weeks[0]) // 7] = V[last]
    return weeks, W


def line_state(rows, weeks):
    """one line's state on each of these weeks (+1, -1, 0), by the live code itself"""
    c = G.copp(G.weekly(rows))
    st = {d: s for (d, _), s in zip(c, G.states([v for _, v in c]))}
    return np.array([{"r": 1, "f": -1}.get(st.get(int(w)), 0) for w in weeks], np.int8)


# ------------------------------------------------ what came of it -------------------------------------------------------------------
def curve(r):
    return np.cumprod(1 + r)


def stats(t, r, a, b):
    """weekly returns between two days -> growth a year, worst fall"""
    k = (t >= NUM(a)) & (t <= NUM(b))
    if k.sum() < 26:
        return None
    c = np.concatenate([[1.0], curve(r[k])])
    yrs = k.sum() * 7 / 365.25
    return {"cagr": round(float(c[-1] ** (1 / yrs) - 1) * 100, 1), "worst": round(float((c / np.maximum.accumulate(c) - 1).min()) * 100, 1), "years": round(yrs, 1)}


def span(t, r, a, b):
    k = (t > NUM(a)) & (t <= NUM(b))
    return round(float(np.prod(1 + r[k]) - 1) * 100, 1) if k.any() else None


def versions(t, H, opens, cash, first):
    """H = weekly returns of what would be held (weeks x names, nan = not held then); opens = {version: weeks x names, True = the rule lets it be owned}.
    Every name has an equal place; a closed place sits in bills. Returns {version: figures}, the weekly returns of each."""
    live = ~np.isnan(H)
    n = np.maximum(live.sum(1), 1)
    R0 = np.where(live, H, 0.0)
    out, weekly = {}, {}
    k0 = t >= NUM(first)
    for name, O in opens.items():
        w = np.where(live & O, 1.0 / n[:, None], 0.0)
        before = np.vstack([np.zeros((1, w.shape[1])), w[:-1]])
        cost = np.abs(w - before).sum(1) * COST
        r = (w * R0).sum(1) + (1 - w.sum(1)) * cash - cost
        weekly[name] = r
        on, was = live & O, np.vstack([np.zeros((1, w.shape[1]), bool), (live & O)[:-1]])
        new = (on & ~was)[k0].sum()
        yrs = max(1e-9, k0.sum() * 7 / 365.25)
        shares = w.sum(1)[k0]
        flat = sum(s < 0.005 for s in shares) / max(1, len(shares))
        out[name] = {"all": stats(t, r, first, "2100-01-01"), "spans": {lab: stats(t, r, max(a, first), b) for lab, a, b in SPANS if b > first},
                     "invested": round(float(shares.mean()) * 100, 1), "nothing_owned": round(float(flat) * 100, 1), "buys_a_year": round(float(new) / yrs, 1),
                     "open_now": int(on[-1].sum()), "of": int(live[-1].sum()),
                     "crises": {c: {"fall": span(t, r, a, b), "year_after": span(t, r, b, e)} for c, a, b, e in CRISES if a >= first}}
    return out, weekly


def after_buys(t, lev, opens, bench, first):
    """every new buy of a version against the S&P 500 (or the market) over the next 13 and 52 weeks, and how far off the year's low it came"""
    out = {}
    n = len(t)
    low = np.full_like(lev, np.nan)
    for i in range(52, n):
        with np.errstate(all="ignore"):
            low[i] = np.nanmin(lev[i - 52:i + 1], 0) if np.any(~np.isnan(lev[i - 52:i + 1])) else np.nan
    for name, O in opens.items():
        ev = O & ~np.vstack([np.zeros((1, O.shape[1]), bool), O[:-1]]) & ~np.isnan(lev)
        ev[t < NUM(first)] = False
        i, j = np.nonzero(ev)
        res = {"n": int(len(i))}
        for lab, h in (("quarter", 13), ("year", 52)):
            k = i + h < n
            a, b = i[k], j[k]
            end = lev[a + h, b]
            r = end / lev[a, b] - 1
            x = r - (bench[a + h] / bench[a] - 1)
            ok = ~np.isnan(x)
            res[lab] = {"gain": round(float(r[ok].mean()) * 100, 1), "against": round(float(x[ok].mean()) * 100, 1), "middle": round(float(np.median(x[ok])) * 100, 1), "n": int(ok.sum())} if ok.sum() > 20 else None
        up = lev[i, j] / low[i, j] - 1
        up = up[~np.isnan(up)]
        res["over_low"] = round(float(np.median(up)) * 100, 1) if len(up) else None
        out[name] = res
    return out


def lates(days, px, st_weeks, st):
    """for the S&P 500's big lows and highs: how many weeks later the rule turned"""
    out = []
    for what, d in (("low", "1982-08-12"), ("high", "1987-08-25"), ("low", "1990-10-11"), ("high", "1998-07-17"), ("low", "1998-08-31"), ("high", "2000-03-24"), ("low", "2002-10-09"), ("high", "2007-10-09"), ("low", "2009-03-09"),
                    ("high", "2018-09-20"), ("low", "2018-12-24"), ("high", "2020-02-19"), ("low", "2020-03-23"), ("high", "2022-01-03"), ("low", "2022-10-12"), ("low", "2025-04-08")):
        want, n = (1 if what == "low" else -1), NUM(d)
        k = next((i for i, w in enumerate(st_weeks) if w + 4 >= n), None)
        if k is None:
            continue
        if st[k] == want:                                             # it had turned before the day itself
            while k > 0 and st[k - 1] == want:
                k -= 1
        else:
            k = next((i for i in range(k, len(st_weeks)) if st[i] == want), None)
            if k is None:
                continue
        f = st_weeks[k] + 4
        i, j = np.searchsorted(days, n), min(np.searchsorted(days, f, "right") - 1, len(days) - 1)
        out.append({"what": what, "day": d, "turned": iso(f), "weeks": int(round((f - n) / 7)), "moved": round((px[j] / px[i] - 1) * 100, 1)})
    return out


# ------------------------------------------------ the three tests -------------------------------------------------------------------
def on_mondays(days, lev, weeks):
    """level at the close of the first session of each week after this one (that is when a Friday's decision trades)"""
    i = np.searchsorted(days, weeks + 7)
    ok = i < len(days)
    out = np.full((len(weeks),) + lev.shape[1:], np.nan)
    out[ok] = lev[i[ok]]
    return out


def main():
    t0 = time.time()
    spx, tr, dxy = (yahoo(s) for s in ("^GSPC", "^SP500TR", "DX-Y.NYB"))
    h12, d12, r12 = french("12_Industry_Portfolios_daily")
    h49, d49, r49 = french("49_Industry_Portfolios_daily")
    _, df, rf = french("F-F_Research_Data_Factors_daily")
    print("read", len(spx), len(tr), len(dxy), r12.shape, r49.shape, rf.shape, iso(d49[-1]), round(time.time() - t0), flush=True)
    dx = np.array([d for d, _ in spx])
    px = np.array([c for _, c in spx])
    bill = np.cumprod(1 + np.nan_to_num(rf[:, -1]) / 100)

    def cash_between(weeks):
        """bills from this week's Monday trade to the next one; the last known rate goes on after the library ends"""
        i = np.clip(np.searchsorted(df, weeks + 7), 0, len(df) - 1)
        j = np.clip(np.searchsorted(df, weeks + 14), 0, len(df) - 1)
        c = bill[j] / bill[i] - 1
        last = np.flatnonzero(j > i)[-1]
        c[last:] = c[last - 1]
        return c
    doc = {"engine": "copp-gate-record", "made": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "cost_each_way_pct": COST * 100,
           "sources": [{"name": "Yahoo Finance", "url": "https://finance.yahoo.com/", "note": "S&P 500 with and without dividends, the dollar index"},
                       {"name": "Kenneth French Data Library", "url": "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/data_library.html", "note": "49 and 12 US industries with dividends, Treasury bills"},
                       {"name": "Sharadar", "url": "https://sharadar.com/", "note": "S&P 500 members of every week, gone companies in"}]}
    # ---- the S&P 500 itself
    weeks, _ = weekly_of(dx, px)
    weeks = weeks[weeks >= NUM("1973-06-01")]
    S, D = line_state(spx, weeks), line_state(dxy, weeks)
    cash = cash_between(weeks)
    hold = {}
    dt_, tr_ = np.array([d for d, _ in tr]), np.array([c for _, c in tr])
    for name, (dd, pp), first in (("with dividends", (dt_, tr_), "1988-01-04"), ("price only", (dx, px), "1973-06-04")):
        lev = on_mondays(dd, pp, weeks)
        r = np.append(lev[1:] / lev[:-1] - 1, np.nan)
        k = ~np.isnan(r)
        opens = {"hold": np.ones(len(weeks), bool), "spx": S == 1, "dxy": D == -1, "both": (S == 1) & (D == -1)}
        out, got = versions(weeks[k] + 7, r[k][:, None], {v: o[k][:, None] for v, o in opens.items()}, cash[k], first)
        if name == "with dividends":
            k_div, w_div = k, {v: np.where(k, 0.0, np.nan) for v in got}
            for v, x in got.items():
                w_div[v][k] = x
        hold[name] = out
    q = np.flatnonzero((weeks >= NUM("1987-12-28")) & k_div)
    lines = {v: np.concatenate([[100.0], 100 * curve(w_div[v][q])]) for v in ("hold", "spx", "both")}
    pick = np.unique(np.concatenate([np.arange(0, len(q) + 1, 4), [len(q)]]))
    doc["market"] = {"lines": {"t": [int(weeks[q[0]] + 7)] + [int(weeks[q[i - 1]] + 14) for i in pick[1:]], **{v: [round(float(x[i]), 1) for i in pick] for v, x in lines.items()}}, "versions": hold, "lateness": lates(dx, px, weeks, S), "dollar_switches": [[iso(weeks[i] + 4), "r" if D[i] == 1 else "f"] for i in range(1, len(weeks)) if D[i] and D[i] != D[i - 1]]}
    print("market", json.dumps(hold["with dividends"])[:900], round(time.time() - t0), flush=True)
    # ---- 49 industries
    lev49, lev12 = (np.nancumprod(1 + np.nan_to_num(x) / 100, 0) for x in (r49, r12))
    w49, W49 = weekly_of(d49, lev49)
    w12, W12 = weekly_of(d12, lev12)
    k = (w49 >= NUM("1970-01-01"))
    w49, W49 = w49[k], W49[k]
    W12 = W12[w12 >= NUM("1970-01-01")][:len(w49)]
    own = state_grid(copp_grid(W49))
    sec12 = state_grid(copp_grid(W12))
    probe = [(int(d), float(v)) for d, v in zip(d49, lev49[:, 0]) if d >= NUM("1970-01-01")]
    assert (own[:, 0][own[:, 0] != 0] == line_state(probe, w49)[own[:, 0] != 0]).all(), "the grid and the live code disagree"
    home = {n: g for g, l in GROUP12.items() for n in l.split()}
    miss = [n for n in h49 if n not in home]
    assert not miss, miss
    sector = sec12[:, [h12.index(home[n]) for n in h49]]
    S9, D9 = line_state(spx, w49), line_state(dxy, w49)
    lm = on_mondays(d49, lev49, w49)
    H = np.vstack([lm[1:] / lm[:-1] - 1, np.full((1, lm.shape[1]), np.nan)])
    keep = ~np.isnan(H).all(1)
    one = np.ones_like(own, bool)
    V = {"hold": one, "spx": one & (S9 == 1)[:, None], "sector": sector == 1, "own": own == 1, "dxy": one & (D9 == -1)[:, None],
         "three": (S9 == 1)[:, None] & (sector == 1) & (own == 1), "all": (S9 == 1)[:, None] & (D9 == -1)[:, None] & (sector == 1) & (own == 1)}
    mk = on_mondays(dt_, tr_, w49)
    out, _ = versions(w49[keep] + 7, H[keep], {v: o[keep] for v, o in V.items()}, cash_between(w49)[keep], "1973-06-04")
    doc["industries"] = {"n": len(h49), "versions": out, "buys": after_buys(w49[keep] + 7, lm[keep], {v: o[keep] for v, o in V.items() if v != "hold"}, on_mondays(d49, np.nancumprod(1 + np.nanmean(r49, 1) / 100), w49)[keep], "1973-06-04"),
                         "to": iso(d49[-1]), "note": "49 US industries with dividends, every listed company in them; their sector is the 12-industry group"}
    print("industries", json.dumps({v: x["all"] for v, x in out.items()}), round(time.time() - t0), flush=True)
    # ---- S&P 500 members
    meta = json.loads(raw(ROOT + "meta.json"))
    days = np.array([NUM(d) for d in meta["days"]])
    sp = json.loads(raw("sharadar-bank/sp500.json"))
    ever = set(sp["current"]) | {c[2] for c in sp["changes"]}
    T = json.loads(raw("sharadar-bank/tickers.json.gz"))
    C = {n: i for i, n in enumerate(T["columns"])}
    sect = {r[C["ticker"]]: r[C["sector"]] for r in T["rows"] if r[C["table"]] == "SEP"}
    names, cols = [], []
    for q in range(SHARDS["sep"]):
        z = np.load(io.BytesIO(raw(ROOT + "px-sep-%02d.npz" % q)))
        A, P, at = z["a"], z["c"], np.concatenate([[0], np.cumsum(z["n"])])
        for j, t in enumerate(z["names"]):
            if str(t) in ever:
                g, s, e = int(z["i0"][j]), int(at[j]), int(at[j + 1])
                a = np.full(len(days), np.nan, np.float32)
                p = a.copy()
                a[g:g + e - s], p[g:g + e - s] = A[s:e], P[s:e]
                names.append(str(t))
                cols.append((a, p))
    A = np.array([c[0] for c in cols]).T.astype(np.float64)
    P = np.array([c[1] for c in cols]).T.astype(np.float64)
    print("members ever", len(ever), "found", len(names), A.shape, round(time.time() - t0), flush=True)
    wk, W = weekly_of(days, P)
    own = state_grid(copp_grid(W))
    member = np.zeros_like(own, bool)
    place, now = {t: i for i, t in enumerate(names)}, set(sp["current"])
    ch = sorted(sp["changes"], key=lambda x: x[0], reverse=True)
    q = 0
    for i in range(len(wk) - 1, -1, -1):
        d = iso(wk[i] + 4)
        while q < len(ch) and ch[q][0] > d:
            (now.discard if ch[q][1] == "added" else now.add)(ch[q][2])
            q += 1
        idx = [place[t] for t in now if t in place]
        member[i, idx] = True
    lm = on_mondays(days, A, wk)
    last = np.array([np.flatnonzero(~np.isnan(A[:, j]))[-1] for j in range(A.shape[1])])
    nxt = np.vstack([lm[1:], np.full((1, lm.shape[1]), np.nan)])
    for j, e in enumerate(last):                                     # a company that stopped trading: out at its last close
        if e < len(days) - 1:
            i = np.searchsorted(wk + 7, days[e], "right") - 1
            if 0 <= i < len(wk) and np.isnan(nxt[i, j]) and not np.isnan(lm[i, j]):
                nxt[i, j] = A[e, j]
    H = np.where(member, nxt / lm - 1, np.nan)
    sectors = sorted({s for s in (sect.get(t) for t in names) if s})
    sec = np.zeros_like(own)
    rw = np.where(member, np.vstack([np.full((1, W.shape[1]), np.nan), W[1:] / W[:-1] - 1]), np.nan)
    for s in sectors:
        cols_ = [i for i, t in enumerate(names) if sect.get(t) == s]
        with np.errstate(all="ignore"):
            g = np.nancumprod(1 + np.nan_to_num(np.nanmean(rw[:, cols_], 1)))
        sec[:, cols_] = state_grid(copp_grid(g[:, None]))
    Ss, Ds = line_state(spx, wk), line_state(dxy, wk)
    one = np.ones_like(member)
    V = {"hold": one, "spx": one & (Ss == 1)[:, None], "sector": sec == 1, "own": own == 1, "dxy": one & (Ds == -1)[:, None],
         "three": (Ss == 1)[:, None] & (sec == 1) & (own == 1), "all": (Ss == 1)[:, None] & (Ds == -1)[:, None] & (sec == 1) & (own == 1)}
    keep = (~np.isnan(H).all(1)) & (wk >= NUM("2000-01-01"))
    first = iso(wk[np.flatnonzero(keep & (own == 1).any(1))[0]] + 7)
    out, _ = versions(wk[keep] + 7, H[keep], {v: o[keep] for v, o in V.items()}, cash_between(wk)[keep], first)
    spt = on_mondays(dt_, tr_, wk)
    r = np.append(spt[1:] / spt[:-1] - 1, np.nan)
    b, _ = versions(wk[keep] + 7, r[keep][:, None], {"S&P 500": np.ones((int(keep.sum()), 1), bool)}, cash_between(wk)[keep], first)
    Lm = np.where(member, lm, np.nan)
    buys = after_buys(wk[keep] + 7, lm[keep], {v: (o & member)[keep] for v, o in V.items() if v != "hold"}, spt[keep], first)
    years = []
    for y in range(int(first[:4]), int(iso(wk[-1])[:4]) + 1):
        k = np.array([iso(w + 4)[:4] == str(y) for w in wk])
        on = (V["all"] & member)[k].sum(1)
        years.append([y, round(float(on.mean()), 1), int((on > 0).sum()), int(k.sum())])
    doc["stocks"] = {"from": first, "names": len(names), "ever": len(ever), "versions": {**out, **b}, "buys": buys, "years": years, "to": iso(wk[keep][-1] + 11),
                     "note": "Every S&P 500 member of each week, each with an equal place; the sector is the members of that sector together"}
    print("stocks", json.dumps({v: x["all"] for v, x in doc["stocks"]["versions"].items()}), round(time.time() - t0), flush=True)
    del Lm
    doc["seconds"] = round(time.time() - t0)
    if "--dry" in sys.argv:
        json.dump(doc, open(os.path.join(os.environ.get("OUT", "/tmp"), "record.json"), "w"))
    else:
        put("data/copp-gate/record.json", json.dumps(doc, separators=(",", ":")).encode(), public=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
