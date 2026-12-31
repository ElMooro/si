#!/usr/bin/env python3
"""build - once a day: the Leading indicators page's figures (Khalid, 2026-12-31: "The next engine and page i want you to build is New orders. My
tradingview has a list ... Make sure the page has an icon in go", then "Do the same for Leading indicators. There is also a tradinview list for
that one too"). Free: it runs on GitHub's machine, starts nothing on AWS and asks no paid service. "dry" shows nothing on the site (only the first prints it had to read are kept); "force" builds again on
a day already done.

data/leading-indicators.json      what the 62 tickers of his list say now, how each one did before recessions and S&P 500 falls, the share of the
                                  17 OECD countries whose leading index is rising, the rebuilt US index and its ten parts
data/leading-indicators/h.json    every indicator's whole monthly history
leading-indicators-bank/v1/       (not public) last good copies, and what the OECD had published at the time, edition by edition since 1999"""
from __future__ import annotations

import json
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import numpy as np

import core as C
import read as RD
import tickers as T
import words as W

VERSION = "1.0.0"
# key: (its change is counted in points or per cent, smooth it over three months first, months until it is out, unit in words)
P100 = "100 = its long-run usual"
SPEC = {"cli": ("diff", 0, 1, P100), "bci": ("diff", 0, 1, P100), "sum8": ("diff", 0, 1, P100), "bci_us_eu": ("diff", 0, 1, P100), "us_orders": ("diff", 1, 0, "points above its own average"),
        "us_fed_mfg": ("diff", 1, 0, "points above its own average"), "us_fed_all": ("diff", 1, 0, "points above its own average"), "eu_gdp_y": ("diff", 0, 1, "% on a year"), "eu_gdp_q": ("diff", 0, 1, "%, yearly rate"),
        "eu_ind": ("diff", 1, 0, "more good than bad answers, points"), "eu_esi": ("diff", 1, 0, P100), "eem": ("pct", 1, 0, "dollars a share, month's average"), "us_gap": ("diff", 0, 1, "% above what the economy can make"),
        "fred:MCUMFN": ("diff", 1, 1, "% of plants in use"), "fred:WEI": ("diff", 1, 0, "% growth on a year"), "fred:VNWOSAMFRBDAL": ("diff", 1, 0, "more up than down, points"), "jp_tools": ("pct", 1, 2, "billion yen a month"),
        "tw": ("diff", 0, 1, P100), "jp": ("pct", 1, 2, "index, 2020 = 100"), "my": ("pct", 1, 2, "index"), "sg": ("pct", 0, 2, "index, by quarter"), "no": ("pct", 1, 2, "million kroner a month, after prices"),
        "pe": ("diff", 1, 2, "% growth on a year, seasonally adjusted"), "cl": ("diff", 1, 2, "% growth on a year"), "fi": ("pct", 1, 2, "index"), "us_lead": ("pct", 1, 1, "index, 1982 = 100")}
QUARTERLY = ("eu_gdp_y", "eu_gdp_q", "sg", "us_gap")
SOURCE = {"cli": "OECD", "bci": "OECD", "sum8": "OECD", "bci_us_eu": "OECD", "us_orders": "Federal Reserve Banks of Philadelphia, New York and Dallas", "us_fed_mfg": "Federal Reserve Banks of Philadelphia, New York and Dallas",
          "us_fed_all": "Federal Reserve Banks of Philadelphia, New York and Dallas", "eu_gdp_y": "Eurostat", "eu_gdp_q": "Eurostat", "eu_ind": "European Commission", "eu_esi": "European Commission", "eem": "market prices", "us_gap": "BEA and CBO, by FRED",
          "fred:MCUMFN": "Federal Reserve Board", "fred:WEI": "Federal Reserve Bank of Dallas", "fred:VNWOSAMFRBDAL": "Federal Reserve Bank of Dallas", "jp_tools": "Cabinet Office of Japan", "tw": "National Development Council, Taiwan",
          "jp": "Cabinet Office of Japan", "my": "Department of Statistics Malaysia", "sg": "Singapore Department of Statistics", "no": "Statistics Norway", "pe": "Central Reserve Bank of Peru",
          "cl": "Central Bank of Chile, by mindicador.cl", "fi": "Statistics Finland", "us_lead": "worked out here from public figures"}
# where a key was read from another place before: its old copy no longer counts
ORIGIN = {"pe": "PN01773AM", "tw": "less its trend"}
# how old the newest month may be before an indicator counts as stopped
LATE = {"sg": 8, "eu_gdp_y": 8, "eu_gdp_q": 8, "us_gap": 8, "bci": 5, "jp_tools": 6}
# id, name, how its move is counted, which way is good, the name inside a sentence
PARTS = [("AWHMAN", "Hours worked in factories", "diff", 1, "factory hours"), ("ICSA", "New jobless claims, fewer is better", "pct", -1, "jobless claims"), ("orders", "Orders for consumer goods, after prices", "pct", 1, "orders for consumer goods"),
         ("NOCDFSA066MSFRBPHI", "New orders survey, Philadelphia Fed", "level", 1, "the new orders survey"), ("capex", "Orders for machines and equipment, after prices", "pct", 1, "orders for machines"), ("PERMIT", "Permits to build homes", "pct", 1, "home building permits"),
         ("spx", "S&P 500", "pct", 1, "the S&P 500"), ("curve", "10-year Treasury yield less the Fed's rate", "level", 1, "the yield curve"), ("UMCSENT", "Consumers' mood", "diff", 1, "consumers' mood"), ("NFCICREDIT", "Credit conditions, easier is better", "level", -1, "credit conditions")]
FRED = ["USREC", "AWHMAN", "ICSA", "ACOGNO", "CUSR0000SAC", "NOCDFSA066MSFRBPHI", "NEWORDER", "WPSFD41312", "PERMIT", "GS10", "FEDFUNDS", "UMCSENT", "NFCICREDIT", "GDPC1", "GDPPOT", "MCUMFN", "WEI", "VNWOSAMFRBDAL",
        "NOCDISA066MSFRBNY", "GACDFSA066MSFRBPHI", "GACDISA066MSFRBNY", "BACTSAMFRBDAL", "TSSOSBACTUAMFRBDAL", "BACDINA066MNFRBNY"]


def spec(k):
    return SPEC.get(k) or SPEC[k.split(":")[0]]


def sig(x, n=4):
    return None if x is None or not np.isfinite(x) else float("%.*g" % (n, x))


def level(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 2) if abs(x) < 1000 else round(float(x))


def ownmean(g, xs):
    """several surveys that all count "more up than down": each against its own average since 2005, then the mean of those that exist"""
    a, out = g.i("2005-01"), []
    for x in xs:
        z = x[a:][np.isfinite(x[a:])]
        if len(z) > 60:
            out.append(x - z.mean())
    if not out:
        raise ValueError("no survey answered")
    n = np.isfinite(out).sum(0)
    return np.where(n > 0, np.nansum(out, 0) / np.maximum(n, 1), np.nan)


def gather(S, g, now, bank, log):
    """-> ({key: array}, {key: why not}, bank)"""
    X, bad = {}, {}
    jobs = S.offices(now, bank)
    with ThreadPoolExecutor(4) as a, ThreadPoolExecutor(3) as b, ThreadPoolExecutor(1) as c:
        fo = {k: a.submit(f) for k, f in jobs.items()}
        fr = {k: b.submit(S.fred, k) for k in FRED}
        fp = {k: b.submit(S.px, s) for k, s in (("eem", "EEM"), ("spx", "^GSPC"))}
        oe = c.submit(RD.oecd_now)

    def take(k, f):
        try:
            v = f()
            v = {m: x for m, x in v.items() if x is not None and np.isfinite(x)}
            if len(v) < 36:
                raise ValueError("only %d months" % len(v))
            old = (bank.get(k) or {}).get("o") or {} if (bank.get(k) or {}).get("from") == ORIGIN.get(k) else {}
            if old and max(v) < max(old):
                raise ValueError("an older copy: %s" % max(v))
            bank[k] = {"o": v, "got": now, "from": ORIGIN.get(k)}
        except Exception as ex:  # noqa: BLE001
            bad[k] = "%s: %s" % (type(ex).__name__, str(ex)[:120])
        if bank.get(k) and bank[k].get("from") == ORIGIN.get(k):
            X[k] = g.put(bank[k]["o"])
    for k, f in fo.items():
        take(k, f.result)
    for k, f in fr.items():
        take("f:" + k, lambda f=f, k=k: RD.monthly(f.result()) if k not in ("GDPC1", "GDPPOT") else RD.quarters(f.result()))
    take("eem", lambda: RD.monthly(fp["eem"].result()))
    try:
        bank["oecd"] = {"o": oe.result(), "got": now}
    except Exception as ex:  # noqa: BLE001
        bad["oecd"] = "%s: %s" % (type(ex).__name__, str(ex)[:120])
    for m, by in ((bank.get("oecd") or {}).get("o") or {}).items():
        for a, d in by.items():
            if m != "cci":
                X[m + ":" + a] = g.put(d)
    F = lambda k: X.get("f:" + k, np.full(g.n, np.nan))                        # noqa: E731
    sp = fp["spx"].result()
    X["spx"] = g.put(RD.monthly(sp))
    eight = np.array([X["cli:" + a] for a in T.OECD8 if "cli:" + a in X])
    if len(eight) == 8:
        X["sum8"] = eight.mean(0)
    eu = X.get("bci:EA21", X.get("bci:EA20"))
    if eu is not None and "bci:USA" in X:
        X["bci_us_eu"] = (X["bci:USA"] + eu) / 2
    for k, ids in (("us_orders", ("NOCDFSA066MSFRBPHI", "NOCDISA066MSFRBNY", "VNWOSAMFRBDAL")), ("us_fed_mfg", ("GACDFSA066MSFRBPHI", "GACDISA066MSFRBNY", "BACTSAMFRBDAL")),
                   ("us_fed_all", ("GACDFSA066MSFRBPHI", "GACDISA066MSFRBNY", "BACTSAMFRBDAL", "TSSOSBACTUAMFRBDAL", "BACDINA066MNFRBNY"))):
        try:
            X[k] = ownmean(g, [F(i) for i in ids])
        except ValueError as ex:
            bad[k] = str(ex)
    X["us_gap"] = 100 * (F("GDPC1") / F("GDPPOT") - 1)
    for k in ("MCUMFN", "WEI", "VNWOSAMFRBDAL"):
        X["fred:" + k] = F(k)
    if "jp_tools" in X:
        z = X["jp_tools"]
        X["jp_tools"] = z / 1e9 if np.nanmedian(z) > 1e9 else z / 1e3 if np.nanmedian(z) > 5e4 else z
    parts = {"orders": F("ACOGNO") / F("CUSR0000SAC"), "capex": F("NEWORDER") / F("WPSFD41312"), "spx": X["spx"], "curve": F("GS10") - F("FEDFUNDS")}
    P = [(name, parts.get(i, F(i)), how, s) for i, name, how, s, _ in PARTS]
    e = C.last(F("AWHMAN"))
    for _, x, _, _ in P:                                                       # a running month is no month yet
        x[(e or g.n) + 2:] = np.nan
    idx, share = C.lead_index([(x if s > 0 else 1 / x if how == "pct" else -x, how) for _, x, how, s in P])
    k = g.i("1982-06")
    X["us_lead"] = 100 * idx / idx[k] if np.isfinite(idx[k]) else idx
    return X, bad, {"parts": P, "share": share}, sp


def published(g, bank, area, j=0):
    """the change as it stood in each month's edition"""
    return g.put({e: by[area][j] for e, by in bank.get("e", {}).items() if area in by and by[area][j] is not None})


def reading(g, x, k):
    """where an indicator stands now"""
    how, smooth, lag, unit = spec(k)
    q = C.fill(x, 2) if k in QUARTERLY else x
    q[(C.last(x) or 0) + 1:] = np.nan
    p, e = C.pace(q, how, smooth), C.last(x)
    y = C.change(C.mean3(x) if smooth else q, 12, how)
    s = C.side(p)
    if e is None or s is None:
        return None, p, y
    r = {"v": level(x[e]), "m": g.m[e], "unit": unit, "how": how, "p": sig(p[C.last(p)], 3), "y": sig(y[C.last(y)], 3) if C.last(y) is not None else None, "side": s[0], "since": g.m[s[1]], "place": sig(C.place(p if how == "pct" else x), 3),
         "from": g.m[int(np.flatnonzero(np.isfinite(x))[0])], "src": SOURCE.get(k) or SOURCE[k.split(":")[0]]}
    if how == "diff" and unit == P100:
        r["phase"] = ("up" if s[0] > 0 else "slow") if x[e] >= 100 else ("back" if s[0] > 0 else "down")
    return r, p, y


def recs(g, x):
    out, a = [], None
    for i in range(g.n):
        on = np.isfinite(x[i]) and x[i] > .5
        if on and a is None:
            a = i
        if not on and a is not None:
            out.append((g.m[a], g.m[i - 1]))
            a = None
    return out


def after(g, w, days, px, bands=((0, 30), (30, 50), (50, 70), (70, 101))):
    """what the S&P 500 did in the twelve months after the share stood in each band"""
    m = np.array([C.mi(d[:7]) - g.a for d in days])
    end = {k: j for j, k in enumerate(m)}
    fall, out = C.ahead_fall(g, days, px), []
    for a, b in bands:
        t = [i for i in range(g.n) if np.isfinite(w[i]) and a <= w[i] < b and np.isfinite(fall[i])]
        r = [px[end[i + 12]] / px[end[i]] - 1 for i in t]
        out.append({"a": a, "b": min(b, 100), "n": len(t), "fall": sig(100 * np.mean([fall[i] for i in t]), 3) if t else None, "ret": sig(100 * np.mean(r), 3) if t else None})
    t = [i for i in range(g.n) if np.isfinite(w[i]) and np.isfinite(fall[i])]
    return {"bands": out, "usual": {"n": len(t), "fall": sig(100 * np.mean([fall[i] for i in t]), 3), "ret": sig(100 * np.mean([px[end[i + 12]] / px[end[i]] - 1 for i in t]), 3)}, "from": g.m[t[0]]}


def make(S, now, bank, first, log=print, earlier=None):
    """-> (the page's document, the histories)"""
    g = C.Grid(now[:7])
    X, bad, us, sp = gather(S, g, now, bank, log)
    days, px = [d for d, _ in sp if d >= "1955"], np.array([v for d, v in sp if d >= "1955"])
    R = recs(g, X.get("f:USREC", np.full(g.n, np.nan)))
    F = C.falls(days, px)
    # a month end's readings can still be used for a top later that same month, never for one before
    tops, starts = [g.i(f[0][:7]) - 1 for f in F], [g.i(a) - 1 for a, _ in R]
    tops, starts = [max(t, 0) for t in tops], [max(t, 0) for t in starts]
    fall, rec = C.ahead_fall(g, days, px), C.ahead_rec(g, R)
    keys = list(dict.fromkeys([r[4] for r in T.ROWS if r[4]] + ["cli:" + a for a in T.AREAS]))
    ser, hist, pace, year = {}, {}, {}, {}
    for k in keys:
        if k not in X or C.last(X[k]) is None:
            bad.setdefault(k, "no figure")
            continue
        r, pace[k], year[k] = reading(g, X[k].copy(), k)
        if r is None:
            bad.setdefault(k, "too few months")
            continue
        r["late"] = g.b - C.mi(r["m"]) > LATE.get(k, LATE.get(k.split(":")[0], 4))
        r["test"] = C.judge(g, C.known(pace[k], spec(k)[2]), fall, rec, tops, starts, k.split(":")[0] in ("cli", "bci", "sum8", "bci_us_eu", "us_lead", "us_gap", "tw"))
        if k.startswith("cli:") or k == "sum8":
            who = T.OECD8 if k == "sum8" else (k[4:],)
            z = np.array([published(g, first, a) for a in who]).mean(0)
            if np.isfinite(z).sum() > 200:
                r["revised"] = {q: r["test"][q] for q in ("fall", "rec", "v", "luck", "alarm")}
                now_ = C.judge(g, z, fall, rec, tops, starts)
                now_.update({q: r["test"][q] for q in ("rec", "rec2", "rec_n", "rec_luck")})           # two recessions since 1999 are too few: the long record is on today's figures
                now_["starts"] = [a if a is not None else b for a, b in zip(now_["starts"], r["test"]["starts"])]
                now_["tops"] = [a if a is not None else b for a, b in zip(now_["tops"], r["test"]["tops"])]
                now_["pub"] = g.m[int(np.flatnonzero(np.isfinite(z))[0])]
                r["test"] = now_
        ser[k] = r
        i = np.flatnonzero(np.isfinite(X[k]))
        hist[k] = {"a": g.m[i[0]], "v": [level(v) if how_pct(k) else sig(v, 5) for v in X[k][i[0]:i[-1] + 1]]}
    # ---- the 17 countries together
    A = [a for a in T.AREAS if "cli:" + a in ser]
    M3, M12 = np.array([pace["cli:" + a] for a in A]), np.array([year["cli:" + a] for a in A])
    b3, b12 = C.share_rising(M3), C.share_rising(M12)
    Z = np.array([published(g, first, a) for a in A])
    f3 = C.share_rising(Z)
    e = C.last(b3)
    br = {"n": len(A), "m": g.m[e], "now": sig(b3[e], 3), "up": int((M3[:, e] > 0).sum()), "of": int(np.isfinite(M3[:, e]).sum()), "ago3": sig(b3[e - 3], 3), "ago12": sig(b3[e - 12], 3), "year": sig(b12[C.last(b12)], 3),
          "place": sig(C.place(b3), 3), "test": C.judge(g, C.known(b3, 1) - 50, fall, rec, tops, starts, True), "after": after(g, C.known(b3, 1), days, px)}
    if np.isfinite(f3).sum() > 200:
        br["first"] = C.judge(g, f3 - 50, fall, rec, tops, starts)
        br["after_first"] = after(g, f3, days, px)
        br["pub"] = g.m[int(np.flatnonzero(np.isfinite(f3))[0])]
        hist["breadth_first"] = {"a": br["pub"], "v": [sig(v, 3) for v in f3[g.i(br["pub"]):C.last(f3) + 1]]}
        gap = [(g.m[t], sig(b3[t - 1], 3), sig(f3[t], 3)) for t in range(1, g.n) if np.isfinite(f3[t]) and np.isfinite(b3[t - 1])]
        br["moved"] = sig(float(np.mean([abs(a - b) for _, a, b in gap])), 3) if gap else None
    for k, z in (("breadth", b3), ("breadth_year", b12)):
        i = np.flatnonzero(np.isfinite(z))
        hist[k] = {"a": g.m[i[0]], "v": [sig(v, 3) for v in z[i[0]:i[-1] + 1]]}
    i = np.flatnonzero(np.isfinite(X["spx"]))
    hist["spx"] = {"a": g.m[i[0]], "v": [level(v) for v in X["spx"][i[0]:i[-1] + 1]]}
    hist["country"] = {a: {"a": "1996-01", "v": [sig(v, 2) for v in M3[j][g.i("1996-01"):]], "y": [sig(v, 2) for v in M12[j][g.i("1996-01"):]]} for j, a in enumerate(A)}
    # ---- the parts of the US index
    parts, e = [], C.last(X["us_lead"])
    for j, (name, x, how, s) in enumerate(us["parts"] if e is not None else []):
        t = C.last(x[:e + 1])
        if t is None:
            continue
        parts.append({"n": name, "s": PARTS[j][4], "m": g.m[t], "now": sig(np.nansum(us["share"][j][e - 2:e + 1]), 3), "year": sig(np.nansum(us["share"][j][e - 11:e + 1]), 3), "from": g.m[int(np.flatnonzero(np.isfinite(us["share"][j]))[0])]})
    lead = {"parts": parts, "m": g.m[e], "six": sig(100 * ((X["us_lead"][e] / X["us_lead"][e - 6]) ** 2 - 1), 3)} if e is not None else {"parts": []}
    # ---- his list, the largest first
    rows = []
    for n, (t, what, c, kind, k, match, say) in enumerate(T.ROWS):
        r = {"t": t, "n": what, "c": c, "kind": kind, "k": k, "match": match, "say": say, "pos": n + 1}
        o = (earlier or {}).get(t)
        if o and match == "near" and kind == "survey":
            r["own"] = o
        r["live"] = bool(k in ser and not ser[k]["late"])
        rows.append(r)
    end, ago = px[-1], lambda n: px[max(0, int(np.searchsorted(days, "%s" % n, "right")) - 1)]
    yy = "%d%s" % (int(days[-1][:4]) - 1, days[-1][4:])
    q = C.mm(C.mi(days[-1][:7]) - 3) + days[-1][7:]
    spx = {"d": days[-1], "v": round(float(end), 2), "q": sig(100 * (end / ago(q) - 1), 3), "y": sig(100 * (end / ago(yy) - 1), 3), "high": sig(100 * (end / px[-252:].max() - 1), 3)}
    doc = {"engine": "leading-indicators", "version": VERSION, "generated": datetime.now(timezone.utc).isoformat(timespec="seconds"), "as_of": now, "rows": rows, "series": ser, "areas": A, "names": T.NAMES, "size": T.SIZE, "near": T.NEAR,
           "breadth": br, "us": lead, "spx": spx, "recessions": R, "falls": [[a, b, round(d, 3), o] for a, b, d, o in F], "live": sum(r["live"] for r in rows), "tried": len(ser) + 2,
           "missing": sorted(k for k in bad if k in SPEC or k == "oecd"), "old": {k: bank[k]["got"] for k in bad if bank.get(k)}}
    doc["say"] = W.say(doc)
    return doc, hist, bad


def how_pct(k):
    return spec(k)[0] == "pct" and k != "jp_tools"


def own_changes(doc):
    """the licensed surveys themselves: only how they moved, from the barometers' public page, never where they stand. A row that shows a level
    there is no licensed one: it already reads the free relative."""
    return {r["s"]: {"m": str(r.get("d"))[:7], "q": r.get("q"), "y": r.get("y"), "u": "points" if r.get("u") else "%"} for r in doc.get("rows") or [] if r.get("q") is not None and r.get("v") is None and r.get("d")}


def main(args):
    S, now = RD.Sources(), RD.today()
    old = S.st.get(RD.PUB[0]) or {}
    if old.get("as_of") == now and old.get("version") == VERSION and not old.get("missing") and not {"force", "dry"} & set(args):
        print("already done today")
        return 0
    bank, first = S.bank("series", {}), S.bank("editions", {})
    first = RD.oecd_editions(first, now, set(T.AREAS) | {"G20", "G7"}, print)
    try:
        own = own_changes(S.doc("data/watch-barometers/l/107443051.json"))
    except ValueError:
        own = {}
    doc, hist, bad = make(S, now, bank, first, print, own)
    for k, v in sorted(bad.items()):
        print("  no answer  %-22s %s%s" % (k, v, "  (last good copy %s)" % bank[k]["got"] if bank.get(k) else ""))
    print("%d of %d tickers live, %d indicators, %d KB and %d KB" % (doc["live"], len(doc["rows"]), len(doc["series"]), len(json.dumps(doc)) // 1024, len(json.dumps(hist)) // 1024))
    for k, r in doc["series"].items():
        t = r["test"]
        print("  %-20s %s %9s  3m %7s  year %7s  %2d since %s  %-6s fall %s rec %s luck %s tops %s starts %s %s" % (k, r["m"], r["v"], r["p"], r["y"], r["side"], r["since"], t["v"], [sig(z, 3) for z in t["fall"]], sig(t["rec"], 3), sig(t["luck"], 2),
              t["tops"][-9:], t["starts"][-5:], "LATE" if r["late"] else ""))
        if "revised" in r:
            print("  %-20s as revised: %s %s" % ("", r["revised"]["v"], [sig(z, 3) for z in r["revised"]["fall"]]))
    b = doc["breadth"]
    print("breadth", {k: b.get(k) for k in ("m", "now", "up", "of", "ago3", "ago12", "year", "place", "moved", "pub")}, "\n  test", b["test"], "\n  first", b.get("first"), "\n  after", b["after"], "\n  after, as published", b.get("after_first"))
    print("Peru", list((bank.get("pe") or {}).get("o", {}).items())[-15:], "\nNorway", list((bank.get("no") or {}).get("o", {}).items())[-4:], "\nTaiwan", list((bank.get("tw") or {}).get("o", {}).items())[-15:])
    print("falls", doc["falls"], "\nrecessions", doc["recessions"], "\nUS index", doc["us"], "\nS&P 500", doc["spx"])
    print(json.dumps(doc["say"], indent=1, ensure_ascii=False))
    if len(doc["series"]) < 30 or doc["live"] < 40:
        raise SystemExit("too little answered: yesterday's page stays")
    S.keep("editions", first)                                                  # what was published at the time never changes: read once, kept even on a trial
    if "dry" in args:
        return 0
    S.keep("series", bank)
    S.put(RD.PUB[1] + "h.json", hist)
    S.put(RD.PUB[0], doc)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
