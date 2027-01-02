"""ICE BofA bond indexes as heat maps (pure: no network, no AWS).

All 48 indexes the desk carries (ice-bofa-indices.html): US corporate by rating, US high yield by rating, euro high yield,
US corporate by maturity, and emerging-market corporate indexes by rating, region and issuer. For each: the option-adjusted
spread (in basis points), the effective yield and yield to worst, and the total return index. Spread changes and returns over
1 day to 5 years, where today's spread stands in its own record and in the last 5 years, year by year since the record
starts, month-ends, and the spread gaps between ratings and markets. US Corporate comes first in every table.
"""
from fh_common import Line, clean, month_ends, pct, rnd, rank_pct, expanding_rank, shift, d2

VERSION = "1.0.0"
CONTRACT = "bofa-heat.v1"
# (name, group, OAS id, effective yield id, yield to worst id, total return id)
INDEXES = [
    ('US Corporate', 'core', 'BAMLC0A0CM', 'BAMLC0A0CMEY', 'BAMLC0A0CMSYTW', 'BAMLCC0A0CMTRIV'),
    ('AAA US Corporate', 'core', 'BAMLC0A1CAAA', 'BAMLC0A1CAAAEY', 'BAMLC0A1CAAASYTW', 'BAMLCC0A1AAATRIV'),
    ('AA US Corporate', 'core', 'BAMLC0A2CAA', 'BAMLC0A2CAAEY', 'BAMLC0A2CAASYTW', 'BAMLCC0A2AATRIV'),
    ('Single-A US Corporate', 'core', 'BAMLC0A3CA', 'BAMLC0A3CAEY', 'BAMLC0A3CASYTW', 'BAMLCC0A3ATRIV'),
    ('BBB US Corporate', 'core', 'BAMLC0A4CBBB', 'BAMLC0A4CBBBEY', 'BAMLC0A4CBBBSYTW', 'BAMLCC0A4BBBTRIV'),
    ('US High Yield', 'core', 'BAMLH0A0HYM2', 'BAMLH0A0HYM2EY', 'BAMLH0A0HYM2SYTW', 'BAMLHYH0A0HYM2TRIV'),
    ('BB US High Yield', 'core', 'BAMLH0A1HYBB', 'BAMLH0A1HYBBEY', 'BAMLH0A1HYBBSYTW', 'BAMLHYH0A1BBTRIV'),
    ('Single-B US High Yield', 'core', 'BAMLH0A2HYB', 'BAMLH0A2HYBEY', 'BAMLH0A2HYBSYTW', 'BAMLHYH0A2BTRIV'),
    ('CCC & Lower US High Yield', 'core', 'BAMLH0A3HYC', 'BAMLH0A3HYCEY', 'BAMLH0A3HYCSYTW', 'BAMLHYH0A3CMTRIV'),
    ('Euro High Yield', 'core', 'BAMLHE00EHYIOAS', 'BAMLHE00EHYIEY', 'BAMLHE00EHYISYTW', 'BAMLHE00EHYITRIV'),
    ('1-3 Year US Corporate', 'mat', 'BAMLC1A0C13Y', 'BAMLC1A0C13YEY', 'BAMLC1A0C13YSYTW', 'BAMLCC1A013YTRIV'),
    ('3-5 Year US Corporate', 'mat', 'BAMLC2A0C35Y', 'BAMLC2A0C35YEY', 'BAMLC2A0C35YSYTW', 'BAMLCC2A035YTRIV'),
    ('5-7 Year US Corporate', 'mat', 'BAMLC3A0C57Y', 'BAMLC3A0C57YEY', 'BAMLC3A0C57YSYTW', 'BAMLCC3A057YTRIV'),
    ('7-10 Year US Corporate', 'mat', 'BAMLC4A0C710Y', 'BAMLC4A0C710YEY', 'BAMLC4A0C710YSYTW', 'BAMLCC4A0710YTRIV'),
    ('10-15 Year US Corporate', 'mat', 'BAMLC7A0C1015Y', 'BAMLC7A0C1015YEY', 'BAMLC7A0C1015YSYTW', 'BAMLCC7A01015YTRIV'),
    ('15+ Year US Corporate', 'mat', 'BAMLC8A0C15PY', 'BAMLC8A0C15PYEY', 'BAMLC8A0C15PYSYTW', 'BAMLCC8A015PYTRIV'),
    ('EM Corporate Plus', 'em', 'BAMLEMCBPIOAS', 'BAMLEMCBPIEY', 'BAMLEMCBPISYTW', 'BAMLEMCBPITRIV'),
    ('AAA-A EM Corporate Plus', 'em', 'BAMLEM1BRRAAA2ACRPIOAS', 'BAMLEM1BRRAAA2ACRPIEY', 'BAMLEM1BRRAAA2ACRPISYTW', 'BAMLEM1BRRAAA2ACRPITRIV'),
    ('BBB EM Corporate Plus', 'em', 'BAMLEM2BRRBBBCRPIOAS', 'BAMLEM2BRRBBBCRPIEY', 'BAMLEM2BRRBBBCRPISYTW', 'BAMLEM2BRRBBBCRPITRIV'),
    ('BB EM Corporate Plus', 'em', 'BAMLEM3BRRBBCRPIOAS', 'BAMLEM3BRRBBCRPIEY', 'BAMLEM3BRRBBCRPISYTW', 'BAMLEM3BRRBBCRPITRIV'),
    ('B & Lower EM Corporate Plus', 'em', 'BAMLEM4BRRBLCRPIOAS', 'BAMLEM4BRRBLCRPIEY', 'BAMLEM4BRRBLCRPISYTW', 'BAMLEM4BRRBLCRPITRIV'),
    ('Crossover EM Corporate Plus', 'em', 'BAMLEM5BCOCRPIOAS', 'BAMLEM5BCOCRPIEY', 'BAMLEM5BCOCRPISYTW', 'BAMLEM5BCOCRPITRIV'),
    ('High Grade EM Corporate Plus', 'em', 'BAMLEMIBHGCRPIOAS', 'BAMLEMIBHGCRPIEY', 'BAMLEMIBHGCRPISYTW', 'BAMLEMIBHGCRPITRIV'),
    ('High Yield EM Corporate Plus', 'em', 'BAMLEMHBHYCRPIOAS', 'BAMLEMHBHYCRPIEY', 'BAMLEMHBHYCRPISYTW', 'BAMLEMHBHYCRPITRIV'),
    ('Asia EM Corporate Plus', 'em', 'BAMLEMRACRPIASIAOAS', 'BAMLEMRACRPIASIAEY', 'BAMLEMRACRPIASIASYTW', 'BAMLEMRACRPIASIATRIV'),
    ('EMEA EM Corporate Plus', 'em', 'BAMLEMRECRPIEMEAOAS', 'BAMLEMRECRPIEMEAEY', 'BAMLEMRECRPIEMEASYTW', 'BAMLEMRECRPIEMEATRIV'),
    ('Latin America EM Corporate Plus', 'em', 'BAMLEMRLCRPILAOAS', 'BAMLEMRLCRPILAEY', 'BAMLEMRLCRPILASYTW', 'BAMLEMRLCRPILATRIV'),
    ('Euro EM Corporate Plus', 'em', 'BAMLEMEBCRPIEOAS', 'BAMLEMEBCRPIEEY', 'BAMLEMEBCRPIESYTW', 'BAMLEMEBCRPIETRIV'),
    ('US EM Corporate Plus', 'em', 'BAMLEMUBCRPIUSOAS', 'BAMLEMUBCRPIUSEY', 'BAMLEMUBCRPIUSSYTW', 'BAMLEMUBCRPIUSTRIV'),
    ('Private Sector Financial EM Corporate Plus', 'em', 'BAMLEMFSFCRPIOAS', 'BAMLEMFSFCRPIEY', 'BAMLEMFSFCRPISYTW', 'BAMLEMFSFCRPITRIV'),
    ('Non-Financial EM Corporate Plus', 'em', 'BAMLEMNSNFCRPIOAS', 'BAMLEMNSNFCRPIEY', 'BAMLEMNSNFCRPISYTW', 'BAMLEMNSNFCRPITRIV'),
    ('Public Sector Issuers EM Corporate Plus', 'em', 'BAMLEMPBPUBSICRPIOAS', 'BAMLEMPBPUBSICRPIEY', 'BAMLEMPBPUBSICRPISYTW', 'BAMLEMPBPUBSICRPITRIV'),
    ('Private Sector Issuers EM Corporate Plus', 'em', 'BAMLEMPTPRVICRPIOAS', 'BAMLEMPTPRVICRPIEY', 'BAMLEMPTPRVICRPISYTW', 'BAMLEMPTPRVICRPITRIV'),
    ('US EM Liquid Corporate Plus', 'emusd', 'BAMLEMCLLCRPIUSOAS', 'BAMLEMCLLCRPIUSEY', 'BAMLEMCLLCRPIUSSYTW', 'BAMLEMCLLCRPIUSTRIV'),
    ('AAA-A US EM Liquid Corporate Plus', 'emusd', 'BAMLEM1RAAA2ALCRPIUSOAS', 'BAMLEM1RAAA2ALCRPIUSEY', 'BAMLEM1RAAA2ALCRPIUSSYTW', 'BAMLEM1RAAA2ALCRPIUSTRIV'),
    ('BBB US EM Liquid Corporate Plus', 'emusd', 'BAMLEM2RBBBLCRPIUSOAS', 'BAMLEM2RBBBLCRPIUSEY', 'BAMLEM2RBBBLCRPIUSSYTW', 'BAMLEM2RBBBLCRPIUSTRIV'),
    ('BB US EM Liquid Corporate Plus', 'emusd', 'BAMLEM3RBBLCRPIUSOAS', 'BAMLEM3RBBLCRPIUSEY', 'BAMLEM3RBBLCRPIUSSYTW', 'BAMLEM3RBBLCRPIUSTRIV'),
    ('B & Lower US EM Liquid Corporate Plus', 'emusd', 'BAMLEM4RBLLCRPIUSOAS', 'BAMLEM4RBLLCRPIUSEY', 'BAMLEM4RBLLCRPIUSSYTW', 'BAMLEM4RBLLCRPIUSTRIV'),
    ('Crossover US EM Liquid Corporate Plus', 'emusd', 'BAMLEMXOCOLCRPIUSOAS', 'BAMLEMXOCOLCRPIUSEY', 'BAMLEMXOCOLCRPIUSSYTW', 'BAMLEMXOCOLCRPIUSTRIV'),
    ('High Grade US EM Liquid Corporate Plus', 'emusd', 'BAMLEMHGHGLCRPIUSOAS', 'BAMLEMHGHGLCRPIUSEY', 'BAMLEMHGHGLCRPIUSSYTW', 'BAMLEMHGHGLCRPIUSTRIV'),
    ('High Yield US EM Liquid Corporate Plus', 'emusd', 'BAMLEMHYHYLCRPIUSOAS', 'BAMLEMHYHYLCRPIUSEY', 'BAMLEMHYHYLCRPIUSSYTW', 'BAMLEMHYHYLCRPIUSTRIV'),
    ('Asia US EM Liquid Corporate Plus', 'emusd', 'BAMLEMALLCRPIASIAUSOAS', 'BAMLEMALLCRPIASIAUSEY', 'BAMLEMALLCRPIASIAUSSYTW', 'BAMLEMALLCRPIASIAUSTRIV'),
    ('EMEA US EM Liquid Corporate Plus', 'emusd', 'BAMLEMELLCRPIEMEAUSOAS', 'BAMLEMELLCRPIEMEAUSEY', 'BAMLEMELLCRPIEMEAUSSYTW', 'BAMLEMELLCRPIEMEAUSTRIV'),
    ('Latin America US EM Liquid Corporate Plus', 'emusd', 'BAMLEMLLLCRPILAUSOAS', 'BAMLEMLLLCRPILAUSEY', 'BAMLEMLLLCRPILAUSSYTW', 'BAMLEMLLLCRPILAUSTRIV'),
    ('Financial US EM Liquid Corporate Plus', 'emusd', 'BAMLEMFLFLCRPIUSOAS', 'BAMLEMFLFLCRPIUSEY', 'BAMLEMFLFLCRPIUSSYTW', 'BAMLEMFLFLCRPIUSTRIV'),
    ('Non-Financial US EM Liquid Corporate Plus', 'emusd', 'BAMLEMNFNFLCRPIUSOAS', 'BAMLEMNFNFLCRPIUSEY', 'BAMLEMNFNFLCRPIUSSYTW', 'BAMLEMNFNFLCRPIUSTRIV'),
    ('Public Sector Issuers US EM Liquid Corporate Plus', 'emusd', 'BAMLEMPUPUBSLCRPIUSOAS', 'BAMLEMPUPUBSLCRPIUSEY', 'BAMLEMPUPUBSLCRPIUSSYTW', 'BAMLEMPUPUBSLCRPIUSTRIV'),
    ('Private Sector Issuers US EM Liquid Corporate Plus', 'emusd', 'BAMLEMPVPRIVSLCRPIUSOAS', 'BAMLEMPVPRIVSLCRPIUSEY', 'BAMLEMPVPRIVSLCRPIUSSYTW', 'BAMLEMPVPRIVSLCRPIUSTRIV'),
]
GROUPS = [("core", "US corporate and high yield, with euro high yield"), ("mat", "US corporate by maturity"),
          ("em", "Emerging markets corporate plus"), ("emusd", "US-dollar emerging markets liquid corporate plus")]
SPREAD_WIN = [("d1", 1), ("w1", 7), ("m1", 30), ("m3", 91), ("m6", 182), ("y1", 365), ("y3", 1095)]
RET_WIN = [("w1", 7), ("m1", 30), ("m3", 91), ("m6", 182), ("y1", 365)]
ANN_WIN = [("y3", 3), ("y5", 5)]
PAIRS = [("hy_ig", "High yield over investment grade", "BAMLH0A0HYM2", "BAMLC0A0CM"),
         ("ccc_bb", "CCC & lower over BB", "BAMLH0A3HYC", "BAMLH0A1HYBB"),
         ("bbb_a", "BBB over single-A", "BAMLC0A4CBBB", "BAMLC0A3CA"),
         ("em_us", "EM corporate over US corporate", "BAMLEMCBPIOAS", "BAMLC0A0CM"),
         ("ehy_ushy", "Euro high yield over US high yield", "BAMLHE00EHYIOAS", "BAMLH0A0HYM2")]
NEEDED = sorted({x for r in INDEXES for x in r[2:]})
REQUIRED = ("BAMLC0A0CM", "BAMLH0A0HYM2")
HIST_FROM = "1996-01"
TOL = 7     # a change needs a print within a week of the date it looks back to


def rb(v):
    return None if v is None else int(round(v))


def bp(v):
    return None if v is None else v * 100.0


def level_block(L, windows, scale=100.0):
    """level and changes, in basis points, of a yield or spread line."""
    if not len(L):
        return None
    d, v = L.last
    out = {"date": d, "lvl": rb(v * scale), "chg": {}}
    for k, days in windows:
        then = L.back(days, tolerance=TOL)
        out["chg"][k] = rb((v - then[1]) * scale) if then else None
    ye = L.at("%d-12-31" % (int(d[:4]) - 1), tolerance=TOL)
    out["chg"]["ytd"] = rb((v - ye[1]) * scale) if ye else None
    return out


def record_block(L):
    vals = sorted(v for _, v in L.rows)
    d, v = L.last
    five = sorted(x for dd, x in L.rows if dd >= shift(d, 1826))
    lo = min(L.rows, key=lambda r: r[1])
    hi = max(L.rows, key=lambda r: r[1])
    return {"pct_all": rank_pct(vals, v), "pct_5y": rank_pct(five, v) if len(five) >= 250 else None,
            "lo": [lo[0], rb(bp(lo[1]))], "hi": [hi[0], rb(bp(hi[1]))], "start": L.first[0],
            "median": rb(bp(vals[len(vals) // 2]))}


def returns(L):
    if not len(L):
        return None
    d, v = L.last
    out = {"date": d, "r": {}}
    for k, days in RET_WIN:
        then = L.back(days, tolerance=TOL)
        out["r"][k] = rnd(pct(v, then[1]), 2) if then else None
    for k, yrs in ANN_WIN:
        then = L.back(int(365.25 * yrs), tolerance=TOL)
        out["r"][k] = rnd(((v / then[1]) ** (1.0 / yrs) - 1) * 100, 2) if then and then[1] > 0 else None
    ye = L.at("%d-12-31" % (int(d[:4]) - 1), tolerance=TOL)
    out["r"]["ytd"] = rnd(pct(v, ye[1]), 2) if ye else None
    peak = None
    for _, x in L.rows:
        peak = x if peak is None or x > peak else peak
    out["dd"] = rnd(pct(v, peak), 2) if peak else None
    return out


def state_of(rec, chg_m1):
    p = rec.get("pct_all") if rec else None
    if p is None:
        return None
    lvl = "stress" if p >= 90 else ("wide" if p >= 75 else ("very tight" if p <= 10 else ("tight" if p <= 25 else "middle")))
    move = None
    if chg_m1 is not None:
        move = "widening" if chg_m1 >= 15 else ("tightening" if chg_m1 <= -15 else None)
    return lvl + (", " + move if move else "")


def build(raw, now_iso):
    """raw: {FRED id: [[date, value], ...]} -> the bofa-heat document."""
    rows, missing, as_of = [], [], None
    lines = {}
    for name, grp, oas, ey, ytw, tr in INDEXES:
        O, E, Y, T = (Line(clean(raw.get(i) or [])) for i in (oas, ey, ytw, tr))
        lines[oas] = O
        if not len(O) and not len(T):
            missing.append(oas)
            continue
        r = {"n": name, "g": grp, "ids": {"oas": oas, "ey": ey, "ytw": ytw, "tr": tr}}
        r["oas"] = level_block(O, SPREAD_WIN) if len(O) else None
        r["rec"] = record_block(O) if len(O) else None
        r["ey"] = level_block(E, SPREAD_WIN) if len(E) else None
        r["ytw"] = level_block(Y, SPREAD_WIN) if len(Y) else None
        if r["ey"]:
            r["ey"]["lvl"] = rnd(E.last[1], 2)   # yields read in percent, changes in bp
        if r["ytw"]:
            r["ytw"]["lvl"] = rnd(Y.last[1], 2)
        r["tr"] = returns(T)
        r["state"] = state_of(r["rec"], (r["oas"] or {}).get("chg", {}).get("m1"))
        mo = month_ends(O.rows, HIST_FROM)
        me = month_ends(E.rows, HIST_FROM)
        mt = month_ends(T.rows, HIST_FROM)
        ranks = expanding_rank([v for _, v in month_ends(O.rows)])
        full = month_ends(O.rows)
        rank_of = {m: k for (m, _), k in zip(full, ranks)}
        r["hist"] = {"oas": [[m, rb(bp(v))] for m, v in mo], "ey": [[m, rnd(v, 2)] for m, v in me],
                     "tr": [[m, rnd(v, 2)] for m, v in mt], "rank": [[m, rank_of.get(m)] for m, _ in mo]}
        years = {}
        yo = {m[:4]: v for m, v in month_ends(O.rows)}
        yt = {m[:4]: v for m, v in month_ends(T.rows)}
        ye = {m[:4]: v for m, v in month_ends(E.rows)}
        for y in sorted(set(yo) | set(yt)):
            if y < HIST_FROM[:4]:
                continue
            p = str(int(y) - 1)
            years[y] = {"tr": rnd(pct(yt.get(y), yt.get(p)), 2) if y in yt and p in yt else None,
                        "oas": rb(bp(yo.get(y))) if y in yo else None,
                        "oas_chg": rb(bp(yo[y] - yo[p])) if y in yo and p in yo else None,
                        "ey": rnd(ye.get(y), 2) if y in ye else None}
        r["years"] = years
        r["spark"] = [rb(bp(v)) for _, v in O.rows[-260:]][::5] if len(O) else []
        d = (r["oas"] or r["tr"] or {}).get("date")
        if d and (as_of is None or d > as_of):
            as_of = d
        rows.append(r)
    for r in rows:
        d = (r["oas"] or r["tr"] or {}).get("date")
        r["stale"] = bool(d and as_of and (d2(as_of) - d2(d)).days > 7)
    pairs = []
    for key, name, a, b in PAIRS:
        A, B = lines.get(a), lines.get(b)
        if not A or not B or not len(A) or not len(B):
            continue
        bd = dict(B.rows)
        gap = [(d, v - bd[d]) for d, v in A.rows if d in bd]
        if not gap:
            continue
        G = Line(gap)
        blk = level_block(G, SPREAD_WIN)
        rec = record_block(G)
        pairs.append({"k": key, "n": name, "a": a, "b": b, "gap": blk, "rec": rec,
                      "hist": [[m, rb(bp(v))] for m, v in month_ends(gap, HIST_FROM)]})
    top = rows[0] if rows and rows[0]["ids"]["oas"] == "BAMLC0A0CM" else None
    hy = next((r for r in rows if r["ids"]["oas"] == "BAMLH0A0HYM2"), None)
    read = None
    if top and hy and top["oas"] and hy["oas"]:
        read = ("%s: US corporate spread %s bp (%s bp on a month, %s of its record), high yield %s bp (%s bp on a month, %s of its record). "
                "US corporate total return %s%% this year, high yield %s%%." % (
                    top["oas"]["date"], top["oas"]["lvl"], _s(top["oas"]["chg"].get("m1")), _p(top["rec"]["pct_all"]),
                    hy["oas"]["lvl"], _s(hy["oas"]["chg"].get("m1")), _p(hy["rec"]["pct_all"]),
                    _s((top["tr"] or {}).get("r", {}).get("ytd")), _s((hy["tr"] or {}).get("r", {}).get("ytd"))))
    wide = sum(1 for r in rows if r["rec"] and (r["rec"]["pct_all"] or 0) >= 75)
    tight = sum(1 for r in rows if r["rec"] and r["rec"]["pct_all"] is not None and r["rec"]["pct_all"] <= 25)
    return {"contract": CONTRACT, "version": VERSION, "generated_at": now_iso, "as_of": as_of,
            "groups": [{"k": k, "n": n} for k, n in GROUPS], "spread_windows": [k for k, _ in SPREAD_WIN] + ["ytd"],
            "return_windows": [k for k, _ in RET_WIN] + ["ytd"] + [k for k, _ in ANN_WIN],
            "rows": rows, "pairs": pairs, "read": read, "breadth": {"wide": wide, "tight": tight, "n": len(rows)},
            "rules": {"stress": "spread at or above 90% of its own record", "wide": "75% or more", "tight": "25% or less",
                      "very_tight": "10% or less", "move": "widening / tightening: 15 bp or more over a month"},
            "missing": missing,
            "source": "ICE Data Indices, LLC, via FRED (ICE BofA indexes); FRED shows only recent years of ICE history, the warehouse keeps what it has banked"}


def _s(v):
    return "?" if v is None else ("+" if v > 0 else "") + ("%g" % v)


def _p(v):
    return "?" if v is None else "%g%%" % v
