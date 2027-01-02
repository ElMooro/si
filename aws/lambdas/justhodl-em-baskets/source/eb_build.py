"""The documents of the emerging and frontier market baskets.  Pure: everything it needs is handed to it.

inputs = {
  "fx_month": {ISO3: [(day, units for a dollar)]}   BIS month-ends, national currency
  "fx_day":   {ISO3: [(day, units for a dollar)]}   daily closes
  "banks":    [EMB, EMHY]  {day: rows}              BlackRock's dated holdings
  "lemb":     {day: rows}                           the same for the local-currency fund
  "curve":    {day: {tenor: percent}}               US Treasury par yields
  "funds":    {ticker: [(day, adjusted close)]}
  "spx":      [(day, close)]
  "embi":     {"Global": [(day, percent)]}          J.P. Morgan EMBI Global Diversified spread, as the Dominican central bank posts it
  "imf":      {ISO3: {"bill"|"bond": [(month, percent)]}}   local yields, IMF
}"""
from datetime import date, timedelta

import eb_bonds as B
import eb_core as C
import eb_lists as L

FX_FIRST, FX_DAILY = "1994-12", "2008-02"
BOND_DAILY = "2025-12"
EARLY_FUNDS = ("FNMIX", "PREMX", "SCEMX", "PEBIX")
LOCAL_OLD, LOCAL_NEW = "PELBX", "EMLC"
FRONTIER_LOCAL = ("0P0001O2AU", "0P0001IG2X")        # dollar classes of Global Evolution Frontier Local Markets and Aktia EM Frontier Bond+, on Yahoo since March 2022
FRONTIER_FUND = "0P0001CGIT"                         # abrdn Frontier Markets Bond, dollar class: a check, not a part of the basket
WIN = ("1D", "1W", "1M", "3M", "6M", "YTD", "1Y")

# id: (name, short name, group, what, unit, is a level (percent change) or a rate (difference), a rise is bad)
LINES = {
    "EMFX": ("Emerging market currencies against the dollar", "EM currencies", "em", "fx", "index", True, False),
    "FMFX": ("Frontier market currencies against the dollar", "Frontier currencies", "fm", "fx", "index", True, False),
    "EMUSD": ("Emerging market dollar bonds, with interest", "EM dollar bonds", "em", "usd", "index", True, False),
    "FMUSD": ("Frontier market dollar bonds, with interest", "Frontier dollar bonds", "fm", "usd", "index", True, False),
    "EMXUSD": ("Emerging market dollar bonds without the frontier countries, with interest", "EM dollar bonds without frontier", "em", "usd", "index", True, False),
    "EMLCL": ("Emerging market local currency bonds in dollars, with interest", "EM local currency bonds", "em", "local", "index", True, False),
    "FMLCL": ("Frontier market local currency bonds in dollars, with interest", "Frontier local currency bonds", "fm", "local", "index", True, False),
    "EMSPR": ("Emerging market dollar bonds: yield above US Treasuries, middle country", "EM spread", "em", "usd", "%", False, True),
    "FMSPR": ("Frontier market dollar bonds: yield above US Treasuries, middle country", "Frontier spread", "fm", "usd", "%", False, True),
    "EMBI": ("J.P. Morgan EMBI Global Diversified spread over US Treasuries", "J.P. Morgan EMBI spread", "em", "usd", "%", False, True),
    "EMYLD": ("Emerging market dollar bonds: yield, middle country", "EM dollar yield", "em", "usd", "%", False, True),
    "FMYLD": ("Frontier market dollar bonds: yield, middle country", "Frontier dollar yield", "fm", "usd", "%", False, True),
    "EMLYLD": ("Emerging market local currency bonds: yield", "EM local yield", "em", "local", "%", False, True),
    "FMLYLD": ("Frontier market local government yields, middle country", "Frontier local yield", "fm", "local", "%", False, True),
    "EMFXALL": ("Emerging market currencies with the pegged ones", "EM currencies with pegs", "em", "fx", "index", True, False),
    "FMFXALL": ("Frontier market currencies with the pegged ones", "Frontier currencies with pegs", "fm", "fx", "index", True, False),
    "EMFXUP": ("Emerging market currencies above their level a year before", "EM currencies up on a year", "em", "fx", "% of members", False, False),
    "FMFXUP": ("Frontier market currencies above their level a year before", "Frontier currencies up on a year", "fm", "fx", "% of members", False, False),
}
HEAD = ("EMFX", "EMUSD", "FMFX", "FMUSD")


def fx_prices(month, daily):
    """{country: ([days], [dollars for one unit])}, {country: month its daily closes begin}, {country: closes left out}"""
    out, cuts, bad = {}, {}, {}
    for iso, ccy, _s in L.EM + L.FM:
        if iso in out:
            continue
        rows = [(d, v) for d, v in daily.get(iso) or [] if C.fin(v) and v > 0 and date.fromisoformat(d).weekday() < 5]
        clean, dropped = C.clean_prints(rows)
        s, cut = C.join(month.get(iso) or [], clean)
        if s:
            out[iso] = ([x[0] for x in s], [1.0 / x[1] for x in s])
            cuts[iso] = cut
            if dropped:
                bad[iso] = dropped
    return out, cuts, bad


def sessions(px, last):
    """the days on which at least half of the daily currencies have a close"""
    seen = {}
    for d, _v in px.values():
        for x in d:
            if x > C.month_end(FX_DAILY[:7]) or x[:7] == FX_DAILY:
                seen[x] = seen.get(x, 0) + 1
    top = max(seen.values()) if seen else 1
    return sorted(x for x, n in seen.items() if n >= top / 2 and x <= last and date.fromisoformat(x).weekday() < 5)


def fx_members(table, pegs):
    def f(m):
        return [c for c, k in C.members_on(table, m) if pegs or k not in L.PEGGED]
    return f


def breadth(px, members, days):
    """[(day, percent of members above their level a year before)]"""
    out = []
    for d in days:
        up = n = 0
        for c in members(d[:7]):
            if c not in px:
                continue
            now, was = C.at(*px[c], d, 40), C.at(*px[c], C.back(d, 12), 40)
            if now and was:
                n += 1
                up += now > was
        if n >= B.MIN_COUNTRIES:
            out.append((d, 100.0 * up / n))
    return out


def rebased(pairs):
    b = pairs[0][1]
    return [(d, 100.0 * v / b) for d, v in pairs]


def fund_average(funds, names, to):
    """the average of the funds that exist, equally weighted again each month end, up to the month `to`"""
    px = {k: ([d for d, _ in funds[k]], [v for _, v in funds[k]]) for k in names if funds.get(k)}
    if not px:
        return []
    first = min(p[0][0][:7] for p in px.values())
    cal = sorted(set().union(*[set(p[0]) for p in px.values()]))

    def members(m):
        return [k for k in px if px[k][0][0] <= C.month_end(C.month_add(m, -1))]
    b = C.basket(px, members, first, C.month_end(to), first, cal)
    return list(zip(b["d"], b["v"]))


def splice(old, new):
    """`old` up to the first day of `new`, then `new`, on old's level"""
    if not old:
        return rebased(new)
    d0 = new[0][0]
    head = [(d, v) for d, v in old if d <= d0]
    if not head:
        return rebased(new)
    k = head[-1][1] / new[0][1]
    return head + [(d, v * k) for d, v in new if d > head[-1][0]]


def local_yields(lemb):
    """{country: {day: value-weighted yield}} and [(day, equal average)] of the local-currency fund's government bonds"""
    by, avg = {}, []
    for d in sorted(lemb or {}):
        q = {}
        for x in lemb[d]:
            if x[2] == "S" and C.fin(x[6]) and 0 < x[6] < 100 and x[8] > 0 and x[4]:
                a = q.setdefault(x[1], [0.0, 0.0])
                a[0] += x[6] * x[8]
                a[1] += x[8]
        for c, (t, w) in q.items():
            by.setdefault(c, {})[d] = t / w
        if len(q) >= B.MIN_COUNTRIES:
            avg.append((d, sum(t / w for t, w in q.values()) / len(q)))
    return by, avg


FM_LOCAL = sorted({c for c, _k, s in L.FM if s[-1][1] is None} | set(L.NEX_BOTH) | set(L.NEX_ADDED))


def frontier_local(imf, need=10, late=18):
    """(rows, line): each frontier country's own government yield from the IMF (long bonds where it publishes them, bills
    where not), and the middle one of all that have a figure for the month; a month needs ten countries.  Figures under 0.1% are
    another unit, not a yield.  A country with nothing in the last 18 months before the newest is not listed."""
    rows, by = [], {}
    for iso in FM_LOCAL:
        q = (imf or {}).get(iso) or {}
        kind = "bond" if len(q.get("bond") or []) >= 24 and (not q.get("bill") or q["bond"][-1][0] >= q["bill"][-1][0]) else "bill"
        s = [(m, v) for m, v in q.get(kind) or [] if C.fin(v) and v >= 0.1]
        if not s:
            continue
        rows.append({"iso": iso, "name": L.COUNTRY[iso], "kind": kind, "y": C.rnd(s[-1][1], 4), "date": s[-1][0], "from": s[0][0],
                     "ago": C.rnd(dict(s).get(C.month_add(s[-1][0], -12)), 4)})
        for m, v in s:
            by.setdefault(m, []).append(v)
    line = [(C.month_end(m), B.mid(sorted(v))) for m, v in sorted(by.items()) if len(v) >= need]
    if rows:
        first = C.month_add(max(r["date"] for r in rows), -late)
        rows = [r for r in rows if r["date"] >= first]
    return sorted(rows, key=lambda r: -r["y"]), line


def moved(d, v, pct):
    q = C.moves(d, v, "pct" if pct else "diff")
    return {k: C.rnd(x, 4) for k, x in q.items()}


def describe(key, s, spx_me):
    name, short, group, what, unit, pct, bad = LINES[key]
    d, v = [x[0] for x in s], [x[1] for x in s]
    kind = "pct" if pct else "diff"
    yr = C.year_change(d, v, kind)
    me = C.month_ends(d, v)
    ym = C.month_ends([x[0] for x in yr], [x[1] for x in yr])
    daily = next((d[i] for i in range(1, len(d)) if (date.fromisoformat(d[i]) - date.fromisoformat(d[i - 1])).days < 5 and i > 3
                  and (date.fromisoformat(d[i + 3]) - date.fromisoformat(d[i])).days < 10), None) if len(d) > 10 and len(d) > 1.5 * len(me) else None
    out = {"id": key, "name": name, "short": short, "group": group, "what": what, "unit": unit, "pct": pct, "bad_up": bad, "date": d[-1], "v": C.rnd(v[-1], 6),
           "from": d[0], "daily_from": daily, "moves": moved(d, v, pct), "year": C.rnd(yr[-1][1], 4) if yr else None,
           "year_rank": C.rnd(C.pct_rank(list(ym.values()), yr[-1][1]), 4) if yr else None, "rank": C.rnd(C.pct_rank(list(me.values()), v[-1]), 4)}
    if pct:
        q = C.drawdown(d, v)
        out["dd"] = {"now": C.rnd(q["now"], 4), "worst": C.rnd(q["worst"], 4), "worst_on": q["worst_on"]}
        ms = [m for m in sorted(me) if m in spx_me and C.month_add(m, -1) in me and C.month_add(m, -1) in spx_me]
        a = [me[m] / me[C.month_add(m, -1)] - 1 for m in ms]
        b = [spx_me[m] / spx_me[C.month_add(m, -1)] - 1 for m in ms]
        out["corr_spx"] = C.rnd(C.corr(a, b), 3)
        out["corr_from"] = ms[0] if ms else None
        yrs = (date.fromisoformat(d[-1]) - date.fromisoformat(d[0])).days / 365.25
        out["per_year"] = C.rnd(((v[-1] / v[0]) ** (1 / yrs) - 1) * 100, 4) if yrs > 1 else None
    return out


def sides(rows, w, key="moves"):
    """how many members rose, fell and hardly moved (under 0.1%) over one window, and the best and the worst"""
    q = [(r[key].get(w), r["name"]) for r in rows if r.get("in") and C.fin(r[key].get(w))]
    q.sort(key=lambda x: -x[0])
    return {"up": sum(1 for x, _ in q if x > 0.1), "down": sum(1 for x, _ in q if x < -0.1), "flat": sum(1 for x, _ in q if abs(x) <= 0.1), "n": len(q),
            "best": [[n, C.rnd(x, 3)] for x, n in q[:3]], "worst": [[n, C.rnd(x, 3)] for x, n in q[-3:][::-1]]}


def fx_rows(px, table, last, cuts):
    m = last[:7]
    out = []
    for iso, ccy in C.members_on(table, m):
        base = {"iso": iso, "name": L.COUNTRY[iso], "ccy": ccy, "ccy_name": L.CCY_NAME[ccy], "peg": L.PEGGED.get(ccy)}
        if iso not in px:
            out.append(dict(base, moves={}, **{"in": False}))
            continue
        d, v = px[iso]
        out.append(dict(base, date=d[-1], px=C.rnd(1.0 / v[-1], 6), moves=moved(d, v, True), daily=bool(cuts.get(iso)), **{"in": ccy not in L.PEGGED}))
    return sorted(out, key=lambda r: (r["peg"] is not None, -(r["moves"].get("1Y") if C.fin(r["moves"].get("1Y")) else -1e9)))


def bond_rows(table, member, day):
    m, out = day[:7], []
    for iso in sorted(table["y"]):
        if day not in table["y"][iso] or not member(iso, m):
            continue
        q = table["y"][iso][day]
        d, v = table["idx"][iso]
        i0 = 0                                           # a move over a window needs the country held through all of it
        for i in range(1, len(d)):
            if (date.fromisoformat(d[i]) - date.fromisoformat(d[i - 1])).days > 45:
                i0 = i
        ys = [(x, table["y"][iso][x]["s"]) for x in d[i0:] if x in table["y"][iso] and table["y"][iso][x]["s"] is not None]
        out.append({"iso": iso, "name": L.COUNTRY.get(iso, iso), "y": C.rnd(q["y"], 4), "s": C.rnd(q["s"], 4), "dur": C.rnd(q["dur"], 3), "px": C.rnd(q["px"], 4), "n": q["n"], "low": q["low"],
                    "moves": moved(d[i0:], v[i0:], True), "ds": moved([x[0] for x in ys], [x[1] for x in ys], False) if ys and ys[-1][0] == day else {}, "since": d[i0], "in": True})
    return sorted(out, key=lambda r: -(r["moves"].get("1Y") if C.fin(r["moves"].get("1Y")) else -1e9))


def thin_daily(s, days=800):
    """month ends as they are, the last `days` days daily, weekly in between: for the page's chart"""
    cut = (date.fromisoformat(s[-1][0]) - timedelta(days=days)).isoformat()
    out, wk = [], None
    for i, (d, v) in enumerate(s):
        if d >= cut:
            out.append([d, C.rnd(v, 6)])
            continue
        w = date.fromisoformat(d).isocalendar()[:2]
        if w == wk:
            out[-1] = [d, C.rnd(v, 6)]
        else:
            out.append([d, C.rnd(v, 6)])
        wk = w
    return out


def build(inp, generated):
    """(page document, history document, library document, facts for the log)"""
    fails = []
    spx = inp["spx"]
    spx_me = C.month_ends([d for d, _ in spx], [v for _, v in spx])
    px, cuts, bad = fx_prices(inp["fx_month"], inp["fx_day"])
    last = max(d[-1] for d, _v in px.values())
    cal = sessions(px, last)
    last = cal[-1]
    S = {}
    fxb = {}
    for key, table, pegs in (("EMFX", L.EM, False), ("FMFX", L.FM, False), ("EMFXALL", L.EM, True), ("FMFXALL", L.FM, True)):
        b = C.basket(px, fx_members(table, pegs), FX_FIRST, last, FX_DAILY, cal)
        fxb[key] = b
        S[key] = list(zip(b["d"], b["v"]))
    me_days = [C.month_end(m) for m in C.months_between("1995-12", "2008-12")] + [d for d in cal if d >= "2009-01-01"]
    S["EMFXUP"] = breadth(px, fx_members(L.EM, False), me_days)
    S["FMFXUP"] = breadth(px, fx_members(L.FM, False), me_days)

    t = B.build(inp["banks"], inp["curve"])
    bday = t["days"][-1]
    fm = L.frontier_bond

    def em(iso, m):
        return not fm(iso, m)
    gx = {"EMXUSD": B.bond_basket(t, em, BOND_DAILY), "FMUSD": B.bond_basket(t, fm, BOND_DAILY)}
    for k, b in gx.items():
        if b:
            S[k] = list(zip(b["d"], b["v"]))
        else:
            fails.append(k)
    funds = inp["funds"]
    emb = funds.get("EMB") or []
    if emb:
        S["EMUSD"] = splice(fund_average(funds, EARLY_FUNDS, "2008-01"), emb)
    if funds.get(LOCAL_NEW):
        S["EMLCL"] = splice(rebased(funds[LOCAL_OLD]) if funds.get(LOCAL_OLD) else [], funds[LOCAL_NEW])
    if all(funds.get(k) for k in FRONTIER_LOCAL):
        S["FMLCL"] = fund_average(funds, FRONTIER_LOCAL, max(funds[k][-1][0] for k in FRONTIER_LOCAL)[:7])
    gy = {"EM": B.group_yields(t, em), "FM": B.group_yields(t, fm)}
    for g, q in gy.items():
        S[g + "SPR"] = [(d, x["smed"]) for d, x in q]
        S[g + "YLD"] = [(d, x["ymed"]) for d, x in q]
    if inp.get("embi", {}).get("Global"):
        S["EMBI"] = list(inp["embi"]["Global"])
    lby, lavg = local_yields(inp.get("lemb"))
    if lavg:
        S["EMLYLD"] = lavg
    frows, fline = frontier_local(inp.get("imf"))
    if fline:
        S["FMLYLD"] = fline
    S = {k: v for k, v in S.items() if len(v) > 12}

    lines = {k: describe(k, S[k], spx_me) for k in LINES if k in S}
    for k, b in fxb.items():
        lines[k].update(n=b["n"][-1], missing=b["missing"][-1], n_first=b["n"][0])
    for k, b in gx.items():
        if b and k in lines:
            lines[k].update(n=b["n"][-1], missing=b["missing"][-1], n_first=b["n"][0])
    members = {"fx_em": fx_rows(px, L.EM, last, cuts), "fx_fm": fx_rows(px, L.FM, last, cuts), "usd_em": bond_rows(t, em, bday), "usd_fm": bond_rows(t, fm, bday),
               "local_fm": frows, "local_em": sorted([{"iso": c, "name": L.COUNTRY.get(c, c), "y": C.rnd(q[max(q)], 4), "date": max(q),
                                                       "ago": C.rnd(C.at(sorted(q), [q[x] for x in sorted(q)], C.back(max(q), 12), 40), 4)} for c, q in lby.items() if max(q) == lavg[-1][0]], key=lambda r: -r["y"]) if lavg else []}
    for k, g in (("EMFX", "fx_em"), ("FMFX", "fx_fm"), ("EMXUSD", "usd_em"), ("FMUSD", "usd_fm")):
        if k in lines:
            lines[k]["sides"] = {w: sides(members[g], w) for w in ("1W", "1M", "3M", "1Y")}
    for g in ("EM", "FM"):
        if gy[g] and g + "SPR" in lines:
            x = gy[g][-1][1]
            lines[g + "SPR"].update(average=C.rnd(x["s"], 4), n=x["read"], distressed=x["low"])
            lines[g + "YLD"].update(average=C.rnd(x["y"], 4), n=x["read"], distressed=x["low"])
    tests = {}
    for k in ("EMFX", "FMFX", "EMUSD", "FMUSD", "EMLCL", "EMBI", "EMSPR", "FMSPR"):
        if k in S:
            r = C.warn_test(C.month_ends([d for d, _ in S[k]], [v for _, v in S[k]]), spx_me, up_is_bad=LINES[k][6])
            tests[k] = {n: {"now": q["now"], "verdict": q["verdict"], "early": {a: C.rnd(b, 4) if C.fin(b) else b for a, b in q["early"].items()},
                            "late": {a: C.rnd(b, 4) if C.fin(b) else b for a, b in q["late"].items()}} for n, q in r.items()}
    checks = verify(S, inp, gy)
    doc = {"generated_at": generated, "as_of": last, "bonds_as_of": bday, "lines": lines, "order": [k for k in LINES if k in lines], "head": [k for k in HEAD if k in lines], "members": members,
           "tests": tests, "checks": checks, "spx": {"date": spx[-1][0], "v": C.rnd(spx[-1][1], 6), "moves": moved([d for d, _ in spx], [v for _, v in spx], True)},
           "left_out_closes": {L.COUNTRY[k]: len(v) for k, v in bad.items()}, "frontier_bond_countries": sorted(L.COUNTRY[c] for c in L.NEX_BOTH + L.NEX_ADDED),
           "frontier_bond_held": sorted(r["name"] for r in members["usd_fm"]), "failed": fails}
    doc["read"] = read_out(doc)
    hist = {"generated_at": generated, "s": {k: {"n": lines[k]["name"], "u": lines[k]["unit"], "pct": lines[k]["pct"], "p": thin_daily(S[k])} for k in doc["order"]}}
    hist["s"]["SPX"] = {"n": "S&P 500", "u": "index", "pct": True, "p": thin_daily([x for x in spx if x[0] >= "1993-01-01"])}
    lib = library(S, lines, generated)
    return doc, hist, lib, {"bad": bad, "cuts": cuts, "days": len(t["days"])}


def verify(S, inp, gy):
    """what each basket is held against, from another publisher or another method; month-end numbers only"""
    out = []

    def pair(name, a, b, what, pct):
        x, y = C.month_ends(*zip(*a)), C.month_ends(*zip(*b))
        ms = [m for m in sorted(x) if m in y and C.month_add(m, -1) in x and C.month_add(m, -1) in y]
        if len(ms) < 24:
            return
        p = C.month_add
        da = [(x[m] / x[p(m, -1)] - 1) * 100 if pct else x[m] - x[p(m, -1)] for m in ms]
        db = [(y[m] / y[p(m, -1)] - 1) * 100 if pct else y[m] - y[p(m, -1)] for m in ms]
        q = {"line": name, "against": what, "from": ms[0], "to": ms[-1], "months": len(ms), "corr": C.rnd(C.corr(da, db), 3)}
        if pct:
            n = len(ms) / 12.0
            q["a_year"], q["b_year"] = C.rnd(((x[ms[-1]] / x[p(ms[0], -1)]) ** (1 / n) - 1) * 100, 3), C.rnd(((y[ms[-1]] / y[p(ms[0], -1)]) ** (1 / n) - 1) * 100, 3)
        else:
            q["a_now"], q["b_now"] = C.rnd(x[ms[-1]], 4), C.rnd(y[ms[-1]], 4)
        out.append(q)
    f = inp["funds"]
    if f.get("CEW"):
        pair("EMFX", S["EMFX"], f["CEW"], "WisdomTree Emerging Currency Strategy Fund (CEW), which also earns interest", True)
    if inp.get("dtwexem"):
        pair("EMFX", S["EMFX"], [(d, 1.0 / v) for d, v in inp["dtwexem"]], "the Federal Reserve's trade-weighted emerging market currency index, turned over", True)
    if "EMXUSD" in S and f.get("EMB"):
        pair("EMXUSD", S["EMXUSD"], f["EMB"], "iShares J.P. Morgan USD Emerging Markets Bond ETF (EMB), after costs", True)
    if "FMUSD" in S and f.get(FRONTIER_FUND):
        pair("FMUSD", S["FMUSD"], f[FRONTIER_FUND], "abrdn Frontier Markets Bond Fund, dollar class, after costs", True)
    if inp.get("embi", {}).get("Global") and gy["EM"]:
        pair("EMSPR", S["EMSPR"], inp["embi"]["Global"], "J.P. Morgan EMBI Global Diversified spread, as the Dominican central bank posts it", False)
    return out


def pc(v, n=1):
    return ("%+." + str(n) + "f%%") % v if C.fin(v) else "no figure"


def read_out(doc):
    """three or four plain sentences on what the baskets say today"""
    q, out = doc["lines"], []

    def way(v):
        return "up" if v > 0.05 else "down" if v < -0.05 else "flat"
    a, b = q.get("EMFX"), q.get("FMFX")
    if a and b:
        x, y = a["moves"].get("1Y"), b["moves"].get("1Y")
        if C.fin(x) and C.fin(y):
            s = a["sides"]["1Y"]
            out.append("Emerging market currencies are %s %.1f%% against the dollar on a year and frontier ones %s %.1f%%. %d of %d emerging currencies fell." % (way(x), abs(x), way(y), abs(y), s["down"], s["n"]))
    a, b = q.get("EMUSD"), q.get("FMUSD")
    if a and b:
        x, y = a["moves"].get("1Y"), b["moves"].get("1Y")
        if C.fin(x) and C.fin(y):
            out.append("Dollar bonds with interest: emerging %s, frontier %s on a year." % (pc(x), pc(y)))
    a, b = q.get("EMSPR"), q.get("FMSPR")
    if a and b:
        out.append("The middle emerging government pays %.2f points over US Treasuries and the middle frontier one %.2f%s." % (
            a["v"], b["v"], ", with %d frontier %s in distress" % (b["distressed"], "country" if b["distressed"] == 1 else "countries") if b.get("distressed") else ""))
    return out


def library(S, lines, generated):
    ser = []
    for k in LINES:
        if k in S:
            ln = lines[k]
            ser.append({"id": k, "name": ln["name"], "unit": {"index": "Index, first month = 100", "%": "Percent", "% of members": "Percent of members"}[ln["unit"]], "freq": "d" if ln["daily_from"] else "m",
                        "cat": ln["group"], "cat_name": "Emerging markets" if ln["group"] == "em" else "Frontier markets", "obs": [[d, C.rnd(v, 6)] for d, v in S[k]]})
    return {"provider": "JustHodl baskets of emerging and frontier markets", "source": "JustHodl, from BIS, Financial Modeling Prep, BlackRock, US Treasury, IMF and fund prices", "link": "https://justhodl.ai/em-baskets.html",
            "generated_at": generated, "series": ser}
