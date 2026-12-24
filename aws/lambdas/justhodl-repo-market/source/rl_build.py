"""Puts the repo engine's picture page together from plain series (data/repo-lab.json and data/repo-lab/history.json).
Pure: everything it needs is handed to it."""
from collections import defaultdict
from datetime import date, timedelta

import rl_core as C

VERSION = "1.0.0"
START = "1996-01-01"

# id, name, what it says in one line, unit, the stressed side, group, shown decimals
MEASURES = (
    ("gap", "Repo rate against the Fed's target", "What cash against Treasuries costs overnight, less the Fed's own rate. Far above: cash is scarce. Far below: everyone wants Treasuries.", "bp", "both", "Rates", 1),
    ("bill", "Repo rate against the 3-month bill", "How much yield savers give up to hold a Treasury bill instead of lending cash overnight. It jumps when they run for safety.", "bp", "up", "Rates", 1),
    ("tail", "What the last borrower pays over SOFR", "The dearest 1% of overnight loans, less the middle one.", "bp", "up", "Rates", 1),
    ("iorb", "SOFR against interest on reserves", "Above zero, lending in repo pays more than leaving cash at the Fed: cash is getting scarce.", "bp", "up", "Rates", 1),
    ("gcf", "Dealer to dealer rate over tri-party", "What dealers charge each other, less what they pay money funds.", "bp", "up", "Rates", 1),
    ("effr", "Fed funds against the Fed's target", "The same question for loans between banks with no collateral.", "bp", "both", "Rates", 1),
    ("ft", "Treasuries not delivered on time", "Primary dealers' failed deliveries of Treasuries, a week's total.", "$bn", "up", "Collateral", 0),
    ("fm", "Mortgage bonds not delivered on time", "Primary dealers' failed deliveries of agency mortgage bonds, a week's total.", "$bn", "up", "Collateral", 0),
    ("sl", "Treasuries borrowed from the Fed", "Bonds dealers borrow from the Fed's own holdings for a day because they are hard to find.", "$bn", "up", "Collateral", 1),
    ("fed", "Cash the Fed lends in repo", "All repo loans of the New York Fed still open that day.", "$bn", "up", "The Fed", 1),
    ("dw", "Banks borrowing at the discount window", "The Fed's emergency loans to banks, primary credit.", "$bn", "up", "The Fed", 1),
    ("sw", "Dollars lent to foreign central banks", "The Fed's swap lines: they fill when dollars run short abroad.", "$bn", "up", "The Fed", 1),
    ("uk", "Britain: repo rate against Bank Rate", "Overnight loans against British government bonds, less the Bank of England's rate. The Bank stopped publishing it in June 2018.", "bp", "both", "Abroad", 1),
)
# shown through time and in the day's table, but not judged as stress: their level drifts with the size of the market
OTHERS = (
    ("rate", "Overnight repo rate (SOFR; dealer survey before April 2018)", "What it costs to borrow cash overnight against Treasuries.", "%", "Rates", 2),
    ("target", "The Fed's target (middle of the range since 2008)", "The rate the Fed wants overnight money to trade at.", "%", "Rates", 2),
    ("vol", "Money behind SOFR", "All overnight loans that go into SOFR.", "$bn", "Size", 0),
    ("tri", "Tri-party repo, without the Fed", "New loans a day where a bank stands in the middle; money funds lend here.", "$bn", "Size", 0),
    ("dvp", "Cleared bilateral repo (DVP)", "Loans open at the clearing house, where particular bonds are financed.", "$bn", "Size", 0),
    ("gcfv", "Dealer to dealer repo (GCF)", "New loans a day in the brokered market between dealers.", "$bn", "Size", 0),
    ("rrp", "Cash parked at the Fed overnight", "Money funds' spare cash at the Fed. Near zero, that cushion is used up.", "$bn", "The Fed", 1),
    ("spare", "Spare cash in the system, share of the economy", "Banks' reserves plus cash parked at the Fed, as a share of a year's GDP.", "%", "The Fed", 1),
    ("size", "All repo and fed funds loans, share of the economy", "Every borrower's loans in the Fed's quarterly books, as a share of a year's GDP.", "%", "Size", 1),
    ("ca", "Canada: repo rate against the Bank of Canada's target", "CORRA less the policy rate.", "bp", "Abroad", 1),
)
KINDS = {"top": "Market tops with plenty of money", "tight": "Market top with money already tight", "dry": "Crashes where money dried up", "shock": "Crashes where money kept flowing", "known": "Known funding scares, chosen by hand"}


# ------------------------------------------------------------------------------------------------ the Fed's operations
def ops_days(ops, days):
    """repo lent and still open, by day; the day's own operations; overnight reverse repo and how many used it"""
    open_, made, rrp = defaultdict(float), {}, {}
    for o in ops:
        d, m, kind, amt = o["d"], o["m"], o["k"], o["amt"]
        if kind == "rep":
            a, b = date.fromisoformat(d), date.fromisoformat(m or d)
            while a < b:
                open_[a.isoformat()] += amt
                a += timedelta(1)
            t = made.setdefault(d, {"am": 0.0, "pm": 0.0, "term": 0.0, "tsy": 0.0, "mbs": 0.0, "rate": None})
            t["term" if (o.get("days") or 1) > 4 else "pm" if (o.get("at") or "") >= "12:00" else "am"] += amt
            t["tsy"] += o.get("tsy") or 0
            t["mbs"] += o.get("mbs") or 0
            t["rate"] = o.get("rate") if o.get("rate") is not None else t["rate"]
        elif kind == "rev" and o.get("fixed"):
            r = rrp.setdefault(d, {"amt": 0.0, "n": 0, "rate": o.get("rate")})
            r["amt"] += amt
            r["n"] = max(r["n"], o.get("n") or 0)
    first = min(open_) if open_ else "9999"
    return [[d, round(open_.get(d, 0.0), 3)] for d in days if d >= first], made, rrp


# ------------------------------------------------------------------------------------------------ measures
def measures(raw):
    """every measure as [[date, value]] from the raw series"""
    h, f = raw["board"], raw["fred"]
    M = {}
    M["rate"] = C.join(h.get("GC_SURVEY"), h.get("FNYR-SOFR-A"))
    M["gap"] = C.clean(h.get("D_REPO_TARGET"))
    if M["gap"] and M["rate"]:
        t = {d: v for d, v in raw["target"]}
        have = M["gap"][-1][0]
        M["gap"] += [[d, round((v - t[d]) * 100, 2)] for d, v in M["rate"] if d > have and d in t]
    M["target"] = C.clean(raw["target"])
    M["bill"] = C.minus(M["rate"], f.get("DTB3"), 100)
    M["tail"], M["iorb"], M["gcf"] = C.clean(h.get("D_SOFR_TAIL")), C.clean(h.get("D_SOFR_ADMIN")), C.clean(h.get("D_GCF_TRI"))
    M["effr"] = C.clean(h.get("D_EFFR_TARGET"))
    old = raw.get("fails_old") or {}                                 # the New York Fed's own file, July 1990 to January 1998, in millions
    for k, i in (("ft", "NYPD-PD_AFtD_T-A"), ("fm", "NYPD-PD_AFtD_AG_MBS-A")):
        new = [[d, v / 1e9] for d, v in C.clean(h.get(i))]
        M[k] = [[d, v / 1e3] for d, v in C.clean(old.get(k)) if new and d < new[0][0]] + new
    M["sl"], M["fed"] = C.clean(raw["lent"]), C.clean(raw["fed_open"])
    M["dw"] = [[d, v / 1e3] for d, v in C.clean(h.get("WLCFLPCL"))]
    M["sw"] = [[d, v / 1e3] for d, v in C.clean(h.get("SWPT"))]
    # the Bank of England's file writes 0 on days with no figure (January 2-3, 1996)
    M["uk"] = C.minus([r for r in C.clean(raw["boe"].get("repo")) if r[1] > 0], raw["boe"].get("bank"), 100, 1)
    M["ca"] = C.minus(raw["boc"].get("corra"), raw["boc"].get("target"), 100, 1)
    for k, i in (("vol", "FNYR-SOFR_UV-A"), ("tri", "REPO-TRIV1_TV_TOT-P"), ("dvp", "REPO-DVP_OV_TOT-P"), ("gcfv", "REPO-GCF_TV_TOT-P")):
        M[k] = [[d, v / 1e9] for d, v in C.clean(h.get(i))]
    M["rrp"] = [r for r in C.clean(h.get("RRPONTSYD")) if r[0] >= "2013-09-23"]
    gdp = C.clean(f.get("GDP"))
    res = [[d, v / 1e3] for d, v in C.clean(h.get("WRESBAL"))]
    if gdp and res:
        out = []
        for d, v in res:
            g, p = C.on(gdp, d), C.on(M["rrp"], d) if M["rrp"] else None
            if g:
                out.append([d, 100.0 * (v + (p[1] if p else 0.0)) / g[1]])
        M["spare"] = out
        tot = C.clean(f.get("FL892150005"))
        M["size"] = [[quarter_end(d), 100.0 * v / 1e3 / C.on(gdp, d)[1]] for d, v in tot if d >= "1960" and v > 0]
    return {k: v for k, v in M.items() if v}


def quarter_end(d):
    """the Fed's books are dated by a quarter's first day in FRED, and stand at its last"""
    y, m = int(d[:4]), int(d[5:7]) + 3
    return (date(y + (m > 12), m - 12 if m > 12 else m, 1) - timedelta(1)).isoformat()


# ------------------------------------------------------------------------------------------------ the day
def ladder(raw):
    """every overnight rate of the newest day with the spread of its loans"""
    h, out = raw["board"], []
    names = (("SOFR", "SOFR: all Treasury repo"), ("TGCR", "Tri-party, Treasuries (TGCR)"), ("BGCR", "Tri-party and dealer to dealer (BGCR)"), ("EFFR", "Fed funds, no collateral"), ("OBFR", "Bank borrowing overall (OBFR)"))
    for k, name in names:
        r = C.clean(h.get("FNYR-%s-A" % k))
        if not r:
            continue
        x = {"id": k, "name": name, "date": r[-1][0], "rate": r[-1][1], "prev": r[-2][1] if len(r) > 1 else None}
        for p, i in (("p1", "1"), ("p25", "25"), ("p75", "75"), ("p99", "99")):
            q = C.clean(h.get("FNYR-%s_%sPctl-A" % (k, i)))
            x[p] = q[-1][1] if q and q[-1][0] == x["date"] else None
        v = C.clean(h.get("FNYR-%s_UV-A" % k))
        x["bn"] = C.rnd(v[-1][1] / 1e9, 0) if v and v[-1][0] == x["date"] else None
        out.append(x)
    for i, vi, name, k in (("REPO-GCF_AR_T-P", "REPO-GCF_TV_T-P", "Dealer to dealer, Treasuries (GCF)", "GCFT"), ("REPO-GCF_AR_AG-P", "REPO-GCF_TV_AG-P", "Dealer to dealer, mortgage bonds (GCF)", "GCFM"),
                           ("REPO-DVP_AR_OO-P", "REPO-DVP_TV_OO-P", "Cleared, one bond at a time (DVP)", "DVP"), ("REPO-TRIV1_AR_CORD-P", "REPO-TRIV1_TV_CORD-P", "Tri-party, company bonds", "TRIC"), ("REPO-TRIV1_AR_O-P", "REPO-TRIV1_TV_O-P", "Tri-party, stocks and the rest", "TRIO")):
        r, v = C.clean(h.get(i)), C.clean(h.get(vi))
        if r:
            out.append({"id": k, "name": name, "date": r[-1][0], "rate": r[-1][1], "prev": r[-2][1] if len(r) > 1 else None, "bn": C.rnd(v[-1][1] / 1e9, 0) if v and v[-1][0] == r[-1][0] else None})
    for g in (raw.get("gcf_index") or [])[-1:]:
        for k, a, b in (("GCFT", "tsy_rate", "tsy_par"), ("GCFM", "mbs_rate", "mbs_par")):
            row = next((x for x in out if x["id"] == k), None)
            if row and g["date"] > row["date"] and g.get(a) is not None:           # the clearing house's own file is a day ahead of OFR
                row.update({"prev": row["rate"], "date": g["date"], "rate": g[a], "bn": C.rnd((g.get(b) or 0) / 1e9, 0), "from": "DTCC"})
    return out


def corridor(raw, day):
    pick = lambda k: (C.on(C.clean(raw["board"].get(k)), day) or [None, None])[1]  # noqa: E731
    return {"floor": pick("RRPONTSYAWARD"), "iorb": pick("IORB"), "top": pick("DFEDTARU"), "bottom": pick("DFEDTARL")}


def fan(raw, n=262):
    """a year of the loans behind SOFR: dearest and cheapest 1%, the middle half, and the Fed's rates"""
    h = raw["board"]
    P = {k: dict(map(tuple, C.clean(h.get(i)))) for k, i in (("p1", "FNYR-SOFR_1Pctl-A"), ("p25", "FNYR-SOFR_25Pctl-A"), ("p75", "FNYR-SOFR_75Pctl-A"), ("p99", "FNYR-SOFR_99Pctl-A"))}
    out = []
    for d, v in C.clean(h.get("FNYR-SOFR-A"))[-n:]:
        c = corridor(raw, d)
        out.append([d] + [P[k].get(d) for k in ("p1", "p25")] + [v] + [P[k].get(d) for k in ("p75", "p99")] + [c["floor"], c["iorb"], c["top"]])
    return out


def table(M, spx):
    """one row a measure: the newest reading, its moves, and its place in the whole record. The S&P 500 stands first."""
    def row(i, name, says, unit, side, group, dec, r):
        d, v = r[-1]
        t = date.fromisoformat(d)
        ago = lambda n: C.on(r, (t - timedelta(n)).isoformat())  # noqa: E731
        w, y = ago(7), ago(365)
        vals = sorted(x[1] for x in r)
        two = [x[1] for x in r if x[0] > (t - timedelta(730)).isoformat()]
        x = {"id": i, "name": name, "says": says, "unit": unit, "side": side, "group": group, "dec": dec, "date": d, "v": C.rnd(v, dec + 1), "prev": C.rnd(r[-2][1], dec + 1) if len(r) > 1 else None,
             "week": C.rnd(w[1], dec + 1) if w else None, "year": C.rnd(y[1], dec + 1) if y and (t - date.fromisoformat(y[0])).days < 500 else None, "first": r[0][0], "f": C.freq(r), "rank": C.rnd(C.rank(vals, v), 0),
             "rank2": C.rnd(C.rank(sorted(two), v), 0), "lo": C.rnd(vals[0], dec + 1), "hi": C.rnd(vals[-1], dec + 1), "hi_day": max(r, key=lambda q: q[1])[0], "lo_day": min(r, key=lambda q: q[1])[0], "spark": thin(r[-262:] if C.freq(r) == "d" else r[-104:], 60)}
        return x
    out = []
    if spx:
        out.append(row("SPX", "S&P 500", "The stock index, for comparison.", "", "none", "Stocks", 0, spx))
    for m in MEASURES:
        if M.get(m[0]):
            out.append(row(*m[:3], m[3], m[4], m[5], m[6], M[m[0]]))
    for m in OTHERS:
        if M.get(m[0]):
            out.append(row(m[0], m[1], m[2], m[3], "none", m[4], m[5], M[m[0]]))
    return out


def thin(r, n):
    k = max(1, len(r) // n)
    s = r[::-1][::k][::-1]
    return [C.rnd(x[1], 3) for x in s]


# ------------------------------------------------------------------------------------------------ tops, crises, today
def moments(M, events, today):
    """each measure in the month before and after each date, placed in its own record; and today's month"""
    A = {m[0]: C.Around(M[m[0]], m[4], C.freq(M[m[0]])) for m in MEASURES if len(M.get(m[0]) or []) > 400}
    cells, paths, now = {}, {}, {}
    for k, a in A.items():
        cells[k], paths[k] = {}, {}
        for e in events:
            q = a.at(e["date"])
            cells[k][e["id"]] = None if q is None else {x: (C.rnd(y, 2) if isinstance(y, float) else y) for x, y in q.items()}
            if a.f == "d" and q is not None:
                p = a.path(e["date"])
                if p:
                    paths[k][e["id"]] = p
        q = a.at((date.fromisoformat(a.d[-1]) + timedelta(1)).isoformat())
        if q and (date.fromisoformat(today) - date.fromisoformat(a.d[-1])).days <= 21:
            now[k] = {"usual": C.rnd(q["usual"], 2), "before": C.rnd(q["before"], 2), "before_rank": C.rnd(q["before_rank"], 1), "date": a.d[-1]}
            if a.f == "d":
                paths[k]["now"] = [None if x is None else round(x - q["usual"], 3) for x in a.v[-61:]]
    return {"cells": cells, "paths": paths, "now": now}


def meter(mom, events, line=90.0):
    """how many measures stood out in the month after each date (and before it), out of those that existed"""
    out = {}
    for e in events:
        c = [mom["cells"][k][e["id"]] for k in mom["cells"] if mom["cells"][k][e["id"]]]
        a = [x for x in c if x.get("after_rank") is not None]
        out[e["id"]] = {"n": len(a), "after": sum(1 for x in a if x["after_rank"] >= line), "nb": len(c), "before": sum(1 for x in c if x["before_rank"] >= line)}
    n = mom["now"]
    out["now"] = {"nb": len(n), "before": sum(1 for x in n.values() if x["before_rank"] >= line), "names": [k for k, x in n.items() if x["before_rank"] >= line]}
    return out


def tests(M, spx):
    """did an alarm in repo raise the odds that stocks fall 10% within three months? Set on nothing: one rule for every
    measure, judged apart in 1998-2010 and from 2011"""
    fall, fwd = C.falls(spx), C.forward(spx)
    rows, flags = [], {}
    for m in MEASURES:
        r = M.get(m[0])
        if not r or len(r) < 400:
            continue
        a = C.alarms(r, m[4], C.freq(r))
        flags[m[0]] = a
        rows.append(judge(m[0], m[1], a, fall, fwd))
    # three or more at once, on days when at least five measures can be read
    days = [d for d, _ in spx if d >= "1999-01-01"]
    state = {k: C.clean([[d, 1.0 if x else 0.0] for d, x in a]) for k, a in flags.items()}
    pos = {k: 0 for k in state}
    many = []
    for d in days:
        n = on_ = 0
        for k, s in state.items():
            i = pos[k]
            while i + 1 < len(s) and s[i + 1][0] <= d:
                i += 1
            pos[k] = i
            if s and s[i][0] <= d and (date.fromisoformat(d) - date.fromisoformat(s[i][0])).days <= 10:
                n += 1
                on_ += s[i][1]
        if n >= 5:
            many.append([d, on_ >= 3])
    rows.append(judge("many", "Three or more of them at once", many, fall, fwd))
    held = [x["id"] for x in rows if x["held"]]
    return {"rows": rows, "held": held, "many": C.episodes(many, 21), "many_now": bool(many and many[-1][1]), "alarm_now": [k for k, a in flags.items() if a and a[-1][1]]}


def judge(i, name, a, fall, fwd):
    one, two, all_ = C.tell(a, fall, fwd, "1998-01-01", "2010-12-31"), C.tell(a, fall, fwd, "2011-01-01", "2099-01-01"), C.tell(a, fall, fwd, "1998-01-01", "2099-01-01")
    ok = lambda x: x.get("odds") is not None and x["odds"] >= 1.25 * x["usual"] and x["chance"] <= 10  # noqa: E731
    return {"id": i, "name": name, "one": one, "two": two, "all": all_, "held": ok(one) and ok(two), "first": a[0][0] if a else None}


def fall_table(M, spx):
    """every separate fall of 10% or more since 1998: what repo looked like in the month up to the day the fall reached
    10% (known that day), and how much further stocks went"""
    A = {m[0]: C.Around(M[m[0]], m[4], C.freq(M[m[0]])) for m in MEASURES if len(M.get(m[0]) or []) > 400}
    px, out = dict(map(tuple, spx)), []
    for p, first, low, dep in C.big_falls(spx):
        if p < "1998-06":
            continue
        q = {k: a.at((date.fromisoformat(first) + timedelta(1)).isoformat()) for k, a in A.items()}
        q = {k: x for k, x in q.items() if x}
        names = [k for k, x in q.items() if x["before_rank"] >= 90]
        out.append({"peak": p, "first": first, "low": low, "depth": C.rnd(100 * dep, 0), "then": C.rnd(100 * (px[first] / px[p] - 1), 1), "further": C.rnd(100 * (px[low] / px[first] - 1), 0), "n": len(q), "hit": len(names), "names": names,
                    "open": spx[-1][1] < px[p]})
    return out


# ------------------------------------------------------------------------------------------------ ends of months, quarters, years
def turns(M):
    """the repo rate on a month's last business day less its average over the five days before, target moves taken out"""
    gap = M.get("gap") or []
    out = []
    for i in range(6, len(gap) - 1):
        d, nxt = gap[i][0], gap[i + 1][0]
        if d[:7] != nxt[:7]:
            m = int(d[5:7])
            out.append([d, C.rnd(gap[i][1] - sum(x[1] for x in gap[i - 5:i]) / 5.0, 1), 2 if m == 12 else 1 if m % 3 == 0 else 0])
    return out


def turn_shape(M, since="2018-04-01"):
    """the average path from five days before a period's last day to five days after"""
    gap, out = M.get("gap") or [], {}
    idx = [i for i in range(6, len(gap) - 1) if gap[i][0][:7] != gap[i + 1][0][:7]]
    for name, test in (("year", lambda m: m == 12), ("quarter", lambda m: m in (3, 6, 9)), ("month", lambda m: m % 3)):
        ps = []
        for i in idx:
            if gap[i][0] >= since and test(int(gap[i][0][5:7])) and i + 5 < len(gap) and i >= 10:
                b = sum(x[1] for x in gap[i - 10:i - 5]) / 5.0
                ps.append([gap[k][1] - b for k in range(i - 5, i + 6)])
        if ps:
            out[name] = {"n": len(ps), "path": [C.rnd(C.median([p[k] for p in ps]), 1) for k in range(11)]}
    return out


# ------------------------------------------------------------------------------------------------ who, and against what
BORROW = (("Securities dealers", ("FL662151003",)), ("Foreign investors, hedge funds abroad included", ("FL262151005",)), ("Banks", ("FL762150005", "FL752150005")), ("The Fed (cash it takes in)", ("FL712151003",)), ("Mortgage funds (REITs)", ("FL642151073",)), ("Insurers and others", ("FL512151003", "FL542151073", "FL672151003", "FL732151003")))
LEND = (("Money market funds", ("FL632051000",)), ("Foreign investors", ("FL262051003",)), ("Securities dealers", ("FL662051003",)), ("Banks", ("FL762050005", "FL752050005")), ("Government-backed lenders (Home Loan Banks)", ("FL402050005",)), ("States, cities and pension funds", ("FL212051003", "FL222051043", "FL572051005")), ("The Fed", ("FL712051005",)), ("Companies, insurers and others", ("SRPSABSNNCB", "FL542051075", "FL652051003")))


def books(f, since="1980"):
    out = {}
    for side, groups in (("borrow", BORROW), ("lend", LEND)):
        need = [i for _, ids in groups for i in ids]
        days = sorted({d for i in need for d, _ in f.get(i) or [] if d >= since})
        maps = {i: dict(map(tuple, f.get(i) or [])) for i in need}
        out[side] = {"names": [g[0] for g in groups], "days": [quarter_end(d) for d in days], "rows": [[round(max(0.0, sum(maps[i].get(d) or 0.0 for i in ids)) / 1e3) for d in days] for _, ids in groups],
                     "missing": [i for i in need if not f.get(i)]}
    return out


def stack(h, items, scale=1e-9, since="2010", month=True):
    """series of one market side by side, averaged by month"""
    acc = []
    for name, i in items:
        m = defaultdict(list)
        for d, v in C.clean(h.get(i)):
            if d >= since:
                m[d[:7] if month else d].append(v * scale)
        acc.append((name, {k: sum(v) / len(v) for k, v in m.items()}))
    days = sorted({d for _, m in acc for d in m})
    return {"names": [n for n, _ in acc], "days": days, "rows": [[C.rnd(m.get(d), 1) for d in days] for _, m in acc]}


def collateral(h):
    G = (("Treasuries", "us-treasuries-excluding-strips"), ("Agency mortgage bonds", "agency-mbs"), ("Good company bonds", "corporates-investment-grade"), ("Weak company bonds", "corporates-non-investment-grade"), ("Stocks", "equities"))
    cut = {n: [[d, C.rnd(v, 2)] for d, v in C.clean(h.get("HAIRCUT-%s--median_haircut" % g))] for n, g in G}
    return {"haircuts": {k: v for k, v in cut.items() if v},
            "tri": stack(h, (("Treasuries", "REPO-TRIV1_TV_T-P"), ("Agency bonds", "REPO-TRIV1_TV_AG-P"), ("Company bonds", "REPO-TRIV1_TV_CORD-P"), ("Stocks and the rest", "REPO-TRIV1_TV_O-P"))),
            "venues": stack(h, (("Cleared bilateral (DVP), open", "REPO-DVP_OV_TOT-P"), ("Tri-party, new a day", "REPO-TRIV1_TV_TOT-P"), ("Dealer to dealer (GCF), open", "REPO-GCF_OV_TOT-P")), since="2018-05"),
            "funds": stack(h, (("Clearing house (FICC)", "MMF-MMF_RP_wFICC-M"), ("Foreign banks", "MMF-MMF_RP_wFFI-M"), ("US banks and dealers", "MMF-MMF_RP_wDFI-M"), ("The Fed", "MMF-MMF_RP_wFR-M"), ("Others", "MMF-MMF_RP_wOCP-M")))}


# ------------------------------------------------------------------------------------------------ words
def fmt(v, unit, dec=1):
    if v is None:
        return "no figure"
    if unit == "bp":
        return "%s%.2f points" % ("+" if v > 0 else "-" if v < 0 else "", abs(v) / 100.0)
    if unit == "$bn":
        return "$%.1f trillion" % (v / 1e3) if abs(v) >= 1000 else ("$%.*f billion" % (0 if abs(v) >= 100 else 1, v) if abs(v) >= 0.05 else "almost nothing")
    return "%.*f%%" % (dec, v) if unit == "%" else "{:,.0f}".format(v)


def say(doc, M, events):
    lad = {x["id"]: x for x in doc["ladder"]}
    s, c, mt = lad.get("SOFR"), doc["corridor"], doc["meter"]
    out = []
    n = mt["now"]
    word = "calm" if n["before"] == 0 else "slightly tight" if n["before"] <= 2 else "tight" if n["before"] <= 4 else "under stress"
    out.append("Overnight cash is %s: %s of %d repo measures %s unusual for the past month." % (word, "none" if not n["before"] else str(n["before"]), n["nb"], "looks" if n["before"] == 1 else "look" if n["before"] else "looks"))
    if s and c.get("iorb") is not None:
        x = (s["rate"] - c["iorb"]) * 100
        out.append("Borrowing against Treasuries cost %.2f%% on %s, %s the %.2f%% banks earn at the Fed%s." % (s["rate"], nice(s["date"]), "the same as" if abs(x) < 0.5 else "%.2f points %s" % (abs(x) / 100, "above" if x > 0 else "below"), c["iorb"], ", and %.2f points under the Fed's ceiling" % (c["top"] - s["rate"]) if c.get("top") is not None and c["top"] > s["rate"] else ", at or above the Fed's ceiling" if c.get("top") is not None else ""))
    g = lambda kind, f: [mt[e["id"]][f] for e in events if e["kind"] == kind and mt[e["id"]]["n" if f == "after" else "nb"] >= 5]  # noqa: E731
    a, b = g("top", "before"), g("dry", "after")
    if a and b:
        out.append("In the month before past market tops, %s on average were unusual; in the month after crashes where money dried up, %s were." % (num(sum(a) / len(a)), num(sum(b) / len(b))))
    t = doc["tests"]
    out.append("None of the %d repo alarms warned of a 10%% fall in stocks in both halves of the record, so repo tells you what kind of trouble it is, not when it starts." % len(t["rows"]) if not t["held"] else "%d of %d repo alarms raised the odds of a 10%% fall in stocks in both halves of the record." % (len(t["held"]), len(t["rows"])))
    return out


def num(x):
    return "%.1f" % x if abs(x - round(x)) >= 0.05 else "%d" % round(x)


def nice(d):
    t = date.fromisoformat(d)
    return "%s %d" % (t.strftime("%B"), t.day)


# ------------------------------------------------------------------------------------------------ the documents
def build(raw, events, today, made_at, score=None, notes=None):
    M = measures(raw)
    spx = C.clean(raw["spx"])
    lad = ladder(raw)
    as_of = next((x["date"] for x in lad if x["id"] == "SOFR"), M["gap"][-1][0])
    mom = moments(M, events, today)
    doc = {"engine": "justhodl-repo-market", "part": "repo-lab", "version": VERSION, "generated_at": made_at, "as_of": as_of, "ladder": lad, "corridor": corridor(raw, as_of), "fan": fan(raw), "score": score,
           "table": table(M, spx), "events": events, "kinds": KINDS, "cells": mom["cells"], "paths": mom["paths"], "today": mom["now"], "meter": meter(mom, events), "tests": tests(M, spx), "falls": fall_table(M, spx),
           "turns": turns(M), "turn_shape": turn_shape(M), "books": books(raw["fred"]), "collateral": collateral(raw["board"]), "ops": ops_rows(raw), "notes": notes or {}}
    top = max(x[1] for x in spx)
    doc["stocks"] = {"date": spx[-1][0], "v": spx[-1][1], "off_peak": C.rnd(100 * (spx[-1][1] / top - 1), 1), "last_fall": doc["falls"][-1] if doc["falls"] else None}
    doc["measures"] = [{"id": m[0], "name": m[1], "says": m[2], "unit": m[3], "side": m[4], "group": m[5], "dec": m[6]} for m in MEASURES if M.get(m[0])]
    doc["say"] = say(doc, M, events)
    return doc, history(M, spx)


def ops_rows(raw, n=130):
    """the Fed's repo desk day by day: lent in the morning, in the afternoon and for longer; cash taken in; bonds lent"""
    made, rrp, sl = raw["made"], raw["rrp"], dict(map(tuple, C.clean(raw["lent"])))
    days = sorted(set(made) | set(rrp))[-n:]
    return [[d, C.rnd((made.get(d) or {}).get("am", 0.0), 3), C.rnd((made.get(d) or {}).get("pm", 0.0), 3), C.rnd((made.get(d) or {}).get("term", 0.0), 3), C.rnd((rrp.get(d) or {}).get("amt"), 3), (rrp.get(d) or {}).get("n"), C.rnd(sl.get(d), 2), (made.get(d) or {}).get("rate")] for d in days]


def history(M, spx):
    """every series whole, dates as days since 1970 so that the file stays small"""
    out = {}
    e = date(1970, 1, 1)
    for k, r in list(M.items()) + [("SPX", [x for x in spx if x[0] >= "1985"])]:
        dec = {"SPX": 2, "rate": 3, "target": 3}.get(k, 2)
        d = [(date.fromisoformat(x[0]) - e).days for x in r]
        out[k] = {"d0": d[0], "gap": [b - a for a, b in zip(d, d[1:])], "v": [C.rnd(x[1], dec) for x in r]}
    return {"series": out}
