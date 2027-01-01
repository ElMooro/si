"""From prices and filings to the rows of fallen-giants.html. Pure Python, nothing read.

Khalid, 2027-01-01: "be able to sort them based on each meteics. Make sure you show their market cap, p/e , peg, p/s , their orders yoy,
growth , sales yoy etc and all the important metrics". A figure that can't be had stays blank and `why` says what is missing."""
import re
from datetime import date, timedelta

import fg_core as C

COLS = ["t", "name", "sector", "industry", "cap", "px", "d1", "w1", "m1", "m3", "m6", "ytd", "y1", "y3", "y5",
        "dn", "hi", "hi_d", "lost", "dn52", "low", "low_d", "up_low", "start", "low_since", "weeks",
        "sq", "sq_d", "sq_t", "dq", "dq_d", "dq_t", "db", "db_d", "db_line", "db_gap", "db_goal", "ma", "ma_gap", "ma_d", "ma_w", "rsi",
        "pe", "fpe", "peg", "ps", "pb", "pfcf", "eve", "fcfy", "dy",
        "ord", "ord_k", "ord_usd", "ord_d", "adv", "adv_d", "sq_y", "sy", "s3", "eq_y", "ey", "eg", "sg", "fy",
        "gm", "om", "nm", "roe", "roic", "nde", "icov", "cr", "z", "f", "sh", "short", "q_end", "filed"]
SQ = {"on": 1, "up": 2, "dn": 3}
MONEY = re.compile(r"bank|insur|capital markets|credit|asset management|mortgage|financial", re.I)
MULTI = {"FOX", "FOXA", "NWS", "NWSA", "GOOG", "GOOGL"}                       # two listed classes: each row carries the whole company
PART_ORDERS = {"CRL": "its drug testing business only", "STE": "its hospital equipment only"}


def r(x, n=1):
    return None if x is None or x != x or abs(x) > 1e15 else round(x, n)


def back(days, closes, n):
    """percent move since the last close on or before n days ago"""
    if not days:
        return None
    want = (date.fromisoformat(days[-1]) - timedelta(days=n)).isoformat()
    i = C.bisect_right(days, want) - 1
    return 100 * (closes[-1] / closes[i] - 1) if i >= 0 and (date.fromisoformat(want) - date.fromisoformat(days[i])).days <= 10 else None


def finished(weeks, now_day, closed):
    """the weeks that are over: the running one counts once its Friday has closed or the weekend has come"""
    if not weeks:
        return []
    monday = date.fromordinal(weeks[-1][0] * 7 + 1)
    return weeks if date.fromisoformat(now_day) > monday + timedelta(days=4) or (date.fromisoformat(now_day) == monday + timedelta(days=4) and closed) else weeks[:-1]


def prices(long, daily, now_day, closed):
    """everything that needs closes only. long = [(day, close)] one a week since the record starts, daily = the last two to three years of sessions"""
    weeks = [(C.week(d), d, c, c) for d, c in long]
    W = finished(weeks, now_day, closed)
    days, px = [d for d, _ in daily], [x for _, x in daily]
    c, wd = [w[2] for w in W], [w[1] for w in W]
    o, now = {}, px[-1]
    every = [(d, x) for d, x in long if d < days[0]] + list(daily)
    hi_d, hi = max(every, key=lambda x: (x[1], x[0]))
    lo_d, lo = min(every, key=lambda x: (x[1], x[0]))
    o.update(px=now, d1=100 * (now / px[-2] - 1), w1=back(days, px, 7), m1=back(days, px, 30), m3=back(days, px, 91), m6=back(days, px, 182), y1=back(days, px, 365))
    ld, lx = [d for d, _ in every], [x for _, x in every]
    o["y3"], o["y5"] = back(ld, lx, 1096), back(ld, lx, 1826)
    eve = [x for d, x in every if d < days[-1][:4]]
    o["ytd"] = 100 * (now / eve[-1] - 1) if eve else None
    year = (date.fromisoformat(days[-1]) - timedelta(days=365)).isoformat()
    o.update(dn=100 * (now / hi - 1), hi=hi, hi_d=hi_d, dn52=100 * (now / max(x for d, x in daily if d > year) - 1), low=lo, low_d=lo_d, up_low=100 * (now / lo - 1), start=every[0][0], weeks=len(W))
    j = C.lowest_since(lx)
    o["low_since"] = ld[j] if j is not None else None                            # the last day it closed lower; None = its lowest close on record
    ev = []
    for key, cl, ds in (("sq", c, wd), ("dq", px, days)):
        b = C.bands(cl)
        t = C.tightness(b)
        q = C.squeezes(cl, b, t)
        o[key + "_t"] = 100 * t[-1] if t and t[-1] is not None else None
        o[key], o[key + "_d"] = 0, None
        if q:
            x, n = q[-1], len(cl) - 1
            if x["break"] is not None and n - x["break"] <= C.BREAK_IN:
                o[key], o[key + "_d"] = SQ["up" if x["way"] > 0 else "dn"], ds[x["break"]]
            elif x["open"] and x["break"] is None:
                o[key], o[key + "_d"] = SQ["on"], ds[x["on"]]
        for x in q[-3:]:
            ev.append((key + "_on", ds[x["on"]]))
            if x["break"] is not None:
                ev.append((key + ("_up" if x["way"] > 0 else "_dn"), ds[x["break"]]))
    found = C.double_bottoms(c)
    n = C.double_now(c, found)
    o["db"], o["db_x"] = 0, None
    if n:
        line, low = c[n["top"]], min(c[n["a"]], c[n["b"]])
        o.update(db=1 if n["state"] == "forming" else 2, db_d=wd[n["since"]], db_line=line, db_gap=100 * (now / line - 1), db_goal=line + (line - low))
        o["db_x"] = [wd[n["a"]], wd[n["b"]], wd[n["top"]], wd[n["done"]] if n["done"] is not None else None]
    for x in found[-4:]:
        ev.append(("db_form", wd[x["form"]]))
        if x["done"] is not None:
            ev.append(("db_done", wd[x["done"]]))
    m = C.sma(c, C.LONG_N)
    run = [w[2] for w in weeks][-C.LONG_N:]                                      # the running week counts in the average shown, as on a chart
    if len(run) == C.LONG_N:
        o["ma"] = sum(run) / C.LONG_N
        o["ma_gap"] = 100 * (now / o["ma"] - 1)
        R = C.below_runs(c, m)
        if R and R[-1][1] == len(c) - 1 and o["ma_gap"] < 0:
            o["ma_d"], o["ma_w"] = wd[R[-1][0]], R[-1][1] - R[-1][0] + 1
        elif o["ma_gap"] < 0:
            o["ma_d"], o["ma_w"] = days[-1], 0
    dn, up = C.crossings(c, m)
    ev += [("ma_dn", wd[i]) for i in dn[-2:]] + [("ma_up", wd[i]) for i in up[-2:]] + [("low5", wd[i]) for i in C.new_lows(c)[-2:]]
    for v, bars in C.fall_marks(c, start=26).items():
        if bars:
            ev.append(("fall%d" % round(100 * v), wd[bars[-1]]))
    o["rsi"] = C.rsi(c)
    o["ev"] = ev
    return o


def ahead_of(est, q_end, day):
    """analysts' own yearly averages -> profit a share over the next twelve months, and growth of next fiscal year on this one. Both years are the
    analysts' figures, so their way of counting profit is the same on both sides. est = [[fiscal year end, profit a share, sales]]"""
    y = sorted(x for x in est or [] if x[1] is not None and x[0] > max(q_end or "", (date.fromisoformat(day) - timedelta(days=75)).isoformat()))
    if not y or (date.fromisoformat(y[0][0]) - date.fromisoformat(day)).days > 400:
        return None
    a, b = y[0], y[1] if len(y) > 1 and 330 <= (date.fromisoformat(y[1][0]) - date.fromisoformat(y[0][0])).days <= 400 else None
    w = min(1, max(0, (date.fromisoformat(a[0]) - date.fromisoformat(day)).days / 365))
    return {"ntm": a[1] * w + b[1] * (1 - w) if b else a[1] if w > .5 else None, "y1": a[1], "eg": 100 * (b[1] / a[1] - 1) if b and a[1] > 0 else None,
            "sg": 100 * (b[2] / a[2] - 1) if b and a[2] and b[2] else None}


def worth(t, px, cap, M, sc, money, est=None, day=None):
    """the valuation and growth figures. cap in dollars today; M = the company's row of the fundamentals table (its own price date), sc = its newest filed quarter"""
    o, why = {}, {}
    g = M.get
    eps, eps2 = g("eps_ttm"), sc.get("eps_ttm")
    if eps is not None and eps2 is not None and eps and not .7 < (eps2 / eps if eps else 0) < 1.43 and g("net_income_ttm") and cap:
        a, b = px / eps if eps else 0, cap / g("net_income_ttm")                   # two readings of the profit per share: take the one that agrees with the whole company
        eps = eps if abs(a / b - 1) <= abs((px / eps2 if eps2 else 1e9) / b - 1) else eps2
    eps = eps if eps is not None else eps2
    if eps is None:
        why["pe"] = "No profit for the last four quarters on file"
    elif eps <= 0:
        why["pe"] = "It lost money over the last four quarters"
    else:
        o["pe"] = px / eps
    e = ahead_of(est, sc.get("quarter_end"), day)
    if e is None:
        why["fpe"] = why["eg"] = why["sg"] = why["peg"] = "No analyst estimates on file"
    else:
        if e["ntm"] is not None and e["ntm"] > 0:
            o["fpe"] = px / e["ntm"]
        else:
            why["fpe"] = "Analysts expect a loss"
        o["sg"] = e["sg"]
        if e["eg"] is None:
            why["eg"] = "Analysts expect a loss this fiscal year, so growth has no percentage" if e["y1"] is not None and e["y1"] <= 0 else "No estimate for next fiscal year"
        elif e["eg"] > 300:
            why["eg"] = "Profit is coming back from almost nothing (%+.0f%% expected)" % e["eg"]
        else:
            o["eg"] = e["eg"]
        if "fpe" not in o or e["eg"] is None:
            why["peg"] = why.get("fpe") or why["eg"]
        elif e["eg"] <= 0:
            why["peg"] = "Analysts expect profit to fall next fiscal year, and a PEG needs growth"
        elif e["eg"] > 100:
            why["peg"] = "Profit is coming back from very little (%+.0f%% expected), which makes a PEG meaningless" % e["eg"]
        elif e["eg"] < 1:
            why["peg"] = "Almost no profit growth is expected"
        else:
            o["peg"] = o["fpe"] / e["eg"]
    rev, rev2 = sc.get("rev_ttm") or g("revenue_ttm"), g("revenue_ttm")
    odd = bool(rev and rev2 and not .85 < rev / rev2 < 1.18)                      # a quarter read wrongly in one of the two: the table's own four quarters are used
    rev = rev2 if odd else rev
    if cap and rev and rev > 0:
        o["ps"] = cap / rev
    bv = g("book_value_per_share")
    if bv and bv > 0:
        o["pb"] = px / bv
    else:
        why["pb"] = "It owes more than it owns on paper"
    o["dy"] = 100 * (g("dps_ttm") or 0) / px
    if not 0 <= o["dy"] <= 20:
        o["dy"], why["dy"] = None, "The payout on file doesn't fit the price"
    fcf = g("fcf_ttm")
    if money:
        for x in ("pfcf", "eve", "fcfy", "nde", "gm", "icov", "cr", "z"):
            why[x] = "Not a useful measure for a bank, an insurer or a broker"
    elif cap:
        if fcf is not None:
            o["fcfy"] = 100 * fcf / cap
            if fcf > 0:
                o["pfcf"] = cap / fcf
            else:
                why["pfcf"] = "It spent more cash than it took in"
        if g("ev") is not None and g("mcap") and (g("ebitda_ttm") or 0) > 0:
            o["eve"] = (g("ev") - g("mcap") + cap) / g("ebitda_ttm")
    o["sq_y"], o["eq_y"] = sc.get("rev_q_yoy"), sc.get("eps_q_yoy")
    o["sy"] = sc.get("rev_ttm_yoy") if sc.get("rev_ttm_yoy") is not None and not odd else g("revenue_yoy_pct")
    o["s3"], o["ey"], o["fy"] = g("revenue_cagr_3y_pct"), g("eps_yoy_pct"), g("fcf_yoy_pct")
    o["om"], o["nm"], o["roe"], o["roic"] = g("operating_margin_pct"), g("net_margin_pct"), g("roe_pct"), g("roic_pct")
    if not money:
        o["gm"], o["nde"], o["icov"], o["cr"], o["z"] = g("gross_margin_pct"), g("netdebt_to_ebitda_ttm"), g("interest_coverage_ttm"), g("current_ratio"), g("altman_z")
    o["f"], o["sh"], o["short"] = g("piotroski_f"), g("share_count_yoy_pct"), g("short_float_pct")
    o["q_end"], o["filed"] = sc.get("quarter_end"), sc.get("filed")
    for x, now in (("ey", g("eps_ttm")), ("fy", fcf)):                            # a change in percent needs a profit on both sides
        what = "lost money" if x == "ey" else "spent more cash than it took in"
        if o.get(x) is not None and now is not None and (now <= 0 or o[x] < -100):
            why[x] = ("It %s over the last year" if now <= 0 else "It %s the year before") % what
            o[x] = None
    if o["eq_y"] is not None and o["eq_y"] <= -100:
        o["eq_y"], why["eq_y"] = None, "It went from a profit to a loss"
    for x in ("ey", "eq_y", "fy", "sq_y", "sy"):
        if o.get(x) is not None and abs(o[x]) > 1000:
            why[x] = "Growth from almost nothing (%+.0f%%)" % o[x]
            o[x] = None
    for x, top, say in (("roe", 1000, "Its own money on paper is almost nothing, so the figure has no meaning"), ("roic", 1000, "The money put in is almost nothing on paper, so the figure has no meaning"),
                        ("sh", 300, "A merger or a new listing changed the share count, so a year's change has no meaning")):
        if o.get(x) is not None and abs(o[x]) > top:
            o[x], why[x] = None, say
    return o, why


def orders(t, call, log, adv):
    """(figures, why): what the company said of its orders on its last call, else the signed work in its filing"""
    o = {}
    if call and call.get("yoy") is not None:
        o.update(ord=call["yoy"], ord_k=call["kind"] + (" 12m" if call.get("year") else "") + (" organic" if call.get("organic") else ""), ord_usd=call.get("usd"), ord_d=call.get("day"))
        if t in PART_ORDERS:
            o["ord_k"] += " part"
    elif log and log.get("yoy") is not None:
        o.update(ord=log["yoy"], ord_k="backlog", ord_usd=log["usd"], ord_d=log["day"])
    elif log:
        o.update(ord_k="backlog", ord_usd=log["usd"], ord_d=log["day"])
    if adv and adv.get("yoy") is not None:
        o.update(adv=adv["yoy"], adv_d=adv["day"])
    why = {}
    if "ord" not in o:
        why["ord"] = "It states signed work of its customers but " + log["why"] if log else "It gives no orders on its calls and no backlog in its filings"
    return o, why


def row(d):
    """a dict of figures as the page's list of columns, rounded to what a table shows"""
    two = {"px", "hi", "low", "ma", "db_line", "db_goal", "peg", "ps", "pb", "cr", "z", "dy"}
    out = []
    for k in COLS:
        v = d.get(k)
        if isinstance(v, float):
            v = (round(v, 4) if k in ("px", "hi", "low") and abs(v) < 5 else round(v, 2)) if k in two else round(v) if k in ("cap", "lost", "ord_usd") else round(v, 1)
        out.append(v)
    return out


def near(d):
    """what is about to trigger"""
    o = []
    if d.get("sq") == 0 and d.get("sq_t") is not None and d["sq_t"] <= 10:
        o.append(("sq", d["sq_t"]))
    if d.get("db") == 1 and -4 <= d["db_gap"] < 0:
        o.append(("db", d["db_gap"]))
    if d.get("ma_gap") is not None and 0 <= d["ma_gap"] <= 3:
        o.append(("ma", d["ma_gap"]))
    return o
