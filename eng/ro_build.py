"""The document of the risk switch: today's call, every metric's vote, what would flip it, and the call's own record. Pure: rows in, JSON out."""
import math

import ro_core as C
import ro_crisis as K
import ro_metrics as M

SINCE = "1996-01-01"
# measured once, Jan 1 2027, on month ends: pairs in the right order of 100, this call's score against Market regime's old risk reading
AGAINST = {"measured": "2027-01-01", "what": "pairs in the right order of 100, a fall of 7% within three months, month ends", "early": {"this": 73.9, "regime": 74.7}, "late": {"this": 65.2, "regime": 61.4},
           "more": [["a fall of 5% within three months", 59.6, 57.6], ["a fall of 10% within three months", 71.8, 68.5], ["a fall of 10% within six months", 67.7, 57.9]], "tried": 40}
# measured once, Jan 1 2027, before the new votes went live: how much of the record the crises test itself explains. Falls of 7% within three
# months after on, after off, and luck, since 2011 without Nov 15 2019 to Jun 30 2020.
HONEST = {"measured": "2027-01-01", "both": 48, "both_2020": 47, "rest": 25, "rest_2020": 16,                       # held in 1998 and 2008, and then in 2020; the same for the others
          "random": 56, "all": [87, 14.7, 31.6, 1.7], "failed": [26, 16.4, 30.3, 10.5], "groups": [8, 14.2, 32.2, 1.7]}
ASSETS = (("SPX", "S&P 500", "Stocks", "bank:SPY"), ("NDX", "Nasdaq 100", "Stocks", "bank:QQQ"), ("RUT", "Small US companies", "Stocks", "bank:IWM"), ("TECH", "Technology stocks", "Stocks", "bank:XLK"),
          ("UTIL", "Utility stocks", "Stocks", "bank:XLU"), ("STAP", "Everyday-goods stocks", "Stocks", "bank:XLP"), ("EM", "Emerging market stocks", "Stocks", "own:em"), ("REIT", "Property funds", "Stocks", "bank:VNQ"),
          ("HY", "Junk bonds", "Bonds", "fred:BAMLHYH0A0HYM2TRIV"), ("IG", "Company bonds", "Bonds", "bank:LQD"), ("T10", "10-year Treasuries", "Bonds", "t10"), ("T20", "20-year Treasuries", "Bonds", "bank:TLT"),
          ("GOLD", "Gold", "Commodities", "bank:GCUSD"), ("SILVER", "Silver", "Commodities", "bank:SIUSD"), ("COPPER", "Copper", "Commodities", "bank:HGUSD"), ("OIL", "Oil", "Commodities", "fred:DCOILWTICO"),
          ("USD", "Dollar index", "Currencies", "bank:DX-Y.NYB"), ("YEN", "Yen", "Currencies", "1/bank:USDJPY"), ("BTC", "Bitcoin", "Crypto", "bank:BTCUSD"))


def r(v, n=2):
    return None if not C.ok(v) else round(v, n)


def sig(v, n=6):
    return None if not C.ok(v) else float("%.*g" % (n, v))


def gap(v, q, unit):
    """how far a value stands from its line: % for prices, plain difference for the rest"""
    return None if not C.ok(v) or not C.ok(q) else 100 * (v / q - 1) if unit in ("px", "ratio") else v - q


def metric(row, days, value, base, on, wk, ret, low, spx, frs):
    mid, group, name, side, words, unit, why = row
    n, vote = len(days), M.votes(value, base, side)
    g = [gap(v, q, unit) for v, q in zip(value, base)]
    k = 1 if side == "above" else -1
    i = next((j for j in range(n - 1, -1, -1) if vote[j] is not None), None)
    if i is None or n - 1 - i > 12:
        return None
    first = next(j for j in range(n) if vote[j] is not None)
    since = i
    while since > 0 and vote[since - 1] == vote[i]:
        since -= 1
    d = [b - a for a, b in zip(g[i - 63:i], g[i - 62:i + 1]) if C.ok(a) and C.ok(b)]
    usual = math.sqrt(math.fsum(x * x for x in d) / len(d)) if len(d) > 30 else None
    y = i - 252
    chg = None
    if y >= 0 and C.ok(value[y]):
        chg = 100 * (value[i] / value[y] - 1) if unit in ("px", "ratio") and value[y] else value[i] - value[y]
    onoff = [None if v is None else v > 0 for v in vote]
    rec = {p: C.odds(onoff, C.inside(wk, days, s), ret, low) for p, s in (("early", C.EARLY), ("late", C.LATE))}
    ms = [j for j in C.months(days) if days[j] >= SINCE]
    return {"id": mid, "group": group, "name": name, "side": side, "line_words": words, "unit": unit, "votes": not why, "why": why, "source": M.SOURCES.get(mid, ""), "from": days[first],
            "vote": vote[i], "day": days[i], "since": days[since], "value": sig(value[i]), "line": sig(base[i]), "gap": r(g[i], 3), "lead": r(k * g[i], 3), "usual": r(usual, 4),
            "moves": r(abs(g[i]) / usual, 1) if usual else None, "year_ago": {"vote": vote[y], "value": sig(value[y])} if y >= 0 and vote[y] is not None else None, "year": r(chg, 2),
            "record": rec, "on_share": round(100 * sum(v > 0 for v in vote if v is not None) / sum(v is not None for v in vote)), "months": [vote[j] for j in ms],
            "spark": [sig(x, 4) for x in g[i - 252:i + 1:5]], "crisis": K.judge(vote, days, frs), "alarms": K.alarms(vote, days, spx, frs), "his": M.HIS.get(mid)}


def one_doc(m, days, value, base, on):
    """a metric's own history, one row a week and every day of the last three months"""
    keep = sorted(set(C.weeks(days)) | set(range(len(days) - 63, len(days))))
    rows = [[days[j], sig(value[j]), sig(base[j])] for j in keep if C.ok(value[j])]
    return {"id": m["id"], "name": m["name"], "unit": m["unit"], "side": m["side"], "line_words": m["line_words"], "rows": rows}


def crises(frs, spx):
    """what the page says about each crisis; the repo crunch stands beside them and decides nothing"""
    out = [{k: f[k] for k in ("id", "name", "what", "from", "half", "to", "fall")} for f in frs]
    return out + [{"id": K.REPO[0], "name": K.REPO[1], "what": K.REPO[2], "from": K.REPO[3], "to": K.REPO[4], "half": None, "fall": None}]


def outside(on, days, wk, frs, ret, low):
    """the record since 2011 on the weeks that no part of the three crises can touch: neither the week itself nor the three months after it"""
    ix = [i for i in wk if not any(f["i"] - C.AHEAD <= i <= f["j"] for f in frs)]
    o = C.odds(on, ix, ret, low)
    return {k: o[k] for k in ("n", "fall_on", "fall_off", "luck")} if o else None


def after(px, i, n):
    return r(100 * (px[i + n] / px[i] - 1), 1) if i + n < len(px) else None


def build(days, src):
    """days: US sessions since 1985; src(name) -> rows"""
    sg, extra = M.signals(days, src)
    spx, n = extra["spx"], len(days)
    wk, frs = [i for i in C.weeks(days) if days[i] >= SINCE], K.frames(days, spx)
    ret, low = C.ahead(spx)
    rows = {x[0]: x for x in M.LIST}
    V = {k: M.votes(sg[k][0], sg[k][1], rows[k][3]) for k in set(M.VOTERS) | set(M.BEFORE)}
    sc = C.score([V[k] for k in M.VOTERS])
    on = C.switch(sc)
    ms, ones = [], {}
    for x in M.LIST:
        m = metric(x, days, *sg[x[0]], on, wk, ret, low, spx, frs)
        if m:
            ms.append(m)
            ones[x[0]] = one_doc(m, days, *sg[x[0]], on)
    voters = [m for m in ms if m["votes"]]
    live = [v for v in (V[k][-1] for k in M.VOTERS) if v is not None]
    n_on, n_off, n_all = sum(v > 0 for v in live), sum(v < 0 for v in live), len(live)
    need_on, need_off = C.needed(n_all)
    sp = C.spells(on, days, SINCE)
    a = sp[-1][0]
    # the metrics that stand closest to changing sides, counted in their own usual daily moves
    flips = sorted((m for m in voters if m["moves"] is not None), key=lambda m: m["moves"])
    call = {"state": "on" if on[-1] else "off", "since": days[a], "sessions": n - 1 - a, "score": r(sc[-1], 3), "on": n_on, "off": n_off, "of": n_all, "need_on": need_on, "need_off": need_off,
            "more": more(n_on - n_off, n_all, on[-1]), "spx": r(100 * (spx[-1] / spx[a] - 1), 1), "spx_px": r(spx[-1], 2),
            "strength": strength(on[-1], sc[-1]), "week_ago": back(V, sc, on, 5), "month_ago": back(V, sc, on, 21), "year_ago": back(V, sc, on, 252),
            "to_on": [m["id"] for m in flips if m["vote"] <= 0][:12], "to_off": [m["id"] for m in flips if m["vote"] > 0][:12]}
    call["near"] = near([m["vote"] for m in flips if (m["vote"] > 0) == bool(on[-1])], n_on - n_off, n_all, on[-1])
    changed = [{"id": k, "to": V[k][-1]} for k in M.VOTERS if V[k][-1] is not None and V[k][-2] is not None and V[k][-1] != V[k][-2]]
    wkx = lambda s: C.inside(wk, days, s)                         # noqa: E731
    bill = [None if v is None else v / 100 / 252 for v in C.fill(C.align(src("fred:DTB3"), days))]
    tr = C.align(src("bank:SPY"), days)
    rets = [None] + [(t2 / t1 - 1) if C.ok(t1) and C.ok(t2) else (p2 / p1 - 1) if C.ok(p1) and C.ok(p2) else None for t1, t2, p1, p2 in zip(tr, tr[1:], spx, spx[1:])]
    rec = {}
    for p, s in (("early", C.EARLY), ("late", C.LATE)):
        o = C.odds(on, wkx(s), ret, low) or {}
        rec[p] = {**o, "order": C.order(sc, wkx(s), low), "follow": C.follow(on, rets, bill, days, (max(s[0], "1997-01-01"), s[1]))}
    quiet = [i for i in wkx(C.LATE) if not "2019-11-15" <= days[i] <= "2020-06-30"]
    x = C.odds(on, quiet, ret, low)
    rec["late"]["no_covid"] = {k: x[k] for k in ("fall_on", "fall_off", "luck")} if x else None
    as_votes = lambda o: [None if v is None else 1 if v else -1 for v in o]                    # noqa: E731
    now_ = as_votes(on)
    rec["crisis"], rec["alarms"] = K.judge(now_, days, frs), K.alarms(now_, days, spx, frs)
    rec["outside"] = outside(on, days, [i for i in wk if days[i] >= C.LATE[0]], frs, ret, low)
    # the 22 votes until Jan 1 2027, still counted every day, so that the change can be judged
    old = C.switch(C.score([V[k] for k in M.BEFORE]))
    o = {p: C.odds(old, ix, ret, low) for p, ix in (("early", wkx(C.EARLY)), ("late", wkx(C.LATE)), ("no_covid", quiet))}
    v22 = [v for v in (V[k][-1] for k in M.BEFORE) if v is not None]
    rec["before"] = {"votes": len(M.BEFORE), "until": "2027-01-01", "state": "on" if old[-1] else "off", "since": days[C.spells(old, days, SINCE)[-1][0]], "on": sum(v > 0 for v in v22), "of": len(v22),
                     **{p: {k: x[k] for k in ("fall_on", "fall_off", "luck")} if x else None for p, x in o.items()}, "crisis": K.judge(as_votes(old), days, frs), "alarms": K.alarms(as_votes(old), days, spx, frs),
                     "spells": len(C.spells(old, days, SINCE))}
    rec["honest"] = HONEST
    table = []
    for i, j, s in sp:
        lo = min(spx[i:j + 1]) / spx[i] - 1
        hi = max(spx[i:j + 1]) / spx[i] - 1
        e = min(j + 1, n - 1)
        table.append({"on": s, "from": days[i], "to": days[j + 1] if j + 1 < n else None, "sessions": e - i, "spx": r(100 * (spx[e] / spx[i] - 1), 1), "worst": r(100 * lo, 1), "best": r(100 * hi, 1), "m3": after(spx, i, 63), "m6": after(spx, i, 126), "m12": after(spx, i, 252)})
    assets = []
    for aid, name, group, what in ASSETS:
        inv, k = what.startswith("1/"), what.replace("1/", "")
        px = extra["t10"] if k == "t10" else C.align(src(k) or [], days)
        px = [None if not C.ok(v) or v <= 0 else 1 / v if inv else v for v in px]
        z = {"id": aid, "name": name, "group": group, "from": next((d for d, v in zip(days, px) if v and d >= SINCE), None)}
        for p, s in (("all", (SINCE, "9999")), ("early", C.EARLY), ("late", C.LATE)):
            z[p] = C.under(on, px, days, s)
        i = C.align(src(k) or [], days) if k != "t10" else px
        z["now"] = r(100 * (px[-1] / px[a] - 1), 1) if px[-1] and px[a] else None
        if z["all"]:
            assets.append(z)
    mi = [i for i in C.months(days) if days[i] >= SINCE]
    doc = {"as_of": days[-1], "call": call, "changed": changed, "metrics": ms, "groups": list(M.GROUPS), "record": rec, "against": AGAINST, "spells": table[::-1], "assets": assets, "crises": crises(frs, spx), "slipped": [m["id"] for m in voters if not m["crisis"]["all3"]],
           "months": {"m": [days[i][:7] for i in mi], "score": [r(sc[i], 3) for i in mi], "on": [on[i] for i in mi], "n": [sum(V[k][i] is not None for k in M.VOTERS) for i in mi]},
           "rule": {"band": C.BAND, "fall": C.FALL, "ahead": C.AHEAD, "voters": len(M.VOTERS), "tried": len(M.LIST), "stay": round(K.STAY, 3), "early": C.EARLY, "late": "2011-01-01"}}
    d0 = next(i for i in range(n) if sc[i] is not None and days[i] >= "1990-01-01")
    hist = {"as_of": days[-1], "d": days[d0:], "spx": [r(v, 2) for v in spx[d0:]], "score": [r(v, 3) for v in sc[d0:]], "on": on[d0:]}
    return doc, hist, ones


def more(total, n, on):
    """how many metrics have to change sides before the call does; each one moves the sum of votes by two"""
    k = 0
    while (total + 2 * k) / n <= C.BAND + 1e-9 if not on else (total - 2 * k) / n >= -C.BAND - 1e-9:
        k += 1
    return k


def near(votes, total, n, on):
    """the same, taking them in the order given; one that sits on its line moves the sum by one only. None: all of them together don't do it"""
    for k, v in enumerate(votes, 1):
        total += (-1 if on else 1) - v
        if total / n < -C.BAND - 1e-9 if on else total / n > C.BAND + 1e-9:
            return k
    return None


def strength(on, s):
    x = s if on else -s
    return "strong" if x >= .6 else "clear" if x > C.BAND else "weak"


def back(V, sc, on, k):
    """the same call k sessions ago"""
    v = [V[m][-1 - k] for m in M.VOTERS if V[m][-1 - k] is not None]
    return {"state": "on" if on[-1 - k] else "off", "on": sum(x > 0 for x in v), "of": len(v), "score": r(sc[-1 - k], 3)}
