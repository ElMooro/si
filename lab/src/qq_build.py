"""The page: what the Fed is doing now, every program and what markets did, how near the next QE and QT are, and other central banks. Pure."""
import datetime as dt
import statistics

import qq_core as C
import qq_facts as F

VERSION = "1.0.0"
MON = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
WORDS = ("no", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten")


def r(v, d=1):
    return None if v is None else round(v, d) + 0.0


def said(d, year=True):
    return "%s %d%s" % (MON[int(d[5:7]) - 1], int(d[8:10]), ", " + d[:4] if year else "")


def num(n):
    return WORDS[n] if n < len(WORDS) else str(n)


def usd(b, sign=False):
    a = abs(b)
    t = "$%.2fT" % (a / 1000) if a >= 1000 else "$%.0fB" % a if a >= 9.95 else "$%.1fB" % a
    return ("-" if b < 0 else "+" if sign else "") + t


def at(rows, d, late=12):
    """the newest value of {day: value} up to d"""
    for k in range(late + 1):
        v = rows.get(C.shift(d, -k))
        if v is not None:
            return v
    return None


def kinds(w):
    return {"bills": w["bills"], "treas": w["notes"] + w["tips"], "mbs": w["mbs"] + w["agency"], "all": w["all"], "total": w["total"]}


KIND = (("all", "All bonds and bills"), ("treas", "Treasury notes and bonds"), ("mbs", "Mortgage bonds"), ("bills", "Treasury bills"), ("total", "Everything on its books"))


# ------------------------------------------------------------------ part 1: now -------------------------------------------------------
def now_of(today, H, buying):
    n = len(H) - 1
    plan = (buying or {}).get("plan") or {}
    amt = plan.get("amounts") or {}
    live = bool(plan.get("to")) and today <= C.shift(plan["to"], 6)
    reserve = (amt.get("reserve") or 0) if live else 0
    last = F.PROGRAMS[-1]
    runs = [C.state(H, i, reserve > 0)[0] for i in range(n - 3, n + 1)]
    _, long, alls = C.state(H, n)
    k, p = C.phase(today)
    since = p["a"] if p else None
    if k == "RES" and not reserve:                                       # the New York Fed's own plan for the month says no extra purchases any more
        k, p, since = "STEADY", None, plan.get("from") or today
    if k != "RES" and reserve:
        k, p, since = "RES", None, plan["from"]
    if runs[0] in ("QE", "QT") and len(set(runs)) == 1 and runs[0] != k and H[n][0] > C.shift(last["a"], 90):
        k, p, i = runs[0], None, n
        while i > 13 and C.state(H, i)[0] == k:
            i -= 1
        span = range(max(0, i - 12), i + 2)                              # the turn itself: where long bonds stood lowest, or everything highest, just before
        own = {j: (kinds(H[j][1])["treas"] + kinds(H[j][1])["mbs"] if k == "QE" else -H[j][1]["all"]) for j in span}
        since = H[max(j for j in span if own[j] == min(own.values()))][0]
    if since is None:
        since = C.shift(max(q["b"] for q in F.PROGRAMS if q["b"] and q["b"] < today), 1)
    last_w, rows = kinds(H[n][1]), []
    for key, name in KIND:
        o = {"k": key, "n": name, "bn": r(last_w[key])}
        for w, b in (("w1", 1), ("w4", 4), ("w13", 13), ("y1", 52)):
            o[w] = r(last_w[key] - kinds(H[n - b][1])[key], 2)
        a = next((x for x in reversed(H) if x[0] <= since), H[0])
        o["since"] = r(last_w[key] - kinds(a[1])[key])
        pk = max(H, key=lambda x: kinds(x[1])[key])
        o["peak"] = [r(kinds(pk[1])[key]), pk[0]]
        rows.append(o)
    week = [x for x in (buying or {}).get("recent") or [] if x["side"] == 1 and x["d"] > C.shift(today, -8) and not x.get("test")]
    due = (buying or {}).get("due") or {}
    nx = plan.get("next") or {}
    mbs = (H[n][1]["mbs"] - H[n - 13][1]["mbs"]) / (13 / 4.345)
    cap = F.CAPS[-1]
    size = {"QE": "new money for long bonds", "QT": "bonds rolling off", "RES": "small purchases of Treasury bills to keep cash in the banks. That is not QE", "STEADY": "what comes due is replaced, nothing more", "TW": ""}[k]
    line = "%s since %s: %s." % (F.STATE[k], said(since), size)
    tell = ["Its bonds and bills stand at %s, %s in 13 weeks and %s in a year." % (usd(last_w["all"]), usd(rows[0]["w13"], True), usd(rows[0]["y1"], True))]
    if reserve:
        tell.append("The New York Fed plans about %s of extra bills from %s to %s, on top of %s that only replace what mortgage bonds pay back." % (usd(reserve), said(plan["from"], False), said(plan["to"], False), usd(amt.get("reinvest") or 0)))
    if rows[1]["w13"] is not None:
        tell.append("Long bonds are the part that counts for QE: Treasury notes and bonds %s in 13 weeks, mortgage bonds %s." % (usd(rows[1]["w13"], True), usd(rows[2]["w13"], True)))
    return {"state": k, "name": F.STATE[k], "since": since, "line": line, "tell": tell, "d": H[n][0], "rows": rows, "pace": {"week": r(alls / 4.345, 2), "month": r(alls, 1), "long_month": r(long, 1)},
            "plan": {"from": plan.get("from"), "to": plan.get("to"), "reserve": amt.get("reserve"), "reinvest": amt.get("reinvest"), "done": plan.get("done"), "left": plan.get("left"), "next": nx.get("d"), "next_max": nx.get("max") or nx.get("bn"), "live": live},
            "bought": {"week": r(sum(x["bn"] for x in week), 2), "n": len(week), "last": [(buying or {}).get("last_day", {}).get("d"), (buying or {}).get("last_day", {}).get("bought")]},
            "due": {"d30": due.get("d30"), "d90": due.get("d90"), "d365": due.get("d365"), "as_of": due.get("as_of")}, "mbs_month": r(mbs, 1), "cap": {"from": cap[0], "treas": cap[1], "mbs": cap[2]}}


# ------------------------------------------------------------------ the record of programs ---------------------------------------------
def moves(px, got, a, b):
    """S&P 500, its worst fall on the way, 30-year yield, dollar and gold between two days"""
    s = got["spx"]
    d = [x for x in sorted(s) if C.shift(a, -6) <= x <= b]
    d = [x for x in d if x <= a][-1:] + [x for x in d if x > a]
    if len(d) < 2:
        return {}
    hi, low = 0, 0
    for x in d:
        hi = max(hi, s[x])
        low = min(low, 100 * (s[x] / hi - 1))
    pc = lambda m: None if not m or at(m, a) is None or at(m, b) is None else r(100 * (at(m, b) / at(m, a) - 1))  # noqa: E731
    return {"spx": r(100 * (s[d[-1]] / s[d[0]] - 1)), "fall": r(low), "y30": r(at(px, b) - at(px, a), 2), "y0": r(at(px, a), 2), "y1": r(at(px, b), 2), "usd": pc(got.get("dxy")), "gold": pc(got.get("gold"))}


def programs(today, H, got, y):
    out = []
    for p in F.PROGRAMS:
        b = p["b"] or today
        w = [x for x in H if x[0] <= C.shift(p["a"], 1)][-1]
        z = min(H[-400:] if p["b"] is None else H, key=lambda x: abs((C.day(x[0]) - C.day(b)).days))       # the Wednesday nearest to its last day
        m = max(.5, (C.day(b) - C.day(p["a"])).days / 30.44)
        k0, k1 = kinds(w[1]), kinds(z[1])
        mv = moves(y, got, p["a"], b)
        end = C.shift(b, 365) if p["b"] else None
        aft = None
        if end and end < today:
            aft = r(100 * (at(got["spx"], end) / at(got["spx"], b) - 1))
        out.append({**{q: p[q] for q in ("id", "k", "n", "said", "a", "b", "size", "t", "u")}, "months": r(m, 0), "own0": r(k0["all"], 0), "own1": r(k1["all"], 0), "chg": r(k1["all"] - k0["all"], 0),
                    "by": {q: r(k1[q] - k0[q], 0) for q in ("treas", "mbs", "bills")}, "month": r((k1["all"] - k0["all"]) / m, 0) if m >= 2 else None, **mv, "after": aft, "open": p["b"] is None})
    return out


def caps(H):
    out = []
    for i, (d, t, m) in enumerate(F.CAPS):
        e = F.CAPS[i + 1][0] if i + 1 < len(F.CAPS) else None
        x = [w for w in H if w[0] >= d and (e is None or w[0] <= C.shift(e, 6))]
        mo = (C.day(x[-1][0]) - C.day(x[0][0])).days / 30.44 if len(x) > 1 else 0
        tr, mb = ((x[-1][1]["notes"] + x[-1][1]["tips"] + x[-1][1]["bills"] - x[0][1]["notes"] - x[0][1]["tips"] - x[0][1]["bills"]) / mo, (x[-1][1]["mbs"] + x[-1][1]["agency"] - x[0][1]["mbs"] - x[0][1]["agency"]) / mo) if mo > .8 else (None, None)
        out.append({"from": d, "to": e, "treas": t, "mbs": m, "did_treas": r(tr), "did_mbs": r(mb)})
    return out


# ------------------------------------------------------------------ part 2: what comes next ---------------------------------------------
def near(k, v):
    """how a sign's value reads"""
    if v is None:
        return None
    u, d = C.SIGNS[k][3], C.SIGNS[k][4]
    if u == "$bn":
        return "$0" if abs(v) < .05 else usd(v, k == "tga")
    t = "%+.*f" % (d, v) if k in ("y30", "spx", "banks", "be", "auct", "cut", "tone", "claims", "hy", "ccc", "ig", "mtg") else "%.*f" % (d, v)
    if t.strip("+-0.") == "":
        t = t.lstrip("+-")
    return t + {"pts": " pts", "%": "%", "x": "x", "days": " of 20 days", "": ""}[u]


def nxt(today, cal, S, X, T, got):
    lv = C.levels(S)
    rows = C.level_test(T, lv)
    i = len(cal) - 1
    while lv[i] is None and i > len(cal) - 30:
        i -= 1
    level = lv[i]
    signs = []
    for k, (g, n, how, _, _) in C.SIGNS.items():
        s = S[k]
        j = max((q for q in range(len(cal)) if s["x"][q] is not None), default=None)
        gr = T.grade(k, s)
        sp = C.spells(s["on"])
        last = sp[-1] if sp else None
        on, lit = bool(s["on"][-1]), bool(s["lit"][-1])
        signs.append({"k": k, "g": g, "n": n, "how": how, "v": near(k, s["x"][j]) if j is not None else None, "d": cal[j] if j is not None else None, "on": on, "lit": lit, "none": j is None or j < len(cal) - 25,
                      "from": cal[last[0]] if last and lit else None, "last": cal[last[1]] if last else None, **gr})
    q = {s["k"]: s for s in signs}
    say = {0: "Not in sight.", 1: "First signs.", 2: "QE is likely."}[level]
    y = q["y30"]
    rate, infl = S["rate"]["x"][-1], S["infl"]["x"][-1]
    yv = X["y"][max(X["y"])]
    why = []
    if y["lit"]:
        why.append("Your sign is lit: the 30-year yield dumped, last on %s." % said(y["last"]))
    else:
        ch = S["y30"]["x"][-1]
        why.append("Your sign is dark: the 30-year yield is at %.2f%%, %s over eight weeks. It last dumped hard on %s." % (yv, "up %.2f points" % ch if ch > .005 else "down %.2f points, less than a hard dump" % -ch if ch < -.005 else "unchanged", said(y["last"])))
    why.append("Inflation is %s: core PCE %.1f%%. It was at about 2%% or lower before every QE so far." % ("low enough" if q["infl"]["on"] else "too high for QE", infl))
    why.append("The Fed's rate is at %.2f%%, %s" % (rate, "so there is no room left to cut." if q["rate"]["on"] else "so it would cut rates first. Every QE so far began with the rate at 1.25% or lower."))
    row = rows[level]
    chance = "On days like today since 2008, QE began within a year %s." % ("0 times out of 100" if not row["qe"] else "about %d times out of 100" % row["qe"])
    mk = [s for s in signs if s["k"] in C.MARKET and s["lit"]]
    cash = [s for s in signs if s["k"] in C.CASH and s["lit"]]
    k3 = [sum(bool(S[k]["lit"][j]) for k in C.CASH) >= 3 for j in range(len(cal))]
    forced = {"lit": len(cash), "of": len(C.CASH), "on": len(cash) >= 3, "spells": [[cal[a], cal[b]] for a, b in C.spells(k3, 20)], "weeks": {n: T.early(k3, a) for n, a, kd in T.starts if kd == "RES"},
              "say": "%s of the 4 cash signs %s lit. Three or more were lit before each of the three times the Fed bought bills to refill the banks, and that is its answer to a cash shortage, not QE." % (num(len(cash)).capitalize(), "is" if len(cash) == 1 else "are")}
    return {"level": level, "name": C.LEVELS[level], "say": say, "why": why, "chance": chance, "d": cal[i], "signs": signs, "lit": sum(s["lit"] for s in signs if s["v"] is not None), "of": sum(not s["none"] for s in signs), "market": len(mk), "forced": forced, "levels": rows,
            "need": need(X, yv), "flag": [bool(q["y30"]["lit"]), bool(q["infl"]["on"]), bool(q["rate"]["on"])]}, lv


def need(X, yv):
    """how far the 30-year would have to fall over eight weeks from today to light the sign, in points: its normal eight-week move times 1.5"""
    sd = X["nm"][max(X["nm"])]
    return {"drop": r(C.DUMP_Z * sd, 2), "to": r(yv - C.DUMP_Z * sd, 2), "normal": r(sd, 2)}


def dump_list(T, S, X, cal):
    """every hard dump since 2008 with no QE running, and what came"""
    out = []
    for z in T.lights(S["y30"]["on"]):
        a, b = T.at(z["a"]), T.at(z["b"])
        q = [S["y30"]["x"][i] for i in range(a, b + 1) if S["y30"]["x"][i] is not None]
        end = min((X["y"][d] for d in cal[a:b + 1] if d in X["y"]), default=None)
        out.append({**z, "y": r(at(X["y"], z["a"]), 2), "low": r(end, 2), "most": r(min(q), 2), "rate": S["rate"]["x"][a], "infl": r(S["infl"]["x"][a])})
    return out


def crises(T, S):
    """each sign in each of his crises: weeks from the light to the day the Fed acted"""
    return [{"k": k, "n": n, "d": d, "t": t, "w": {q: T.early(S[q]["on"], T.at(d)) for q in C.SIGNS}} for k, n, d, t in F.CRISES]


def qt_part(T, S, X, cal, got, H):
    """what stood before each start and end of QT"""
    res, rrp, un = S["res"]["x"], C.lay(got["RRPONTSYD"], cal, 0, 7), X["un"]
    top = X["top"]
    over = S["repo"]["x"]

    def row(n, d, what):
        i = T.at(d) if d != "now" else len(cal) - 1
        ago = [v for v in top[i - 126:i + 1] if v is not None]
        days = sum(1 for j in range(i - 60, i + 1, 20) if over[j]) if False else max((v for v in over[i - 60:i + 1] if v is not None), default=None)
        return {"n": n, "d": cal[min(i, len(cal) - 1)] if d == "now" else d, "what": what, "rate": top[i], "hike": r(top[i] - ago[0], 2), "infl": r(S["infl"]["x"][i]), "un": un[i], "res": r(res[i]), "rrp": r(rrp[i], 0), "over": days, "fall": r(S["spx"]["x"][i])}
    rows = [row("QT1 begins", "2017-10-02", "start"), row("QT2 begins", "2022-06-01", "start"), row("QT1 slowed", "2019-03-20", "stop"), row("QT1 ended", "2019-07-31", "stop"), row("QT2 slowed", "2024-05-01", "stop"), row("QT2 ended", "2025-10-29", "stop"), row("Today", "now", "now")]
    t = rows[-1]
    tests = [("hike", "The Fed raising rates", t["hike"] is not None and t["hike"] > 0, "%.2f%%, %+.2f in six months" % (t["rate"], t["hike"])), ("un", "Unemployment at 4.5% or lower", t["un"] <= 4.5, "%.1f%%" % t["un"]),
             ("res", "Spare cash in the banks: reserves over 13% of their assets", t["res"] >= 13, "%.1f%%" % t["res"]), ("rrp", "A cushion at the Fed: reverse repo over $100B", t["rrp"] >= 100, usd(t["rrp"]))]
    lit = sum(x[2] for x in tests)
    say = "%s of the 4 things that stood before both QT programs %s true today." % (num(lit).capitalize(), "is" if lit == 1 else "are")
    if t["res"] < 13 or t["rrp"] < 100:
        say += " What is missing is spare cash: both times QT stopped when reserves and reverse repo had run low and repo rates jumped."
    return {"rows": rows, "tests": [{"k": a, "n": b, "on": bool(c), "v": d} for a, b, c, d in tests], "lit": lit, "say": say}


# ------------------------------------------------------------------ part 3: other central banks ------------------------------------------
def world(w):
    if not w or "US" not in w:
        return None
    w = {a: {**q, "usd": q.get("usd") or (q.get("own") if a == "US" else {})} for a, q in w.items()}
    rows = []
    for a, name in F.BANKS.items():
        q = w.get(a) or {}
        own, us = q.get("own") or {}, q.get("usd") or {}
        k = sorted(own)
        if len(k) < 30:
            continue
        n = k[-1]
        ch = lambda b: r(100 * (own[n] / own[k[-1 - b]] - 1))  # noqa: E731
        pk = max(k, key=lambda x: own[x])
        m6 = ch(6)
        rows.append({"a": a, "n": name, "d": n, "usd": r(us.get(n), 0), "m6": m6, "y1": ch(12), "peak": r(100 * (own[n] / own[pk] - 1)), "pk": pk, "k": "down" if m6 <= -2 else "up" if m6 >= 2 else "flat"})
    months = sorted({m for a in F.BANKS for m in (w.get(a) or {}).get("usd", {})})
    tot = {}
    for m in months:
        s = 0
        for a in F.BANKS:
            u = (w.get(a) or {}).get("usd", {})
            v = next((u[x] for x in (m, *(prev(m, j) for j in (1, 2, 3, 4))) if x in u), None)
            if v is None:
                s = None
                break
            s += v
        if s is not None:
            tot[m] = s
    k = sorted(tot)
    return {"rows": rows, "total": {"d": k[-1], "usd": r(tot[k[-1]] / 1000, 2), "m6": r(100 * (tot[k[-1]] / tot[k[-7]] - 1)), "y1": r(100 * (tot[k[-1]] / tot[k[-13]] - 1))}, "hist": {"m": [k[0], len(k)], "v": [r(tot[x], 0) for x in k]},
            "down": sum(x["k"] == "down" for x in rows), "up": sum(x["k"] == "up" for x in rows)}


def prev(m, n):
    y = int(m[:4]) * 12 + int(m[5:7]) - 1 - n
    return "%d-%02d" % (y // 12, y % 12 + 1)


# ------------------------------------------------------------------ everything ----------------------------------------------------------
def pack(rows):
    """{day: v} -> first day since 1970 and steps, so that a long line stays small"""
    k = sorted(rows)
    a = [C.day(x).toordinal() - 719163 for x in k]
    return [a[0]] + [b - c for b, c in zip(a[1:], a)], [rows[x] for x in k]


def weekly(m):
    """the last value of each week"""
    out = {}
    for d in sorted(m):
        q = C.day(d)
        out[q - dt.timedelta(days=q.weekday())] = (d, m[d])
    return dict(out.values())


def yard(s):
    """the S&P 500 over the same spans, per cent"""
    d = max(s)
    return {"d": d, **{k: r(100 * (s[d] / at(s, C.shift(d, -n)) - 1)) for k, n in (("w1", 7), ("w4", 28), ("w13", 91), ("y1", 365))}}


def build(today, made, got, kept):
    H = C.holdings(got)
    cal, S, X = C.read(got)
    T = C.Test(cal)
    buying = got["buying"]
    now = now_of(today, H, buying)
    nx, lv = nxt(today, cal, S, X, T, got)
    dl = dump_list(T, S, X, cal)
    led, res, false = (sum(z["kind"] == k for z in dl) for k in ("QE", "RES", "none"))
    g = next(s for s in nx["signs"] if s["k"] == "y30")
    old = C.old_cuts(got, cal, S["y30"]["on"])
    low = [z for z in dl if z["infl"] is not None and z["infl"] <= C.INFL_LOW + .05]
    his = {"n_low": len(low), "led_low": sum(z["kind"] == "QE" for z in low), "false_low": sum(z["kind"] == "none" for z in low), "n": len(dl), "led": led, "res": res, "false": false, "open": len(dl) - led - res - false, "rows": dl, "p_lit": g["p_lit"], "p_dark": g["p_dark"], "p_any": g["p_any"], "luck": C.luck(T, S["y30"]["lit"]), "before": old, "weeks": g["weeks"],
           "say": "Since 2008 the 30-year yield dumped hard %d times with no QE running. %s led to QE or Twist within a year, %s to purchases of Treasury bills, and %s to nothing." % (len(dl), num(led).capitalize(), num(res), num(false))}
    first = sorted(((statistics.median([v for n, v in s["weeks"].items() if v and "bills" not in n]), s["n"]) for s in nx["signs"] if s["v"] is not None and s["hit"] >= 3 and s["g"] in ("yours", "market", "economy") and s["k"] != "mtg"), reverse=True)
    w = world(got.get("world"))
    doc = {"engine": "justhodl-qe-qt", "version": VERSION, "generated_at": made, "today": today, "now": now, "sp": yard(got["spx"]), "programs": programs(today, H, got, X["y"]), "caps": caps(H), "next": nx, "his": his, "crises": crises(T, S), "qt": qt_part(T, S, X, cal, got, H),
           "order": [[n, v] for v, n in first], "world": None if not w else {k: v for k, v in w.items() if k != "hist"}, "kept": kept, "starts": [[n, d, k] for n, d, k in F.STARTS], "stand_in": X["cut"],
           "sources": [["Federal Reserve, weekly balance sheet (H.4.1)", "https://www.federalreserve.gov/releases/h41/"], ["New York Fed, Treasury purchases and monthly plan", "https://www.newyorkfed.org/markets/domestic-market-operations/monetary-policy-implementation/treasury-securities/treasury-securities-operational-details"],
                       ["Federal Reserve, timeline of balance sheet policies", "https://www.federalreserve.gov/monetarypolicy/timeline-balance-sheet-policies.htm"], ["FRED, Federal Reserve Bank of St. Louis", "https://fred.stlouisfed.org/"], ["BIS, central bank total assets", "https://data.bis.org/topics/CBTA"]]}
    ow = {"d": [], "bills": [], "treas": [], "mbs": [], "all": [], "total": []}
    for d, x in H:
        ow["d"].append(d)
        for k, v in kinds(x).items():
            ow[k].append(r(v))
    us = (got.get("world") or {}).get("US", {}).get("own", {})
    t, v = pack(weekly(X["y"]))
    hist = {"generated_at": made, "own": {**ow, "d": pack({d: 0 for d in ow["d"]})[0]}, "old": {"m": [k for k in sorted(us) if k < "2002-12"], "v": [r(us[k], 0) for k in sorted(us) if k < "2002-12"]}, "y30": {"t": t, "v": [r(x, 2) for x in v]},
            "lit": {k: [[cal[a], cal[b]] for a, b in C.spells(S[k]["on"], 10)] for k in C.SIGNS}, "since": {k: next((c for c, q in zip(cal, S[k]["on"]) if q is not None), None) for k in C.SIGNS},
            "levels": [[cal[a], cal[b], v0] for v0 in (1, 2) for a, b in C.spells([x == v0 for x in lv], 1)], "world": w and w["hist"]}
    return doc, hist, phone(doc, ow)


def phone(doc, ow):
    n, x = doc["now"], doc["next"]
    k = range(max(0, len(ow["d"]) - 1040), len(ow["d"]), 4)
    return {"generated_at": doc["generated_at"], "state": n["state"], "name": n["name"], "since": n["since"], "line": n["line"], "tell": n["tell"], "d": n["d"], "rows": [{q: z[q] for q in ("k", "n", "bn", "w1", "w13", "y1")} for z in n["rows"]], "plan": n["plan"],
            "next": {q: x[q] for q in ("level", "name", "why", "chance", "d")}, "signs": [{q: s[q] for q in ("k", "g", "n", "v", "on", "lit", "last", "hit", "of")} for s in x["signs"]], "his": {q: doc["his"][q] for q in ("n", "led", "res", "false", "say", "p_lit", "p_dark")},
            "qt": {"say": doc["qt"]["say"], "lit": doc["qt"]["lit"]}, "programs": [{q: p.get(q) for q in ("id", "k", "n", "a", "b", "chg", "month", "spx", "y30", "usd", "gold", "size")} for p in reversed(doc["programs"])],
            "line_d": [ow["d"][i] for i in k], "line_v": [ow["total"][i] for i in k], "world": doc["world"] and {"total": doc["world"]["total"], "rows": [{q: z[q] for q in ("n", "usd", "m6", "k")} for z in doc["world"]["rows"]]}}
