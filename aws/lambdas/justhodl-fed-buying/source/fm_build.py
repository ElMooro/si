"""The Fed's repo, reverse repo and swaps: cash it lends overnight, cash it takes in, dollars it lends to foreign central banks.

Khalid, 2026-12-27: "Also in Fed Treasury buying: make sure you include Repo, Reverse Repo, swaps and all their historical chart
and numbers".  Pure functions over the New York Fed's own operations, the Federal Reserve's weekly balances and fm_old.json (its
releases of 1996 to 2002 and its file of the 2007 to 2010 swaps).  Everything leaves in billions of dollars."""
import bisect
from datetime import date, timedelta

from fb_read import bank_holidays

DAILY, WEEKLY = "2000-07-07", "1996-06-26"                          # first operation on record; first weekly release read
BANKS = (("European Central Bank", "ECB"), ("Bank of Japan", "BOJ"), ("Bank of England", "BOE"), ("Swiss National Bank", "SNB"))
# stretches in which the Fed used these tools on a scale worth naming: id, name, first day, last day, what happened
EPISODES = (
    ("y2k", "Year 2000 changeover", "1999-10-01", "2000-02-29", "The Fed lent freely over the new year in case computers and payments failed."),
    ("sep11", "September 11, 2001", "2001-09-11", "2001-10-31", "Payments between banks broke down, so the Fed lent at home and to the European Central Bank."),
    ("gfc", "Financial crisis", "2007-08-09", "2009-12-31", "Banks abroad ran short of dollars. Swaps became the Fed’s largest emergency tool."),
    ("euro", "Euro debt crisis", "2011-09-01", "2012-12-31", "European banks lost dollar funding again, and the swap price was cut on November 30, 2011."),
    ("sep19", "Overnight cash squeeze", "2019-09-16", "2020-02-29", "Overnight rates jumped on September 17, 2019 and the Fed lent in repo again, for the first time since 2009 beyond small tests."),
    ("covid", "Pandemic", "2020-03-01", "2020-12-31", "A rush for cash everywhere: repo, swaps and the largest bond purchases ever, together."),
    ("flood", "The cash flood", "2021-04-01", "2023-12-31", "Too much cash after the pandemic purchases. Money funds parked it at the Fed every night."),
    ("svb", "US bank failures", "2023-03-08", "2023-05-31", "Repo for foreign central banks, dollars against their Treasuries, reached its highest ever."),
    ("tight", "Cash gets tight", "2025-09-01", "2026-01-31", "The parked cash had run out, and banks and dealers used the Fed’s standing repo at month and year ends."),
)


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def r3(v, n=3):
    return None if v is None else round(v, n) + 0.0


def add(d, n):
    return (date.fromisoformat(d) + timedelta(days=n)).isoformat()


def back(d, n=1):
    return "%04d%s" % (int(d[:4]) - n, "-02-28" if d[4:] == "-02-29" else d[4:])


# ------------------------------------------------------------------------------------------------ rows
def operation(o):
    """one repo or reverse repo of the Desk with its result; matched sales of before December 2002 count as reverse repo"""
    t, amt = str(o.get("operationType") or "").lower(), num(o.get("totalAmtAccepted"))
    k = "rep" if t.startswith("repo") else "rev" if t.startswith("rev") or t.startswith("matched") else None
    if not k or amt is None or not o.get("operationId") or not o.get("operationDate"):
        return None
    by, w = {}, [0.0, 0.0]
    offer = None
    for x in o.get("details") or []:
        n, a = str(x.get("securityType") or "")[:1].upper(), num(x.get("amtAccepted")) or 0.0
        if a:
            by[n] = r3(by.get(n, 0.0) + a / 1e9)
        q = next((num(x[f]) for f in ("percentWeightedAverageRate", "percentAwardRate", "percentOfferingRate") if num(x.get(f)) is not None), None)
        offer = q if offer is None else offer
        if a and q is not None and n == "T":                       # the Treasury part: the comparable rate over the years
            w[0] += a * q
            w[1] += a
    d = str(o["operationDate"])[:10]
    return {"id": o["operationId"], "d": d, "s": str(o.get("settlementDate") or d)[:10], "m": str(o.get("maturityDate") or d)[:10], "k": k, "a": r3(amt / 1e9, 4), "b": r3((num(o.get("totalAmtSubmitted")) or 0.0) / 1e9, 4),
            "n": o.get("acceptedCpty"), "r": r3(w[0] / w[1] if w[1] else offer), "t": str(o.get("closeTime") or "")[:5], "by": by}


def swap(x):
    a = num(x.get("amount"))
    if a is None or not x.get("counterparty") or not x.get("settlementDate") or not x.get("maturityDate"):
        return None
    return {"c": x["counterparty"], "d": x.get("tradeDate"), "s": x["settlementDate"], "m": x["maturityDate"], "a": r3(a / 1e9, 6), "r": num(x.get("interestRate")), "u": x.get("currency") or "USD", "test": 1 if x.get("isSmallValue") == "Y" else 0}


def merge(old, new, key):
    d = {key(r): r for r in old or []}
    d.update({key(r): r for r in new if r})
    return sorted(d.values(), key=lambda r: (r["d"], str(key(r))))


op_key = lambda r: r["id"]  # noqa: E731
sw_key = lambda r: (r["c"], r["s"], r["m"], round(r["a"], 4), r["u"])  # noqa: E731


def old_swaps(old):
    return [{"c": c, "d": d, "s": s, "m": m, "a": r3(a / 1e3, 6), "r": r, "u": "USD", "test": 0} for c, d, s, m, a, r in old["swaps"]]


# ------------------------------------------------------------------------------------------------ balances
def open_by_day(rows, today):
    """{day: billions} still out at the end of each day: paid out on or before it, due after it"""
    out = {}
    for r in rows:
        a, z = date.fromisoformat(r["s"]), min(date.fromisoformat(r["m"]), date.fromisoformat(today) + timedelta(1))
        while a < z:
            k = a.isoformat()
            out[k] = out.get(k, 0.0) + r["a"]
            a += timedelta(1)
    return out


def join(old, new):
    """two parts of one line, the newer source wins"""
    return [r for r in old if not new or r[0] < new[0][0]] + [list(r) for r in new]


def at(rows, d, late=10):
    i = bisect.bisect_right([r[0] for r in rows], d) - 1
    return rows[i][1] if i >= 0 and (date.fromisoformat(d) - date.fromisoformat(rows[i][0])).days <= late else None


def level(rows, more=()):
    """the newest balance, its changes, and the most ever; `more`: other days that may hold the peak"""
    d, v = rows[-1]
    q = {k: at(rows, add(d, -n)) for k, n in (("w1", 7), ("w4", 28), ("w13", 91), ("w52", 364))}      # a year is 52 weeks, as in the Fed's own release
    top = max(list(rows) + list(more), key=lambda r: r[1])
    return {"d": d, "bn": r3(v), "peak": [r3(top[1]), top[0]], "first": rows[0][0], **{k: None if x is None else r3(v - x) for k, x in q.items()}, "ago": r3(q["w52"])}


def day_of(ops, d):
    q = [o for o in ops if o["d"] == d]
    return {"d": d, "bn": r3(sum(o["a"] for o in q)), "offered": r3(sum(o["b"] for o in q)), "n": max([o["n"] or 0 for o in q] or [0]) or None, "rate": next((o["r"] for o in q if o["r"] is not None), None),
            "ops": [{"t": o["t"], "bn": o["a"], "due": o["m"], "n": o["n"], "rate": o["r"], "by": o["by"]} for o in q]}


def desk(ops, today):
    """the newest day of one kind of operation, the same day a year before, and the last day it moved real money"""
    days = sorted({o["d"] for o in ops if o["d"] <= today})
    if not days:
        return None
    out = day_of(ops, days[-1])
    ago = [d for d in days if back(days[-1]) >= d > add(back(days[-1]), -8)]
    real = [d for d in days if sum(o["a"] for o in ops if o["d"] == d) >= 1.0] if len(days) < 400 else None
    if real is None:
        sums = {}
        for o in ops:
            sums[o["d"]] = sums.get(o["d"], 0.0) + o["a"]
        real = [d for d in days if sums[d] >= 1.0]
    out.update(before=day_of(ops, days[-2]) if len(days) > 1 else None, year_ago=day_of(ops, ago[-1]) if ago else None, real=day_of(ops, real[-1]) if real else None)
    for k in ("before", "year_ago", "real"):
        if out[k]:
            out[k].pop("ops")
    return out


def singles(ops, most=40, least=0.05):
    """the newest single operations that moved money, each with its amount, rate, day due and what stood behind it; small tests are left out"""
    return [{"d": o["d"], "t": o["t"], "bn": r3(o["a"]), "due": o["m"], "rate": o["r"], "n": o["n"], "by": o["by"]} for o in [o for o in ops if o["a"] >= least][-most:][::-1]]


def lent(ops, today):
    """what was lent in all: each loan counted once, whatever its length; [span, from, billions, loans, days]"""
    y, out = today[:4], []
    monday = add(today, -date.fromisoformat(today).weekday())
    for k, a in (("week", monday), ("month", today[:8] + "01"), ("year", y + "-01-01"), ("y1", add(today, -364)), ("all", ops[0]["d"] if ops else today)):
        q = [o for o in ops if a <= o["d"] <= today and o["a"] > 0]
        out.append([k, a, r3(sum(o["a"] for o in q), 2), len(q), len({o["d"] for o in q if o["a"] >= 1.0})])
    return out


def banks(rows, today):
    """one line for each foreign central bank that ever drew dollars; its small tests are left out"""
    out = []
    for c in sorted({r["c"] for r in rows}):
        q = [r for r in rows if r["c"] == c and r["u"] == "USD" and not r["test"]]
        if not q:
            continue
        o = open_by_day(q, today)
        top = max(sorted(o), key=o.get)                            # the first day of the highest balance
        out.append({"n": c, "now": r3(o.get(today, 0.0), 4), "peak": [r3(o[top], 2), top], "lent": r3(sum(r["a"] for r in q), 1), "times": len(q), "first": q[0]["d"], "last": [q[-1]["d"], r3(q[-1]["a"], 4), q[-1]["r"]]})
    return sorted(out, key=lambda x: -x["peak"][0])


def drop(spx, a, z):
    """(S&P 500 from the last close before the window to its last day, the deepest fall inside it), percent"""
    q = [r for r in spx if a <= r[0] <= z]
    p = [r for r in spx if r[0] < a]
    if not q or not p:
        return None, None
    top, low = p[-1][1], 0.0
    for _d, c in q:
        top = max(top, c)
        low = min(low, c / top - 1)
    return r3(100 * (q[-1][1] / p[-1][1] - 1), 1), r3(100 * low, 1)


def best(rows, a, z):
    q = [r for r in rows if a <= r[0] <= z and r[1] is not None]
    if not q:
        return None
    t = max(q, key=lambda r: r[1])
    return [r3(t[1], 2), t[0]]


def episodes(lines, spx, today):
    out = []
    for i, n, a, z, t in EPISODES:
        if a > today:
            continue
        chg, low = drop(spx, a, min(z, today))
        out.append({"id": i, "n": n, "from": a, "to": z, "t": t, "spx": chg, "spx_low": low, **{k: best(v, a, z) for k, v in lines.items()}})
    return out


def years(week, more, today):
    """year by year: the last Wednesday, the average Wednesday, and the highest day with its date"""
    out = []
    for y in range(1996, int(today[:4]) + 1):
        a, z, row = "%d-01-01" % y, "%d-12-31" % y, {"y": str(y)}
        for k, rows in week.items():
            q = [r for r in rows if a <= r[0] <= z]
            day = [r for r in more.get(k, ()) if a <= r[0] <= z]
            work = {r[0] for r in day} if len(day) > 100 else None          # with a daily record, a holiday Wednesday only repeats the day before it
            wed, top = best([r for r in q if work is None or r[0] in work], a, z), best(day, a, z)
            if not top or (wed and wed[0] > top[0] + 0.006):                # the weekly line rounds to the million, so a tie goes to the day it began
                top = wed
            row[k] = None if not top else [r3(q[-1][1], 2) if q else None, r3(sum(r[1] for r in q) / len(q), 2) if q else None, top[0], top[1]]
        out.append(row)
    return out


def bond_swaps(rows):
    """the Desk's swaps of mortgage bonds, by year: one coupon for another, and a delivery month moved"""
    out = {}
    for x in rows or []:
        t, a = x.get("operationType"), num(x.get("totalAmtAcceptedPar"))
        if t in ("Coupon Swap", "Dollar Roll") and a:
            y = out.setdefault(str(x.get("operationDate"))[:4], {"swap": 0.0, "roll": 0.0, "last": ""})
            y["swap" if t == "Coupon Swap" else "roll"] += a / 1e9
            y["last"] = max(y["last"], str(x["operationDate"])[:10])
    return [[y, r3(v["swap"], 2), r3(v["roll"], 2), v["last"]] for y, v in sorted(out.items())]


def agree(rows, mine, since, tol):
    """how many of the Fed's own Wednesdays the operations add up to"""
    q = [(d, v, mine.get(d, 0.0)) for d, v in rows if d >= since]
    off = [d for d, v, w in q if abs(v - w) > tol]
    return {"weeks": len(q), "same": len(q) - len(off), "off": off[-6:]}


def build(ops, swaps, fred, old, bonds, spx, now, today, notes, read):
    """(document, history); fred: the weekly lines in millions, [[day, value]]"""
    bn = lambda k: [[d, v / 1e3] for d, v in fred.get(k) or []]  # noqa: E731
    rep, rev = [o for o in ops if o["k"] == "rep"], [o for o in ops if o["k"] == "rev"]
    usd = [s for s in swaps if s["u"] == "USD"]
    o_rep, o_rev, o_sw = open_by_day(rep, today), open_by_day(rev, today), open_by_day(usd, today)
    wk = [[r[0], r[1] / 1e3, r[2] / 1e3, r[3] / 1e3] for r in old["weeks"]]
    qr = [[d, v / 1e3] for d, v in old["quarters"]]
    repo, repo_f = join([r[:2] for r in wk], bn("WORAL")), bn("H41RESPPALGTRFNWW")
    rrp, rrp_f = join([[r[0], r[2]] for r in wk], bn("WLRRAL")), join([[r[0], r[3]] for r in wk], bn("WLRRAFOIAL"))
    if min(len(repo), len(rrp), len(rrp_f)) < 1500 or len(bn("SWPT")) < 1200:
        raise RuntimeError("a weekly line is missing")
    fo = dict(map(tuple, rrp_f))
    rrp_o = [[d, max(0.0, v - fo[d])] for d, v in rrp if d in fo]
    sw = bn("SWPT")
    off = {y: bank_holidays(y) for y in range(2000, int(today[:4]) + 2)}
    work = lambda d: date.fromisoformat(d).weekday() < 5 and date.fromisoformat(d) not in off[int(d[:4])]  # noqa: E731 - a loan over a holiday belongs to the day it was made
    days = lambda q, a="0": [[d, q[d]] for d in sorted(q) if d >= a and work(d)]  # noqa: E731
    f_wed = dict(map(tuple, repo_f))
    more = {"repo": days(o_rep, "2000-08-07") + qr, "rrp_o": days(o_rev, "2002-12-13"), "swaps": days(o_sw)}
    s01 = [[d, v / 1e3] for d, v in old["sept2001"]]
    mark = {"repo": repo + more["repo"], "rrp": rrp, "rrp_o": rrp_o + more["rrp_o"], "swaps": sw + more["swaps"] + s01, "repo_f": repo_f}
    out_now = [dict(s, a=r3(s["a"], 4)) for s in usd if s["s"] <= today < s["m"]]
    last_sw = [s for s in usd if not s["test"]][-1]
    foreign = [s for s in swaps if s["u"] != "USD"]
    doc = {"today": today, "generated_at": now, "as_of": {"weekly": repo[-1][0], "repo": rep[-1]["d"], "rrp": rev[-1]["d"], "swaps": last_sw["d"]},
           "repo": {"day": desk(rep, today), "open": r3(o_rep.get(today, 0.0)), "total": level(repo, more["repo"]), "foreign": level(repo_f), "sum": [len(rep), rep[0]["d"]], "recent": singles(rep), "lent": lent(rep, today)},
           "rrp": {"day": desk(rev, today), "open": r3(o_rev.get(today, 0.0)), "total": level(rrp), "foreign": level(rrp_f), "others": level(rrp_o, more["rrp_o"]), "sum": [len(rev), rev[0]["d"]], "recent": singles(rev, 30)},
           "swaps": {"open": r3(o_sw.get(today, 0.0), 4), "now": [[s["c"], s["a"], s["s"], s["m"], s["r"]] for s in sorted(out_now, key=lambda s: -s["a"])], "last": [last_sw["c"], last_sw["a"], last_sw["d"], last_sw["s"], last_sw["m"], last_sw["r"]],
                     "total": level(sw, more["swaps"]), "banks": banks(usd, today), "foreign": {"n": len(foreign), "last": [foreign[-1]["c"], foreign[-1]["d"], foreign[-1]["a"], foreign[-1]["u"]] if foreign else None, "biggest": max([s["a"] for s in foreign] or [0])},
                     "bonds": bond_swaps(bonds), "sept2001": s01, "sum": [sum(1 for s in usd if not s["test"]), usd[0]["d"]],
                     "recent": [[s["d"], s["c"], r3(s["a"], 4), s["s"], s["m"], s["r"]] for s in [s for s in usd if not s["test"]][-40:][::-1]], "lent": lent([dict(s, a=s["a"]) for s in usd if not s["test"]], today)},
           "episodes": episodes(mark, spx, today), "years": years({"repo": repo, "rrp": rrp, "rrp_o": rrp_o, "swaps": sw}, more, today),
           "checks": {"repo": agree([[d, v - f_wed.get(d, 0.0)] for d, v in repo], o_rep, "2000-08-09", 0.06), "rrp": agree([r for r in rrp_o if r[0] >= "2002-12-18"], o_rev, "2002-12-18", 0.06), "swaps": agree(sw, o_sw, "2002-12-18", 0.02)},
           "read": read, "notes": notes}
    # one grid for every chart: quarter ends before the weekly record starts, then Wednesdays
    grid = [d for d, _v in qr if d < WEEKLY] + [d for d, _v in repo]
    m = {k: dict(map(tuple, v)) for k, v in (("repo", [r for r in qr if r[0] < WEEKLY] + repo), ("repo_f", repo_f), ("rrp", rrp), ("rrp_f", rrp_f), ("rrp_o", rrp_o), ("sw", sw))}
    H = {"d": grid, **{k: [r3(v.get(d)) for d in grid] for k, v in m.items()}}
    H["net"] = [None if m["rrp"].get(d) is None else r3(m["repo"][d] + (m["sw"].get(d) or 0.0) - m["rrp"][d]) for d in grid]
    by = {k: open_by_day([s for s in usd if s["c"] == n], today) for n, k in BANKS}
    by["OTH"] = open_by_day([s for s in usd if s["c"] not in {n for n, _k in BANKS}], today)
    H["by"] = {k: [None if d < "2002-12-18" else r3(v.get(d, 0.0)) for d in grid] for k, v in by.items()}
    px, i = [], 0
    for d in grid:
        while i < len(spx) and spx[i][0] <= d:
            i += 1
        px.append(r3(spx[i - 1][1], 2) if i and (date.fromisoformat(d) - date.fromisoformat(spx[i - 1][0])).days < 8 else None)
    H["spx"] = px
    seen = {k: {} for k in ("rep", "rev", "n", "rr", "rv")}
    for o in ops:
        seen[o["k"]][o["d"]] = seen[o["k"]].get(o["d"], 0.0) + o["a"]
        if o["r"] is not None:
            seen["rr" if o["k"] == "rep" else "rv"][o["d"]] = o["r"]
        if o["k"] == "rev" and o["n"]:
            seen["n"][o["d"]] = max(o["n"], seen["n"].get(o["d"], 0))
    D, d = [], DAILY
    while d <= today:
        if work(d):
            D.append(d)
        d = add(d, 1)
    H["days"] = {"d": D, "repo": [r3(o_rep.get(d, 0.0)) for d in D], "rrp": [r3(o_rev.get(d, 0.0)) for d in D], "sw": [r3(o_sw.get(d, 0.0)) for d in D], "lent": [r3(seen["rep"].get(d)) for d in D],
                 "taken": [r3(seen["rev"].get(d)) for d in D], "n": [seen["n"].get(d) for d in D], "rate": [seen["rr"].get(d) for d in D], "rrate": [seen["rv"].get(d) for d in D]}
    return doc, H
