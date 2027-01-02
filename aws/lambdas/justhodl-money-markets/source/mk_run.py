"""Money markets, once a day (Khalid, 2027-01-01: "build an engine and page that track money markets. And have that in my desktop app and phone app").
Reads what overnight cash, Treasury bills, commercial paper, bank deposits and money funds cost and hold, here and abroad, says whether the market is
calm or short of cash, holds fourteen stress signs against 1998, 2008, 2019 and 2020, and writes data/money-markets.json (the page), one file of
history for every line (data/money-markets/h/<id>.json) and data/money-markets/phone.json.  Index closes stay private: the page gets percentages."""
import datetime as dt
import gzip
import json
import math
import os
import sys
import time
import warnings
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE]
import numpy as np  # noqa: E402

import mk_signs as G  # noqa: E402
from mk_lands import EURO, LANDS  # noqa: E402

VERSION = "1.0.0"
OUT = os.environ.get("MONEY_MARKETS_OUT", "data/money-markets")
MON = "January February March April May June July August September October November December".split()
TENOR = {"01": ("overnight", 1), "07": ("7 days", 7), "15": ("15 days", 15), "30": ("30 days", 30), "60": ("60 days", 60), "90": ("90 days", 90)}
KIND = {"fin": "Top-rated banks and lenders", "nf": "Top-rated companies", "ab": "Paper backed by loans", "a2": "Second-tier companies"}
TYPES = (("Government", ("government", "treasury", "agency")), ("Prime", ("prime",)), ("Tax-exempt", ("tax", "state")))
HOLD = (("Treasury bills and notes", ("U.S. Treasury Debt",)), ("Overnight and short loans against Treasuries (repo)", ("U.S. Treasury Repurchase Agreement",)), ("Government agency debt", ("U.S. Government Agency Debt",)),
        ("Loans against agency bonds (repo)", ("U.S. Government Agency Repurchase Agreement",)), ("Loans against other collateral (repo)", ("Other Repurchase Agreement",)), ("Bank CDs and time deposits", ("Certificate of Deposit", "Non-Negotiable Time Deposit")),
        ("Banks' and lenders' commercial paper", ("Financial Company Commercial Paper",)), ("Paper backed by loans", ("Asset Backed Commercial Paper",)), ("Companies' commercial paper", ("Non-Financial Company Commercial Paper",)),
        ("City and state paper", ("Variable Rate Demand Note", "Tender Option Bond", "Other Municipal Security")))


def r(v, d=2):
    if v is None:
        return None
    v = float(v)
    return round(v, d) + 0.0 if math.isfinite(v) else None


def said(d, year=True):
    return "%s %d" % (MON[int(d[5:7]) - 1][:3], int(d[8:10])) + (", " + d[:4] if year else "")


def month(d):
    return MON[int(d[5:7]) - 1] + " " + d[:4]


def count(n, one, many=None):
    w = ("no", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten")
    return "%s %s" % (w[n] if n < len(w) else n, one if n == 1 else many or one + "s")


def back(d, months=0, days=0):
    q = dt.date.fromisoformat(d) - dt.timedelta(days=days)
    y, m = divmod(q.year * 12 + q.month - 1 - months, 12)
    return dt.date(y, m + 1, min(q.day, [31, 29 if y % 4 == 0 and (y % 100 or y % 400 == 0) else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m])).isoformat()


class Line:
    """one series on its own dates"""
    def __init__(self, k, name, unit, d, group, say="", scale=1.0, src=""):
        self.k, self.name, self.unit, self.group, self.say, self.src = k, name, unit, group, say, src
        self.d = {a: b * scale for a, b in d.items() if b is not None and math.isfinite(b)}
        self.days = sorted(self.d)

    def on(self, day, most=45):
        """the figure that stood on a day: the newest one up to then, if it isn't older than `most` days"""
        import bisect
        i = bisect.bisect_right(self.days, day) - 1
        if i < 0 or (dt.date.fromisoformat(day) - dt.date.fromisoformat(self.days[i])).days > most:
            return None
        return self.d[self.days[i]]

    def step(self):
        a = [dt.date.fromisoformat(x).toordinal() for x in self.days[-60:]]
        g = float(np.median(np.diff(a))) if len(a) > 3 else 1
        return "D" if g < 4 else "W" if g < 15 else "M"


DOLLARS = ("rrp", "fedrepo", "window", "swaps")      # can stand near zero, so a change in percent says nothing: these move in dollars


def row(s):
    """a line of the board: where it stands, how far it moved, and whether that is a big move for it"""
    n, t = s.days[-1], s.step()
    v = s.d[n]
    amount = s.unit == "$bn" and s.k not in DOLLARS
    most = {"D": 12, "W": 20, "M": 70}[t]

    def ch(b):
        return None if b is None else r(100 * (v / b - 1), 1) if amount and b > 0 else r(v - b, 3) if s.unit == "%" else r(v - b, 1)
    prev = s.d[s.days[-2]] if len(s.days) > 1 else None
    w = np.array([s.d[x] for x in s.days[-262:]])
    mv = np.abs(np.diff(w))[:-1]
    usual = float(mv.mean()) if len(mv) > 20 else None
    hist = np.array([s.d[x] for x in s.days if x >= "1996"])
    ten = np.array([s.d[x] for x in s.days if x >= back(n, 120)])
    return {"id": s.k, "n": s.name, "g": s.group, "u": s.unit, "c": "%" if amount else "pt" if s.unit == "%" else s.unit, "f": t, "d": n, "v": r(v, 3 if s.unit == "%" else 1), "p": ch(prev), "w1": ch(s.on(back(n, days=7), most)) if t != "M" else None, "m1": ch(s.on(back(n, 1), most)), "y1": ch(s.on(back(n, 12), most)),
            "big": bool(usual and prev is not None and abs(v - prev) > 4 * usual and abs(v - prev) >= (.03 if s.unit == "%" else 0)), "rank": r(100 * (hist < v).mean(), 0), "rank10": r(100 * (ten < v).mean(), 0), "from": s.days[0][:4], "say": s.say,
            "spark": [r(s.on(back(n, days=7 * k), most), 3 if s.unit == "%" else 1) for k in range(52, -1, -1)]}


def pack(s):
    """dates as steps of days since 1970, so a daily line of seventy years stays small"""
    a = [dt.date.fromisoformat(x).toordinal() - 719163 for x in s.days]
    return {"id": s.k, "n": s.name, "u": s.unit, "g": s.group, "say": s.say, "src": s.src, "t": [a[0]] + [b - c for b, c in zip(a[1:], a)], "v": [r(s.d[x], 3 if s.unit == "%" else 2 if abs(s.d[x]) < 1000 else 0) for x in s.days]}


def catalogue(D, docs, X, repo):
    """every line the page can draw: {id: Line}"""
    F, L = D["fred"], {}

    def add(k, name, unit, d, group, say="", scale=1.0, src="Federal Reserve"):
        if d:
            L[k] = Line(k, name, unit, d, group, say, scale, src)
    ny, tr = "New York Fed", "US Treasury"
    ON, TB, CP, BK, MF, FD, SG, AB = "Overnight", "Treasury bills", "Commercial paper", "Bank deposits and CDs", "Money market funds", "The Fed and bank reserves", "Stress signs", "Abroad"
    add("repo", "Overnight repo (SOFR since 2018)", "%", {G.day(i): float(repo[i]) for i in np.nonzero(np.isfinite(repo))[0]}, ON, "Cash borrowed overnight against Treasuries. The dealers' survey rate until April 2018, SOFR since.", src=ny)
    add("dear", "The dearest 1% of repo loans", "%", F["SOFR99"], ON, "What the last borrowers in line pay.", src=ny)
    add("ff", "Federal funds rate", "%", F["DFF"], ON, "Banks lending to each other overnight.")
    add("obfr", "Overnight bank funding rate", "%", F["OBFR"], ON, "Federal funds and banks' overnight dollars from abroad.", src=ny)
    add("tgcr", "Tri-party repo rate", "%", D["nyfed"].get("tgcr"), ON, "Repo loans settled through a clearing bank, mostly lent by money funds.", src=ny)
    add("iorb", "What the Fed pays banks on reserves", "%", dict(F["IOER"], **F["IORB"]), ON)
    add("rrpr", "What the Fed pays on reverse repo", "%", F["RRPONTSYAWARD"], ON, "The floor: money funds can always get this.")
    add("top", "Top of the Fed's target range", "%", dict(F["DFEDTAR"], **F["DFEDTARU"]), ON, "The single target until December 2008.")
    add("bot", "Bottom of the Fed's target range", "%", dict(F["DFEDTAR"], **F["DFEDTARL"]), ON, "The single target until December 2008.")
    add("sofrvol", "Repo loans made in a day", "$bn", F["SOFRVOL"], ON, "All the loans behind SOFR.", src=ny)
    add("ffvol", "Federal funds loans made in a day", "$bn", F["EFFRVOL"], ON, src=ny)
    for k, n, a, b in (("b4", "4-week Treasury bill", "DTB4WK", "4"), ("b6", "6-week Treasury bill", None, "6"), ("b8", "8-week Treasury bill", None, "8"), ("b13", "3-month Treasury bill", "DTB3", "13"), ("b17", "17-week Treasury bill", None, "17"), ("b26", "6-month Treasury bill", "DTB6", "26"), ("b52", "1-year Treasury bill", "DTB1YR", "52")):
        add(k, n, "%", dict(F.get(a) or {}, **(D["bills"].get("b:" + b) or {})), TB, "Discount rate at the close.", src=tr)
    import mk_sources as Q
    for k, w in KIND.items():
        for t, (said_t, _) in TENOR.items():
            add("%s%s" % (k, t), "%s, %s" % (w, said_t), "%", F[Q.CP[k] % t], CP, "Average rate on new commercial paper, discount basis.")
    add("cpout", "All commercial paper outstanding", "$bn", F["COMPOUT"], CP, "Short loans investors make straight to banks and companies.")
    add("cpfin", "Banks' and lenders' commercial paper", "$bn", F["FINCP"], CP)
    add("cpab", "Commercial paper backed by loans", "$bn", F["ABCOMP"], CP)
    add("cpnf", "Companies' commercial paper", "$bn", F["NFINCP"], CP)
    add("cpt2", "Second-tier commercial paper", "$bn", F["DTBSPCKCT2NWW"], CP, scale=.001)
    iss = {}
    for m in ("MKT14MKTAMT", "MKT59MKTAMT", "MKT1020MKTAMT", "MKT2140MKTAMT", "MKT4180MKTAMT", "MKTGT80MKTAMT"):
        for d, v in F[m].items():
            iss[d] = iss.get(d, 0) + v
    add("cpnew", "New commercial paper sold in a day", "$bn", iss, CP, scale=.001)
    over = F["MKT14MKTAMT"]
    add("cpshort", "Share of new paper due within four days", "%", {d: 100 * over[d] / v for d, v in iss.items() if d in over and v > 0}, CP, "A high share means lenders won't commit for longer.")
    add("m3", "3-month money between banks", "%", F["IR3TIB01USM156N"], BK, "The OECD's monthly US 3-month rate, since 1964.", src="OECD")
    add("cd3", "3-month bank CDs (ended 2013)", "%", F["DCD90"], BK, "The Fed's last daily CD rate. No free daily rate has replaced it.")
    add("ltd", "Large time deposits and CDs at banks", "$bn", F["LTDACBW027SBOG"], BK, "CDs and time deposits of $100,000 or more.")
    add("dep", "All deposits at US banks", "$bn", F["DPSACBW027SBOG"], BK)
    for k, n, a in (("nd3", "What banks pay savers on a 3-month CD", "NDR3MCD"), ("nd12", "What banks pay savers on a 1-year CD", "NDR12MCD"), ("ndm", "What banks pay on money market accounts", "MMNDR"), ("nds", "What banks pay on savings accounts", "SNDR")):
        add(k, n, "%", F[a], BK, "The national average.", src="FDIC")
    add("ted", "TED spread (ended January 2022)", "bp", F["TEDRATE"], BK, "3-month Libor less Treasury bills.", 100)
    add("ed3", "3-month dollars between banks abroad (ended 2016)", "%", F["DED3"], BK)
    fl = docs["flows"]
    c, m = fl["cols"]["w"], fl["cols"]["m"]
    A = {q[0] + "-28": q[m.index("a_all")] for q in fl["m"] if q[m.index("a_all")]}
    add("mmf", "All money market funds", "$bn", A, MF, "Assets at the month's end, funds kept for a fund family's own use included.", src="Federal Reserve, SEC filings")
    add("mmw", "Money market funds, newest weekly count", "$bn", {q[0]: q[c.index("assets")] for q in fl["w"] if q[c.index("assets")] and q[0] >= "2020"}, MF, "Funds open to investors only, so it is smaller than the month-end count.", src="ICI")
    for k, n, a in (("mmg", "Government money funds", "a_government"), ("mmp", "Prime money funds", "a_prime")):
        add(k, n, "$bn", {q[0] + "-28": q[m.index(a)] for q in fl["m"] if q[m.index(a)]}, MF, "Assets at the month's end.", src="SEC filings")
    ty = {k: {} for k, _ in TYPES}
    rp = {}
    for mm, q in D["funds"].items():
        for k, v in types(q).items():
            if v.get("yield") is not None:
                ty[k][mm + "-28"] = v["yield"]
        rp[mm + "-28"] = (q["repo"]["total"] or 0) / 1e9
    add("yg", "What government money funds earn", "%", ty["Government"], MF, "Before the fund's own fee, 7-day rate at the month's end.", src="SEC filings")
    add("yp", "What prime money funds earn", "%", ty["Prime"], MF, "Before the fund's own fee, 7-day rate at the month's end.", src="SEC filings")
    add("mmrepo", "Money funds' loans in repo", "$bn", rp, MF, src="SEC filings")
    add("res", "Bank reserves at the Fed", "$bn", dict({k: v for k, v in F["TOTRESNS"].items() if k < "2002-12"}, **{k: v / 1000 for k, v in F["WRESBAL"].items()}), FD, "Cash banks keep at the Fed. Monthly until 2002, weekly since.")
    dep = L["dep"]
    add("resdep", "Bank reserves against deposits", "%", {k: 100 * v / 1000 / dep.on(k, 15) for k, v in F["WRESBAL"].items() if dep.on(k, 15)}, FD, "How much ready cash stands behind every 100 dollars of deposits.")
    add("rrp", "Cash parked at the Fed overnight (reverse repo)", "$bn", F["RRPONTSYD"], FD, "Spare cash of money funds. Near zero means the cushion is used up.", src=ny)
    add("tga", "The Treasury's account at the Fed", "$bn", F["WTREGEN"], FD, "When it fills, cash leaves the banks.", .001)
    fm, lo = docs["fedm"], docs["loans"]["history"]
    add("fedrepo", "The Fed's repo loans outstanding", "$bn", {d: v for d, v in zip(fm["d"], fm["repo"]) if v is not None and d >= "1996"}, FD, "Cash the Fed lends overnight against bonds.")
    add("window", "Discount window loans", "$bn", {d: v for d, v in zip(lo["d"], lo["window"]) if v is not None}, FD, "Banks borrowing straight from the Fed.")
    add("swaps", "Dollars lent to central banks abroad", "$bn", {d: v for d, v in zip(fm["d"], fm["sw"]) if v is not None and d >= "2002-12"}, FD)
    for k, s in G.SIGNS.items():
        x = X[k]
        i = np.nonzero(np.isfinite(x))[0]
        add("s_" + k, s[0], s[2], {G.day(j): float(x[j]) for j in i}, SG, s[1], src="JustHodl, from official figures")
    for c3, (area, name, own) in LANDS.items():
        q = D.get(own) or {} if own else {}
        o0, o3 = D["oecd"].get("o0:" + c3) or {}, D["oecd"].get("o3:" + c3) or {}
        a, b = (D["fred"]["IUDSOIA"] if c3 == "GBR" else q.get("over") or {}), q.get("m3") or {}
        src = "the central bank, OECD" if own else "OECD"
        add("o_" + area, name + ", overnight", "%", splice(o0, a), AB, src=src)
        add("t_" + area, name + ", 3 months", "%", splice(o3, b), AB, src=src)
    return L


def splice(m, d):
    """monthly until the daily series starts"""
    if not d:
        return m
    a = min(d)
    return dict({k: v for k, v in m.items() if k < a}, **d)


def types(q):
    """a month's fund types under three names, as the form renamed them over the years"""
    out = {}
    for t in q["types"]:
        n = t["type"].lower()
        k = "Prime" if "prime" in n else "Tax-exempt" if ("tax" in n or "state" in n) else "Government"
        o = out.setdefault(k, {"net": 0, "n": 0, "y": [], "wam": [], "daily": []})
        a = t["net_assets"] or 0
        o["net"] += a
        o["n"] += t["funds"]
        for z, f in (("y", "gross_yield_7d"), ("wam", "wam_days"), ("daily", "daily_liquid_pct")):
            if t.get(f) is not None and a:
                o[z].append((t[f], a))
    for o in out.values():
        for z, name, k in (("y", "yield", 100), ("wam", "days", 1), ("daily", "cash", 100)):
            w = o.pop(z)
            o[name] = k * sum(a * b for a, b in w) / sum(b for _, b in w) if w else None
    return out


def curve(L):
    """what every maturity pays: now, a month ago, a year ago"""
    day = L["b13"].days[-1]
    out = {"d": {"now": day, "m1": back(day, 1), "y1": back(day, 12)}, "lines": []}
    sets = [("Treasury bills", [(k, n) for k, n in (("b4", 28), ("b6", 42), ("b8", 56), ("b13", 91), ("b17", 119), ("b26", 182), ("b52", 364)) if k in L])] + [(KIND[k], [(k + t, TENOR[t][1]) for t in TENOR]) for k in ("fin", "nf", "ab", "a2")]
    for name, pts in sets:
        out["lines"].append({"n": name, "ids": [k for k, _ in pts], "x": [x for _, x in pts], **{w: [r(L[k].on(d, 12), 3) for k, _ in pts] for w, d in out["d"].items()}})
    return out


def abroad(D, docs, L):
    """every country: policy, overnight and three months, and how far three months stands above the policy rate"""
    banks = {b["area"]: b for b in docs["banks"]["rows"]}
    pol = docs["policy"]["monthly"]
    us = banks["US"]
    rows = [{"c": "USA", "a": "US", "n": "United States", "bank": "Federal Reserve", "policy": r(us["rate"], 3), "pd": us["date"], "over": r(L["repo"].d[L["repo"].days[-1]], 3), "od": L["repo"].days[-1], "oid": "repo", "m3": r(L["b13"].d[L["b13"].days[-1]], 3), "md": L["b13"].days[-1], "mid": "b13",
             "y": r(L["b13"].d[L["b13"].days[-1]] - L["b13"].on(back(L["b13"].days[-1], 12)), 2), "note": "3 months is the Treasury bill: no free daily bank rate exists"}]
    for c3, (area, name, own) in LANDS.items():
        o, t, b = L.get("o_" + area), L.get("t_" + area), banks.get(area)
        if not o and not t:
            continue
        q = {"c": c3 if c3 != "EA20" else "EA", "a": area, "n": name, "bank": b and b["bank"], "policy": b and r(b["rate"], 3), "pd": b and b["date"], "move": b and b.get("last_move")}
        mine = (own and D.get(own) or {}).get("policy") or {}
        if mine and q["pd"] and max(mine) > q["pd"]:
            q["policy"], q["pd"] = r(mine[max(mine)], 3), max(mine)
        for s, v, d, i in ((o, "over", "od", "oid"), (t, "m3", "md", "mid")):
            if s and s.days[-1] >= back(L["b13"].days[-1], 7):
                q.update({v: r(s.d[s.days[-1]], 3), d: s.days[-1], i: s.k, v + "f": s.step()})
        x = t if q.get("m3") is not None else o if q.get("over") is not None else None
        if x is None:
            continue
        was = x.on(back(x.days[-1], 12), 70)
        q["y"] = None if was is None else r(x.d[x.days[-1]] - was, 2)
        if q.get("m3") is not None and area in pol:
            p, mine = pol[area], Line("p", "", "%", mine, "") if mine else None
            y0 = int(p["start"][:4]) * 12 + int(p["start"][5:7]) - 1
            g = []
            for k, v in enumerate(p["v"]):
                mm = "%d-%02d" % ((y0 + k) // 12, (y0 + k) % 12 + 1)
                z = t.on(mm + "-28", 40)
                if mine and mine.on(mm + "-28", 40) is not None:
                    v = mine.on(mm + "-28", 40)
                if v is not None and z is not None and mm <= t.days[-1][:7]:
                    g.append(z - v)
            if len(g) >= 24:
                w = g[-61:-1]
                q["gap"], q["usual"] = r(q["m3"] - q["policy"], 2) if t.step() == "D" else r(g[-1], 2), r(float(np.median(w)), 2)
                q["tight"] = bool(q["gap"] >= q["usual"] + .35)
        rows.append(q)
    return rows


def spikes(R, W, today):
    """every time a sign was lit since 1998: the newest first, and the biggest ever of each"""
    out = []
    for k in ("repo", "tail", "ff", "cp", "tier2", "abcp", "bill", "bill4", "cpout", "mmf", "window", "fedrepo", "swaps", "ted"):
        s, q = G.SIGNS[k], R[k]
        d = (q["x"] - q["m"]) * (s[3] or 1)
        d = np.abs(d) if s[3] == 0 else d
        for a, b in G.spells(np.nan_to_num(q["lv"]) >= 1, 10):
            i = a + int(np.nanargmax(np.where(np.isfinite(d[a:b + 1]), d[a:b + 1], -np.inf)))
            if G.day(i) < "1998":
                continue
            out.append({"k": k, "n": s[0], "u": s[2], "a": G.day(a), "b": G.day(min(b, today)), "d": G.day(i), "v": r(q["x"][i], 1), "usual": r(q["m"][i], 1), "l": int(np.nanmax(q["lv"][a:b + 1])), "turn": G.turn(i), "by": r(d[i], 1), "on": bool(b >= today - 3)})
    new = sorted(out, key=lambda x: (x["d"], x["by"]), reverse=True)
    big = {k: sorted([x for x in out if x["k"] == k], key=lambda x: -x["by"])[:5] for k in G.SIGNS}
    return new[:24], big, len(out)


def funds(D, docs, L):
    F = D["funds"]
    m = max(F)
    q, was = F[m], F.get(back(m + "-15", 12)[:7])
    have = {k: v for k, v in q["hold"]}
    old = {k: v for k, v in (was["hold"] if was else [])}
    skip = have.get("Investment Company", 0)
    tot = sum(have.values()) - skip
    rows = [[n, r(sum(have.get(k, 0) for k in ks) / 1e9, 0), r(100 * sum(have.get(k, 0) for k in ks) / tot, 1), r(sum(have.get(k, 0) for k in ks) / 1e9 - sum(old.get(k, 0) for k in ks) / 1e9, 0) if old else None] for n, ks in HOLD]
    rows.sort(key=lambda x: -x[1])
    rows.append(["Everything else", r((tot / 1e9) - sum(x[1] for x in rows), 0), r(100 - sum(x[2] for x in rows), 1), None])
    ty = [{"t": k, "n": v["n"], "net": r(v["net"] / 1e9, 0), "yield": r(v["yield"], 2), "days": r(v["days"], 0), "cash": r(v["cash"], 0)} for k, v in types(q).items()]
    return {"m": m, "n": q["n"], "net": r(q["net"] / 1e9, 0), "hold": rows, "types": sorted(ty, key=lambda x: -x["net"]), "lent": [[firm(x[0]), r(num(x) / 1e9, 1)] for x in q["lent"][:10]], "unsecured": [r(q["unsecured"][0] / 1e9, 0), [[firm(x[0]), r(num(x) / 1e9, 1)] for x in q["unsecured"][1][:10]]],
            "repo": {k: r((v or 0) / 1e9, 0) for k, v in q["repo"].items()}, "board": [x for x in docs["flow_now"]["board"]["rows"] if x["id"] != "spx"], "week": docs["flow_now"]["board"]["week"], "sp": {k: docs["flow_now"]["board"]["rows"][0].get(k) for k in ("w1", "w4", "w13", "m12")}}


def firm(n):
    """a borrower's name as people write it: the filings shout"""
    keep = {"JP", "MUFG", "BNP", "RBC", "TD", "ING", "UBS", "NA", "PLC", "LLC", "AG", "SA", "NV", "US", "USA", "HSBC", "BMO", "BNY", "DNB", "DZ", "ABN", "AMRO", "KBC", "SEB", "ANZ", "CIBC", "BPCE", "ASB", "BOFA"}
    low = {"OF", "AND", "THE", "DE", "FOR"}
    out = []
    for i, w in enumerate(str(n).split()):
        b = w.strip(".,()")
        out.append({"INC": "Inc", "CORP": "Corp", "LTD": "Ltd"}.get(b.upper()) or (b.upper() if b.upper() in keep else b.lower() if i and b.upper() in low else "-".join(p[:1].upper() + p[1:].lower() for p in b.split("-")) if b.isupper() else b))
    while len(out) > 1 and out[-1] in ("NA", "LLC", "Inc", "Ltd", "PLC", "Corp", "Co", "&", "SA", "NV", "AG"):
        out.pop()
    return " ".join(out).replace("JP Morgan", "JPMorgan")


def num(x):
    """the amount in a counterparty row, whatever its place"""
    return next(float(v) for v in x[1:] if isinstance(v, (int, float)))


def sp(docs):
    d, c = docs["spx"]["d"], docs["spx"]["c"]
    s = Line("sp", "S&P 500", "x", dict(zip(d, c)), "")
    n = s.days[-1]
    v = s.d[n]
    return {"d": n, "p": r(100 * (v / s.d[s.days[-2]] - 1), 2), "w1": r(100 * (v / s.on(back(n, days=7)) - 1), 1), "m1": r(100 * (v / s.on(back(n, 1)) - 1), 1), "y1": r(100 * (v / s.on(back(n, 12)) - 1), 1), "spark": [r(100 * (s.on(back(n, days=7 * k)) / s.on(back(n, days=364)) - 1), 1) for k in range(52, -1, -1)]}, s


def tests(R, W, px):
    """each sign through each crisis, and what followed on every day it was lit"""
    falls, ahead = G.fell(px), G.later(px)
    ev = {k: G.at(e) if e else G.down10(px, a, b) for k, _, a, b, e in G.CRISES}
    rows = []
    for k, s in G.SIGNS.items():
        q = R[k]
        cr = {c: {a: (r(b, 1) if isinstance(b, float) else b) for a, b in G.crisis(q["x"], q["lv"], q["m"], s[3], s[5], a0, b0, ev[c]).items()} for c, _, a0, b0, _ in G.CRISES}
        g = {e: G.grade(q["lv"], s[5], falls, ahead, e) for e in G.ERAS}
        rows.append({"k": k, "crises": cr, "verdict": G.verdict(g["early"], g["late"]), **{e: None if not v else {a: (r(b, 1) if isinstance(b, float) else b) for a, b in v.items()} for e, v in g.items()}})
    st = W["state"]
    lv = np.where(np.isfinite(st), (st >= 2).astype(float), np.nan)
    g = {e: G.grade(lv, 0, falls, ahead, e) for e in G.ERAS}
    one = {"verdict": G.verdict(g["early"], g["late"]), **{e: {a: (r(b, 1) if isinstance(b, float) else b) for a, b in v.items()} for e, v in g.items()}, "crises": {}}
    for c, _, a, b, _ in G.CRISES:
        i, j = G.at(a), G.at(b)
        on = np.nonzero(st[i:j + 1] >= 2)[0]
        k = i + int(np.nanargmax(W["share"][i:j + 1]))
        one["crises"][c] = {"first": G.day(i + int(on[0])) if len(on) else None, "lead": int(ev[c] - i - on[0]) if len(on) else None, "lit": int(W["lit"][k]), "n": int(W["n"][k]), "d": G.day(k), "say": "silent" if not len(on) else "before" if ev[c] - i - on[0] >= 5 else "with" if ev[c] - i - on[0] > -10 else "after"}
    sp1 = [[G.day(a), G.day(b), int(W["lit"][a:b + 1].max()), int(W["n"][a])] for a, b in G.spells(st >= 2) if G.day(a) >= "1998"]
    return {"events": {k: G.day(v) for k, v in ev.items()}, "signs": rows, "whole": one, "stressed": sp1}


def months(R, W, px, today):
    """month by month since 1998: how many signs were lit at most, each sign's level, and the S&P 500's own month"""
    i0 = G.at("1998-01-01")
    keys, at = [], []
    for i in range(i0, today + 1):
        m = G.day(i)[:7]
        if not keys or keys[-1] != m:
            keys.append(m)
            at.append([i, i])
        at[-1][1] = i
    x = G.fill(px, 5)
    sh = [[int(np.nanmax(W["lit"][a:b + 1])), int(W["n"][b]), int(np.nan_to_num(W["state"][a:b + 1]).max())] for a, b in at]
    gr = {}
    for k in G.SIGNS:
        lv = R[k]["lv"]
        gr[k] = "".join("-" if not np.isfinite(lv[a:b + 1]).any() else str(int(np.nanmax(lv[a:b + 1]))) for a, b in at)
    return {"m": keys, "lit": [q[0] for q in sh], "n": [q[1] for q in sh], "s": [q[2] for q in sh], "signs": gr, "sp": [r(100 * (x[b] / x[a - 1] - 1), 1) for a, b in at]}


def words(doc, L, R):
    """what it comes to, in sentences that follow from the figures"""
    v = lambda k: L[k].d[L[k].days[-1]]  # noqa: E731
    lit = [s for s in doc["signs"] if s["l"]]
    n, st = doc["now"]["lit"], doc["now"]["state"]
    low = {"window": "banks borrow more than usual straight from the Fed", "repo": "overnight cash costs more than usual", "tail": "the last borrowers in line pay up", "ff": "banks pay each other more than usual overnight", "cp": "banks pay more than usual for three-month money", "tier2": "weaker companies pay more than usual",
           "abcp": "paper backed by loans pays more than usual", "bill": "investors rush into Treasury bills", "bill4": "the 4-week bill stands far from the Fed's rate", "cpout": "commercial paper is shrinking fast", "mmf": "cash is rushing into money funds", "fedrepo": "the Fed is lending heavily against bonds", "swaps": "central banks abroad are borrowing dollars", "ted": ""}
    head = ("Money markets are calm" if st == 0 else "Money markets are tighter than usual" if st == 1 else "Money markets are short of cash") + (": " + low[lit[0]["k"]] if len(lit) == 1 else ", with %d of %d warning signs lit" % (n, doc["now"]["n"]) if lit else ", and no warning sign is lit")
    if st == 0 and len(lit) == 1:
        head = "Money markets are calm. One sign stands out: " + low[lit[0]["k"]]
    out = []
    rp, top, bot = v("repo"), v("top"), v("bot")
    p = next(x for x in doc["rows"] if x["id"] == "repo")
    where = "above the top of the Fed's range" if rp > top else "inside the Fed's range of %.2f%% to %.2f%%" % (bot, top)
    out.append(["Overnight cash", "Borrowing overnight against Treasuries cost %.2f%% on %s, %s. Banks lent to each other at %.2f%%." % (rp, said(p["d"], False), where, v("ff"))])
    out.append(["What moved", moved(doc)])
    b, y = doc["rows_by"]["b13"], doc["rows_by"]["b13"]["y1"]
    out.append(["Treasury bills", "Three months pays %.2f%% and a year %.2f%%. Three-month bills pay %.2f points %s than a year ago." % (b["v"], v("b52"), abs(y), "more" if y > 0 else "less")])
    c = doc["rows_by"]["cpout"]
    t2 = next(s for s in doc["signs"] if s["k"] == "tier2")
    out.append(["Commercial paper", "Banks and companies owe $%.2f trillion of it, %s %.1f%% on a year. Second-tier companies pay %.2f points more than top-rated ones for 30 days; %.2f is usual." % (c["v"] / 1000, "up" if c["y1"] > 0 else "down", abs(c["y1"]), t2["v"] / 100, t2["usual"] / 100)])
    f = doc["funds"]
    a = next(x for x in f["board"] if x["id"] == "all")
    g = next((t for t in f["types"] if t["t"] == "Government"), None)
    mm = doc["rows_by"]["mmf"]
    out.append(["Money funds", "They held $%.2f trillion at the end of %s, %s %.1f%% on a year. In the week to %s %s %s.%s" % (mm["v"] / 1000, month(mm["d"]), "up" if mm["y1"] > 0 else "down", abs(mm["y1"]), said(f["week"], False), "$%.0f billion" % abs(a["w1"]), "came in" if a["w1"] > 0 else "left", " Government funds earned %.2f%% in %s, before fees." % (g["yield"], month(f["m"] + "-01")) if g and g.get("yield") else "")])
    w = doc["rows_by"]["window"]
    out.append(["The Fed", "Banks keep $%.2f trillion there, %.1f dollars for every 100 of deposits. Spare cash parked overnight is %s, so the cushion is %s. Discount window loans stand at $%.1f billion." % (v("res") / 1000, v("resdep"), "$%.0f billion" % v("rrp") if v("rrp") >= 1 else "under $1 billion", "nearly used up" if v("rrp") < 100 else "still there", w["v"])])
    s = next((x for x in doc["spikes"] if x["k"] in ("repo", "tail", "ff")), None)
    if s:
        out.append(["Last overnight spike", "%s on %s: %s against a usual %s.%s" % (s["n"], said(s["d"]), points(s["v"], s["u"]), points(s["usual"], s["u"]), " It fell on a %s, when cash is often scarce for a day." % s["turn"] if s["turn"] else "")])
    tight = [x["n"] for x in doc["abroad"] if x.get("tight")]
    up = sum(1 for x in doc["abroad"] if (x.get("y") or 0) > .05)
    out.append(["Abroad", "Short money costs more than a year ago in %d of %d markets.%s" % (up, len(doc["abroad"]), " Three-month money stands unusually far above the central bank's rate in " + joined(tight) + ", which points to a rate rise ahead or to scarce cash." if tight else " Three-month money stands at its usual distance from every central bank's rate.")])
    o = doc["test"]["whole"]
    out.append(["For stocks", teach(o)])
    return {"head": head, "tone": ("good", "mixed", "bad")[int(st)], "say": out}


def moved(doc):
    """the lines that moved far more than they usually do on their newest day, biggest first, in one sentence each"""
    out = []
    for i in doc["moved"][:3]:
        x = doc["rows_by"][i]
        to = "%.2f%%" % x["v"] if x["u"] == "%" else "$%.1f billion" % x["v"] if x["v"] < 1000 else "$%.2f trillion" % (x["v"] / 1000)
        by = "%.1f%%" % abs(x["p"]) if x["c"] == "%" else "$%.1f billion" % abs(x["p"]) if x["c"] == "$bn" else "%.2f points" % abs(x["p"])
        out.append("%s %s %s to %s on %s." % (x["n"][0].upper() + x["n"][1:], "rose" if x["p"] > 0 else "fell", by, to, said(x["d"], False)))
    return " ".join(out) or "Nothing moved far more than it usually does in a day."


def teach(o):
    """what stress in money markets has meant for the S&P 500, from the test's own figures"""
    c = o["crises"]
    first = [(k, c[k]["lead"]) for k in c if c[k]["say"] == "before"]
    late = [k for k in c if c[k]["say"] in ("with", "after")]
    a = ("The signs together warned " + joined(["%d trading days before the S&P 500 was 10%% down in %s" % (v, "2007" if k == "2008" else k) for k, v in first]) + ". ") if first else "The signs together gave no early warning in any of the four crises. "
    if late:
        a += "In %s they turned only once the trouble had started. " % joined(late)
    if all("hit" in (o.get(e) or {}) for e in ("early", "late")):
        x = [int(o[e][k] + .5) for e in ("early", "late") for k in ("hit", "base")]
        a += "Until 2010, %d of 100 stressed days were followed by a 10%% fall within six months, against %d of 100 ordinary days. Since 2011 it is %d against %d" % tuple(x) + (", so stress alone is no reason to sell." if x[2] < x[3] + 5 else ".")
    return a.strip()


def joined(a):
    return a[0] if len(a) == 1 else ", ".join(a[:-1]) + " and " + a[-1]


def points(v, u):
    return "%.2f points" % (v / 100) if u == "bp" else "$%.0f billion" % v if u == "$bn" else "%.1f%%" % v


BOARD = ["repo", "dear", "ff", "tgcr", "iorb", "sofrvol", "b4", "b8", "b13", "b26", "b52", "fin01", "nf30", "ab30", "a230", "fin90", "cpout", "cpfin", "cpab", "cpnf", "cpnew", "cpshort", "m3", "nd3", "nd12", "ndm", "ltd", "dep", "mmf", "mmw", "mmg", "mmp", "yg", "yp", "res", "resdep", "rrp", "tga", "fedrepo", "window", "swaps"]


def build(D, docs, state):
    X, repo, mid = G.lines(D, docs)
    px = G.line(dict(zip(docs["spx"]["d"], docs["spx"]["c"])))
    R, W = G.whole(X)
    today = max(G.last(X[k]) for k in ("repo", "ff", "bill"))
    L = catalogue(D, docs, X, repo)
    doc = {"schema": 1, "version": VERSION, "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "as_of": G.day(today)}
    doc["sp"], S = sp(docs)
    doc["rows"] = [row(L[k]) for k in BOARD if k in L]
    doc["rows_by"] = {x["id"]: x for x in doc["rows"]}
    doc["signs"] = []
    for k, s in G.SIGNS.items():
        q = R[k]
        i = min(today + 1, G.last(X[k]))
        live = today - i <= s[6] + 2
        doc["signs"].append({"k": k, "id": "s_" + k, "n": s[0], "say": s[1], "u": s[2], "way": s[3], "pts": s[4], "v": r(q["x"][i], 1), "usual": r(q["m"][i], 1), "l": int(q["lv"][i]) if live and np.isfinite(q["lv"][i]) else 0, "d": G.day(i), "ended": not live, "from": G.day(G.first(X[k]))})
    lit = sum(1 for s in doc["signs"] if s["l"] >= 1)
    live = sum(1 for s in doc["signs"] if not s["ended"])
    share, top = lit / live, max(s["l"] for s in doc["signs"])
    st = 2 if share >= .4 or (share >= .2 and top >= 3) else 1 if share >= .2 else 0
    was = W["state"][:today + 1]
    k = len(was) - 1
    while k > 0 and was[k] == was[today]:
        k -= 1
    doc["now"] = {"state": st, "lit": lit, "n": live, "since": G.day(k + 1)}
    doc["band"] = {k: r(L[k].d[L[k].days[-1]], 3) for k in ("top", "bot", "iorb", "rrpr", "repo", "dear", "ff", "obfr", "tgcr")} | {"cheap": r(D["fred"]["SOFR1"][max(D["fred"]["SOFR1"])], 3), "d": L["repo"].days[-1]}
    day = [x for x in L["repo"].days if x >= back(L["repo"].days[-1], 12)]
    doc["corridor"] = {"d": day, **{k: [r(L[k].on(x, 10), 3) for x in day] for k in ("repo", "dear", "ff", "iorb", "top", "bot")}}
    doc["curve"] = curve(L)
    a, b = L["cpout"].days, ("cpfin", "cpab", "cpnf")
    doc["cp"] = {"d": a[-1], "parts": [[L[k].name, r(L[k].d[a[-1]], 0), doc["rows_by"][k]["y1"], k] for k in b]}
    iss = [("1 to 4 days", "MKT14MKTAMT"), ("5 to 9 days", "MKT59MKTAMT"), ("10 to 20 days", "MKT1020MKTAMT"), ("21 to 40 days", "MKT2140MKTAMT"), ("41 to 80 days", "MKT4180MKTAMT"), ("Over 80 days", "MKTGT80MKTAMT")]
    F = D["fred"]
    d5 = sorted(F["MKT14MKTAMT"])[-5:]
    y5 = [x for x in sorted(F["MKT14MKTAMT"]) if x <= back(d5[-1], 12)][-5:]
    doc["cp"]["new"] = {"d": d5[-1], "rows": [[n, r(np.mean([F[k].get(x, 0) for x in d5]) / 1000, 1), r(np.mean([F[k].get(x, 0) for x in y5]) / 1000, 1)] for n, k in iss]}
    doc["funds"] = funds(D, docs, L)
    doc["abroad"] = abroad(D, docs, L)
    doc["euro"] = EURO
    doc["spikes"], doc["biggest"], doc["n_spikes"] = spikes(R, W, today)
    doc["months"] = months(R, W, px, today)
    doc["test"] = tests(R, W, px)
    doc["moved"] = [x["id"] for x in doc["rows"] if x["big"] and x["f"] == "D" and x["d"] >= back(doc["as_of"], days=5)]
    doc["read"] = words(doc, L, R)
    doc["sources"] = state
    doc["lines"] = [[s.k, s.name, s.unit, s.group, s.days[0][:7]] for s in L.values()]
    del doc["rows_by"]
    y = {}
    for m in sorted({x[:7] for x in S.days}):
        z = m + "-28"
        a, b = S.on(z, 12), S.on(back(z, 12), 12)
        if a and b:
            y[m + "-28"] = 100 * (a / b - 1)
    L["sp"] = Line("sp", "S&P 500, change on a year", "%", y, "", src="JustHodl")
    L["rec"] = Line("rec", "US recessions", "x", {k: v for k, v in F["USREC"].items() if k >= "1950"}, "", src="NBER")
    return doc, L


def phone(doc):
    """what one phone screen needs, small: no second read"""
    R = {x["id"]: x for x in doc["rows"]}
    slim = lambda k: {a: R[k][a] for a in ("id", "n", "u", "v", "d", "p", "w1", "y1", "spark")}  # noqa: E731
    c = doc["curve"]
    return {"schema": 1, "generated_at": doc["generated_at"], "as_of": doc["as_of"], "state": doc["now"]["state"], "lit": doc["now"]["lit"], "of": doc["now"]["n"], "head": doc["read"]["head"], "say": doc["read"]["say"], "sp": doc["sp"],
            "tiles": [slim(k) for k in ("repo", "ff", "b4", "b13", "fin90", "a230", "mmf", "yg", "res", "rrp", "window", "cpout") if k in R], "band": doc["band"], "curve": {"d": c["d"], "lines": [{k: x[k] for k in ("n", "x", "now", "y1")} for x in c["lines"]]},
            "signs": [{k: s[k] for k in ("k", "n", "u", "v", "usual", "l", "d", "ended")} | {"crises": {c: q["say"] for c, q in next(t for t in doc["test"]["signs"] if t["k"] == s["k"])["crises"].items()}} for s in doc["signs"]],
            "months": {k: doc["months"][k] for k in ("m", "lit", "n", "s")}, "spikes": [{k: x[k] for k in ("n", "u", "d", "v", "usual", "l", "turn")} for x in doc["spikes"][:12]],
            "funds": {"m": doc["funds"]["m"], "week": doc["funds"]["week"], "board": [{k: x.get(k) for k in ("id", "name", "w1", "w4", "m12", "level")} for x in doc["funds"]["board"]], "hold": doc["funds"]["hold"][:8], "types": doc["funds"]["types"]},
            "abroad": [{k: x.get(k) for k in ("a", "n", "policy", "over", "m3", "y", "tight")} for x in doc["abroad"]], "moved": doc["moved"]}


def publish(S, key, doc):
    b = json.dumps(doc, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()
    S.s3().put_object(Bucket=S.BUCKET, Key=key, Body=b, ContentType="application/json", CacheControl="public, max-age=300")
    return len(b)


def main(log=print):
    import mk_sources as Q
    import mk_store as S
    warnings.filterwarnings("ignore")
    t0 = time.time()
    D, docs, state = Q.everything(log)
    log("figures in, %.0f s" % (time.time() - t0))
    doc, L = build(D, docs, state)
    if len(doc["rows"]) < 35 or len(L) < 120 or len(doc["abroad"]) < 20:
        raise RuntimeError("too little came in: %d rows, %d lines, %d countries; yesterday's page stays" % (len(doc["rows"]), len(L), len(doc["abroad"])))
    with ThreadPoolExecutor(12) as ex:
        n = sum(ex.map(lambda s: publish(S, OUT + "/h/" + s.k + ".json", pack(s)), L.values()))
    log("%d lines of history, %.1f MB" % (len(L), n / 1e6))
    for k, v in ((OUT + "/phone.json", phone(doc)), (OUT + ".json", doc)):
        log("%s %d KB" % (k, publish(S, k, v) / 1000))
    log("%s | %.0f s" % (doc["read"]["head"], time.time() - t0))
    return doc


def age(now=None):
    """hours since the last whole run, None before the first"""
    import mk_store as S
    try:
        at = S.s3().head_object(Bucket=S.BUCKET, Key=OUT + ".json")["LastModified"]
    except Exception:  # noqa: BLE001
        return None
    return ((now or dt.datetime.now(dt.timezone.utc)) - at).total_seconds() / 3600


if __name__ == "__main__":                                                  # GitHub's spare start: "spare" does nothing when the day's run is in
    old = age() if sys.argv[1:2] == ["spare"] else None
    if old is not None and old < 20:
        print("the day's figures are in, %.1f hours old: nothing to do" % old)
    else:
        main()
