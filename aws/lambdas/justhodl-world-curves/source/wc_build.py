"""World yield curves: the document, the history files and the library series, from yields that were already read.

build(sources, fx, spx, recessions, now) -> (doc, history files, small charts, library).  Pure: no network, no clock of its own."""
import bisect
from datetime import date
import wc_catalog as K
import wc_core as C

EPOCH = date(1970, 1, 1).toordinal()
FRESH = 10                                 # an official daily yield newer than this many days needs no other publisher's tail
STALE = {"D": 12, "W": 20, "M": 100, "E": 75}
OLD_OK = "1996-12-31"
START_WORLD = "1970-01"


def yields(src, today):
    """{yield: {"rows", "used", "refused"}}"""
    out, clean, bad = {}, {}, {}
    for y, names in K.Y.items():
        for n in names:
            if n not in clean:
                rs = C.pace(src.get(n) or [])
                clean[n], bad[n] = (rs, []) if y.endswith(("I3", "ON")) else C.misprints(rs)      # money rates do leap: left as published
    src = clean
    for y, names in K.Y.items():
        rs, used, refused = C.join([(n, src.get(n) or []) for n in names if not n.startswith("tv:")], today=today)
        for n in names:                                            # today's closes: only where the official close is late or monthly
            tv = src.get(n) or []
            if not n.startswith("tv:") or (rs and rs[-1][2] == "D" and C.gap_days(rs[-1][0], today) <= FRESH):
                continue
            rs, more, no = C.tail(rs, n, tv, today)
            used += [more] if more else []
            refused += [no] if no else []
        out[y] = {"rows": rs, "used": used, "refused": refused, "dropped": [[n] + x[:2] for n in names for x in bad[n]]}
    return out


def forward_line(y1, y2, m3):
    """the 3-month rate priced 18 months ahead minus today's: yields at 18 and 21 months read off the line between the 1-year and 2-year"""
    a, b, c = ({d: (v, k) for d, v, k in x} for x in (y1, y2, m3))
    out = []
    for d in sorted(set(a) & set(b) & set(c)):
        one, two, now = a[d][0], b[d][0], c[d][0]
        f = C.forward_3m(one + 0.5 * (two - one), 1.5, one + 0.75 * (two - one), 1.75)
        out.append([d, round(f - now, 4), a[d][1]])
    return out


def share_down(curves, today):
    """[[month, percent of countries upside down]], [[month, middle country's slope]], {month: how many countries}"""
    by = {}
    for c, rs in curves.items():
        for m, v in C.month_line(rs, today):
            by.setdefault(m, {})[c] = v
    last = {c: C.month_line(rs, today)[-1] for c, rs in curves.items() if rs}
    down, mid, n = [], [], {}
    newest = max(by) if by else None
    for m in sorted(by):
        q = dict(by[m])
        if m == newest or m >= today[:7]:                          # a country whose month is not out yet keeps its last one, at most 3 months old
            for c, (lm, v) in last.items():
                if c not in q and C.gap_days(lm + "-15", m + "-15") <= 95:
                    q[c] = v
        if m < START_WORLD or len(q) < 10:
            continue
        s = sorted(q.values())
        n[m] = len(s)
        down.append([C.mid(m), round(100.0 * sum(1 for v in s if v < 0) / len(s), 1), "M"])
        k = len(s) // 2
        mid.append([C.mid(m), round(s[k] if len(s) % 2 else (s[k - 1] + s[k]) / 2, 3), "M"])
    return down, mid, n


def fx_line(fx, a, b):
    """how many of currency b one unit of currency a buys (a strong a = up), on the days both have a price (up to three days old)"""
    ca, cb = K.CCY[a], K.CCY[b]
    if ca == cb:
        return None, []
    ua, ub = fx.get(ca), fx.get(cb)                                # dollars for one unit
    if ca == "USD":
        q = [[d, 1.0 / v] for d, v in ub or [] if v]
    elif cb == "USD":
        q = [[d, v] for d, v in ua or []]
    else:
        days, q = [x[0] for x in ub or []], []
        for d, v in ua or []:
            k = bisect.bisect_right(days, d) - 1                   # a month that ends on a weekend takes the Friday before it
            if k >= 0 and ub[k][1] and C.gap_days(days[k], d) <= 3:
                q.append([d, v / ub[k][1]])
    return ca + "/" + cb, [[d, float("%.6g" % v)] for d, v in q]


def month_last(rs):
    out = {}
    for x in rs:
        out[x[0][:7]] = x[1]
    return out


def follow(gap, px, today, years=None):
    """correlation of the 3-month change of the gap with the 3-month change of the currency (monthly)"""
    g, p = dict(C.month_line(gap, today)), month_last(px)
    ms = sorted(set(g) & set(p))
    if years:
        ms = ms[-(years * 12 + 3):]
    x, y = [], []
    for i in range(3, len(ms)):
        if C.gap_days(ms[i - 3] + "-15", ms[i] + "-15") > 100 or not p[ms[i - 3]]:
            continue
        x.append(g[ms[i]] - g[ms[i - 3]])
        y.append(p[ms[i]] / p[ms[i - 3]] - 1)
    n = len(x)
    if n < 36:
        return None
    mx, my = sum(x) / n, sum(y) / n
    sx, sy = sum((v - mx) ** 2 for v in x) ** 0.5, sum((v - my) ** 2 for v in y) ** 0.5
    if not sx or not sy:
        return None
    return round(sum((a - mx) * (b - my) for a, b in zip(x, y)) / sx / sy, 2)


def fx_move(px, days):
    if not px:
        return None
    old = None
    for d, v in px:
        if d <= C.add_days(px[-1][0], -days):
            old = v
    return round((px[-1][1] / old - 1) * 100, 2) if old else None


def paid(gap, px, today):
    """what holding currency a against currency b paid over each twelve months: the overnight gap earned, in what currency a is
    worth at the end, plus the currency's own move.  -> {now, share of twelve-month stretches that paid, worst and best with their month, how many}"""
    g, p = dict(C.month_line(gap, today)), month_last(px)
    out = []
    for m in sorted(set(p)):
        back = add_months(m, -12)
        rate = [g[x] for x in (add_months(m, -k) for k in range(1, 13)) if x in g]
        if back in p and p[back] and len(rate) >= 11:
            out.append([m, sum(rate) / len(rate), (p[m] / p[back] - 1) * 100])
    if len(out) < 60:
        return None
    tot = [(r * (1 + f / 100) + f, m) for m, r, f in out]
    lo, hi = min(tot), max(tot)
    return {"now": round(tot[-1][0], 1), "rate": round(out[-1][1], 2), "fx": round(out[-1][2], 1), "month": out[-1][0], "won": round(100.0 * sum(1 for x in tot if x[0] > 0) / len(tot)), "worst": [round(lo[0], 1), lo[1]],
            "best": [round(hi[0], 1), hi[1]], "mean": round(sum(x[0] for x in tot) / len(tot), 1), "n": len(tot), "from": out[0][0]}


def carry(rows, made, fx, today):
    """one row for each pair of currencies: every gap this page has for it, the currency, and what the trade paid"""
    out = {}
    for x in rows:
        if not x.get("fx"):
            continue
        a, b = ("EA" if c == "DE" else c for c in (x["a"], x["b"]))
        r = out.setdefault(a + b, {"a": a, "b": b, "n": "%s against %s" % (K.MONEY[K.CCY[a]], K.MONEY[K.CCY[b]]), "pair": x["fx"]["pair"], "m3": x["fx"]["m3"], "y1": x["fx"]["y1"], "gaps": {}, "paid": None})
        r["gaps"][{"gapon": "on", "gap2": "y2", "gap10": "y10"}[x["kind"]]] = [x["id"], x["v"], x["moves"].get("1Y"), x["date"]]
        if x["kind"] == "gapon":
            _pair, px = fx_line(fx, x["a"], x["b"])
            r["paid"] = paid(made[x["id"]], px, today)
    return sorted(out.values(), key=lambda r: -(r["gaps"].get("on") or r["gaps"].get("y2") or r["gaps"].get("y10"))[1])


def stocks_row(spx):
    """the S&P 500 on the same windows, for the top of the table"""
    if len(spx) < 300:
        return None
    rs = [[d, v, "D"] for d, v in spx]
    d, v = rs[-1][0], rs[-1][1]
    mv = {w: C.at(rs, C.add_days(d, -n), 45) for w, n in C.WINDOWS.items()}
    mv["1D"] = rs[-2][1]
    return {"v": v, "date": d, "moves": {w: None if not o else round((v / o - 1) * 100, 2) for w, o in mv.items()}}


def episodes(rs, recessions, spx, today):
    """every time the monthly average of the line went under zero after at least 6 months above it, and what followed"""
    m = [(a, b) for a, b in C.month_line(rs, today) if a < today[:7]]
    px = month_last(spx)
    out, above, k = [], 6, 0
    while k < len(m):
        if m[k][1] >= 0:
            above += 1
            k += 1
            continue
        if above >= 6:
            start, low, j, plus = m[k][0], m[k][1], k, 0
            end = None
            while j < len(m):
                low = min(low, m[j][1])
                plus = plus + 1 if m[j][1] >= 0 else 0
                if plus >= 6:
                    end = m[j - 5][0]
                    break
                j += 1
            rec = next((r for r in recessions if r > start), None)
            lead = months_between(start, rec) if rec else None
            row = {"start": start, "low": round(low, 2), "end": end, "recession": rec if lead is not None and lead <= 30 else None, "lead": lead if lead is not None and lead <= 30 else None}
            fut = add_months(start, 12)
            if px.get(start) and px.get(fut):
                row["spx12"] = round((px[fut] / px[start] - 1) * 100, 1)
            row["open"] = row["recession"] is None and months_between(start, today[:7]) < 30
            out.append(row)
            k, above = j + 1, 6 if end else 0
            continue
        above = 0
        k += 1
    return out


def months_between(a, b):
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


def add_months(m, n):
    q = int(m[:4]) * 12 + int(m[5:7]) - 1 + n
    return "%04d-%02d" % (q // 12, q % 12 + 1)


def shape(l, rs, mv):
    """what the last three months did to a curve: which end moved"""
    v = rs[-1][1]
    d3 = mv.get("3M")
    if l["kind"] in ("slope", "slope3m", "long", "belly", "front"):
        if v < 0:
            return "upside down" + (", climbing back" if C.fin(d3) and d3 >= 0.15 else ", getting deeper" if C.fin(d3) and d3 <= -0.15 else "")
        if C.fin(d3) and abs(d3) >= 0.15:
            return "steepening" if d3 > 0 else "flattening"
        return "flat" if abs(v) < 0.25 else "normal"
    if C.fin(d3) and abs(d3) >= 0.15:
        return "widening" if (d3 > 0) == (v >= 0) else "narrowing"
    return "steady"


def curve_now(src, today):
    """every country's whole curve on its newest day, with the same curve a year before where the same publisher has it"""
    months = [("3M", 0.25), ("6M", 0.5), ("1Y", 1), ("2Y", 2), ("3Y", 3), ("5Y", 5), ("7Y", 7), ("10Y", 10), ("20Y", 20), ("30Y", 30)]
    out = []
    for cc in ["US", "DE", "GB", "JP", "FR", "IT", "ES", "PT", "GR", "NL", "BE", "AT", "FI", "IE", "CH", "SE", "NO", "DK", "PL", "CZ", "HU", "CA", "AU", "NZ", "CN", "IN", "KR", "SG", "HK", "TW", "TH", "MY", "ID",
               "IS", "IL", "MX", "BR", "CL", "CO", "ZA", "TR"]:
        now, ago, who = [], [], set()
        for t, yrs in months:
            best = None
            for n in K_CURVE.get(cc, {}).get(t, []) + ["tv:%s-%s" % (cc.lower(), t.lower())]:
                rs = src.get(n)
                if rs and rs[-1][2] == "D" and C.gap_days(rs[-1][0], today) <= FRESH:
                    best = (n, rs)
                    break
            if not best:
                continue
            n, rs = best
            now.append([yrs, round(rs[-1][1], 3)])
            who.add(K.PUBLISHER[n.split(":")[0]])
            old = C.at(rs, C.add_days(rs[-1][0], -365), 12)
            if old is not None:
                ago.append([yrs, round(old, 3)])
        if len(now) >= 3:
            out.append({"cc": cc, "n": K.NAMES[cc], "now": now, "ago": ago if len(ago) >= 3 else [], "src": sorted(who)})
    return out


K_CURVE = {
    "US": {"3M": ["par:3M"], "6M": ["par:6M"], "1Y": ["par:1Y"], "2Y": ["par:2Y"], "3Y": ["par:3Y"], "5Y": ["par:5Y"], "7Y": ["par:7Y"], "10Y": ["par:10Y"], "20Y": ["par:20Y"], "30Y": ["par:30Y"]},
    "DE": {"1Y": ["buba:D01"], "2Y": ["buba:D02"], "5Y": ["buba:D05"], "10Y": ["buba:D10"], "30Y": ["buba:D30"]},
    "GB": {"1Y": ["boe:1"], "2Y": ["boe:2"], "3Y": ["boe:3"], "5Y": ["boe:5"], "7Y": ["boe:7"], "10Y": ["boe:10"], "20Y": ["boe:20"], "30Y": ["boe:30"]},
    "JP": {"2Y": ["mof:2"], "10Y": ["mof:10"], "30Y": ["mof:30"]},
    "FR": {"5Y": ["riks:FRGVB5Y"], "10Y": ["riks:FRGVB10Y"]}, "NL": {"5Y": ["riks:NLGVB5Y"], "10Y": ["riks:NLGVB10Y"]}, "FI": {"10Y": ["riks:FIGVB10Y"]}, "DK": {"10Y": ["riks:DKGVB10Y"]}, "NO": {"10Y": ["riks:NOGVB10Y"]},
    "ES": {"3Y": ["bde:D_G0B1F0ZN"], "5Y": ["bde:D_G0B1F0ZO"], "10Y": ["bde:D_G0B1F0ZP"]},
    "SE": {"3M": ["riks:SETB3MBENCH"], "2Y": ["riks:SEGVB2YC"], "5Y": ["riks:SEGVB5YC"], "7Y": ["riks:SEGVB7YC"], "10Y": ["riks:SEGVB10YC"]},
    "CA": {"2Y": ["boc:2"], "5Y": ["boc:5"], "10Y": ["boc:10"], "30Y": ["boc:30"]},
    "IS": {t + "Y": ["isl:" + t] for t in K.ISLAND},
    "AU": {"2Y": ["rba:FCMYGBAG2D"], "3Y": ["rba:FCMYGBAG3D"], "5Y": ["rba:FCMYGBAG5D"], "10Y": ["rba:FCMYGBAG10D"]},
}


# more maturities than the lines above need, for whole curves on any date (compare-graphs.html)
WHOLE = {
    "US": {"3M": ["par:3M", "fred:DGS3MO", "fred:DTB3"], "6M": ["par:6M", "fred:DGS6MO"], "1Y": ["par:1Y", "fred:DGS1"], "2Y": ["par:2Y", "fred:DGS2"], "3Y": ["par:3Y", "fred:DGS3"], "5Y": ["par:5Y", "fred:DGS5"], "7Y": ["par:7Y", "fred:DGS7"],
           "10Y": ["par:10Y", "fred:DGS10"], "20Y": ["par:20Y", "fred:DGS20"], "30Y": ["par:30Y", "fred:DGS30"]},
    "DE": {t + "Y": ["buba:D%02d" % int(t), "buba:M%02d" % int(t)] for t in ("1", "2", "3", "5", "7", "10", "20", "30")},          # one curve for every maturity: the Bundesbank's own, monthly since 1972
    "JP": {t + "Y": ["mofa:" + t] for t in ("1", "2", "3", "5", "7", "10", "20", "30")},
    "CH": {t + "Y": ["snb:" + t] for t in ("2", "3", "5", "7", "10", "20", "30")},
    "EA": {t: ["ecb:YC.AAA." + t.rstrip("Y")] for t in ("3M", "6M", "1Y", "2Y", "3Y", "5Y", "7Y", "10Y", "20Y", "30Y")},
}


def whole_curves(src, today):
    """{country: {"from", "m": maturities, "d0", "gap", "v": {maturity: [yield or None for each day]}, "src"}}: every maturity a country
    has, day by day, each joined from its publishers as the lines are; a country needs three maturities with a yield of the last weeks"""
    out = {}
    order = ["3M", "6M", "1Y", "2Y", "3Y", "5Y", "7Y", "10Y", "20Y", "30Y"]
    for cc in K.NAMES:
        got, who = {}, set()
        for t in order:
            own = WHOLE.get(cc, {}).get(t)
            names = own or (K_CURVE.get(cc, {}).get(t, []) + [n for n in K.Y.get(cc + t, []) if n not in K_CURVE.get(cc, {}).get(t, [])])
            official = [n for n in names if not n.startswith("tv:")]
            clean = {n: C.misprints(C.pace(src.get(n) or []))[0] for n in official}
            rs, used, _no = C.join([(n, clean[n]) for n in official], today=today)
            late = not rs or rs[-1][2] != "D" or C.gap_days(rs[-1][0], today) > FRESH
            tv = src.get("tv:%s-%s" % (cc.lower(), t.lower())) or []
            if late and rs and tv and not own:
                rs, more, _bad = C.tail(rs, "tv", tv, today)
                used += [more] if more else []
            elif not rs and tv:
                rs, used = C.misprints(C.pace(tv))[0], [{"src": "tv:"}]
            if rs:
                got[t] = {x[0]: round(x[1], 3) for x in rs}
                who |= {K.PUBLISHER[u["src"].split(":")[0]] for u in used}
        fresh = [t for t, q in got.items() if C.gap_days(max(q), today) <= 45]
        if len(fresh) < 3:
            continue
        days = sorted({d for t in got for d in got[t]})
        n0 = date.fromisoformat(days[0]).toordinal() - EPOCH
        nums = [date.fromisoformat(d).toordinal() - EPOCH for d in days]
        m = [t for t in order if t in got]
        out[cc] = {"cc": cc, "n": K.NAMES[cc], "from": days[0], "m": m, "d0": n0, "gap": [0] + [b - a for a, b in zip(nums, nums[1:])], "v": {t: [got[t].get(d) for d in days] for t in m}, "src": sorted(who)}
    return out


def taiwan(src, ten, today):
    """Every Taiwan maturity as one line of yields: what the winners got at each Treasury auction since 2005 (a few a year), then the market's
    daily close from the first day we have one.  The 10-year is the central bank's monthly average of the traded market since 1994.  An auction
    that does not meet the closes (0.75 points, 200 days) leaves the closes alone.
    -> ([row for the page], [library series])"""
    rows, lib = [], []
    for n in K.TAIWAN:
        day = [[d, v] for d, v, _k in src.get("tv:tw-%dy" % n) or []]
        old = [[d, round(v, 3)] for d, v in src.get("twa:%d" % n) or []] if n != 10 else [[d, v] for d, v, k in ten if k == "M"]
        old = [x for x in old if not day or x[0] < day[0][0]]
        if day and old and (C.gap_days(old[-1][0], day[0][0]) > 200 or abs(old[-1][1] - day[0][1]) > 0.75):
            if n != 10:
                old = []
        p = old + day
        if not p:
            continue
        what = "the central bank's monthly average" if n == 10 else "Treasury auctions"
        lib.append({"id": "TW%02dY" % n, "name": "Taiwan %d-year government bond yield (%s%s)" % (n, what + " since %s, then " % old[0][0][:4] if old else "", "daily closes"), "unit": "Percent", "freq": "D", "cat": "home", "cat_name": dict(K.GROUPS)["home"], "obs": p})
        back = C.add_days(p[-1][0], -365)
        near = min(old, key=lambda x: abs(C.gap_days(x[0], back))) if old else None
        rows.append({"t": n, "v": round(p[-1][1], 3), "date": p[-1][0], "from": p[0][0], "old": len(old), "kind": "avg" if n == 10 else "auction", "daily_from": day[0][0] if day else None, "low": min(p, key=lambda x: x[1]), "high": max(p, key=lambda x: x[1]),
                     "ago": near if near and abs(C.gap_days(near[0], back)) <= 75 else None, "id": "TW%02dY" % n})
    return rows, lib


def iceland(src):
    """Iceland's yields as the central bank publishes them. -> ([row for the page], [library series])"""
    rows, lib = [], []
    for t in K.ISLAND:
        p, n = [[d, v] for d, v, _k in src.get("isl:" + t) or []], int(t)
        if len(p) < 24:
            continue
        lib.append({"id": "IS%02dY" % n, "name": "Iceland %d-year government bond yield (central bank, constant maturity)" % n, "unit": "Percent", "freq": "D", "cat": "home", "cat_name": dict(K.GROUPS)["home"], "obs": p})
        old = C.at([[d, v, "D"] for d, v in p], C.add_days(p[-1][0], -365), 12)
        rows.append({"t": n, "v": round(p[-1][1], 3), "date": p[-1][0], "from": p[0][0], "old": 0, "kind": "day", "daily_from": p[0][0], "low": min(p, key=lambda x: x[1]), "high": max(p, key=lambda x: x[1]),
                     "ago": None if old is None else [C.add_days(p[-1][0], -365), old], "id": "IS%02dY" % n})
    return rows, lib


def names_of(used):
    out = []
    for u in used:
        p = K.PUBLISHER[u["src"].split(":")[0]]
        if p not in out:
            out.append(p)
    return out


def build(src, fx, spx, recessions, now):
    today = now[:10]
    ys = yields(src, today)
    out, hist, spark, lib, curves, notes = [], {}, {}, [], {}, []
    for y, q in ys.items():
        for x in q["refused"]:
            notes.append("%s: %s does not join (%s), left out" % (y, x["src"], x["check"]))
        for x in q["dropped"]:
            notes.append("%s: %s of %s reads %s, a misprint, left out" % (y, x[0], x[1], x[2]))
    all_lines = K.lines()
    made = {}
    for l in all_lines:
        if l["g"] == "world" and l["id"] in ("WINV", "WSLOPE"):
            continue
        legs = [ys[y]["rows"] for y in l["legs"]]
        if l.get("make") == "forward":
            rs = forward_line(*legs)
        else:
            rs = C.combine(legs, l["w"], today)
        if l.get("swap"):                                          # the euro area's own daily curve since 2004, monthly benchmarks before
            day = C.combine([ys[y]["rows"] for y in l["swap"]], l["w"], today)
            rs, used, refused = C.join([("ecb:daily", day), ("ecb:monthly", rs)], today=today)
            for x in refused:
                notes.append("%s: %s does not join (%s)" % (l["id"], x["src"], x["check"]))
        made[l["id"]] = rs
        if l["kind"] == "slope3m" and rs:
            curves[l["cc"]] = rs
    down, mid, count = share_down(curves, today)
    made["WINV"], made["WSLOPE"] = down, mid
    for l in all_lines:
        rs = made[l["id"]]
        if len(rs) < 24:
            notes.append("%s: only %d readings, not drawn" % (l["id"], len(rs)))
            continue
        d, v, k = rs[-1]
        used = {}
        for y in list(l["legs"]) + list(l.get("swap") or []):
            used[y] = ys[y]
        share = l["kind"] == "share"
        mv = C.moves(rs)
        lo = min(rs, key=lambda x: x[1])
        hi = max(rs, key=lambda x: x[1])
        neg, since = C.below_zero(rs)
        row = {"id": l["id"], "g": l["g"], "n": l["n"], "s": l["s"], "kind": l["kind"], "unit": l.get("unit") or "pts", "v": round(v, 3), "date": d, "freq": k, "moves": mv, "from": rs[0][0],
               "daily_from": next((x[0] for x in C.spans(rs) if x[2] in ("D", "W")), None), "low": [round(lo[1], 2), lo[0]], "high": [round(hi[1], 2), hi[0]], "rank": C.rank(rs, today), "neg": neg if not share else None,
               "since": since if not share else None, "state": ("%d of %d countries" % (round(v * count[d[:7]] / 100.0), count[d[:7]])) if share else shape(l, rs, mv), "src": sorted({p for q in used.values() for p in names_of(q["used"])}) if used else ["every country curve on this page"],
               "stale": C.gap_days(d, today) > STALE[k]}
        for key in ("cc", "a", "b"):
            if l.get(key):
                row[key] = l[key]
        if l["legs"] and len(l["legs"]) == 2 and not l.get("swap"):
            tail = [C.at(used[y]["rows"], d, 20) for y in l["legs"]]
            row["legs"] = [[y, None if x is None else round(x, 3)] for y, x in zip(l["legs"], tail)]
        h = {"id": l["id"], "n": l["n"], "p": [[a, round(b, 3)] for a, b, _k in rs], "spans": C.spans(rs), "joins": [dict(u, y=y) for y, q in used.items() for u in q["used"]]}
        if l.get("fx"):
            pair, px = fx_line(fx, *l["fx"])
            if px:
                row["fx"] = {"pair": pair, "v": px[-1][1], "date": px[-1][0], "m3": fx_move(px, 91), "y1": fx_move(px, 365), "follow": follow(rs, px, today), "follow5": follow(rs, px, today, 5)}
                h["fx"] = {"pair": pair, "p": thin(px, rs[0][0], today)}
        out.append(row)
        hist[l["id"]] = h
        spark[l["id"]] = C.month_line(rs, today)
        lib.append({"id": l["id"], "name": lib_name(l), "unit": "percent of countries" if share else "percentage points", "freq": "D" if k in ("D", "W") else "M", "cat": l["g"], "cat_name": dict(K.GROUPS)[l["g"]], "obs": h["p"]})
    tw, more = taiwan(src, ys["TW10Y"]["rows"], today)
    ice, more2 = iceland(src)
    lib += more + more2
    test = {i: episodes(made[i], recessions, spx, today) for i in ("US3M10Y", "US2S10S", "USNTFS") if made.get(i)}
    late = [[x["id"], x["n"], x["from"]] for x in out if x["from"] > OLD_OK]
    doc = {"schema": "world-curves.v1", "generated_at": now, "as_of": max(x["date"] for x in out if x["freq"] == "D"), "groups": K.GROUPS, "names": K.NAMES, "lead": [i for i in K.LEAD if i in hist], "lines": out, "curves": curve_now(src, today),
           "tests": test, "recessions": recessions, "carry": carry(out, made, fx, today), "spx": stocks_row(spx), "late": late, "count": {"lines": len(out), "since96": len(out) - len(late), "countries": len({c for x in all_lines for c in (x.get("cc"), x.get("a"), x.get("b")) if c})},
           "yields": [{"cc": c, "n": K.NAMES[c], "rows": q} for c, q in (("TW", tw), ("IS", ice)) if q], "build_notes": notes, "read": read(out, count)}
    return doc, hist, {"generated_at": now, "s": spark}, {"source": "justhodl-world-curves", "generated_at": now, "series": lib}


def thin(px, start, today):
    """every close of the last three years, one a week before that"""
    cut, out, wk = C.add_days(today, -1096), [], None
    for d, v in px:
        if d < start:
            continue
        if d >= cut:
            out.append([d, v])
        else:
            w = C.date.fromisoformat(d).isocalendar()[:2]
            if w == wk:
                out[-1] = [d, v]
            else:
                out.append([d, v])
            wk = w
    return out


def lib_name(l):
    """the line's name in search and on the chart, with the words people type"""
    nick = l["s"].replace(" − ", "-").rsplit(" ", 1)[0]
    if "Bund" in nick:
        return "%s (%s spread)" % (l["n"], nick)
    return l["n"] + (" (yield curve)" if l["kind"] in ("slope", "slope3m", "long", "belly", "front", "fly") else (" (yield spread, carry trade)" if l["g"] == "carry" else " (yield spread)") if l["kind"].startswith("gap") else "")


def bp(v):
    return "%d basis points" % round(abs(v) * 100)


def moved(x, w, word):
    v = x["moves"].get(w)
    if not C.fin(v) or abs(v) < 0.005:
        return ""
    return ", %s %s on %s" % ("up" if v > 0 else "down", bp(v), word)


def read(rows, count):
    """three or four plain sentences: the readings that matter most today"""
    q, out = {x["id"]: x for x in rows}, []
    a, b = q.get("US2S10S"), q.get("US3M10Y")
    if a and b:
        up = "upside down" if a["neg"] and b["neg"] else "partly upside down" if a["neg"] or b["neg"] else "the normal way up"
        out.append("The US curve is %s: 10-year minus 2-year is %+.2f points%s, and 10-year minus 3-month is %+.2f." % (up, a["v"], moved(a, "1Y", "the year"), b["v"]))
    t = q.get("BTPBUND")
    if t:
        out.append("Italy pays %.2f points more than Germany for 10 years%s; since %s the gap was tighter %d%% of the time." % (t["v"], moved(t, "1Y", "the year"), t["from"][:4], t["rank"] or 0))
    j = q.get("CUSJP2") or q.get("CUSJP10")
    if j:
        out.append("US 2-year yields are %.2f points above Japan's%s: this is the gap that pays the yen carry trade." % (j["v"], moved(j, "1Y", "the year")))
    w = q.get("WINV")
    if w:
        out.append("%s have a 10-year yield below their 3-month rate." % w["state"].capitalize())
    return out
