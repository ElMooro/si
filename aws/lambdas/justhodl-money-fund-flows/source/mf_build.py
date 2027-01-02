"""The arithmetic of the money fund flow engine. Pure: rows in, documents out.

Every figure says what it is: "flow" is money put in less money taken out (it includes interest that holders leave in the fund),
"assets" is a change in what the funds hold (flows plus interest), "new" is the industry's net new cash flow (no interest).

months(by_month)  every fund's filings -> money in and out of all funds by month and kind.  Three repairs, each counted:
  a fund that reports no flow at all while its assets move (about fifteen in-house cash funds, a twelfth of all assets) counts with
  its change in assets;  a filed flow that its own assets contradict by more than a quarter (typing errors) is replaced the same
  way;  a filing missing for up to three months is bridged in a straight line between its neighbours.
Checked against the Federal Reserve's quarterly transactions, which are built from the same industry by other hands."""
import statistics
from collections import defaultdict
from datetime import date, timedelta

import mf_read as R

KINDS = R.KINDS
START = "1974-02"                                                      # the Fed's monthly levels of both fund types begin in January 1974
FIRST_FILED = "2010-12"                                                # the forms begin in November 2010; its first change is December
TESTED_FROM = "1996-01"
B = 1e9


def step(m, k=1):
    y, q = int(m[:4]), int(m[5:7]) - 1 + k
    return "%d-%02d" % (y + q // 12, q % 12 + 1)


def r2(x):
    return None if x is None else round(x / B, 2)


def months(by_month):
    """{month: rows, newest filing per fund} -> {m: {all, government, prime, tax_exempt, level: {...}, est}} in dollars; "est" is the share
    of assets whose flow is a change in assets"""
    funds = defaultdict(dict)
    for m, rows in by_month.items():
        for r in rows:
            if not r.get("x") and r.get("k"):
                funds[r["f"]][m] = r
    flow, level = defaultdict(lambda: defaultdict(float)), defaultdict(lambda: defaultdict(float))
    est, silent, fixed = defaultdict(float), defaultdict(int), 0

    def put(m, k, f, n):
        for key in ("all", k):
            flow[m][key] += f
            level[m][key] += n
    for d in funds.values():
        pn = pm = None
        for m in sorted(d):
            r = d[m]
            n, k = r.get("n"), r["k"]
            t = r.get("t")
            if pm and step(pm) != m:
                gap = []
                x = step(pm)
                while x != m:
                    gap.append(x)
                    x = step(x)
                if len(gap) <= 3 and pn is not None and n is not None:
                    each = (n - pn) / (len(gap) + 1)
                    for x in gap:
                        pn += each
                        put(x, k, each, pn)
                        est[x] += pn
                else:
                    pn = None
            net = t[0] - t[1] if t else None
            ch = n - pn if n is not None and pn is not None else None
            if ch is not None and (net is None or t == [0, 0] or abs(net - ch) > max(1e9, .25 * max(n, pn))):
                if t == [0, 0] or net is None:
                    silent[m] += 1
                else:
                    fixed += 1
                est[m] += max(n, pn)
                net = ch
            put(m, k, net or 0.0, n or 0.0)
            pn, pm = n, m
    end = max(by_month)
    out = {}
    for m in sorted(flow):
        if FIRST_FILED <= m <= end:
            out[m] = {**{k: flow[m].get(k, 0.0) for k in ("all",) + KINDS}, "level": {k: level[m].get(k, 0.0) for k in ("all",) + KINDS}, "est": est[m] / level[m]["all"] if level[m]["all"] else 1.0, "funds": sum(1 for d in funds.values() if m in d), "silent": silent[m]}
    return out, {"replaced": fixed}


def weeks(by_month):
    """[{d, all, government, prime, tax_exempt}] of money in less money out for the funds that report it: weeks ended on a Friday
    (October 2016 to May 2024), then the filed days added up to weeks ended on a Wednesday, the industry's own week"""
    fri, days = defaultdict(lambda: defaultdict(float)), defaultdict(lambda: defaultdict(float))
    for m, rows in by_month.items():
        rows = [r for r in rows if not r.get("x") and r.get("k")]
        if rows and sum("w" in r for r in rows) > .5 * len(rows):
            ends = R.fridays(m)
            for r in rows:
                for w, v in (r.get("w") or {}).items():
                    if int(w) <= len(ends):
                        for k in ("all", r["k"]):
                            fri[ends[int(w) - 1]][k] += v[0] - v[1]
        for r in rows:
            for d, v in (r.get("d") or {}).items():
                for k in ("all", r["k"]):
                    days[d][k] += v[0] - v[1]
    wed = defaultdict(lambda: defaultdict(float))
    if days:
        first, last = min(days), max(days)
        for d, v in days.items():
            x = date.fromisoformat(d)
            e = (x + timedelta(days=(2 - x.weekday()) % 7)).isoformat()
            for k, a in v.items():
                wed[e][k] += a
        e0 = date.fromisoformat(first)
        lo = (e0 + timedelta(days=(2 - e0.weekday()) % 7 + (0 if e0.weekday() == 3 else 7))).isoformat()      # whole weeks only
        wed = {e: v for e, v in wed.items() if lo <= e <= last}
    out = {d: v for d, v in fri.items()}
    out.update(wed)
    return [{"d": d, **{k: out[d].get(k) for k in ("all",) + KINDS}} for d in sorted(out)]


def by_month(points, scale):
    return {d[:7]: v * scale for d, v in points or [] if v}


def monthly_line(filed, fred):
    """one row a month since 1974: [m, all, government, prime, tax_exempt, retail, institutional, assets all, government, prime,
    tax_exempt, retail, institutional, estimated share %, measure]; the Federal Reserve's levels until the filings begin"""
    ret, ins = by_month(fred.get("RMFNS"), B), by_month(fred.get("IMFNS"), B)
    end = max(max(filed or {"": 0}), max(ret or {"": 0}))
    rows, m = [], START
    while m <= end:
        p = step(m, -1)
        dr = ret[m] - ret[p] if m in ret and p in ret else None
        di = ins[m] - ins[p] if m in ins and p in ins else None
        f = filed.get(m)
        if f:
            row = [m, r2(f["all"])] + [r2(f[k]) for k in KINDS] + [r2(dr), r2(di), r2(f["level"]["all"])] + [r2(f["level"][k]) for k in KINDS] + [r2(ret.get(m)), r2(ins.get(m)), round(100 * f["est"], 1), "flow"]
        elif m < FIRST_FILED and dr is not None and di is not None:
            row = [m, r2(dr + di), None, None, None, r2(dr), r2(di), r2(ret[m] + ins[m]), None, None, None, r2(ret[m]), r2(ins[m]), None, "assets"]
        elif dr is not None:
            row = [m, None, None, None, None, r2(dr), None, None, None, None, None, r2(ret[m]), None, None, "assets"]
        else:
            row = None
        if row:
            rows.append(row)
        m = step(m)
    return rows


def weekly_line(filed_weeks, fred, ici):
    """one row a week since 1980: [d, all, government, prime, tax_exempt, retail, institutional, assets, measure].  Money in and out where
    the filings give it; before October 2016 the Federal Reserve's change in assets; after the last filing the industry's"""
    ret, ins = dict((d, v) for d, v in fred.get("WRMFNS") or []), dict((d, v) for d, v in fred.get("WIMFNS") or [])
    start = filed_weeks[0]["d"] if filed_weeks else "9999"
    rows, ds = [], sorted(ret)
    for a, b in zip(ds, ds[1:]):
        if b < start and a in ins and b in ins and (date.fromisoformat(b) - date.fromisoformat(a)).days <= 8:
            r, i = ret[b] - ret[a], ins[b] - ins[a]
            rows.append([b, round(r + i, 2), None, None, None, round(r, 2), round(i, 2), round(ret[b] + ins[b], 1), "assets"])
    known = {}
    for w in ici:                                                      # a holiday week is counted on the Tuesday
        known[w["d"]] = w
        x = date.fromisoformat(w["d"])
        if x.weekday() == 1:
            known.setdefault((x + timedelta(days=1)).isoformat(), w)
    rows += [[w["d"], r2(w["all"])] + [r2(w[k]) for k in KINDS] + [None, None, r2(known[w["d"]]["total"]) if w["d"] in known else None, "flow"] for w in filed_weeks]
    last = rows[-1][0] if rows else ""
    at = {r[0]: r for r in rows}
    for a, b in zip(ici, ici[1:]):
        if (date.fromisoformat(b["d"]) - date.fromisoformat(a["d"])).days > 9:
            continue
        ch = {k: b[k] - a[k] if b.get(k) is not None and a.get(k) is not None else None for k in R.ICI}
        x = date.fromisoformat(b["d"])
        e = (x + timedelta(days=1)).isoformat() if x.weekday() == 1 else b["d"]
        if e in at and at[e][8] == "flow":
            at[e][5], at[e][6] = r2(ch["retail"]), r2(ch["institutional"])          # the filings do not split these two
        elif b["d"] > last:
            rows.append([b["d"]] + [r2(ch[k]) for k in ("total", "government", "prime", "tax_exempt", "retail", "institutional")] + [r2(b["total"]), "assets"])
    return rows


def quarterly_line(monthly, fred):
    """[quarter 'YYYY-Qn', all, government, prime, tax_exempt, assets, measure, whole]: the Fed's own transactions until 2010, the filings after"""
    out, lev = [], {d[:7]: v * 1e6 for d, v in fred.get("MMMFFAQ027S") or []}
    for d, v in fred.get("BOGZ1FU634090005Q") or []:
        q = "%s-Q%d" % (d[:4], (int(d[5:7]) + 2) // 3)
        if "1974" <= q < "2011":
            out.append([q, r2(v * 1e6), None, None, None, r2(lev.get(d[:7])), "flow", True])
    by = defaultdict(list)
    for r in monthly:
        if r[0] >= "2011-01" and r[14] == "flow":
            by["%s-Q%d" % (r[0][:4], (int(r[0][5:7]) + 2) // 3)].append(r)
    for q in sorted(by):
        v = by[q]
        out.append([q] + [round(sum(r[c] for r in v), 2) for c in (1, 2, 3, 4)] + [v[-1][7], "flow", len(v) == 3])
    return out


def yearly_line(monthly, fred, ici):
    """[year, all, assets at the end, new money, interest left in, months counted]: all = the Fed's transactions until 2010, then the filings;
    new money and interest are the industry's own yearly figures since 1984"""
    lev = {d[:4]: v * 1e6 for d, v in fred.get("MMMFFAQ027S") or [] if d[5:7] == "10"}
    by = {d[:4]: (v * 1e6, 12) for d, v in fred.get("BOGZ1FU634090005A") or [] if "1974" <= d[:4] < "2011"}
    acc = defaultdict(list)
    for r in monthly:
        if r[0] >= "2011-01" and r[14] == "flow":
            acc[r[0][:4]].append(r)
    for y, v in acc.items():
        by[y] = (sum(r[1] for r in v) * B, len(v))
        lev[y] = v[-1][7] * B
    new, left = (ici or {}).get("new") or {}, (ici or {}).get("left") or {}
    rel = (ici or {}).get("release")
    out = []
    for y in sorted(by):
        n, i = (new.get(y) or {}).get("flow"), (left.get(y) or {}).get("reinvested")
        part = None
        if n is None and rel and rel["m"][:4] == y:
            n, part = rel["all"]["ytd"], int(rel["m"][5:7])
        out.append([y, r2(by[y][0]), r2(lev.get(y)), r2(n), r2(i), by[y][1], part])
    return out


# ---------------------------------------------------------------- what he reads first
def closes(spx, days):
    """the S&P 500's last close on or before each day"""
    d, c, out, i = spx["d"], spx["c"], {}, -1
    for x in sorted(set(days)):
        while i + 1 < len(d) and d[i + 1] <= x:
            i += 1
        out[x] = c[i] if i >= 0 else None
    return out


def last_day(m):
    return (date(int(m[:4]), int(m[5:7]), 28) + timedelta(days=4)).replace(day=1).__sub__(timedelta(days=1)).isoformat()


def board(weekly, monthly, ici, fred, spx):
    """the table: the S&P 500 first, then all funds, then the kinds, the largest first"""
    W = {w["d"]: w for w in ici}
    wd = sorted(W)
    last = wd[-1] if wd else None

    def back(n):
        """the industry's week n weeks ago, when it is kept"""
        want = (date.fromisoformat(last) - timedelta(days=7 * n)).isoformat()
        near = [d for d in wd if abs((date.fromisoformat(d) - date.fromisoformat(want)).days) <= 2]
        return near[-1] if near else None
    F = [r for r in monthly if r[14] == "flow"]
    m = F[-1][0] if F else None
    col = {"all": (1, 7, "total"), "government": (2, 8, "government"), "prime": (3, 9, "prime"), "tax_exempt": (4, 10, "tax_exempt")}
    ret = by_month(fred.get("RMFNS"), B)
    rows = []
    spans = {"w1": back(1), "w4": back(4), "w13": back(13)} if last else {}
    want = [x for x in list(spans.values()) + [last] if x] + [last_day(step(m, -k)) for k in (0, 1, 3, 12)] if m and last else []
    px = closes(spx, want + ([(date.fromisoformat(last) - timedelta(days=364)).isoformat()] if last else [])) if spx else {}

    def pc(a, b):
        return round(100 * (px[b] / px[a] - 1), 2) if px.get(a) and px.get(b) else None
    if px and m and last:
        rows.append({"id": "spx", "name": "S&P 500", "unit": "%", **{k: pc(d, last) if d else None for k, d in spans.items()}, "m1": pc(last_day(step(m, -1)), last_day(m)), "m3": pc(last_day(step(m, -3)), last_day(m)), "m12": pc(last_day(step(m, -12)), last_day(m)), "level": px[last], "year": pc((date.fromisoformat(last) - timedelta(days=364)).isoformat(), last)})
    for k, name in (("all", "All money market funds"), ("government", "Government funds"), ("prime", "Prime funds"), ("tax_exempt", "Tax-exempt funds"), ("retail", "Retail funds"), ("institutional", "Institutional funds")):
        i = col.get(k, (None, None, k))
        row = {"id": k, "name": name, "unit": "$B"}
        for s, d in spans.items():
            a, b = (W[d].get(i[2]) if d else None), W[last].get(i[2])
            row[s] = r2(b - a) if a is not None and b is not None else None
        if i[0]:
            for s, n in (("m1", 1), ("m3", 3), ("m12", 12)):
                v = F[-n:]
                row[s] = round(sum(r[i[0]] for r in v), 2) if len(v) == n and v[0][0] == step(m, 1 - n) else None
            old = next((r for r in F if r[0] == step(m, -12)), None)
            row["year"] = round(100 * (F[-1][i[1]] / old[i[1]] - 1), 1) if old and old[i[1]] else None
        elif k == "retail" and m in ret:                               # the Federal Reserve still counts retail funds by month
            for s, n in (("m1", 1), ("m3", 3), ("m12", 12)):
                row[s] = r2(ret[m] - ret[step(m, -n)]) if step(m, -n) in ret else None
            row["year"] = round(100 * (ret[m] / ret[step(m, -12)] - 1), 1) if step(m, -12) in ret else None
            row["fed"] = True
        else:
            y = back(52)
            row["m1"] = row["m3"] = row["m12"] = None
            row["year"] = round(100 * (W[last][i[2]] / W[y][i[2]] - 1), 1) if y and W[y].get(i[2]) else None
        row["level"] = r2(W[last].get(i[2])) if last else None
        rows.append(row)
    return {"week": last, "month": m, "from": spans, "rows": rows}


def rank(vals, x):
    v = [a for a in vals if a is not None]
    return round(100 * sum(a < x for a in v) / len(v)) if v and x is not None else None


def reading(weekly, monthly, brd):
    """how unusual the newest week and month are, in shares of assets so that 1996 and today compare"""
    out = {}
    M = {r[0]: r for r in monthly if r[1] is not None and r[7]}

    def base(d):
        return next((M[m][7] for m in (step(d[:7], -j) for j in (1, 2, 3)) if m in M), None)
    aw = [(r[0], 100 * r[1] / base(r[0])) for r in weekly if r[0] >= TESTED_FROM and r[1] is not None and base(r[0])]
    if aw:
        v = [x for _, x in aw]
        out["week"] = {"d": aw[-1][0], "pct": round(v[-1], 2), "rank": rank(v, v[-1]), "n": len(v)}
        run, sign = 0, None
        for r in reversed(weekly):
            s = None if r[1] is None else r[1] > 0
            if s is None or (sign is not None and s != sign):
                break
            sign, run = s, run + 1
        out["run"] = {"in": sign, "weeks": run}
    am = [(m, 100 * r[1] / M[step(m, -1)][7]) for m, r in M.items() if m >= TESTED_FROM and step(m, -1) in M and M[step(m, -1)][7]]
    if am:
        v = [x for _, x in am]
        out["month"] = {"m": am[-1][0], "pct": round(v[-1], 2), "rank": rank(v, v[-1]), "n": len(v)}
    return out


def spikes(monthly, spx, n=6):
    """the months with the most money in and the most out since 1996, as a share of assets, with the S&P 500 that month and after"""
    M = {r[0]: r for r in monthly if r[1] is not None}
    end, first = {}, {}
    for d, c in zip(spx["d"], spx["c"]):
        end[d[:7]] = c
        first.setdefault(d[:7], c)
    out = []
    for m, r in M.items():
        a = M.get(step(m, -1))
        if m >= TESTED_FROM and a and a[7] and m in end and step(m, -1) in end:
            ch = lambda x, y: round(100 * (end[y] / end[x] - 1), 1) if x in end and y in end and y <= max(end) else None  # noqa: E731
            whole = spx["d"][-1] >= last_day(step(m, 12))[:8] + "25" if m[:4] >= str(int(spx["d"][-1][:4]) - 1) else True
            out.append({"m": m, "flow": r[1], "pct": round(100 * r[1] / a[7], 1), "measure": r[14], "spx": ch(step(m, -1), m), "after": ch(m, step(m, 12)) if whole else None})
    out.sort(key=lambda x: x["pct"])
    return {"in": out[::-1][:n], "out": out[:n]}


# ---------------------------------------------------------------- does it say anything about stocks?
def corr(a, b):
    ma, mb = statistics.fmean(a), statistics.fmean(b)
    sa, sb = sum((x - ma) ** 2 for x in a), sum((y - mb) ** 2 for y in b)
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (sa * sb) ** .5 if sa and sb else 0.0


def test(monthly, spx):
    """Money in over three months and over a year, as a share of assets, cut in three equal groups inside each period; what the S&P 500
    did over the next twelve months and how often it fell 10% from there. The reading is used one month after its month ends, when
    the filings are out. "luck" is how often the same series, slid along in time, lines up with stocks at least as well."""
    M = {r[0]: r for r in monthly if r[1] is not None}
    end, low = {}, {}
    for d, c in zip(spx["d"], spx["c"]):
        end[d[:7]] = c
        low[d[:7]] = min(low.get(d[:7], c), c)
    whole = max(end) if spx["d"][-1] >= last_day(spx["d"][-1][:7])[:8] + "28" else step(max(end), -1)

    def sig(m, n):
        a = M.get(step(m, -n))
        v = [M.get(step(m, -j)) for j in range(n)]
        return 100 * sum(r[1] for r in v) / a[7] if a and a[7] and all(v) else None
    out = {"from": TESTED_FROM, "spans": []}
    newest = max(M)
    for n, name in ((3, "three months"), (12, "a year")):
        one = {"n": n, "name": name, "month": newest, "now": None, "periods": []}
        now = sig(newest, n)
        one["now"] = round(now, 1) if now is not None else None
        for a, z, label in ((TESTED_FROM, "2010-12", "1996 to 2010"), ("2011-01", "9999", "2011 to today")):
            s = []
            for m in sorted(M):
                b = step(m)
                if a <= m <= z and b in end and step(b, 12) <= whole:
                    x = sig(m, n)
                    if x is not None:
                        s.append((x, 100 * (end[step(b, 12)] / end[b] - 1), min(low[step(b, j)] for j in range(1, 13)) / end[b] - 1 <= -.10))
            if len(s) < 60:
                continue
            xs = sorted(x[0] for x in s)
            c1, c2 = xs[len(xs) // 3], xs[2 * len(xs) // 3]
            if c1 == c2 or c1 == xs[0]:
                continue                                              # a reading that hardly moves can't be cut in three
            groups = [[x for x in s if x[0] < c1], [x for x in s if c1 <= x[0] < c2], [x for x in s if x[0] >= c2]]
            sg, fl = [x[0] for x in s], [x[1] for x in s]
            c = corr(sg, fl)
            slides = range(12, len(s) - 12)
            one["periods"].append({"label": label, "months": len(s), "cuts": [round(c1, 1), round(c2, 1)], "corr": round(c, 2), "luck": round(sum(abs(corr(sg[k:] + sg[:k], fl)) >= abs(c) for k in slides) / len(slides), 2),
                                   "groups": [{"n": len(g), "after": round(statistics.fmean(x[1] for x in g), 1), "fall": round(100 * sum(x[2] for x in g) / len(g))} for g in groups],
                                   "today": None if now is None else 0 if now < c1 else 1 if now < c2 else 2})
        out["spans"].append(one)
    p = [q for o in out["spans"] for q in [o["periods"]] if len(q) == 2]
    ways = [[1 if x["groups"][2]["after"] > x["groups"][0]["after"] else -1 for x in q] for q in p]
    out["holds"] = bool(ways) and all(w[0] == w[1] for w in ways) and all(x["luck"] <= .05 for q in p for x in q)
    return out


def against_fed(filed, fred):
    """the filings' quarters beside the Federal Reserve's own transactions: how close two separate counts are"""
    a, b, gap = [], [], []
    for d, v in fred.get("BOGZ1FU634090005Q") or []:
        ms = [step(d[:7], j) for j in range(3)]
        if d >= "2011" and all(m in filed for m in ms):
            a.append(sum(filed[m]["all"] for m in ms) / B)
            b.append(v / 1e3)
            gap.append(abs(a[-1] - b[-1]))
    return {"quarters": len(a), "corr": round(corr(a, b), 3), "gap": round(statistics.fmean(gap), 1)} if len(a) > 8 else None
