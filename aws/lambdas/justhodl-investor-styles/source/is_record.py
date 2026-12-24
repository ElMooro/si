"""is_record - the public record of the styles: aggregates only, never a company's name. Pure, no I/O."""
import is_test as T

STATES = {"up_easing": "Market above its 200-day average, 10-year yield falling", "up_rising": "Market above its 200-day average, 10-year yield rising",
          "down_easing": "Market below its 200-day average, 10-year yield falling", "down_rising": "Market below its 200-day average, 10-year yield rising"}


def state(w, i):
    s, k = w.bench, w.bench.at(i)
    y = w.lines["y10"]
    if k is None or s.m200[k] != s.m200[k] or i < 126 or y[i - 126] != y[i - 126]:
        return None
    return ("up" if s.c[k] > s.m200[k] else "down") + ("_easing" if y[i] < y[i - 126] else "_rising")


def value_line(rets):
    out = [1.0]
    for x in rets:
        out.append(out[-1] * (1 + x))
    return out


def benches(w, i0):
    """daily value lines of the S&P 500 fund and of 60% S&P 500 with 40% seven-to-ten-year Treasuries, put back to 60/40 each day"""
    n = len(w.days)
    r = {t: [w.A[t].a[w.A[t].at(i)] / w.A[t].a[w.A[t].at(i - 1)] - 1 for i in range(i0 + 1, n)] for t in ("SPY", "IEF")}
    return value_line(r["SPY"]), value_line([0.6 * a + 0.4 * b for a, b in zip(r["SPY"], r["IEF"])])


def field(w):
    """{month number: the average company's return that month}: every member of the month before, one that left at its last price"""
    out = {}
    for m in range(1, len(w.months)):
        x = []
        for t in w.rows[m - 1]:
            s = w.S[t]
            a, b = s.at(w.months[m - 1]), s.at(min(w.months[m], s.last))
            if a is not None and b is not None and s.a[a] > 0:
                x.append(s.a[b] / s.a[a] - 1)
        if len(x) > 500:
            out[m] = sum(x) / len(x)
    return out


def together(books, ends, i0):
    """an equal share of every style, put back to equal each month end: a daily value line"""
    n, turn = len(books[0].navs), {i - i0 for i in ends}
    out, base, anchor = [1.0], [b.navs[0] for b in books], 1.0
    for j in range(1, n):
        v = anchor * sum(b.navs[j] / x for b, x in zip(books, base)) / len(books)
        out.append(v)
        if j in turn:
            base, anchor = [b.navs[j] for b in books], v
    return out


def build(w, books, i0, tops, starts, version, now):
    lab = lambda m: w.days[w.months[m]][:7]  # noqa: E731
    sp, mix = benches(w, i0)
    msp, mmix = dict(T.monthly(sp, i0, w.months)), dict(T.monthly(mix, i0, w.months))
    avg = field(w)
    st = {lab(m): state(w, w.months[m - 1]) for m in msp}
    spf, a, z = T.worst(sp)
    crises = []
    for e in tops:
        i, j = (next((k for k, d in enumerate(w.days) if d >= e[x]), None) for x in ("d", "low"))
        if i is not None and j is not None and i >= i0 and j > i:
            crises.append({"name": e["name"], "from": e["d"], "to": e["low"], "i": i - i0, "j": j - i0})
    span = lambda navs: [T.rd(navs[c["j"]] / navs[c["i"]] - 1) for c in crises]  # noqa: E731

    def one(navs):
        mo = T.monthly(navs, i0, w.months)
        rows = [(lab(m), r, msp[m], mmix[m], w.lines["bill"][w.months[m]] / 12) for m, r in mo]
        whole, early, late = T.part(rows, "0", "9"), T.part(rows, "0", "2010-12"), T.part(rows, T.SPLIT, "9")
        f, x, y = T.worst(navs)
        years = {}
        for m, r in mo:
            years[lab(m)[:4]] = years.get(lab(m)[:4], 1.0) * (1 + r)
        yr = [None if k < 12 else T.rd(_chain([r for _, r in mo[k - 12:k]])) for k in range(1, len(mo) + 1)]
        return {"whole": whole, "early": early, "late": late, "fall": T.rd(f), "fall_from": w.days[i0 + x], "fall_to": w.days[i0 + y], "crises": span(navs),
                "years": {k: T.rd(v - 1) for k, v in sorted(years.items())}, "line": [round(v, 4) for v in value_line([r for _, r in mo])], "yoy": yr}, rows, mo
    out, rets = {}, {}
    for b in books:
        d, rows, mo = one(b.navs)
        d["verdict"] = T.verdict(d["whole"], d["early"], d["late"], d["fall"], spf)
        d["trades"] = T.trades(b, w.days)
        d["states"] = T.by_state(rows, st)
        cut = [T.by_state([r for r in rows if lo <= r[0] <= hi], st) for lo, hi in (("0", "2010-12"), (T.SPLIT, "9"))]
        d["suits"] = [s for s, x in d["states"].items() if (x["t"] or 0) >= 2 and all((c.get(s) or {}).get("months", 0) >= 12 and c[s]["style"] > c[s]["sp"] for c in cut)]
        d["starts"] = starts.get(b.id)
        rets[b.id] = [r for _, r in mo]
        out[b.id] = d
    all_navs = together(books, w.months, i0)
    tog, rows, mo = one(all_navs)
    tog["verdict"] = T.verdict(tog["whole"], tog["early"], tog["late"], tog["fall"], spf)
    ids = list(rets)
    bsp, bmix = one(sp)[0], one(mix)[0]
    field_line = [avg.get(m) for m, _ in mo]
    fl = value_line([x or 0.0 for x in field_line])
    return {"engine": "justhodl-investor-styles", "version": version, "generated_at": now, "from": w.days[i0], "to": w.days[-1], "months": [lab(m) for m, _ in mo], "first_month": w.days[i0][:7], "styles": out, "together": tog, "starts_sp": starts.get("sp"),
            "bench": {"sp": bsp, "mix": bmix, "field": {"ann": T.rd(T.ann([x for x in field_line if x is not None])), "late": T.rd(T.ann([x for (m, _), x in zip(mo, field_line) if x is not None and lab(m) >= T.SPLIT])), "line": [round(v, 4) for v in fl]}},
            "crises": [{k: c[k] for k in ("name", "from", "to")} for c in crises], "state_names": STATES, "state_now": state(w, len(w.days) - 1),
            "state_months": {s: sum(1 for x in st.values() if x == s) for s in STATES}, "alike": {a: {b: T.rd(T.corr(rets[a], rets[b]), 2) for b in ids} for a in ids},
            "test": {"companies_ever": len(w.S), "companies_a_month": 1500, "days": len(w.days) - i0, "dead": sum(1 for s in w.S.values() if s.last < len(w.days) - 5)}}


def _chain(x):
    g = 1.0
    for r in x:
        g *= 1 + r
    return g - 1
