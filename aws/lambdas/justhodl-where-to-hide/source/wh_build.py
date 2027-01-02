"""wh_build - today's hiding places from the monthly record and the days since (pure: no input, no output)."""

import wh_assets as A
import wh_core as C
import wh_kinds as K

r = C.r
NEED, MUST = 5, ("2020-02", "2022-01")                          # a name is ranked once it lived through five crises, Covid and 2022 among them
PINNED, QUIET = 8.0, 0.5                                        # a stock moving under 8% a year, or half as much as the S&P 500, waits for a takeover: it hides nothing
SINCE_ASSETS, SINCE_NAMES = "1987-01-01", "1998-01-01"
TOP_STOCKS, TOP_KIND = 60, 12


# ---------------------------------------------------------------- the names, carried on from the monthly record
def carry_on(pack, files, acts):
    """`files` = [(day, {ticker: bar} of stocks, the same of funds)] later than the record: closes added, later splits and payouts put in"""
    files = [f for f in sorted(files, key=lambda f: f[0]) if f[0] > pack["as_of"]]
    days = pack["days"] + [f[0] for f in files]
    todo = C.mends(acts, pack["as_of"])
    for t, n in pack["names"].items():
        px = [None] * (len(pack["days"]) - len(n["px"])) + n["px"]
        w = 1 if n["k"] == "stock" else 2
        for f in files:
            b = f[w].get(t)
            px.append((b[5] or b[3]) if b and b[3] else None)
        for k, m in C.fixes(days, px, todo[t]) if t in todo else []:
            px = [p * m if p else p for p in px[:k]] + px[k:]
        n["px"] = px
    return days


def cells(pack, days, cs, n):
    """one name's [fall, dip] for every crisis of `cs`: the record's own, worked out again only where the crisis is newer or still open"""
    have = {c["id"]: (c, x) for c, x in zip(pack["crises"], n["cr"])}
    out = []
    for c in cs:
        old = have.get(c["id"])
        if old and old[0]["low"] == c["low"]:
            out.append(old[1])
        elif days[0] <= c["d"]:
            out.append(C.table(days, n["px"], [c])[0])
        else:
            out.append(old[1] if old else None)
    return out


def marks(cr, spx, swing, spx_swing):
    """how a name took the crises it lived through, 100 = just like the S&P 500, lower hides better:
    pain   all its dips together against the S&P 500's in the same crises: 40 = it dipped 40 cents for every dollar of the S&P 500's dips
    worst  its deepest dip against the S&P 500's deepest
    calm   its swings of the last year against the S&P 500's
    score  the mean of the three"""
    p = [(x[1], s[1], x[0], s[0]) for x, s in zip(cr, spx) if x and s and s[1]]
    if not p or swing is None or not spx_swing:
        return None
    pain, worst, calm = 100 * sum(a for a, *_ in p) / sum(b for _, b, *_ in p), 100 * min(a for a, *_ in p) / min(b for _, b, *_ in p), 100 * swing / spx_swing
    return {"score": r((pain + worst + calm) / 3), "pain": r(pain), "worst": r(worst), "calm": r(calm), "lived": len(p), "deep": r(min(a for a, *_ in p)), "rose": sum(1 for *_, f, _ in p if f > 0), "held": sum(1 for *_, f, _ in p if f >= 0), "less": sum(1 for *_, f, g in p if f > g)}


def ago(vols, last):
    """the yearly swing as it stood a year earlier, from the month ends of the record"""
    want = "%d%s" % (int(last[:4]) - 1, last[4:7])
    v = [x[1] for x in vols if x[0] <= want]
    return v[-1] if v else None


def names(pack, days, cs, spx_cr, spx_swing):
    """every living name as a row; ranked, too young, or set aside"""
    must = [k for k, c in enumerate(cs) if c["d"][:7] in MUST]
    rows, aside = [], {"pinned": [], "stopped": 0}
    for t, n in pack["names"].items():
        px = n["px"]
        if not any(px[-5:]) and t != "SPY":
            aside["stopped"] += 1
            continue
        cr, sw, quick = cells(pack, days, cs, n), C.swing(px), C.swing(px, 63)
        m = marks(cr, spx_cr, sw, spx_swing)
        if not m:
            continue
        if n["k"] == "stock" and quick is not None and (sw < min(PINNED, QUIET * spx_swing) or quick < PINNED and quick < QUIET * sw):
            aside["pinned"].append(t)
            continue
        old = m["lived"] >= NEED and all(cr[k] for k in must)
        rows.append(dict(m, t=t, k=n["k"], n=n["n"], kind=n.get("kind"), sector=n.get("sector"), cap=n.get("cap"), cr=cr, first=n["first"], ann=n["ann"], ann10=n["ann10"], spy_ann=n["spy_ann"], deepest=n["deep"], cor=n["cor"],
                         swing=r(sw), quick=r(quick), was=ago(n["vols"], days[-1]), y1=r(C.change(px, C.YEAR)), under=r(C.under(px)), ranked=old))
    rows.sort(key=lambda x: (x["score"], x["t"]))
    return rows, aside


# ---------------------------------------------------------------- the asset classes
def yearly_returns(rows):
    """{year: percent} from each year's last close; the running year counts from the last one's end"""
    last = {}
    for d, v in rows:
        last[d[:4]] = v
    ys = sorted(last)
    return {b: r(100 * (last[b] / last[a] - 1)) for a, b in zip(ys, ys[1:]) if int(b) == int(a) + 1}


def assets(read, cs, days, index):
    """rows of the asset classes, the S&P 500 first and then the best hiders; `days` is the S&P 500's own calendar"""
    out, spx, spx_sw, years = [], None, None, {}
    for a in A.ASSETS:
        b = A.build(a, read)
        if not b["rows"]:
            out.append({"id": a[0], "n": a[1], "group": a[2], "buy": a[3], "note": a[5], "gone": True, "missing": b["missing"]})
            continue
        px = C.on(days, b["rows"])
        while px and px[-1] is None:                              # a source a few days behind shows its own last day
            px = px[:-1]
        cr = C.table(days, px, cs)
        cut = days[:len(px)]
        sw, before = C.swing(px), C.swing(px[:-C.YEAR])
        row = {"id": a[0], "n": a[1], "group": a[2], "buy": a[3], "note": a[5], "cr": cr, "from": b["from"], "parts": b["parts"], "missing": b["missing"], "swing": r(sw), "was": r(before), "quick": r(C.swing(px, 63)), "last": cut[-1],
               "y1": r(C.change(px, C.YEAR)), "under": r(C.under(px)), "ann": r(C.yearly(cut, px, "1997-12-31")), "ann10": r(C.yearly(cut, px, "%d%s" % (int(cut[-1][:4]) - 10, cut[-1][4:]))), "deepest": [C.r(x) if isinstance(x, float) else x for x in C.deepest(cut, px)]}
        row["years"] = yearly_returns([(d, v) for d, v in zip(cut, px) if v])
        row["roll"] = rolling(cut, px)
        if a[0] == "SP500":
            spx, spx_sw = row, sw
            years = row["years"]
        row.update(marks(cr, spx["cr"], sw, spx_sw) or {})
        full = [y for y in row["years"] if y in years and y < cut[-1][:4] and y >= "1998"]
        good, bad = [y for y in full if years[y] >= 10], [y for y in full if years[y] < 0]
        row["good"], row["bad"] = r(C.mean([row["years"][y] for y in good])), r(C.mean([row["years"][y] for y in bad]))
        row["n_good"], row["n_bad"] = len(good), len(bad)
        out.append(row)
    rest = sorted([x for x in out[1:] if not x.get("gone")], key=lambda x: (x["score"] if x.get("score") is not None else 999))
    return [out[0]] + rest + [x for x in out[1:] if x.get("gone")]


def rolling(days, px):
    """[[month, yearly swing]] at every quarter's end, for the picture of how calm a thing has been"""
    out = []
    for k in range(C.YEAR, len(px)):
        if k == len(px) - 1 or days[k][:7] != days[k + 1][:7] and int(days[k][5:7]) % 3 == 0:
            v = C.swing(px[:k + 1][-C.YEAR - 1:])
            if v is not None:
                out.append([days[k][:7], r(v)])
    return out


# ---------------------------------------------------------------- the page's document
KEEP = ("t", "n", "kind", "sector", "cap", "score", "pain", "worst", "calm", "lived", "deep", "rose", "less", "cr", "first", "ann", "ann10", "spy_ann", "swing", "quick", "was", "y1", "under", "cor")
COLS = ("t", "k", "n", "kind", "sector", "cap", "score", "pain", "worst", "calm", "lived", "deep", "rose", "less", "first", "ann", "ann10", "swing", "quick", "was", "y1", "under", "cor", "ranked", "cr")


def slim(x):
    return {k: x[k] for k in KEEP if x.get(k) is not None}


def own_lines(pack, days, read):
    """the reader with every fund's closes from the names' own bank where they are held: the outside dividend-adjusted closes count the payouts
    before a split twice (XLU, split in December 2025, looked 3 points a year better than it was)"""
    long = pack.get("long") or {}

    def one(source, code):
        rows = read(source, code)
        mine = long.get(code) if source in ("bank", "fmp") else None
        if not mine:
            return rows
        late = pack["names"].get(code)
        if late:
            mine = C.join(mine, [(d, v) for d, v in zip(days, late["px"]) if v])[0]
        return C.join(rows, [tuple(x) for x in mine])[0]
    return one


def document(pack, files, acts, index, read, version, built):
    """(data/where-to-hide.json, data/where-to-hide/all.json)"""
    days = carry_on(pack, files, acts)
    idx = [(d, v) for d, v in index if v and d <= days[-1]]                  # a bank that already holds today's running price waits for its close
    every = C.crises(idx, SINCE_ASSETS)
    cs = [c for c in every if c["d"] >= SINCE_NAMES]
    cal = [d for d, _ in idx if d >= "1986-01-01"]
    spy = pack["names"]["SPY"]
    spx_cr, spx_swing = cells(pack, days, cs, spy), C.swing(spy["px"])
    rows, aside = names(pack, days, cs, spx_cr, spx_swing)
    first = next(x for x in rows if x["t"] == "SPY")
    rows = [x for x in rows if x["t"] != "SPY"]
    st, fu = [x for x in rows if x["k"] == "stock"], [x for x in rows if x["k"] == "fund"]
    good_s, good_f = [x for x in st if x["ranked"]], [x for x in fu if x["ranked"]]
    kinds = []
    for k, name in K.KINDS:
        v = [x for x in good_f if x["kind"] == k]
        if v:
            kinds.append({"k": k, "n": name, "count": len(v), "med": {q: r(C.median([x[q] for x in v])) for q in ("score", "pain", "worst", "swing", "ann10")}, "rows": [slim(x) for x in v[:TOP_KIND]]})
    kinds.sort(key=lambda x: x["rows"][0]["score"])
    young = [x for x in fu if not x["ranked"] and x["kind"] not in ("cash", "tshort")][:15]
    sectors = {}
    for x in good_s:
        sectors.setdefault(x["sector"] or "Other", []).append(x)
    sec = sorted(({"n": s, "count": len(v), "top": len([1 for x in v if x["score"] < 100]), "med": {q: r(C.median([x[q] for x in v])) for q in ("score", "pain", "worst", "swing", "ann10")}, "best": v[0]["t"]} for s, v in sectors.items() if len(v) >= 5), key=lambda z: z["med"]["score"])
    hide = good_s[:200] + [x for x in good_f if x["kind"] in K.STOCK_KINDS and x["kind"] not in ("guard", "income")][:200]
    restless = sorted([x for x in hide if x["score"] <= 90 and x["swing"] >= 3 and x["quick"] and x["quick"] > 1.25 * x["swing"]], key=lambda x: -x["quick"] / x["swing"])[:12]
    calmer = sorted([x for x in good_s if x["was"] and x["score"] < 100 and x["swing"] < x["was"] * .8], key=lambda x: x["swing"] / x["was"])[:12]
    doc = {"engine": "justhodl-where-to-hide", "version": version, "as_of": days[-1], "built": built, "record_as_of": pack["as_of"], "crises": every, "names_from": len(every) - len(cs), "need": NEED,
           "assets": assets(own_lines(pack, days, read), every, cal, idx), "sp500": slim(first), "stocks": [slim(x) for x in good_s[:TOP_STOCKS]], "kinds": kinds, "sectors": sec, "young": [slim(x) for x in young], "restless": [slim(x) for x in restless], "calmer": [slim(x) for x in calmer],
           "counts": {"stocks": len(st), "funds": len(fu), "stocks_ranked": len(good_s), "funds_ranked": len(good_f), "pinned": len(aside["pinned"]), "stopped": aside["stopped"], "stocks_calmer": len([1 for x in good_s if x["score"] < 100]), "new_days": len(days) - len(pack["days"])},
           "calm_now": {"stocks": r(C.median([x["quick"] for x in good_s])), "stocks_was": r(C.median([x["was"] for x in good_s])), "stocks_year": r(C.median([x["swing"] for x in good_s])), "best": r(C.median([x["quick"] for x in good_s[:max(1, len(good_s) // 5)]])), "sp500": first["quick"]}}
    every_name = {"as_of": days[-1], "crises": [c["id"] for c in cs], "cols": COLS, "rows": [[x.get(c) for c in COLS] for x in [first] + rows]}
    return doc, every_name


def remember(hist, doc):
    """one line a day of what was ranked first, so that the list can be judged later; a day is written once"""
    h = hist or {"from": doc["as_of"], "days": []}
    if not h["days"] or h["days"][-1]["d"] < doc["as_of"]:
        h["days"].append({"d": doc["as_of"], "assets": [x["id"] for x in doc["assets"][1:6]], "funds": [k["rows"][0]["t"] for k in doc["kinds"][:8]], "stocks": [x["t"] for x in doc["stocks"][:20]], "calm": doc["calm_now"]})
    return h
