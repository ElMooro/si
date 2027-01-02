"""Pure logic for justhodl-crisis-plumbing-visuals (no network, no AWS). Tested by tests/run_tests.py.

Turns the Crisis Plumbing Research packet plus long histories (the site's warehouse since 1996, the packet's own
verified history shards for the newest days) into month-by-month series, year-over-year changes, a stress rank for
every measure that has a clear stress direction, a heat map since 1996 and a plain-words read of where things stand.
Nothing is carried forward or filled in: a month with no observation stays empty."""
from statistics import median

START = "1996-01"
MIN_MONTHS = 60          # a measure needs five years of months before it is ranked
BANDS = [(97.0, "high"), (90.0, "elevated"), (75.0, "watch"), (50.0, "normal"), (-1.0, "calm")]
BAND_WORDS = {"high": "High", "elevated": "Elevated", "watch": "Watch", "normal": "Normal", "calm": "Calm"}

# id -> (short name, group, stress direction (+1 higher = more stress, -1 lower = more stress, 0 context only),
#        stress quantity ("level" or "yoy_pct"), year-over-year kind for charts ("diff" or "pct"), unit shown)
MEASURES = {
    "STLFSI4": ("St. Louis Fed stress index", "official_conditions", 1, "level", "diff", "index"),
    "KCFSI": ("Kansas City Fed stress index", "official_conditions", 1, "level", "diff", "index"),
    "NFCI": ("Chicago Fed financial conditions", "official_conditions", 1, "level", "diff", "index"),
    "ANFCI": ("Chicago Fed conditions, adjusted", "official_conditions", 1, "level", "diff", "index"),
    "NFCICREDIT": ("Chicago Fed credit part", "official_conditions", 1, "level", "diff", "index"),
    "NFCILEVERAGE": ("Chicago Fed leverage part", "official_conditions", 1, "level", "diff", "index"),
    "NFCINONFINLEVERAGE": ("Chicago Fed nonfinancial leverage", "official_conditions", 1, "level", "diff", "index"),
    "NFCIRISK": ("Chicago Fed risk part", "official_conditions", 1, "level", "diff", "index"),
    "ofr_fsi:ofr_fsi": ("OFR financial stress index", "ofr_publisher", 1, "level", "diff", "index"),
    "ofr_fsi:credit": ("OFR stress: credit", "ofr_publisher", 1, "level", "diff", "index"),
    "ofr_fsi:equity_valuation": ("OFR stress: stock prices", "ofr_publisher", 1, "level", "diff", "index"),
    "ofr_fsi:safe_assets": ("OFR stress: safe assets", "ofr_publisher", 1, "level", "diff", "index"),
    "ofr_fsi:funding": ("OFR stress: funding", "ofr_publisher", 1, "level", "diff", "index"),
    "ofr_fsi:volatility": ("OFR stress: volatility", "ofr_publisher", 1, "level", "diff", "index"),
    "ofr_fsi:united_states": ("OFR stress: United States", "ofr_publisher", 1, "level", "diff", "index"),
    "ofr_fsi:other_advanced_economies": ("OFR stress: other rich countries", "ofr_publisher", 1, "level", "diff", "index"),
    "ofr_fsi:emerging_markets": ("OFR stress: emerging markets", "ofr_publisher", 1, "level", "diff", "index"),
    "BAMLH0A0HYM2": ("High-yield spread", "credit", 1, "level", "diff", "%"),
    "BAMLH0A3HYC": ("CCC-and-lower spread", "credit", 1, "level", "diff", "%"),
    "BAMLH0A2HYB": ("Single-B spread", "credit", 1, "level", "diff", "%"),
    "BAMLH0A1HYBB": ("BB spread", "credit", 1, "level", "diff", "%"),
    "BAMLC0A4CBBB": ("BBB spread", "credit", 1, "level", "diff", "%"),
    "BAMLC0A0CM": ("Investment-grade spread", "credit", 1, "level", "diff", "%"),
    "BAMLEMCBPIOAS": ("Emerging-market company spread", "credit", 1, "level", "diff", "%"),
    "BAMLEM4BRRBLCRPIOAS": ("Emerging-market junk spread", "credit", 1, "level", "diff", "%"),
    "DRTSCILM": ("Banks tightening business loans", "bank_credit", 1, "level", "diff", "net %"),
    "DRTSCLCC": ("Banks tightening credit cards", "bank_credit", 1, "level", "diff", "net %"),
    "BUSLOANS": ("Business loan growth", "bank_credit", -1, "yoy_pct", "pct", "$bn"),
    "TOTBKCR": ("Bank credit growth", "bank_credit", -1, "yoy_pct", "pct", "$bn"),
    "DPSACBW027SBOG": ("Bank deposit growth", "bank_credit", -1, "yoy_pct", "pct", "$bn"),
    "DPCREDIT": ("Discount window rate", "bank_credit", 0, "level", "diff", "%"),
    "DTWEXBGS": ("Broad dollar index", "foreign_exchange", 1, "level", "pct", "index"),
    "DTWEXAFEGS": ("Dollar vs rich countries", "foreign_exchange", 1, "level", "pct", "index"),
    "DTWEXEMEGS": ("Dollar vs emerging markets", "foreign_exchange", 1, "level", "pct", "index"),
    "DEXJPUS": ("Yen per dollar", "foreign_exchange", 0, "level", "pct", "yen"),
    "DEXUSEU": ("Dollars per euro", "foreign_exchange", 0, "level", "pct", "$"),
    "DEXCHUS": ("Yuan per dollar", "foreign_exchange", 0, "level", "pct", "yuan"),
    "DEXKOUS": ("Won per dollar", "foreign_exchange", 0, "level", "pct", "won"),
    "DEXBZUS": ("Reais per dollar", "foreign_exchange", 0, "level", "pct", "reais"),
    "SOFR": ("SOFR", "funding_rates", 0, "level", "diff", "%"),
    "IORB": ("Interest on reserves", "funding_rates", 0, "level", "diff", "%"),
    "OBFR": ("Overnight bank funding rate", "funding_rates", 0, "level", "diff", "%"),
    "DGS3MO": ("3-month Treasury yield", "funding_rates", 0, "level", "diff", "%"),
    "DTB3": ("3-month bill rate", "funding_rates", 0, "level", "diff", "%"),
    "IR3TIB01JPM156N": ("Japan 3-month rate", "funding_rates", 0, "level", "diff", "%"),
    "ECBESTRVOLWGTTRMDMNRT": ("Euro overnight rate (euro STR)", "funding_rates", 0, "level", "diff", "%"),
    "RRPONTSYD": ("Fed reverse repo", "liquidity_stocks", 0, "level", "pct", "$bn"),
    "WTREGEN": ("Treasury cash at the Fed", "liquidity_stocks", 0, "level", "pct", "$mn"),
    "T10Y2Y": ("10y minus 2y Treasury", "yield_curves", -1, "level", "diff", "%"),
    "T10Y3M": ("10y minus 3-month Treasury", "yield_curves", -1, "level", "diff", "%"),
    "DGS10": ("10-year Treasury yield", "yield_curves", 0, "level", "diff", "%"),
    "DFII10": ("10-year real yield", "yield_curves", 0, "level", "diff", "%"),
    "T10YIE": ("10-year inflation expectation", "yield_curves", 0, "level", "diff", "%"),
    "ICSA": ("Initial jobless claims", "real_activity", 1, "level", "pct", "claims"),
    "CCSA": ("Continuing jobless claims", "real_activity", 1, "level", "pct", "claims"),
    "SAHMREALTIME": ("Sahm rule gap", "real_activity", 1, "level", "diff", "pts"),
    "RECPROUSM156N": ("Recession odds (smoothed)", "real_activity", 1, "level", "diff", "%"),
    "PERMIT": ("Building permit growth", "real_activity", -1, "yoy_pct", "pct", "k"),
}
# The exact-date spreads the page's cards show, computed the packet's way: 100 * (left - right), same calendar day.
SPREADS = [
    ("hy_ig", "High-yield minus investment-grade spread", "BAMLH0A0HYM2", "BAMLC0A0CM", 1, "credit"),
    ("ccc_bb", "CCC-and-lower minus BB spread", "BAMLH0A3HYC", "BAMLH0A1HYBB", 1, "credit"),
    ("sofr_iorb", "SOFR minus interest on reserves", "SOFR", "IORB", 1, "funding_rates"),
    ("obfr_iorb", "Bank funding rate minus interest on reserves", "OBFR", "IORB", 1, "funding_rates"),
    ("usd_eur_overnight", "SOFR minus euro overnight rate", "SOFR", "ECBESTRVOLWGTTRMDMNRT", 0, "funding_rates"),
    ("usd_three_month_eur_overnight", "US 3-month yield minus euro overnight rate", "DGS3MO", "ECBESTRVOLWGTTRMDMNRT", 0, "funding_rates"),
    ("usd_jpy_three_month", "US minus Japan 3-month rate (monthly)", "DGS3MO", "IR3TIB01JPM156N", 0, "funding_rates"),
]
GROUP_NAMES = {"official_conditions": "Official stress indexes", "ofr_publisher": "OFR stress index and parts",
               "credit": "Credit spreads", "bank_credit": "Bank credit", "foreign_exchange": "Dollar",
               "funding_rates": "Funding rates", "liquidity_stocks": "Liquidity", "yield_curves": "Yield curve",
               "real_activity": "Jobs and the economy"}
DISCONTINUED = {"DRTSCLM": "FRED no longer serves this series (it answers HTTP 400).",
                "OFRFSI": "FRED no longer serves this series; the OFR's own index is shown instead.",
                "WCBSL": "FRED no longer serves this series (it answers HTTP 400).",
                "USSLIND": "The Philadelphia Fed stopped this index in February 2020."}
WEEKLY_H10 = {"DEXBZUS", "DEXCHUS", "DEXJPUS", "DEXKOUS", "DEXUSEU", "DTWEXAFEGS", "DTWEXBGS", "DTWEXEMEGS"}


def clean(rows):
    """[[YYYY-MM-DD, float]] sorted, one value per day, finite numbers only."""
    out = {}
    for row in rows or []:
        try:
            d, v = str(row[0])[:10], float(row[1])
        except (TypeError, ValueError, IndexError):
            continue
        if len(d) == 10 and d[4] == "-" and v == v and abs(v) != float("inf"):
            out[d] = v
    return [[d, out[d]] for d in sorted(out)]


def merge(deep, fresh):
    """Union by date; the packet's own verified rows win on a date both carry."""
    out = {d: v for d, v in clean(deep)}
    out.update({d: v for d, v in clean(fresh)})
    return [[d, out[d]] for d in sorted(out)]


def monthly(rows, start=START):
    sums = {}
    for d, v in clean(rows):
        m = d[:7]
        if m < start:
            continue
        s = sums.setdefault(m, [0.0, 0])
        s[0] += v
        s[1] += 1
    return {m: s[0] / s[1] for m, s in sorted(sums.items())}


def shift(month, k):
    y, m = int(month[:4]), int(month[5:7]) + k
    while m <= 0:
        m += 12
        y -= 1
    while m > 12:
        m -= 12
        y += 1
    return "%04d-%02d" % (y, m)


def months_between(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = shift(m, 1)
    return out


def yoy(series, kind):
    """Change against the same month a year earlier: difference, or percent when kind is 'pct' (positive base only)."""
    out = {}
    for m, v in series.items():
        b = series.get(shift(m, -12))
        if b is None:
            continue
        if kind == "pct":
            if b > 0:
                out[m] = 100.0 * (v / b - 1.0)
        else:
            out[m] = v - b
    return out


def daily_spread(left, right):
    """Same-day differences in basis points; days missing either leg stay missing."""
    r = {d: v for d, v in clean(right)}
    return [[d, round(100.0 * (v - r[d]), 4)] for d, v in clean(left) if d in r]


def monthly_spread(left_m, right_m):
    return {m: 100.0 * (v - right_m[m]) for m, v in left_m.items() if m in right_m}


def rank_table(values):
    """Percentile of every value against the whole record: 100 * (below + half of equal) / count."""
    xs = sorted(values)
    n = len(xs)
    out = {}
    import bisect
    for v in set(values):
        lo = bisect.bisect_left(xs, v)
        hi = bisect.bisect_right(xs, v)
        out[v] = 100.0 * (lo + 0.5 * (hi - lo)) / n
    return out


def band(stress):
    if stress is None:
        return None
    for floor, name in BANDS:
        if stress >= floor:
            return name
    return "calm"


def r(x, places=4):
    return None if x is None else round(float(x), places)


def series_block(sid, name, group, direction, quantity, ykind, unit, rows, last_obs):
    """Everything the page draws for one measure."""
    lv = monthly(rows)
    q = yoy(lv, "pct") if quantity == "yoy_pct" else lv
    yy = yoy(lv, ykind)
    block = {"id": sid, "name": name, "group": group, "direction": direction, "unit": unit, "quantity": quantity,
             "first": next(iter(lv), None), "last_month": next(reversed(lv), None) if lv else None,
             "months": list(lv.keys()), "level": [r(v) for v in lv.values()],
             "yoy_kind": ykind, "yoy": [r(yy.get(m), 3) for m in lv],
             "latest": last_obs}
    if direction and len(q) >= MIN_MONTHS:
        ranks = rank_table(list(q.values()))
        stress = {m: (ranks[v] if direction > 0 else 100.0 - ranks[v]) for m, v in q.items()}
        block["stress"] = {m: round(s, 1) for m, s in stress.items()}
        block["record_months"] = len(q)
    elif direction:
        block["too_short"] = True
    return block


def now_stress(block):
    st = block.get("stress") or {}
    if not st:
        return None, None
    m = max(st)
    return m, st[m]


def build(packet, histories, gauges, rec_rows, generated_at, today):
    """packet: the crisis-plumbing document; histories: id -> [[date, value]] (already merged deep + fresh)."""
    rows = packet.get("measurements") or {}
    series = []
    for sid, (name, group, direction, quantity, ykind, unit) in MEASURES.items():
        h = histories.get(sid) or []
        if not h:
            continue
        row = rows.get(sid) or {}
        last = clean(h)[-1]
        series.append(series_block(sid, name, group, direction, quantity, ykind, unit, h,
                                   {"date": last[0], "value": r(last[1], 6), "packet_date": row.get("observation_date"),
                                    "weekly_publisher": sid in WEEKLY_H10}))
    spreads = []
    comps = packet.get("comparisons") or {}
    iorb_note = None
    for key, name, a, b, direction, group in SPREADS:
        left, right = histories.get(a) or [], histories.get(b) or []
        if b == "IORB" and histories.get("IOER"):
            right = merge(histories["IOER"], right)   # interest on excess reserves until IORB replaced it (2021-07-29)
            iorb_note = "Before July 29, 2021 the Fed paid interest on excess reserves (IOER); IORB replaced it."
        if key == "usd_jpy_three_month":
            mm = monthly_spread(monthly(left), monthly(right))
            daily = []
        else:
            daily = daily_spread(left, right)
            mm = monthly(daily)
        if not mm:
            continue
        c = comps.get(key) or {}
        yy = yoy(mm, "diff")
        last = daily[-1] if daily else [max(mm) + "-01", mm[max(mm)]]
        blk = {"id": key, "name": name, "group": group, "direction": direction, "unit": "bp", "quantity": "level",
               "legs": [a, b], "first": next(iter(mm)), "last_month": max(mm), "months": list(mm.keys()),
               "level": [r(v, 2) for v in mm.values()], "yoy_kind": "diff",
               "yoy": [r(yy.get(m), 2) for m in mm],
               "latest": {"date": last[0], "value": r(last[1], 2), "packet_value": c.get("value_decimal"),
                          "packet_date": c.get("observation_date")},
               "daily_tail": [[d, v] for d, v in daily[-520:]],
               "formula": "100 x (left - right), same day" if daily else "100 x (left - right), monthly averages"}
        if key in ("sofr_iorb", "obfr_iorb") and iorb_note:
            blk["note"] = iorb_note
        if key == "usd_jpy_three_month":
            blk["note"] = "Japan's rate is an OECD monthly figure, so this one is month by month."
        if direction and len(mm) >= MIN_MONTHS:
            ranks = rank_table(list(mm.values()))
            blk["stress"] = {m: round(ranks[v], 1) for m, v in mm.items()}
            blk["record_months"] = len(mm)
        spreads.append(blk)

    scored = [b for b in series + spreads if b.get("stress")]
    last_month = today[:7]
    axis = months_between(START, last_month)
    breadth = []
    for m in axis:
        vals = [b["stress"][m] for b in scored if m in b["stress"]]
        if len(vals) >= 10:
            breadth.append({"m": m, "n": len(vals), "hot": r(100.0 * sum(1 for v in vals if v >= 90) / len(vals), 1),
                            "median": r(median(vals), 1)})
        else:
            breadth.append({"m": m, "n": len(vals), "hot": None, "median": None})
    # today: each scored measure's latest ranked month
    now_rows = []
    for b in scored:
        m, s = now_stress(b)
        prev3 = b["stress"].get(shift(m, -3))
        prev12 = b["stress"].get(shift(m, -12))
        now_rows.append({"id": b["id"], "name": b["name"], "group": b["group"], "month": m, "stress": s,
                         "band": band(s), "three_months_ago": prev3, "a_year_ago": prev12,
                         "latest": b["latest"], "unit": b["unit"]})
    now_rows.sort(key=lambda x: -x["stress"])
    counts = {name: sum(1 for x in now_rows if x["band"] == name) for _, name in BANDS}
    hot_now = sum(1 for x in now_rows if x["stress"] >= 90)
    share = 100.0 * hot_now / len(now_rows) if now_rows else 0.0
    med = median([x["stress"] for x in now_rows]) if now_rows else None
    filled = [x for x in breadth if x["hot"] is not None]
    cur = filled[-1] if filled else None
    last_as_high = None
    if cur:
        for x in reversed(filled[:-1]):
            if x["hot"] >= cur["hot"] and x["m"] < shift(cur["m"], -2):
                last_as_high = x["m"]
                break
    if share >= 40:
        state, words = "widespread", "Stress is widespread"
    elif share >= 20:
        state, words = "building", "Stress is building in several places"
    elif share >= 10 or (med is not None and med >= 60):
        state, words = "pockets", "Mostly normal, with a few hot spots"
    else:
        state, words = "calm", "Calm"
    risers = sorted([x for x in now_rows if x["three_months_ago"] is not None],
                    key=lambda x: -(x["stress"] - x["three_months_ago"]))[:5]
    by_group = {}
    for x in now_rows:
        by_group.setdefault(x["group"], []).append(x["stress"])
    groups = sorted([{"group": g, "name": GROUP_NAMES.get(g, g), "median": r(median(v), 1), "n": len(v),
                      "hot": sum(1 for s in v if s >= 90)} for g, v in by_group.items()], key=lambda x: -x["median"])
    late = []
    for sid, row in rows.items():
        st = (row.get("quality") or {}).get("status")
        if sid in DISCONTINUED:
            late.append({"id": sid, "kind": "discontinued", "why": DISCONTINUED[sid], "last": row.get("observation_date")})
        elif st != "fresh":
            why = ("The Fed publishes these once a week (H.10, Mondays), so the newest day is a few days old."
                   if sid in WEEKLY_H10 else "OECD publishes this monthly, about three months late."
                   if sid == "IR3TIB01JPM156N" else "Older than its age rule at the last run.")
            late.append({"id": sid, "kind": "late", "why": why, "last": row.get("observation_date")})
    rec = []
    rm = monthly(rec_rows)
    run = None
    for m in sorted(rm):
        if rm[m] >= 0.5 and run is None:
            run = m
        if rm[m] < 0.5 and run is not None:
            rec.append([run, shift(m, -1)])
            run = None
    if run is not None:
        rec.append([run, max(rm)])
    g = gauges or {}
    head = g.get("headline") or {}
    return {
        "contract": "crisis-plumbing-visuals.v1", "engine": "justhodl-crisis-plumbing-visuals",
        "generated_at": generated_at, "packet_generated_at": packet.get("generated_at"),
        "calls_eligible": False, "execution_eligible": False, "forecast_eligible": False,
        "method": ("Each measure is averaged by month from 1996 on (from its first month when it starts later). A "
                   "measure's stress rank is where a month sits in its own record since 1996: 100 means the most "
                   "stressed month on record, 50 the middle. Higher spreads, stress indexes, jobless claims, a "
                   "stronger dollar and tighter lending count as more stress; a flatter or inverted yield curve and "
                   "slower bank credit, deposit and permit growth count as more stress. Rates and other levels with no "
                   "clear stress direction are charted but not ranked. Bands: below 50 calm, 50-75 normal, 75-90 "
                   "watch, 90-97 elevated, 97 and up high. No month is filled in or carried forward. This describes "
                   "where things stand; it is not a forecast."),
        "read": {"state": state, "words": words, "ranked": len(now_rows), "hot": hot_now, "share_hot": r(share, 1),
                 "median": r(med, 1), "counts": counts, "last_as_high": last_as_high,
                 "breadth_now": cur, "top": now_rows[:6], "easiest": now_rows[-4:][::-1], "risers": risers,
                 "groups": groups},
        "now": now_rows,
        "breadth": breadth,
        "axis": {"first": START, "last": last_month},
        "series": series,
        "spreads": spreads,
        "recessions": rec,
        "late": sorted(late, key=lambda x: (x["kind"] != "discontinued", x["id"])),
        "gauges": {"generated_at": g.get("generated_at"), "counts": head.get("counts"),
                   "above_normal": head.get("above_normal"), "n": g.get("n"), "page": "/plumbing.html"} if g else None,
        "group_names": GROUP_NAMES,
    }
