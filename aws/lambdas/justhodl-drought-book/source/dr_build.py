"""Pure building blocks of the drought book: weekly US Drought Monitor shares -> states, crop belts, tests. No network here."""
from __future__ import annotations

from datetime import date, timedelta

# the 48 states of the lower 48 (FIPS, letters, name); the Drought Monitor's CONUS line covers exactly these
STATES = [
    (1, "AL", "Alabama"), (4, "AZ", "Arizona"), (5, "AR", "Arkansas"), (6, "CA", "California"), (8, "CO", "Colorado"),
    (9, "CT", "Connecticut"), (10, "DE", "Delaware"), (12, "FL", "Florida"), (13, "GA", "Georgia"), (16, "ID", "Idaho"),
    (17, "IL", "Illinois"), (18, "IN", "Indiana"), (19, "IA", "Iowa"), (20, "KS", "Kansas"), (21, "KY", "Kentucky"),
    (22, "LA", "Louisiana"), (23, "ME", "Maine"), (24, "MD", "Maryland"), (25, "MA", "Massachusetts"), (26, "MI", "Michigan"),
    (27, "MN", "Minnesota"), (28, "MS", "Mississippi"), (29, "MO", "Missouri"), (30, "MT", "Montana"), (31, "NE", "Nebraska"),
    (32, "NV", "Nevada"), (33, "NH", "New Hampshire"), (34, "NJ", "New Jersey"), (35, "NM", "New Mexico"), (36, "NY", "New York"),
    (37, "NC", "North Carolina"), (38, "ND", "North Dakota"), (39, "OH", "Ohio"), (40, "OK", "Oklahoma"), (41, "OR", "Oregon"),
    (42, "PA", "Pennsylvania"), (44, "RI", "Rhode Island"), (45, "SC", "South Carolina"), (46, "SD", "South Dakota"),
    (47, "TN", "Tennessee"), (48, "TX", "Texas"), (49, "UT", "Utah"), (50, "VT", "Vermont"), (51, "VA", "Virginia"),
    (53, "WA", "Washington"), (54, "WV", "West Virginia"), (55, "WI", "Wisconsin"), (56, "WY", "Wyoming"),
]
NAME = {a: n for _, a, n in STATES}

# the ten biggest producing states of each (USDA NASS state rankings); each state counts the same in its belt
BELTS = {
    "corn": {"name": "Corn belt", "states": ["IA", "IL", "NE", "MN", "IN", "SD", "KS", "WI", "OH", "MO"], "price": "PMAIZMTUSDM", "unit": "$ a tonne"},
    "soybeans": {"name": "Soybean states", "states": ["IL", "IA", "MN", "IN", "NE", "OH", "MO", "SD", "ND", "AR"], "price": "PSOYBUSDM", "unit": "$ a tonne"},
    "wheat": {"name": "Wheat states", "states": ["KS", "ND", "MT", "WA", "OK", "SD", "ID", "CO", "NE", "MN"], "price": "PWHEAMTUSDM", "unit": "$ a tonne"},
    "cattle": {"name": "Cattle states", "states": ["TX", "NE", "KS", "CA", "OK", "MO", "IA", "SD", "WI", "CO"], "price": "PBEEFUSDM", "unit": "US cents a pound"},
}
SPLIT = "2013-01-01"          # rules looked at on 2000-2012, judged on 2013 onward
SEASON = (5, 6, 7, 8, 9)       # growing season months for the crop test
RISE = 15.0                    # points of a belt newly in drought over about two months


def rows_to_weeks(rows):
    """Drought Monitor rows (cumulative shares: d0 = D0 or worse ... d4 = D4) -> {YYYY-MM-DD: [d0, d1, d2, d3, d4]}"""
    out = {}
    for r in rows or []:
        try:
            d = str(r.get("mapDate") or r.get("MapDate"))[:10]
            v = [round(float(r[k]), 2) for k in ("d0", "d1", "d2", "d3", "d4")]
        except (TypeError, ValueError, KeyError):
            continue
        if len(d) == 10 and d[:2] == "20":
            out[d] = v
    return out


def merge(old, new):
    m = dict(old or {})
    m.update(new or {})
    return dict(sorted(m.items()))


def dsci(v):
    """Drought Severity and Coverage Index: the five cumulative shares added (0 none to 500 all exceptional)"""
    return round(sum(v), 1) if v else None


def pct_rank(vals, x):
    vals = [v for v in vals if v is not None]
    if not vals or x is None:
        return None
    return round(100.0 * sum(1 for v in vals if v < x) / len(vals), 0)


def back(weeks, day, n):
    """value n weeks before `day` (or the nearest earlier week)"""
    t = (date.fromisoformat(day) - timedelta(days=7 * n)).isoformat()
    ks = [k for k in weeks if k <= t]
    return weeks[ks[-1]] if ks else None


def streak(weeks, level=1):
    """weeks in a row the state has had any of its land in D1 or worse... counted as share >= 1%"""
    n = 0
    for k in sorted(weeks, reverse=True):
        if weeks[k][level] >= 1.0:
            n += 1
        else:
            break
    return n


def state_row(abbr, weeks):
    if not weeks:
        return None
    last = max(weeks)
    v = weeks[last]
    w4, w52 = back(weeks, last, 4), back(weeks, last, 52)
    hist = [x[1] for x in weeks.values()]
    return {"s": abbr, "n": NAME.get(abbr, abbr), "d0": v[0], "d1": v[1], "d2": v[2], "d3": v[3], "d4": v[4], "dsci": dsci(v),
            "c4": round(v[1] - w4[1], 1) if w4 else None, "c52": round(v[1] - w52[1], 1) if w52 else None,
            "dsci52": round(dsci(v) - dsci(w52), 1) if w52 else None, "pct": pct_rank(hist, v[1]), "streak": streak(weeks), "week": last}


def belt_series(states, abbrs):
    """weekly average share in D1 or worse over the belt's states; a week counts only when every state has it"""
    common = None
    for a in abbrs:
        ks = set((states.get(a) or {}).keys())
        common = ks if common is None else common & ks
    out = {}
    for k in sorted(common or []):
        out[k] = round(sum(states[a][k][1] for a in abbrs) / len(abbrs), 2)
    return out


def month_end(weekly):
    """{YYYY-MM: last weekly value of the month}"""
    out = {}
    for k in sorted(weekly):
        out[k[:7]] = weekly[k]
    return out


def add_months(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def crop_test(belt_monthly, prices):
    """When a belt's share in drought rose RISE points or more over two months in the growing season, what did the price do over
    the next three months, against every growing-season month? Split at SPLIT. Prices: {YYYY-MM: value}."""
    out = {}
    for name, lo, hi in (("early", "2000-01", SPLIT[:7]), ("late", SPLIT[:7], "2100-01")):
        sig, allm = [], []
        for m, v in belt_monthly.items():
            if not (lo <= m < hi) or int(m[5:7]) not in SEASON:
                continue
            p0, p3 = prices.get(m), prices.get(add_months(m, 3))
            if p0 is None or p3 is None or p0 <= 0:
                continue
            ret = (p3 / p0 - 1) * 100
            allm.append(ret)
            prev = belt_monthly.get(add_months(m, -2))
            if prev is not None and v - prev >= RISE:
                sig.append((m, ret))
        avg = lambda xs: round(sum(xs) / len(xs), 1) if xs else None  # noqa: E731
        out[name] = {"n": len(sig), "avg3m": avg([r for _, r in sig]), "up": round(100.0 * sum(1 for _, r in sig if r > 0) / len(sig)) if sig else None,
                     "all_n": len(allm), "all_avg3m": avg(allm), "all_up": round(100.0 * sum(1 for r in allm if r > 0) / len(allm)) if allm else None,
                     "months": [m for m, _ in sig][-12:]}
    e, l = out["early"], out["late"]
    held = all(x["n"] >= 3 and x["avg3m"] is not None and x["all_avg3m"] is not None and x["avg3m"] > x["all_avg3m"] + 2 and x["up"] > x["all_up"] for x in (e, l))
    out["verdict"] = "held up in both periods" if held else ("too few cases to judge" if min(e["n"], l["n"]) < 3 else "no edge")
    return out


def years(national, belts):
    by = {}
    for k, v in national.items():
        by.setdefault(k[:4], []).append((k, v))
    out = []
    for y in sorted(by):
        ws = by[y]
        d1 = [v[1] for _, v in ws]
        peak = max(ws, key=lambda kv: kv[1][1])
        row = {"y": int(y), "weeks": len(ws), "avg_d1": round(sum(d1) / len(d1), 1), "peak_d1": peak[1][1], "peak_week": peak[0],
               "peak_d3": max(v[3] for _, v in ws), "avg_dsci": round(sum(dsci(v) for _, v in ws) / len(ws), 0)}
        for b, ser in belts.items():
            vs = [v for k, v in ser.items() if k[:4] == y]
            row[b] = round(max(vs), 1) if vs else None
        out.append(row)
    for i, r in enumerate(out):
        r["chg"] = round(r["avg_d1"] - out[i - 1]["avg_d1"], 1) if i else None
    return out


def compact(weekly, keys=None):
    ks = sorted(weekly)
    return {"w": ks, "v": [weekly[k] for k in ks]}


def read_line(nat_row, belt_rows):
    if not nat_row:
        return ""
    worst = max(belt_rows, key=lambda b: b["d1"]) if belt_rows else None
    s = "%.0f%% of the lower 48 is in drought (D1 or worse), %s on a year; %.1f%% is extreme or exceptional." % (
        nat_row["d1"], ("%+.0f points" % nat_row["c52"]) if nat_row.get("c52") is not None else "change unknown", nat_row["d3"])
    if worst:
        s += " Of the farm belts, %s is driest: %.0f%% in drought." % (worst["name"].lower(), worst["d1"])
    return s


def build(national, states, dsci_nat, prices, today):
    nat = state_row("US", national)
    if nat:
        nat["n"] = "Lower 48 states"
    rows = [r for r in (state_row(a, states.get(a)) for _, a, _ in STATES) if r]
    rows.sort(key=lambda r: (-(r["dsci"] or 0), r["s"]))
    belts, belt_rows, tests = {}, [], {}
    for b, spec in BELTS.items():
        ser = belt_series(states, spec["states"])
        if not ser:
            continue
        belts[b] = ser
        last = max(ser)
        w52 = back(ser, last, 52)
        belt_rows.append({"b": b, "name": spec["name"], "states": spec["states"], "d1": ser[last], "c52": round(ser[last] - w52, 1) if w52 is not None else None,
                          "pct": pct_rank(list(ser.values()), ser[last]), "price": spec["price"], "unit": spec["unit"],
                          "price_now": (prices.get(spec["price"]) or {}).get(max(prices.get(spec["price"]) or {"": 0})) if prices.get(spec["price"]) else None})
        if prices.get(spec["price"]):
            tests[b] = crop_test(month_end(ser), prices[spec["price"]])
    d1_hist = {k: v[1] for k, v in national.items()}
    d3_hist = {k: v[3] for k, v in national.items()}
    dsci_hist = {k: dsci(v) for k, v in national.items()}
    return {"as_of": max(national) if national else None, "today": today.isoformat(), "first_week": min(national) if national else None,
            "national": nat, "states": rows, "belts": belt_rows, "tests": tests, "years": years(national, belts),
            "series": {"d1": compact(d1_hist), "d3": compact(d3_hist), "dsci": compact(dsci_hist), "belts": {b: compact(s) for b, s in belts.items()},
                       "states": {a: [(states.get(a) or {}).get(k, [None, None])[1] for k in sorted(national)] for _, a, _ in STATES}},
            "dsci_official": dsci_nat, "read": read_line(nat, belt_rows),
            "rules": {"split": SPLIT, "season": list(SEASON), "rise": RISE}}
