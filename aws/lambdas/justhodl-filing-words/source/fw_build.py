"""Pure building blocks of the filing word trends (justhodl-filing-words): how often chosen words and phrases turn up in what US public
companies file with the SEC (10-K, 10-Q and 8-K, exhibits such as press releases included), month by month since 2001, counted with SEC
EDGAR full-text search. Each count is put against the filings that month carrying the usual "forward-looking statements" line, so a
month with more filings does not read as more worry. No network here."""
from __future__ import annotations

import re

FIRST = "2001-01"          # EDGAR full-text search covers filings from 2001
BASE = ("base", "All filings with the forward-looking line", '"forward-looking statements"')
SPLIT = "2011-01"          # looked at on 2001-2010, judged on 2011 onward, like the rest of the system
RISE = 25.0                # a word's three-month share up this many % on a year counts as rising
FALL = 10.0                # an S&P 500 fall of this many % from that month's close within the next 12 months

# id, name, query, group, kind: "warn" a rise is meant as a warning, "good" a rise is meant as a good sign, "watch" only a theme to follow
TERMS = [
    ("recession", "Recession", '"recession"', "Worry about the economy", "warn"),
    ("slowdown", "Slowdown or slowing demand", '"slowdown" OR "slowing demand"', "Worry about the economy", "warn"),
    ("headwinds", "Headwinds", '"headwinds"', "Worry about the economy", "warn"),
    ("uncertain", "Economic uncertainty", '"macroeconomic uncertainty" OR "economic uncertainty"', "Worry about the economy", "warn"),
    ("rates", "Higher interest rates", '"higher interest rates"', "Worry about the economy", "warn"),
    ("layoffs", "Layoffs", '"layoffs" OR "reduction in force" OR "workforce reduction"', "Companies under strain", "warn"),
    ("restructure", "Restructuring plan", '"restructuring plan"', "Companies under strain", "warn"),
    ("doubt", "Doubt about staying in business", '"substantial doubt"', "Companies under strain", "warn"),
    ("weakness", "Material weakness in controls", '"material weakness"', "Companies under strain", "warn"),
    ("impair", "Goodwill impairment", '"goodwill impairment"', "Companies under strain", "warn"),
    ("lenders", "Lender waivers and forbearance", '"covenant waiver" OR "forbearance agreement"', "Companies under strain", "warn"),
    ("ch11", "Chapter 11", '"chapter 11"', "Companies under strain", "warn"),
    ("tariffs", "Tariffs", '"tariffs"', "Costs and supply", "warn"),
    ("inflation", "Inflation pressure", '"inflationary pressures"', "Costs and supply", "warn"),
    ("supply", "Supply chain disruption", '"supply chain disruption" OR "supply chain disruptions"', "Costs and supply", "warn"),
    ("labor", "Labor shortage", '"labor shortage" OR "labor shortages"', "Costs and supply", "warn"),
    ("cyber", "Cybersecurity incident", '"cybersecurity incident"', "Costs and supply", "warn"),
    ("demand", "Strong demand", '"strong demand"', "Growth and themes", "good"),
    ("backlog", "Record backlog", '"record backlog"', "Growth and themes", "good"),
    ("prices", "Price increases", '"price increases"', "Growth and themes", "good"),
    ("ai", "Artificial intelligence", '"artificial intelligence"', "Growth and themes", "watch"),
    ("datacenter", "Data centers", '"data center" OR "data centers"', "Growth and themes", "watch"),
]
GROUPS = ["Worry about the economy", "Companies under strain", "Costs and supply", "Growth and themes"]

SECTORS = (("Biotech and drugs", lambda s: 2833 <= s <= 2836 or s == 8731), ("Energy", lambda s: 1300 <= s < 1400 or 2900 <= s < 3000 or s in (4922, 4923, 4924, 4925)),
           ("Technology", lambda s: 3570 <= s < 3580 or 3600 <= s < 3700 or 7370 <= s < 7380 or 3810 <= s < 3830),
           ("Medical devices and care", lambda s: 3840 <= s < 3860 or 8000 <= s < 8100), ("Retail and restaurants", lambda s: 5200 <= s < 6000),
           ("Real estate and finance", lambda s: 6000 <= s < 6800), ("Media and telecom", lambda s: 4800 <= s < 4900 or 2700 <= s < 2800 or 7800 <= s < 7900),
           ("Transport", lambda s: 4000 <= s < 4800), ("Utilities", lambda s: 4900 <= s < 5000), ("Mining and materials", lambda s: 1000 <= s < 1500 or 2400 <= s < 2700 or 3200 <= s < 3400 or 2800 <= s < 2833 or 2837 <= s < 2900),
           ("Consumer goods", lambda s: 2000 <= s < 2400 or 3000 <= s < 3200 or 3900 <= s < 4000), ("Industrials", lambda s: 1500 <= s < 1800 or 3400 <= s < 3570 or 3580 <= s < 3600 or 3700 <= s < 3810 or 3830 <= s < 3840 or 3860 <= s < 3900),
           ("Services", lambda s: 7000 <= s < 9000), ("Wholesale", lambda s: 5000 <= s < 5200))


def sector(sic):
    try:
        s = int(str(sic)[:4])
    except (TypeError, ValueError):
        return "Other"
    for name, f in SECTORS:
        if f(s):
            return name
    return "Other"


def sector(sic):
    try:
        s = int(str(sic)[:4])
    except (TypeError, ValueError):
        return "Other"
    for name, f in SECTORS:
        if f(s):
            return name
    return "Other"


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def months(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = madd(m, 1)
    return out


def company(key):
    """'NVIDIA CORP  (NVDA)  (CIK 0001045810)' -> ('Nvidia Corp', 'NVDA')"""
    name = re.sub(r"\s*\(CIK \d+\)\s*$", "", str(key or "")).strip()
    t = re.search(r"\(([A-Z0-9.\-]+)(?:,[^)]*)?\)\s*$", name)
    tick = t.group(1) if t else None
    if t:
        name = name[:t.start()].strip()
    name = name.rstrip(" ,/").strip()
    if name.isupper():
        name = " ".join(w.capitalize() if len(w) > 3 or w not in ("LLC", "INC", "LP", "CO") else w.title() for w in name.split())
    return name[:60], tick


def share(counts, base, m):
    n, b = counts.get(m), base.get(m)
    if n is None or not b:
        return None
    return 1000.0 * n / b


def roll(vals, k=3):
    out = []
    for i in range(len(vals)):
        w = [v for v in vals[max(0, i - k + 1):i + 1] if v is not None]
        out.append(sum(w) / len(w) if len(w) == k else None)
    return out


def rank(hist, x):
    h = [v for v in hist if v is not None]
    if not h or x is None:
        return None
    return round(100.0 * sum(1 for v in h if v < x) / len(h))


def spx_join(shiller, closes):
    """one monthly S&P 500 line: month-end closes where the index bank has them, Shiller's monthly averages before, scaled to meet."""
    out = dict(closes)
    if not closes:
        return dict(shiller)
    first = min(closes)
    common = sorted(m for m in closes if shiller.get(m))
    if common:
        f = closes[common[0]] / shiller[common[0]]
        for m, v in shiller.items():
            if m < first:
                out[m] = v * f
    return dict(sorted(out.items()))


def test(ms, s3m, spx, kind):
    """each month the word's three-month share is up RISE% on a year, against the other months: how often the S&P 500 fell FALL% within
    12 months, and its average 12-month move; before 2011 and since."""
    yo = {}
    for i, m in enumerate(ms):
        if i >= 12 and s3m[i] is not None and s3m[i - 12] not in (None, 0):
            yo[m] = (s3m[i] / s3m[i - 12] - 1) * 100
    out = {}
    last = max(spx) if spx else None
    for name, lo, hi in (("early", FIRST, SPLIT), ("late", SPLIT, "2100-01")):
        on, off = [0, 0, 0.0], [0, 0, 0.0]
        for m, y in yo.items():
            if not (lo <= m < hi) or m not in spx or madd(m, 12) > last:
                continue
            base = spx[m]
            path = [spx.get(madd(m, k)) for k in range(1, 13)]
            if any(p is None for p in path):
                continue
            box = on if y >= RISE else off
            box[0] += 1
            box[1] += 1 if (min(path) / base - 1) * 100 <= -FALL else 0
            box[2] += (path[-1] / base - 1) * 100
        out[name] = {"on": on[0], "on_fall": round(100.0 * on[1] / on[0]) if on[0] else None, "on_ret": round(on[2] / on[0], 1) if on[0] else None,
                     "off": off[0], "off_fall": round(100.0 * off[1] / off[0]) if off[0] else None, "off_ret": round(off[2] / off[0], 1) if off[0] else None}
    e, l = out["early"], out["late"]
    if min(e["on"], l["on"]) < 12 or min(e["off"], l["off"]) < 12:
        v = "too few rising months to judge"
    elif all(x["on_fall"] >= x["off_fall"] + 10 for x in (e, l)):
        v = "warning held up in both periods"
    elif all(x["on_ret"] >= x["off_ret"] + 3 and x["on_fall"] <= x["off_fall"] for x in (e, l)):
        v = "good sign held up in both periods"
    elif all(x["on_fall"] >= x["off_fall"] + 10 for x in (e,)) or all(x["on_fall"] >= x["off_fall"] + 10 for x in (l,)):
        v = "warned in one period only"
    else:
        v = "no edge"
    out["verdict"] = v
    return out


def build(counts, extra, shiller, closes, today):
    """counts: {id: {YYYY-MM: n}} including "base"; extra: {id: {"m": month, "sic": [[sic, n]], "ent": [[key, n]]}};
    shiller, closes: {YYYY-MM: level}. The running month is partial, so figures stop at the last whole month."""
    this = "%04d-%02d" % (today.year, today.month)
    end = madd(this, -1)
    ms = months(FIRST, end)
    base = counts.get("base") or {}
    spx = spx_join(shiller, closes)
    rows, series = [], {}
    for tid, name, query, group, kind in TERMS:
        c = counts.get(tid) or {}
        sh = [share(c, base, m) for m in ms]
        s3m = roll(sh)
        series[tid] = [None if v is None else round(v, 2) for v in sh]
        i = len(ms) - 1
        now = s3m[i] if i >= 0 else None
        yago = s3m[i - 12] if i >= 12 else None
        yoy = round((now / yago - 1) * 100, 1) if now is not None and yago else None
        t = test(ms, s3m, spx, kind)
        ex = extra.get(tid) or {}
        secs = {}
        for sic, n in ex.get("sic") or []:
            k = sector(sic)
            secs[k] = secs.get(k, 0) + n
        rows.append({"id": tid, "name": name, "query": query, "group": group, "kind": kind,
                     "now": round(now, 2) if now is not None else None, "count": c.get(end), "yoy": yoy,
                     "rank": rank(s3m[:i], now), "peak": max((v for v in s3m if v is not None), default=None),
                     "rising": yoy is not None and yoy >= RISE, "test": t, "who_month": ex.get("m"),
                     "sectors": sorted(([k, v] for k, v in secs.items()), key=lambda x: -x[1])[:8],
                     "companies": [list(company(k)) + [n] for k, n in (ex.get("ent") or [])[:10]]})
    spx_m = [round(spx[m], 2) if m in spx else None for m in ms]
    rising = [r for r in rows if r["rising"] and r["kind"] == "warn"]
    held_w = [r["name"] for r in rows if r["test"]["verdict"] == "warning held up in both periods"]
    held_g = [r["name"] for r in rows if r["test"]["verdict"] == "good sign held up in both periods"]
    lead = []
    if held_w:
        lead.append("Rising talk of " + " and ".join(n.lower() for n in held_w) + " came before more S&P 500 falls in both periods.")
    if held_g:
        lead.append("Rising talk of " + " and ".join(n.lower() for n in held_g) + " came before better S&P 500 years in both periods.")
    if lead:
        lead.append("With %d words tried, one or two would pass by luck alone, so read them as leads." % len(rows))
    read = ("%d of %d warning words are used at least %d%% more than a year ago%s. %s" % (
        len(rising), sum(1 for r in rows if r["kind"] == "warn"), int(RISE),
        (" (" + ", ".join(r["name"].lower() for r in sorted(rising, key=lambda r: -r["yoy"])[:4]) + ")") if rising else "",
        " ".join(lead) if lead else "No word's rise held up as a signal for the S&P 500 in both periods."))
    return {"read": read, "through": end, "months": ms, "base": [base.get(m) for m in ms], "series": series, "spx": spx_m, "rows": rows,
            "groups": GROUPS, "rule": {"rise": RISE, "fall": FALL, "split": SPLIT, "first": FIRST}}
