"""Pure building blocks of the bankruptcy monitor: public companies that told the SEC they filed for bankruptcy or receivership (Item 1.03
of form 8-K, from SEC EDGAR full-text search), counted month by month since 2004, by industry, the newest ones, and a test of whether a
rising count came before S&P 500 falls. No network here."""
from __future__ import annotations

import re

SPLIT = "2015-01"        # warning test looked at on 2006-2014, judged on 2015 onward (the S&P 500 bank starts 2006)
RISE = 25.0              # a 12-month count up this many % on a year counts as rising
FALL = 10.0              # S&P 500 fall from that month's close within the next 12 months
FRESH_DAYS = 730         # a company counts again only two years after its last bankruptcy filing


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


def days_between(a, b):
    from datetime import date
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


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


def parse_hit(src):
    """one EDGAR full-text search hit -> filing dict, or None when it is not an original 8-K that lists Item 1.03"""
    items = [str(x) for x in (src.get("items") or [])]
    if (src.get("form") or "") != "8-K" or "1.03" not in items:
        return None
    name = (src.get("display_names") or ["?"])[0]
    m = re.match(r"^(.*?)\s*(?:\(([A-Z0-9\.\-, ]+)\))?\s*\(CIK\s*(\d+)\)", name)
    tick = ""
    if m:
        nm, tick = m.group(1).strip(), (m.group(2) or "").split(",")[0].strip()
    else:
        nm = name
    cik = ((src.get("ciks") or [""])[0] or (m.group(3) if m else "")).lstrip("0")
    sic = (src.get("sics") or [""])[0]
    return {"d": src.get("file_date"), "cik": cik, "n": nm.title() if nm.isupper() else nm, "t": tick, "sic": sic, "sec": sector(sic),
            "st": (src.get("biz_states") or [""])[0], "adsh": src.get("adsh")}


def new_cases(filings):
    """first filing of each company, and again only after FRESH_DAYS without one; sorted by day"""
    out, last = [], {}
    for f in sorted([f for f in filings if f.get("d") and f.get("cik")], key=lambda f: (f["d"], f["adsh"] or "")):
        p = last.get(f["cik"])
        if p is None or days_between(p, f["d"]) > FRESH_DAYS:
            out.append(f)
        last[f["cik"]] = f["d"]
    return out


def monthly(cases, first, last):
    c = {}
    for f in cases:
        c[f["d"][:7]] = c.get(f["d"][:7], 0) + 1
    ms = months(first, last)
    rows = []
    for i, m in enumerate(ms):
        n = c.get(m, 0)
        s12 = sum(c.get(madd(m, -k), 0) for k in range(12)) if i >= 11 else None
        p12 = sum(c.get(madd(m, -12 - k), 0) for k in range(12)) if i >= 23 else None
        rows.append({"m": m, "n": n, "s12": s12, "yoy": None if not p12 or s12 is None else round((s12 / p12 - 1) * 100, 1)})
    return rows


def by_sector(cases, end, span=12):
    a, b = madd(end, -span + 1), end
    pa, pb = madd(end, -2 * span + 1), madd(end, -span)
    now, then = {}, {}
    for f in cases:
        m = f["d"][:7]
        if a <= m <= b:
            now[f["sec"]] = now.get(f["sec"], 0) + 1
        elif pa <= m <= pb:
            then[f["sec"]] = then.get(f["sec"], 0) + 1
    rows = [{"sec": s, "n": now.get(s, 0), "prev": then.get(s, 0)} for s in set(now) | set(then)]
    return sorted(rows, key=lambda r: (-r["n"], -r["prev"], r["sec"]))


def month_closes(rows):
    out = {}
    for r in rows:
        d, c = str(r.get("date") or ""), r.get("adjClose") or r.get("close")
        if len(d) >= 10 and isinstance(c, (int, float)) and c > 0:
            k = d[:7]
            if k not in out or d > out[k][0]:
                out[k] = (d, float(c))
    return {k: v[1] for k, v in sorted(out.items())}


def warn_test(rows, spx):
    """Each month with a rising 12-month count (up RISE% on a year) against all other months: how often the S&P 500 fell FALL% from
    that month's close at some month end in the next 12 months."""
    out = {}
    for name, lo, hi in (("early", "1900-01", SPLIT), ("late", SPLIT, "2100-01")):
        on = [0, 0]
        off = [0, 0]
        first = None
        lastm = None
        for r in rows:
            m = r["m"]
            if not (lo <= m < hi) or r["yoy"] is None or m not in spx or madd(m, 12) > max(spx):
                continue
            base = spx[m]
            low = min(spx.get(madd(m, k), base) for k in range(1, 13))
            hit = (low / base - 1) * 100 <= -FALL
            box = on if r["yoy"] >= RISE else off
            box[0] += 1
            box[1] += 1 if hit else 0
            first = first or m
            lastm = m
        out[name] = {"from": first, "to": lastm, "on": on[0], "on_hit": round(100.0 * on[1] / on[0]) if on[0] else None,
                     "off": off[0], "off_hit": round(100.0 * off[1] / off[0]) if off[0] else None}
    e, l = out["early"], out["late"]
    if min(e["on"], l["on"]) < 12:
        out["verdict"] = "too few rising months to judge"
    elif all(x["on_hit"] is not None and x["off_hit"] is not None and x["on_hit"] >= x["off_hit"] + 10 for x in (e, l)):
        out["verdict"] = "held up in both periods"
    else:
        out["verdict"] = "no edge"
    out["rule"] = {"rise": RISE, "fall": FALL, "split": SPLIT}
    return out


def years(cases):
    c = {}
    for f in cases:
        c[f["d"][:4]] = c.get(f["d"][:4], 0) + 1
    return [{"y": int(y), "n": n} for y, n in sorted(c.items())]


def read_line(rows, secs, recent):
    r = next((x for x in reversed(rows) if x["s12"] is not None), None)
    if not r:
        return ""
    s = "%d public companies told the SEC they filed for bankruptcy in the 12 months to %s" % (r["s12"], r["m"])
    s += (", %+.0f%% on a year." % r["yoy"]) if r["yoy"] is not None else "."
    if secs:
        s += " Most: %s (%d)." % (secs[0]["sec"], secs[0]["n"])
    if recent:
        s += " Newest: %s on %s." % (recent[0]["n"], recent[0]["d"])
    return s


def build(filings, spx, today, first="2004-09"):
    cases = new_cases(filings)
    last = today.isoformat()[:7]
    rows = monthly(cases, first, last)
    secs = by_sector(cases, last)
    recent = sorted([f for f in cases if days_between(f["d"], today.isoformat()) <= 120], key=lambda f: f["d"], reverse=True)
    yrs = years(cases)
    return {"today": today.isoformat(), "newest": max((f["d"] for f in filings), default=None), "months": rows, "sectors": secs,
            "recent": [{k: f[k] for k in ("d", "n", "t", "sec", "st", "adsh", "cik")} for f in recent],
            "years": yrs, "test": warn_test(rows, spx), "read": read_line(rows, secs, recent),
            "counts": {"filings": len(filings), "cases": len(cases)}, "rules": {"fresh_days": FRESH_DAYS, "rise": RISE, "fall": FALL, "split": SPLIT}}
