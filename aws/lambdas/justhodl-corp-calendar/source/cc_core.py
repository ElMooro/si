"""cc_core - pure shaping for the corporate events calendar (no I/O)."""
from __future__ import annotations

from datetime import date, timedelta

FREQ = {"Monthly": 12, "Quarterly": 4, "Semi-Annual": 2, "Semiannual": 2, "Annual": 1, "Weekly": 52}


def windows(start, end, days=7):
    """[(from, to)] inclusive windows of `days` covering start..end."""
    out, a = [], start
    while a <= end:
        b = min(end, a + timedelta(days=days - 1))
        out.append((a, b))
        a = b + timedelta(days=1)
    return out


def leader_key(meta):
    """S&P 500 members first, then the largest companies."""
    return (0 if meta.get("sp") else 1, -(meta.get("mcap") or 0))


def dividend_row(x, meta, ttm_pct=None):
    """One dividend.  ttm_pct is the stock's trailing-year dividend yield in percent (the factor book); a payment whose
    yearly rate is more than twice that (and 3 points above it) is treated as a special: no yearly yield, flagged."""
    amt = x.get("adjDividend") or x.get("dividend")
    px = meta.get("c")
    per = FREQ.get(str(x.get("frequency") or ""), None)
    y = pay = None
    if amt and px:
        pay = round(amt / px * 100, 2)
        y = round(pay * per, 2) if per else None
    special = bool(y is not None and per and per > 1 and isinstance(ttm_pct, (int, float)) and ttm_pct > 0
                   and y > 2 * ttm_pct and y > ttm_pct + 3)
    if special:
        y = None
    elif y is None and isinstance(x.get("yield"), (int, float)) and x["yield"] and per:
        y = round(x["yield"], 2)
    return {"t": x.get("symbol"), "name": meta.get("name"), "sector": meta.get("sector"), "sp": bool(meta.get("sp")),
            "mcap": meta.get("mcap"), "ex": x.get("date"), "pay": x.get("paymentDate") or None, "rec": x.get("recordDate") or None,
            "decl": x.get("declarationDate") or None, "amt": amt, "freq": x.get("frequency") or None,
            "yield": y, "pay_pct": pay, "special": special, "ttm_yield": round(ttm_pct, 2) if isinstance(ttm_pct, (int, float)) else None,
            "px": px, "kind": meta.get("kind")}


def dedupe_splits(rows):
    """The calendar can list one split on two dates (announced and effective); keep the later date."""
    best = {}
    for r in rows:
        k = (r["t"], r["ratio"])
        if k not in best or (r["date"] or "") > (best[k]["date"] or ""):
            best[k] = r
    return list(best.values())


def split_row(x, meta):
    num, den = x.get("numerator"), x.get("denominator")
    rev = bool(num and den and num < den)
    return {"t": x.get("symbol"), "name": meta.get("name"), "sector": meta.get("sector"), "sp": bool(meta.get("sp")), "mcap": meta.get("mcap"),
            "date": x.get("date"), "ratio": "%g-for-%g" % (num, den) if num and den else None, "reverse": rev, "type": x.get("splitType") or None}


def earnings_row(x, meta):
    return {"t": x.get("symbol"), "name": meta.get("name"), "sector": meta.get("sector"), "sp": bool(meta.get("sp")), "mcap": meta.get("mcap"),
            "date": x.get("date"), "eps_est": x.get("epsEstimated"), "eps": x.get("epsActual"), "rev_est": x.get("revenueEstimated"),
            "rev": x.get("revenueActual")}


def ipo_row(x):
    return {"t": x.get("symbol") or None, "name": x.get("company"), "date": x.get("date"), "exchange": x.get("exchange"),
            "range": x.get("priceRange") or None, "shares": x.get("shares"), "size": x.get("dealSize") or x.get("marketCap"), "status": x.get("actions")}


def by_day(rows, field):
    days = {}
    for r in rows:
        d = r.get(field)
        if d:
            days.setdefault(d[:10], []).append(r)
    return [{"date": d, "n": len(v), "rows": v} for d, v in sorted(days.items())]


def dedupe(rows, keyf):
    seen, out = set(), []
    for r in rows:
        k = keyf(r)
        if k in seen:
            continue
        seen.add(k)
        out.append(r)
    return out
