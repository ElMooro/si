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


def dividend_row(x, meta):
    amt = x.get("adjDividend") or x.get("dividend")
    px = meta.get("c")
    per = FREQ.get(str(x.get("frequency") or ""), None)
    y = None
    if amt and px:
        y = round(amt / px * 100 * (per or 1), 2) if per else None
    return {"t": x.get("symbol"), "name": meta.get("name"), "sector": meta.get("sector"), "sp": bool(meta.get("sp")),
            "mcap": meta.get("mcap"), "ex": x.get("date"), "pay": x.get("paymentDate") or None, "rec": x.get("recordDate") or None,
            "decl": x.get("declarationDate") or None, "amt": amt, "freq": x.get("frequency") or None,
            "yield": y if y is not None else (round(x["yield"], 2) if isinstance(x.get("yield"), (int, float)) and x["yield"] else None),
            "px": px, "kind": meta.get("kind")}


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
