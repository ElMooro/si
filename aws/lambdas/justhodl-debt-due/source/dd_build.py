"""dd_build - pure rules of the debt-due desk (justhodl-debt-due). No I/O.

Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my system don't have".
Bloomberg's DDIS screen shows when a company's debt falls due. The question a risk officer asks of it is simple: can the
company pay what falls due within a year from the cash it holds plus a year of the cash its business brings in, without
borrowing again? When it cannot, it must refinance at whatever rate the market asks that day, sell shares or sell assets.

  cover = (cash + short-term investments + the last four quarters' operating cash flow, if positive) / debt due within a year
  squeeze = cover below 1

The rule was set from that reasoning before any test; no number was fitted. The test keeps every S&P 500 member as of each
month (FMP's change list), reads each company's figures as first filed with the SEC and only from the day they were filed, and
asks whether leaving the squeezed names out did better than holding every member, after costs. Banks, insurers and other
financial companies are left out: their short-term debt is their business."""
from __future__ import annotations

from datetime import date

VERSION = "1.1.0"
RULE = {"squeeze": 1.0, "tight": 1.5, "fitted": False, "max_age_days": 200}
FINANCIAL = ("Financial", "Financials", "Financial Services", "Banks", "Insurance")
ITEMS = ("debt_current", "cash", "short_term_investments", "operating_cash_flow", "interest_expense", "operating_income", "total_debt")


def is_financial(sector):
    return bool(sector) and any(f.lower() in sector.lower() for f in FINANCIAL)


def cell_value(cell, first):
    """[first value, filed day] or [first, day, newest, day] -> (value, day) as first filed or as it stands now"""
    if not cell:
        return None, None
    if not first and len(cell) >= 4:
        return cell[2], cell[3]
    return cell[0], cell[1]


LATE_TAG_DAYS = 120


def _days(a, b):
    return (date.fromisoformat(b[:10]) - date.fromisoformat(a[:10])).days


def quarter_rows(company, day, first=True):
    """company: {'quarters': [...], 'items': {...}} -> the quarters known on `day` (filed on or before it), newest last, each a
    dict of the items as first filed (first=True) or as they stand now"""
    qs = company.get("quarters") or []
    items = company.get("items") or {}
    out = []
    for i, q in enumerate(qs):
        row = {"end": q.get("end")}
        seen = False
        for k in ITEMS:
            cells = (items.get(k) or {}).get("q") or []
            v, filed = cell_value(cells[i] if i < len(cells) else None, first)
            qf = q.get("filed")
            # a figure first seen a season or more after the quarter's own filing is a renamed tag (filed on time under its old
            # name): count it from the quarter's own filing day
            if first and filed and qf and _days(qf, filed) > LATE_TAG_DAYS:
                filed = qf
            if v is None or (day and filed and filed > day):
                continue
            row[k] = v
            seen = True
        if seen and row["end"] and (not day or row["end"] <= day):
            out.append(row)
    return out


def _last(rows, k):
    for r in reversed(rows):
        if r.get(k) is not None:
            return r[k], r["end"]
    return None, None


def _four(rows, k):
    """the sum of the last four quarters' flow k, when four consecutive quarters (within about 13 months) all have it"""
    xs = [r for r in rows if r.get(k) is not None]
    if len(xs) < 4:
        return None
    last4 = xs[-4:]
    span = (date.fromisoformat(last4[-1]["end"]) - date.fromisoformat(last4[0]["end"])).days
    if span > 400:
        return None
    return sum(r[k] for r in last4)


def reading(company, day, first=True):
    """the debt-due reading on `day` (None when the newest balance sheet is older than RULE['max_age_days'])"""
    rows = quarter_rows(company, day, first)
    due, end = _last(rows, "debt_current")
    if end is None:
        return None
    if day and (date.fromisoformat(day) - date.fromisoformat(end)).days > RULE["max_age_days"]:
        return None
    cash, _ = _last(rows, "cash")
    sti, _ = _last(rows, "short_term_investments")
    ocf = _four(rows, "operating_cash_flow")
    intr = _four(rows, "interest_expense")
    opi = _four(rows, "operating_income")
    liquid = (cash or 0) + (sti or 0)
    if cash is None:
        return None
    due = max(due or 0, 0)
    have = liquid + max(ocf or 0, 0)
    cover = None if due <= 0 else have / due
    return {"as_of_quarter": end, "due": due, "cash": cash, "sti": sti or 0, "liquid": liquid, "ocf4": ocf, "have": have,
            "cover": cover, "squeeze": bool(due > 0 and cover is not None and cover < RULE["squeeze"]),
            "tight": bool(due > 0 and cover is not None and cover < RULE["tight"]),
            "interest_cover": (opi / intr) if (opi is not None and intr and intr > 0) else None,
            "total_debt": _last(rows, "total_debt")[0]}


def month_rows(months, members_at, readings_at, ret_next):
    """months: month-end days; members_at(day) -> set; readings_at(t, day) -> reading or None; ret_next(t, day) -> next month's
    return or None. -> (rows for strict_test: (month, picks without the squeezed, their return, all members' return),
    group stats per month: (month, n, n_squeeze, squeezed names' return or None, all return, share squeezed))"""
    rows, stats = [], []
    for d in months:
        have, sq = [], []
        for t in sorted(members_at(d)):
            r = ret_next(t, d)
            if r is None:
                continue
            rd = readings_at(t, d)
            if rd is None:
                continue
            have.append((t, r))
            if rd["squeeze"]:
                sq.append((t, r))
        if len(have) < 100:
            continue
        allr = sum(r for _, r in have) / len(have)
        keep = [(t, r) for t, r in have if t not in {x for x, _ in sq}]
        kr = sum(r for _, r in keep) / len(keep)
        rows.append((d[:7], [t for t, _ in keep], kr, allr))
        stats.append((d[:7], len(have), len(sq), (sum(r for _, r in sq) / len(sq)) if sq else None, allr, len(sq) / len(have)))
    return rows, stats


def squeeze_rows(stats):
    """the squeezed names as a basket against all members (to see how badly they did), months with at least 5 squeezed names"""
    return [(m, ["sq%d" % n], r, a) for m, _, n, r, a, _ in stats if r is not None and n >= 5]


def aggregate(readings):
    """S&P 500 as a whole: total due within a year against total cash, short-term investments and a year of operating cash"""
    due = sum(r["due"] for r in readings if r)
    have = sum(r["have"] for r in readings if r)
    return {"due": due, "have": have, "cover": (have / due) if due else None, "n": sum(1 for r in readings if r),
            "squeeze": sum(1 for r in readings if r and r["squeeze"]), "tight": sum(1 for r in readings if r and r["tight"])}


def sort_board(rows):
    """squeezed first (lowest cover first), then tight, then the rest by cover; no debt due last"""
    def key(r):
        c = r.get("cover")
        return (0 if r.get("squeeze") else 1 if r.get("tight") else 2, c if c is not None else 1e18)
    return sorted(rows, key=key)


# ---- original idea O1 (2026-12-23): the squeeze only matters when credit is tightening. Set before the test, not fitted.
CREDIT_RULE = {"series": "BAA10Y", "wide": "month-end spread above its own average of the prior 12 month-ends", "fitted": False}


def credit_wide(points):
    """points: [(YYYY-MM-DD, spread)] daily -> {YYYY-MM: True/False} using only month-ends up to that month (no look-ahead)"""
    ends = {}
    for d, v in points:
        if v is not None:
            ends[d[:7]] = v          # last reading of each month wins (points come in date order)
    ms = sorted(ends)
    out = {}
    for i, m in enumerate(ms):
        if i >= 12:
            prior = [ends[x] for x in ms[i - 12:i]]
            out[m] = ends[m] > sum(prior) / len(prior)
    return out


def credit_rows(rows, wide):
    """leave the squeezed out only in months when credit is wide; otherwise hold every member (picks = base that month)"""
    out = []
    for m, picks, r, base in rows:
        if m not in wide:
            continue
        out.append((m, picks, r, base) if wide[m] else (m, ["all"], base, base))
    return out


def squeeze_credit_rows(stats, wide):
    """the squeezed basket only in months when credit is wide"""
    return [x for x in squeeze_rows(stats) if wide.get(x[0])]
