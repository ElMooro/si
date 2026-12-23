"""vb_build - pure rules of the valuation bands desk (justhodl-value-bands). No I/O.

Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my system don't have".
Bloomberg's GF / FA screens draw a company's price-to-earnings, price-to-sales and price-to-free-cash-flow over the years with
bands, so an analyst sees whether today is cheap or dear against the company's own past. Here each multiple is the month-end
market value over the last four quarters' figure as first filed (from the day it was filed), so no month sees a number the
market did not have yet. A company's "own range" is its last ten years of month-ends (at least three).

The rule tested, set from that reasoning before any test (nothing fitted): each month hold the S&P 500 members that sit in the
cheapest fifth of their own ten-year range on average across the multiples they have, against every member."""
from __future__ import annotations

from datetime import date

VERSION = "1.0.2"
RULE = {"cheap": 0.2, "dear": 0.8, "window_months": 120, "min_months": 36, "fitted": False}
ITEMS = ("revenue", "net_income", "operating_cash_flow", "capex")
MULTS = ("pe", "ps", "pfcf")
FINANCIAL = ("Financial", "Financials", "Financial Services", "Banks", "Insurance")


def is_financial(sector):
    return bool(sector) and any(f.lower() in sector.lower() for f in FINANCIAL)


LATE_TAG_DAYS = 120


def quarter_flows(company, first=True):
    """company {'quarters', 'items'} -> [(quarter end, filed day, {item: value})] in order, flows as filed (first or newest)"""
    qs = company.get("quarters") or []
    items = company.get("items") or {}
    out = []
    for i, q in enumerate(qs):
        row, filed, fk = {}, None, {}
        for k in ITEMS:
            cells = (items.get(k) or {}).get("q") or []
            c = cells[i] if i < len(cells) else None
            if not c:
                continue
            v, f = (c[2], c[3]) if (not first and len(c) >= 4) else (c[0], c[1])
            if v is None:
                continue
            row[k] = v
            qf = q.get("filed")
            # a figure first seen a season or more after the quarter's own filing is a renamed tag (the company filed it on time
            # under its old name, e.g. Apple's revenue in 2017-18): count it from the quarter's own filing day
            if f and qf and (date.fromisoformat(f[:10]) - date.fromisoformat(qf[:10])).days > LATE_TAG_DAYS:
                f = qf
            fk[k] = f or qf or q.get("end")
            filed = f if filed is None or (f and f > filed) else filed
        if row and q.get("end"):
            row["_f"] = fk      # each figure counts from the day it was itself filed (a quarter's capex can first appear a year later)
            out.append((q["end"], filed or q.get("filed") or q["end"], row))
    return out


def ttm_at(flows, day, item):
    """the sum of the last four quarters of `item` known on `day` (filed on or before it, four quarters within ~13 months,
    the newest ending within 200 days), else None"""
    xs = [(e, r[item]) for e, f, r in flows if (r.get("_f") or {}).get(item, f) <= day and e <= day and r.get(item) is not None]
    if len(xs) < 4:
        return None
    last4 = xs[-4:]
    if (date.fromisoformat(last4[-1][0]) - date.fromisoformat(last4[0][0])).days > 400:
        return None
    if (date.fromisoformat(day) - date.fromisoformat(last4[-1][0])).days > 200:
        return None
    return sum(v for _, v in last4)


def multiples(mcap, flows, day):
    """price to earnings, sales and free cash flow on `day` (None where the figure is zero, negative or missing)"""
    if not mcap or mcap <= 0:
        return {}
    rev, ni, ocf, capex = (ttm_at(flows, day, k) for k in ITEMS)
    out = {}
    if ni and ni > 0:
        out["pe"] = mcap / ni
    if rev and rev > 0:
        out["ps"] = mcap / rev
    if ocf is not None:
        fcf = ocf - abs(capex or 0)
        if fcf > 0:
            out["pfcf"] = mcap / fcf
    return out


def percentile(history, value):
    """share of the past readings below today's (0 = cheapest it has been, 1 = dearest)"""
    xs = [x for x in history if x is not None]
    if len(xs) < RULE["min_months"] or value is None:
        return None
    return sum(1 for x in xs if x < value) / len(xs)


def series(mcaps, flows, months):
    """mcaps {month end: market value}; -> {month end: {mult: value}} for the months with a market value"""
    out = {}
    for d in months:
        m = mcaps.get(d)
        if m:
            x = multiples(m, flows, d)
            if x:
                out[d] = x
    return out


def standing(ser, d):
    """where each multiple sits on `d` within the company's own last ten years (the readings before d), and their average"""
    months = sorted(k for k in ser if k < d)[-RULE["window_months"]:]
    now = ser.get(d) or {}
    res = {}
    for k in MULTS:
        p = percentile([ser[m].get(k) for m in months], now.get(k))
        if p is not None:
            res[k] = p
    if not res:
        return None
    res["avg"] = sum(res[k] for k in MULTS if k in res) / len([k for k in MULTS if k in res])
    return res


def bands(ser, d, k):
    """the 20th, 50th and 80th percentile of multiple k over the ten years to d, and its value on d"""
    xs = sorted(ser[m][k] for m in sorted(x for x in ser if x <= d)[-RULE["window_months"]:] if ser[m].get(k) is not None)
    if len(xs) < RULE["min_months"]:
        return None
    q = lambda p: xs[min(len(xs) - 1, int(p * (len(xs) - 1) + 0.5))]
    return {"p20": q(0.2), "p50": q(0.5), "p80": q(0.8), "low": xs[0], "high": xs[-1], "n": len(xs)}


def month_rows(months, members_at, standing_at, ret_next, min_members=100):
    """-> rows for strict_test: (month, the cheap members, their next-month return, every member's), and per month the count"""
    rows, stats = [], []
    for d in months:
        have, cheap, dear = [], [], []
        for t in sorted(members_at(d)):
            r = ret_next(t, d)
            if r is None:
                continue
            s = standing_at(t, d)
            if s is None:
                continue
            have.append(r)
            if s["avg"] <= RULE["cheap"]:
                cheap.append((t, r))
            elif s["avg"] >= RULE["dear"]:
                dear.append((t, r))
        if len(have) < min_members or len(cheap) < 5:
            continue
        allr = sum(have) / len(have)
        rows.append((d[:7], [t for t, _ in cheap], sum(r for _, r in cheap) / len(cheap), allr))
        stats.append((d[:7], len(have), len(cheap), len(dear), (sum(r for _, r in dear) / len(dear)) if dear else None, allr))
    return rows, stats


def dear_rows(stats):
    return [(m, ["dear%d" % nd], rd, a) for m, _, _, nd, rd, a in stats if rd is not None and nd >= 5]


def aggregate(mcaps_flows, d):
    """the S&P 500 as one company: total market value over total earnings, sales and free cash flow of the members read"""
    tm = tni = trev = tfcf = 0.0
    n = 0
    for mc, flows in mcaps_flows:
        if not mc:
            continue
        rev, ni, ocf, capex = (ttm_at(flows, d, k) for k in ITEMS)
        if rev is None or ni is None:
            continue
        tm += mc
        tni += ni
        trev += rev
        tfcf += (ocf or 0) - abs(capex or 0)
        n += 1
    if not n:
        return None
    return {"pe": tm / tni if tni > 0 else None, "ps": tm / trev if trev > 0 else None, "pfcf": tm / tfcf if tfcf > 0 else None, "n": n}
