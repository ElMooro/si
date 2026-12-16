"""Earnings season scorecard, pure logic (no network, no AWS).

Inputs are plain Python objects; the Lambda handler fetches them.
- members_now: {ticker: {"name", "sector", "mc"}} for today's S&P 500.
- changes: FMP historical-sp500-constituent rows (date, addedTicker, removedTicker).
- earnings: {ticker: [FMP /stable/earnings rows]} (date, epsActual, epsEstimated, revenueActual, revenueEstimated).
- prices: {ticker: [[YYYY-MM-DD, close], ...]} ascending; spx the same for the S&P 500.
Every number here is computed from those rows; nothing is filled in or guessed.
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from datetime import date, timedelta
import math
import statistics

VERSION = "1.0.0"
SEASON_LAG_DAYS = 72      # report date minus 72 days falls in the quarter that most of the reported months belong to
FIRST_SEASON = "1996Q1"
CAP = 100.0               # surprises beyond +-100% are capped before averaging (tiny estimates blow up)
SECTOR_FROM_FMP = {
    "Financial Services": "Financials", "Healthcare": "Health Care", "Consumer Cyclical": "Consumer Discretionary",
    "Consumer Defensive": "Consumer Staples", "Basic Materials": "Materials", "Technology": "Technology",
    "Communication Services": "Communication Services", "Industrials": "Industrials", "Energy": "Energy",
    "Utilities": "Utilities", "Real Estate": "Real Estate",
}
RULES = {
    "season": "A report belongs to the season of the calendar quarter that holds the date 72 days before it, which matches "
              "the quarter most of the reported months fall in (a December report on a November quarter counts in the "
              "fourth quarter, a January bank report on December counts in the fourth quarter).",
    "members": "Companies count in a season only if they were in the S&P 500 at the season's end (today for a season "
               "still running), rebuilt from the index's list of additions and removals.",
    "beat": "A beat is earnings per share (or revenue) above the analysts' average estimate; in line is equal to the "
            "cent; a miss is below. Earnings are the adjusted figures analysts forecast.",
    "surprise": "Earnings surprise is (actual - estimate) / |estimate|, capped at +-100% before averaging. Revenue surprise "
                "and growth add up the dollars of every company with both numbers.",
    "growth": "Growth compares each company with its own report about a year earlier (300 to 430 days before).",
    "reaction": "Price reaction is the stock's move from the close before the report day to the close on the first "
                "trading day after it, minus the S&P 500's move over the same days.",
}


def d(s):
    return date(int(s[0:4]), int(s[5:7]), int(s[8:10]))


def season_of(day):
    """'2026Q4' for a report date (string or date)."""
    x = (d(day) if isinstance(day, str) else day) - timedelta(days=SEASON_LAG_DAYS)
    return "%dQ%d" % (x.year, (x.month - 1) // 3 + 1)


def season_label(key):
    return "Q%s %s" % (key[5], key[:4])


def season_end(key):
    y, q = int(key[:4]), int(key[5])
    m = q * 3
    nxt = date(y + (m == 12), 1 if m == 12 else m + 1, 1)
    return nxt - timedelta(days=1)


def season_add(key, n):
    i = int(key[:4]) * 4 + int(key[5]) - 1 + n
    return "%dQ%d" % (i // 4, i % 4 + 1)


def seasons_between(a, b):
    out, k = [], a
    while k <= b:
        out.append(k)
        k = season_add(k, 1)
    return out


def norm_ticker(t):
    return (t or "").strip().upper().replace(".", "-")


def membership(members_now, changes):
    """function(day) -> set of tickers in the index on that day, walking the change list back from today."""
    rows = []
    for c in changes or []:
        ds = (c.get("date") or "")[:10]
        if len(ds) == 10:
            rows.append((ds, norm_ticker(c.get("addedTicker")), norm_ticker(c.get("removedTicker"))))
    rows.sort(reverse=True)
    now = set(norm_ticker(t) for t in members_now)
    cache = {}

    def at(day):
        ds = day.isoformat() if isinstance(day, date) else day
        if ds in cache:
            return cache[ds]
        s = set(now)
        for cd, add, rem in rows:
            if cd <= ds:
                break
            if add:
                s.discard(add)
            if rem:
                s.add(rem)
        cache[ds] = s
        return s
    return at


def num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def clean_reports(rows):
    """Reported quarters only (actual and estimate present), one per date, ascending."""
    seen, out = set(), []
    for r in sorted(rows or [], key=lambda r: r.get("date") or ""):
        ds = (r.get("date") or "")[:10]
        if len(ds) != 10 or ds in seen:
            continue
        ea, ee = num(r.get("epsActual")), num(r.get("epsEstimated"))
        ra, re_ = num(r.get("revenueActual")), num(r.get("revenueEstimated"))
        if ea is None and ra is None:
            continue
        seen.add(ds)
        out.append({"date": ds, "ea": ea, "ee": ee, "ra": ra if ra else None, "re": re_ if re_ else None})
    return out


def upcoming_rows(rows, today):
    out = []
    for r in rows or []:
        ds = (r.get("date") or "")[:10]
        if len(ds) == 10 and ds >= today and num(r.get("epsActual")) is None:
            out.append({"date": ds, "ee": num(r.get("epsEstimated")), "re": num(r.get("revenueEstimated"))})
    return sorted(out, key=lambda r: r["date"])


def verdict(a, e):
    if a is None or e is None:
        return None
    if round(a, 2) == round(e, 2):
        return 0
    return 1 if a > e else -1


def surprise(a, e):
    if a is None or e is None or e == 0:
        return None
    return max(-CAP, min(CAP, (a - e) / abs(e) * 100.0))


def year_ago(reps, i):
    """The same company's report 300-430 days before reps[i], nearest to 365 days."""
    t = d(reps[i]["date"])
    best = None
    for j in range(i - 1, -1, -1):
        gap = (t - d(reps[j]["date"])).days
        if gap > 430:
            break
        if gap >= 300 and (best is None or abs(gap - 365) < abs((t - d(reps[best]["date"])).days - 365)):
            best = j
    return reps[best] if best is not None else None


def reaction(px, spx, ds):
    """(stock move - S&P 500 move) in % from the close before ds to the close on the first trading day after ds."""
    if not px or not spx:
        return None
    dates = [p[0] for p in px]
    i0 = bisect_left(dates, ds) - 1
    i1 = bisect_right(dates, ds)
    if i0 < 0 or i1 >= len(dates):
        return None
    a0, a1 = px[i0], px[i1]
    if (d(a1[0]) - d(a0[0])).days > 7:
        return None
    sd = [p[0] for p in spx]
    j0, j1 = bisect_left(sd, a0[0]), bisect_left(sd, a1[0])
    if j0 >= len(sd) or j1 >= len(sd) or sd[j0] != a0[0] or sd[j1] != a1[0]:
        return None
    if not a0[1] or not spx[j0][1]:
        return None
    return round((a1[1] / a0[1] - spx[j1][1] / spx[j0][1]) * 100.0, 2)


def pct(n, of):
    return round(100.0 * n / of, 1) if of else None


def med(xs):
    xs = [x for x in xs if x is not None]
    return round(statistics.median(xs), 2) if xs else None


def mean(xs):
    xs = [x for x in xs if x is not None]
    return round(sum(xs) / len(xs), 2) if xs else None


def summarize(items):
    """Scorecard numbers for a list of company-season items."""
    n = len(items)
    ev = [it["eps_v"] for it in items if it["eps_v"] is not None]
    rv = [it["rev_v"] for it in items if it["rev_v"] is not None]
    ra = sum(it["ra"] for it in items if it["ra"] and it["re"])
    re_ = sum(it["re"] for it in items if it["ra"] and it["re"])
    ga = sum(it["ra"] for it in items if it["ra"] and it.get("ra_prev"))
    gp = sum(it["ra_prev"] for it in items if it["ra"] and it.get("ra_prev"))
    eg = [it for it in items if it.get("eps_prev") is not None and it["ea"] is not None]
    growth = [(it["ea"] / it["eps_prev"] - 1) * 100 for it in eg if it["eps_prev"] > 0]
    beats = [it["react"] for it in items if it.get("react") is not None and it["eps_v"] == 1]
    miss = [it["react"] for it in items if it.get("react") is not None and it["eps_v"] == -1]
    return {
        "n": n,
        "eps_n": len(ev),
        "eps_beat": pct(sum(1 for v in ev if v == 1), len(ev)),
        "eps_inline": pct(sum(1 for v in ev if v == 0), len(ev)),
        "eps_miss": pct(sum(1 for v in ev if v == -1), len(ev)),
        "rev_n": len(rv),
        "rev_beat": pct(sum(1 for v in rv if v == 1), len(rv)),
        "eps_surp_med": med(it["eps_s"] for it in items),
        "eps_surp_avg": mean(it["eps_s"] for it in items),
        "rev_surp": round((ra / re_ - 1) * 100, 2) if re_ else None,
        "rev_growth": round((ga / gp - 1) * 100, 2) if gp else None,
        "rev_growth_n": sum(1 for it in items if it["ra"] and it.get("ra_prev")),
        "eps_growing": pct(sum(1 for it in eg if it["ea"] > it["eps_prev"]), len(eg)),
        "eps_growth_med": med(growth),
        "react_beat": mean(beats), "react_miss": mean(miss),
        "react_n": len(beats) + len(miss),
    }


def build(members_now, changes, earnings, prices, spx, today, sectors_extra=None, upcoming_cal=None):
    """The whole document (dict). today is an ISO date string."""
    sectors_extra = sectors_extra or {}
    at = membership(members_now, changes)
    cur = season_of(today)
    first = FIRST_SEASON
    items_by_season = {}
    company_now = {}
    for raw_t, rows in earnings.items():
        t = norm_ticker(raw_t)
        reps = clean_reports(rows)
        px = prices.get(t) or prices.get(raw_t)
        info = members_now.get(t) or {}
        sector = info.get("sector") or SECTOR_FROM_FMP.get(sectors_extra.get(t) or "", sectors_extra.get(t)) or "Unknown"
        taken = set()
        streak = 0
        for i, r in enumerate(reps):
            k = season_of(r["date"])
            v = verdict(r["ea"], r["ee"])
            streak = streak + 1 if v == 1 else 0
            if k < first or k > cur or k in taken:
                continue
            end = min(season_end(k), d(today))
            if t not in at(end):
                continue
            taken.add(k)
            prev = year_ago(reps, i)
            it = {
                "t": t, "sector": sector, "date": r["date"],
                "ea": r["ea"], "ee": r["ee"], "ra": r["ra"], "re": r["re"],
                "eps_v": v, "rev_v": verdict(r["ra"], r["re"]),
                "eps_s": surprise(r["ea"], r["ee"]),
                "rev_s": surprise(r["ra"], r["re"]),
                "eps_prev": prev["ea"] if prev else None, "ra_prev": prev["ra"] if prev else None,
                "react": reaction(px, spx, r["date"]),
                "streak": streak,
            }
            items_by_season.setdefault(k, []).append(it)
            if k in (cur, season_add(cur, -1)):
                company_now.setdefault(t, {})[k] = it
    seasons = []
    for k in seasons_between(first, cur):
        its = items_by_season.get(k, [])
        members = len(at(min(season_end(k), d(today))))
        s = summarize(its)
        s.update({"key": k, "label": season_label(k), "members": members, "reported_pct": pct(len(its), members),
                  "running": k == cur})
        secs = {}
        for it in its:
            secs.setdefault(it["sector"], []).append(it)
        s["sectors"] = {sec: {kk: vv for kk, vv in summarize(v).items()
                              if kk in ("n", "eps_beat", "rev_beat", "eps_surp_med", "rev_growth", "eps_growing", "rev_surp")}
                        for sec, v in secs.items() if sec != "Unknown"}
        seasons.append(s)

    def avg_over(keys, field):
        xs = [s[field] for s in seasons if s["key"] in keys and s[field] is not None and s["n"] >= 100]
        return round(sum(xs) / len(xs), 1) if xs else None

    def averages(k):
        out = {}
        for yrs in (5, 10):
            keys = set(seasons_between(season_add(k, -4 * yrs), season_add(k, -1)))
            out["avg%d" % yrs] = {f: avg_over(keys, f) for f in ("eps_beat", "rev_beat", "eps_surp_avg", "eps_surp_med",
                                                                  "rev_surp", "rev_growth", "eps_growing",
                                                                  "react_beat", "react_miss")}
        prev = next((s for s in seasons if s["key"] == season_add(k, -4)), None)
        out["year_ago"] = {f: prev[f] for f in ("eps_beat", "rev_beat", "eps_surp_med", "rev_growth", "eps_growing")} if prev else None
        return out

    for s in seasons:
        s.update(averages(s["key"]))
    last_full = season_add(cur, -1)
    by_key = {s["key"]: s for s in seasons}

    # current members, leaders (largest) first
    companies = []
    for t, info in members_now.items():
        t = norm_ticker(t)
        row = {"t": t, "name": info.get("name"), "sector": info.get("sector"), "mc": info.get("mc")}
        for k, tag in ((cur, "now"), (last_full, "last")):
            it = (company_now.get(t) or {}).get(k)
            if it:
                row[tag] = {"date": it["date"], "eps_a": it["ea"], "eps_e": it["ee"], "eps_s": rnd(it["eps_s"]),
                            "rev_a": it["ra"], "rev_e": it["re"], "rev_s": rnd(it["rev_s"]), "eps_v": it["eps_v"],
                            "rev_v": it["rev_v"], "eps_yoy": growth_pct(it["ea"], it["eps_prev"]),
                            "rev_yoy": growth_pct(it["ra"], it["ra_prev"]), "react": it["react"], "streak": it["streak"]}
        up = (upcoming_cal or {}).get(t)
        if up:
            row["next"] = up
        companies.append(row)
    companies.sort(key=lambda r: -(r.get("mc") or 0))
    for i, r in enumerate(companies):
        r["rank"] = i + 1

    streaks = sorted(([r["t"], (r.get("now") or r.get("last") or {}).get("streak") or 0] for r in companies),
                     key=lambda x: -x[1])[:25]
    years = {}
    for s in seasons:
        if s["n"] >= 100 and s["eps_beat"] is not None:
            years.setdefault(s["key"][:4], []).append(s)
    year_rows = []
    for y in sorted(years):
        ss = years[y]
        year_rows.append({"year": int(y), "seasons": len(ss),
                          "eps_beat": round(sum(x["eps_beat"] for x in ss) / len(ss), 1),
                          "rev_beat": round(sum(x["rev_beat"] for x in ss if x["rev_beat"] is not None) / max(1, sum(1 for x in ss if x["rev_beat"] is not None)), 1) if any(x["rev_beat"] is not None for x in ss) else None,
                          "rev_growth": mean(x["rev_growth"] for x in ss)})
    for i, yr in enumerate(year_rows):
        prev = year_rows[i - 1] if i and year_rows[i - 1]["year"] == yr["year"] - 1 else None
        yr["eps_beat_yoy"] = round(yr["eps_beat"] - prev["eps_beat"], 1) if prev else None
    return {
        "v": VERSION, "engine": "justhodl-earnings-season", "as_of": today,
        "current": cur, "current_label": season_label(cur), "last_full": last_full, "last_full_label": season_label(last_full),
        "now": by_key.get(cur), "last": by_key.get(last_full),
        "seasons": [{k: v for k, v in s.items()} for s in seasons],
        "years": year_rows,
        "companies": companies,
        "streaks": [{"t": t, "n": n} for t, n in streaks if n >= 4],
        "rules": RULES,
    }


def rnd(x, n=2):
    return round(x, n) if x is not None else None


def growth_pct(a, b):
    if a is None or b is None or b <= 0:
        return None
    return round((a / b - 1) * 100, 1)
