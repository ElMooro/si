"""pk_signals - the stock signals of the asset picker, each worked out only from what was known on the day it is read.

Pure functions, no I/O. Inputs are plain lists and dicts:
  closes   [(YYYY-MM-DD, close with dividends reinvested)], ascending
  years    [{"end", "known", <statement fields>}] ascending, one per fiscal year (see statement_years)
  reports  [{"date", "ea", "ee", "ra", "re"}] ascending (reported and estimated EPS and revenue)

Signals (higher = better unless said):
  momentum     12-month change skipping the latest month (the 12-1 rule; the latest month tends to reverse)
  low_vol      minus the yearly volatility of the last 252 daily moves
  value        earnings yield and book to price (market value on the day), averaged as ranks later
  quality      gross profit to assets, return on assets, minus accruals (profit not backed by cash)
  piotroski    the 0-9 F-score of financial strength (Piotroski 2000)
  drift        latest EPS and revenue surprises and the beat streak, fading after a report ages
Flags (not ranked):
  altman_z     Altman's Z (1968); below 1.81 = distress zone (not used for banks, insurers or property trusts)
  beneish_m    Beneish's M (1999, 8 ratios); above -1.78 = earnings may be managed
"""
from __future__ import annotations

import bisect
import math
from datetime import date, timedelta

LAG_DAYS = 120          # a yearly report is used only 120 days after its year closed unless a real filing day is known
FILING_MIN, FILING_MAX = 20, 200   # a filing day 20-200 days after the year end is taken as real; anything else is not


def num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def div(a, b):
    if a is None or b is None or b == 0:
        return None
    return a / b


# ------------------------------------------------------------------------------------------------------- prices
class Series:
    """Closes with fast lookup of the last close on or before a day."""

    def __init__(self, rows):
        rows = [(d[:10], float(v)) for d, v in rows if d and v is not None and float(v) > 0]
        rows.sort()
        self.d = [d for d, _ in rows]
        self.v = [v for _, v in rows]

    def __len__(self):
        return len(self.d)

    def idx(self, day):
        """Index of the last close on or before `day` (-1 if none)."""
        return bisect.bisect_right(self.d, day) - 1

    def at(self, day, max_gap=10):
        i = self.idx(day)
        if i < 0:
            return None
        if (date.fromisoformat(day) - date.fromisoformat(self.d[i])).days > max_gap:
            return None
        return self.v[i]

    def first(self):
        return self.d[0] if self.d else None

    def last(self):
        return self.d[-1] if self.d else None


def ret(s, a, b, max_gap=10):
    pa, pb = s.at(a, max_gap), s.at(b, max_gap)
    if pa is None or pb is None:
        return None
    return pb / pa - 1


def vol(s, day, n=252, min_n=150):
    """Yearly volatility of the last n daily log moves up to `day` (None when fewer than min_n)."""
    i = s.idx(day)
    if i < min_n:
        return None
    lo = max(1, i - n + 1)
    xs = [math.log(s.v[k] / s.v[k - 1]) for k in range(lo, i + 1)]
    if len(xs) < min_n:
        return None
    m = sum(xs) / len(xs)
    var = sum((x - m) ** 2 for x in xs) / (len(xs) - 1)
    return math.sqrt(var * 252)


def month_end_days(first, last):
    """Last calendar day of every month from first to last (YYYY-MM-DD)."""
    y, m = int(first[:4]), int(first[5:7])
    out = []
    while True:
        nm = date(y + (m == 12), m % 12 + 1, 1)
        d = (nm - timedelta(days=1)).isoformat()
        if d > last:
            break
        out.append(d)
        y, m = nm.year, nm.month
    return out


def shift_month(day, k):
    """Month end k months from a month end (k may be negative)."""
    y, m = int(day[:4]), int(day[5:7])
    m0 = y * 12 + (m - 1) + k
    y2, m2 = divmod(m0, 12)
    nm = date(y2 + (m2 == 11), (m2 + 1) % 12 + 1, 1)
    return (nm - timedelta(days=1)).isoformat()


def momentum(s, day):
    """12-1 momentum: the change from 12 months ago to 1 month ago."""
    return ret(s, shift_month(day, -12), shift_month(day, -1))


# ---------------------------------------------------------------------------------------------------- statements
FIELDS = {
    # ours: (statement, FMP field)
    "revenue": ("is", "revenue"), "cogs": ("is", "costOfRevenue"), "gross_profit": ("is", "grossProfit"),
    "sga": ("is", "sellingGeneralAndAdministrativeExpenses"), "ebit": ("is", "operatingIncome"),
    "net_income": ("is", "netIncome"), "dep": ("is", "depreciationAndAmortization"),
    "shares": ("is", "weightedAverageShsOutDil"),
    "assets": ("bs", "totalAssets"), "current_assets": ("bs", "totalCurrentAssets"),
    "current_liab": ("bs", "totalCurrentLiabilities"), "liabilities": ("bs", "totalLiabilities"),
    "receivables": ("bs", "netReceivables"), "ppe": ("bs", "propertyPlantEquipmentNet"),
    "lt_debt": ("bs", "longTermDebt"), "retained": ("bs", "retainedEarnings"), "equity": ("bs", "totalStockholdersEquity"),
    "securities": ("bs", "shortTermInvestments"), "cash": ("bs", "cashAndCashEquivalents"),
    "cfo": ("cf", "operatingCashFlow"), "cf_dep": ("cf", "depreciationAndAmortization"),
}


def known_day(end, filing):
    """The first day a yearly report can be used: its filing day when that looks real, else the year end + LAG_DAYS."""
    try:
        e = date.fromisoformat(end[:10])
    except (TypeError, ValueError):
        return None
    if filing:
        try:
            f = date.fromisoformat(str(filing)[:10])
            gap = (f - e).days
            if FILING_MIN <= gap <= FILING_MAX:
                return (f + timedelta(days=1)).isoformat()
        except ValueError:
            pass
    return (e + timedelta(days=LAG_DAYS)).isoformat()


def statement_years(inc, bal, cfs):
    """Join FMP's yearly income, balance-sheet and cash-flow rows by period end into
    [{"end", "known", <ours>}] ascending.  A year needs at least revenue, net income and assets."""
    by = {}
    for tag, rows in (("is", inc), ("bs", bal), ("cf", cfs)):
        for r in rows or []:
            if not isinstance(r, dict):
                continue
            end = (r.get("date") or "")[:10]
            if len(end) != 10:
                continue
            row = by.setdefault(end, {"end": end, "_filed": []})
            fd = r.get("filingDate") or r.get("acceptedDate")
            if fd:
                row["_filed"].append(str(fd)[:10])
            for ours, (st, f) in FIELDS.items():
                if st == tag and ours not in row:
                    row[ours] = num(r.get(f))
    out = []
    for end, row in sorted(by.items()):
        filed = sorted(row.pop("_filed"))
        row["known"] = known_day(end, filed[-1] if filed else None)
        if row.get("dep") is None:
            row["dep"] = row.get("cf_dep")
        if row.get("revenue") is not None and row.get("net_income") is not None and row.get("assets"):
            out.append(row)
    # a restated or duplicate year very close to the last one (fiscal year change) keeps the later
    clean = []
    for row in out:
        if clean and (date.fromisoformat(row["end"]) - date.fromisoformat(clean[-1]["end"])).days < 200:
            clean[-1] = row
        else:
            clean.append(row)
    return clean


def years_known(years, day):
    """The yearly reports known on `day`, ascending (the newest last)."""
    return [y for y in years if y["known"] and y["known"] <= day]


def piotroski(cur, prev):
    """Piotroski's F-score (0-9) from this year and the year before; None when a part cannot be read."""
    if not cur or not prev:
        return None
    ta0, ta1 = prev.get("assets"), cur.get("assets")
    if not ta0 or not ta1:
        return None
    pts = 0
    roa1, roa0 = div(cur.get("net_income"), ta0), div(prev.get("net_income"), prev.get("_ta_before") or ta0)
    cfo = div(cur.get("cfo"), ta0)
    if roa1 is None or cfo is None:
        return None
    pts += roa1 > 0
    pts += cfo > 0
    pts += roa0 is not None and roa1 > roa0
    pts += cfo > roa1
    lev1, lev0 = div(cur.get("lt_debt") or 0, ta1), div(prev.get("lt_debt") or 0, ta0)
    pts += lev1 is not None and lev0 is not None and lev1 <= lev0
    cr1 = div(cur.get("current_assets"), cur.get("current_liab"))
    cr0 = div(prev.get("current_assets"), prev.get("current_liab"))
    pts += cr1 is not None and cr0 is not None and cr1 > cr0
    s1, s0 = cur.get("shares"), prev.get("shares")
    pts += s1 is not None and s0 is not None and s1 <= s0 * 1.005
    gm1, gm0 = div(cur.get("gross_profit"), cur.get("revenue")), div(prev.get("gross_profit"), prev.get("revenue"))
    pts += gm1 is not None and gm0 is not None and gm1 > gm0
    at1, at0 = div(cur.get("revenue"), ta0), div(prev.get("revenue"), prev.get("_ta_before") or ta0)
    pts += at1 is not None and at0 is not None and at1 > at0
    return int(pts)


def altman_z(cur, mcap):
    """Altman's original Z: 1.2 WC/TA + 1.4 RE/TA + 3.3 EBIT/TA + 0.6 MV/TL + 1.0 Sales/TA."""
    ta = cur.get("assets") if cur else None
    if not ta or mcap is None:
        return None
    wc = None if cur.get("current_assets") is None or cur.get("current_liab") is None else cur["current_assets"] - cur["current_liab"]
    tl = cur.get("liabilities")
    parts = [div(wc, ta), div(cur.get("retained"), ta), div(cur.get("ebit"), ta), div(mcap, tl), div(cur.get("revenue"), ta)]
    if any(p is None for p in parts):
        return None
    return 1.2 * parts[0] + 1.4 * parts[1] + 3.3 * parts[2] + 0.6 * parts[3] + 1.0 * parts[4]


def beneish_m(cur, prev):
    """Beneish's 8-ratio M-score; None when a ratio cannot be read."""
    if not cur or not prev:
        return None
    s1, s0 = cur.get("revenue"), prev.get("revenue")
    if not s1 or not s0:
        return None
    dsri = div(div(cur.get("receivables"), s1), div(prev.get("receivables"), s0))
    gm0, gm1 = div(prev.get("gross_profit"), s0), div(cur.get("gross_profit"), s1)
    gmi = div(gm0, gm1)

    def aq(y):
        ta = y.get("assets")
        if not ta or y.get("current_assets") is None or y.get("ppe") is None:
            return None
        return 1 - (y["current_assets"] + y["ppe"] + (y.get("securities") or 0)) / ta
    aqi = div(aq(cur), aq(prev))
    sgi = div(s1, s0)

    def dr(y):
        d, p = y.get("dep"), y.get("ppe")
        return div(d, (d or 0) + (p or 0)) if d is not None and p is not None else None
    depi = div(dr(prev), dr(cur))
    sgai = div(div(cur.get("sga"), s1), div(prev.get("sga"), s0))

    def lev(y):
        return div((y.get("current_liab") or 0) + (y.get("lt_debt") or 0), y.get("assets"))
    lvgi = div(lev(cur), lev(prev))
    tata = div(None if cur.get("net_income") is None or cur.get("cfo") is None else cur["net_income"] - cur["cfo"], cur.get("assets"))
    parts = [dsri, gmi, aqi, sgi, depi, sgai, lvgi, tata]
    if any(p is None for p in parts):
        return None
    # a ratio this far out means a broken row, not a company
    if any(abs(p) > 50 for p in parts[:7]):
        return None
    return (-4.84 + 0.92 * dsri + 0.528 * gmi + 0.404 * aqi + 0.892 * sgi + 0.115 * depi - 0.172 * sgai + 4.679 * tata - 0.327 * lvgi)


FINANCIAL_SECTORS = {"Financials", "Financial Services", "Real Estate"}


def fundamentals_at(years, day, mcap, sector=None):
    """Value, quality and accounting reads from the reports known on `day`, with the market value of that day."""
    ys = years_known(years, day)
    out = {}
    if not ys:
        return out
    cur = ys[-1]
    if (date.fromisoformat(day) - date.fromisoformat(cur["end"])).days > 550:       # the newest known year is stale
        return out
    prev = ys[-2] if len(ys) > 1 and (date.fromisoformat(cur["end"]) - date.fromisoformat(ys[-2]["end"])).days < 450 else None
    if prev is not None and len(ys) > 2:
        prev = dict(prev, _ta_before=ys[-3].get("assets"))
    ta = cur.get("assets")
    fin = sector in FINANCIAL_SECTORS
    if mcap and mcap > 0:
        ey = div(cur.get("net_income"), mcap)
        bp = div(cur.get("equity"), mcap)
        out["ey"] = ey
        out["bp"] = bp if bp is not None and bp > 0 else None
    if ta:
        gp = cur.get("gross_profit")
        out["gpa"] = None if fin or gp is None else gp / ta
        out["roa"] = div(cur.get("net_income"), (prev or {}).get("assets") or ta)
        if cur.get("cfo") is not None and cur.get("net_income") is not None:
            out["accruals"] = (cur["net_income"] - cur["cfo"]) / ta
    out["piotroski"] = piotroski(cur, prev)
    if not fin:
        out["altman_z"] = altman_z(cur, mcap)
        out["beneish_m"] = beneish_m(cur, prev)
    out["fy_end"] = cur["end"]
    return out


# ------------------------------------------------------------------------------------------------------- earnings
def clean_reports(rows):
    """FMP /stable/earnings rows -> [{"date","ea","ee","ra","re"}] ascending, reported quarters only."""
    seen, out = set(), []
    for r in sorted(rows or [], key=lambda r: r.get("date") or ""):
        ds = (r.get("date") or "")[:10]
        ea, ee = num(r.get("epsActual")), num(r.get("epsEstimated"))
        if len(ds) != 10 or ds in seen or ea is None or ee is None:
            continue
        seen.add(ds)
        out.append({"date": ds, "ea": ea, "ee": ee, "ra": num(r.get("revenueActual")), "re": num(r.get("revenueEstimated"))})
    return out


def surprise(a, e):
    """Surprise as a share of the estimate, held to +-1 (a tiny estimate makes the ratio meaningless past that)."""
    if a is None or e is None:
        return None
    base = max(abs(e), 0.05)
    return max(-1.0, min(1.0, (a - e) / base))


def drift(reports, day):
    """Earnings drift read on `day` from the reports already out: {"eps_s","rev_s","streak","age","score"} or None.
    score = EPS surprise + half the revenue surprise (both capped) + 0.05 a quarter of beat streak (to 4), faded by age:
    full for 63 days after the report, half to 126, none after 190 (the drift is mostly done by then)."""
    if not reports:
        return None
    i = bisect.bisect_left([r["date"] for r in reports], day) - 1      # a report dated today may come out after this close
    if i < 0:
        return None
    last = reports[i]
    age = (date.fromisoformat(day) - date.fromisoformat(last["date"])).days
    if age > 190:
        return None
    es = surprise(last["ea"], last["ee"])
    rs = None
    if last.get("ra") and last.get("re"):
        rs = max(-0.5, min(0.5, (last["ra"] - last["re"]) / abs(last["re"])))
    streak = 0
    for r in reversed(reports[: i + 1]):
        if r["ea"] > r["ee"]:
            streak += 1
        else:
            break
    fade = 1.0 if age <= 63 else (0.5 if age <= 126 else 0.25)
    score = (max(-0.5, min(0.5, es)) + 0.5 * (rs or 0.0) + 0.05 * min(streak, 4)) * fade
    return {"eps_s": round(es, 4), "rev_s": None if rs is None else round(rs, 4), "streak": streak, "age": age, "score": score}
