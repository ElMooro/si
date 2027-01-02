"""Pure helpers for justhodl-central-banks: parse the BIS files, find each bank's moves, build its row and the
world aggregates (share of banks hiking and cutting, the weighted world rate, the median real rate)."""
from __future__ import annotations

import csv
import io
import statistics
from datetime import date, timedelta

# BIS area code -> (ISO3 used by the map and the IMF rows, country, bank)
BANKS = {
    "US": ("USA", "United States", "Federal Reserve"),
    "XM": ("EURO", "Euro area", "European Central Bank"),
    "CN": ("CHN", "China", "People's Bank of China"),
    "JP": ("JPN", "Japan", "Bank of Japan"),
    "GB": ("GBR", "United Kingdom", "Bank of England"),
    "IN": ("IND", "India", "Reserve Bank of India"),
    "RU": ("RUS", "Russia", "Bank of Russia"),
    "ID": ("IDN", "Indonesia", "Bank Indonesia"),
    "BR": ("BRA", "Brazil", "Central Bank of Brazil"),
    "CA": ("CAN", "Canada", "Bank of Canada"),
    "KR": ("KOR", "South Korea", "Bank of Korea"),
    "MX": ("MEX", "Mexico", "Bank of Mexico"),
    "TR": ("TUR", "Turkey", "Central Bank of the Republic of Turkey"),
    "AU": ("AUS", "Australia", "Reserve Bank of Australia"),
    "SA": ("SAU", "Saudi Arabia", "Saudi Central Bank"),
    "PL": ("POL", "Poland", "National Bank of Poland"),
    "TH": ("THA", "Thailand", "Bank of Thailand"),
    "MY": ("MYS", "Malaysia", "Bank Negara Malaysia"),
    "CH": ("CHE", "Switzerland", "Swiss National Bank"),
    "PH": ("PHL", "Philippines", "Bangko Sentral ng Pilipinas"),
    "ZA": ("ZAF", "South Africa", "South African Reserve Bank"),
    "AR": ("ARG", "Argentina", "Central Bank of Argentina"),
    "CO": ("COL", "Colombia", "Bank of the Republic"),
    "SE": ("SWE", "Sweden", "Sveriges Riksbank"),
    "RO": ("ROU", "Romania", "National Bank of Romania"),
    "CL": ("CHL", "Chile", "Central Bank of Chile"),
    "PE": ("PER", "Peru", "Central Reserve Bank of Peru"),
    "CZ": ("CZE", "Czech Republic", "Czech National Bank"),
    "IL": ("ISR", "Israel", "Bank of Israel"),
    "HK": ("HKG", "Hong Kong", "Hong Kong Monetary Authority"),
    "NO": ("NOR", "Norway", "Norges Bank"),
    "DK": ("DNK", "Denmark", "Danmarks Nationalbank"),
    "HU": ("HUN", "Hungary", "Magyar Nemzeti Bank"),
    "NZ": ("NZL", "New Zealand", "Reserve Bank of New Zealand"),
    "KW": ("KWT", "Kuwait", "Central Bank of Kuwait"),
    "MA": ("MAR", "Morocco", "Bank Al-Maghrib"),
    "RS": ("SRB", "Serbia", "National Bank of Serbia"),
    "IS": ("ISL", "Iceland", "Central Bank of Iceland"),
    "MK": ("MKD", "North Macedonia", "National Bank of North Macedonia"),
    "HR": ("HRV", "Croatia", "Croatian National Bank"),
    "DE": ("DEU", "Germany", "Bundesbank"),
    "FR": ("FRA", "France", "Bank of France"),
    "IT": ("ITA", "Italy", "Bank of Italy"),
    "ES": ("ESP", "Spain", "Bank of Spain"),
    "NL": ("NLD", "Netherlands", "De Nederlandsche Bank"),
    "BE": ("BEL", "Belgium", "National Bank of Belgium"),
    "AT": ("AUT", "Austria", "Oesterreichische Nationalbank"),
    "PT": ("PRT", "Portugal", "Bank of Portugal"),
    "GR": ("GRC", "Greece", "Bank of Greece"),
}
# The 21 countries that use the euro (Bulgaria joined in January 2026): the map paints them with the ECB's rate.
EURO_MEMBERS = ["AUT", "BEL", "BGR", "HRV", "CYP", "EST", "FIN", "FRA", "DEU", "GRC", "IRL", "ITA", "LVA", "LTU",
                "LUX", "MLT", "NLD", "PRT", "SVK", "SVN", "ESP"]
MOVE_MIN = 0.004     # a change smaller than this (in points) is rounding, not a move
MONTH_MIN = 0.04     # a month counts as a hike or a cut when the rate ended it this much higher or lower
NOISY_MOVES = 40     # more changes than this in two years means the series is a market rate, not a set rate


def num(s):
    try:
        v = float(s)
    except (TypeError, ValueError):
        return None
    return v if v == v and abs(v) != float("inf") else None


def parse_csv(text):
    """BIS 'dataonly' CSV -> {area: [(period, value)]}, sorted, gaps (NaN) dropped."""
    out = {}
    for row in csv.DictReader(io.StringIO(text)):
        v = num(row.get("OBS_VALUE"))
        a, t = row.get("REF_AREA"), row.get("TIME_PERIOD")
        if v is None or not a or not t:
            continue
        out.setdefault(a, []).append((t, v))
    for a in out:
        out[a].sort()
    return out


def r(v, n=2):
    return None if v is None else round(v, n)


def bp(v):
    """A change in points as whole basis points."""
    return None if v is None else int(round(v * 100))


def moves(obs):
    """Each change in a daily series: (date, from, to)."""
    out, prev = [], None
    for d, v in obs:
        if prev is not None and abs(v - prev) >= MOVE_MIN:
            out.append((d, prev, v))
        prev = v
    return out


def month_end(obs):
    """Daily or monthly observations -> {YYYY-MM: last value of the month}."""
    out = {}
    for d, v in obs:
        out[d[:7]] = v
    return out


def months_between(a, b):
    """Every YYYY-MM from a to b inclusive."""
    y, m = int(a[:4]), int(a[5:7])
    out = []
    while "%04d-%02d" % (y, m) <= b:
        out.append("%04d-%02d" % (y, m))
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def shift_month(ym, k):
    y, m = int(ym[:4]), int(ym[5:7]) + k
    while m <= 0:
        y, m = y - 1, m + 12
    while m > 12:
        y, m = y + 1, m - 12
    return "%04d-%02d" % (y, m)


def value_on(obs, d):
    """The last value on or before date d."""
    best = None
    for t, v in obs:
        if t <= d:
            best = v
        else:
            break
    return best


YEAR_NOISY = 24     # more changes than this in one calendar year: that year the series behaved like a market rate


def noisy_years(mv):
    """Calendar years in which a series changed more often than a set rate does."""
    count = {}
    for d, _a, _b in mv:
        count[d[:4]] = count.get(d[:4], 0) + 1
    return {y for y, k in count.items() if k > YEAR_NOISY}


def is_noisy(mv, as_of):
    since = (date.fromisoformat(as_of) - timedelta(days=730)).isoformat()
    return sum(1 for m in mv if m[0] >= since) > NOISY_MOVES


def streak(mv):
    """The run of same-direction moves that ends with the last move: (direction, count, first date)."""
    if not mv:
        return None
    sign = 1 if mv[-1][2] > mv[-1][1] else -1
    k, first = 0, mv[-1][0]
    for d, a, b in reversed(mv):
        if (1 if b > a else -1) != sign:
            break
        k += 1
        first = d
    return {"dir": "hike" if sign > 0 else "cut", "count": k, "since": first}


def bank_row(area, obs, cpi_obs, imf_next, ppp, as_of):
    """One bank's line on the board."""
    iso3, country, bank = BANKS.get(area, (area, area, area))
    last_d, last_v = obs[-1]
    mv = moves(obs)
    noisy = is_noisy(mv, as_of)
    d12 = (date.fromisoformat(last_d) - timedelta(days=365)).isoformat()
    d3 = (date.fromisoformat(last_d) - timedelta(days=91)).isoformat()
    ago12, ago3 = value_on(obs, d12), value_on(obs, d3)
    recent = [m for m in mv if m[0] > d12]
    since96 = [v for d, v in obs if d >= "1996-01-01"]
    hi = max(since96) if since96 else None
    lo = min(since96) if since96 else None
    cpi = cpi_obs[-1] if cpi_obs else None
    row = {
        "area": area, "iso3": iso3, "country": country, "bank": bank,
        "rate": r(last_v, 3), "date": last_d,
        "year_ago": r(ago12, 3),
        "chg_3m": bp(last_v - ago3) if ago3 is not None else None,
        "chg_12m": bp(last_v - ago12) if ago12 is not None else None,
        "market": noisy,
        "high96": r(hi, 3), "low96": r(lo, 3),
        "first": obs[0][0],
        "ppp_bn": ppp,
    }
    if not noisy:
        row["hikes_12m"] = sum(1 for m in recent if m[2] > m[1])
        row["cuts_12m"] = sum(1 for m in recent if m[2] < m[1])
        if mv:
            d, a, b = mv[-1]
            row["last_move"] = {"date": d, "from": r(a, 3), "to": r(b, 3), "bp": bp(b - a)}
            row["streak"] = streak(mv)
    if cpi:
        row["cpi"] = r(cpi[1], 1)
        row["cpi_month"] = cpi[0]
        row["real"] = r(last_v - cpi[1], 2)
    if imf_next is not None:
        row["imf_infl_next"] = r(imf_next, 1)
        row["real_fwd"] = r(last_v - imf_next, 2)
    return row


def order_rows(rows):
    """The United States first, then the euro area, then the rest by the size of the economy (PPP)."""
    def key(x):
        if x["area"] == "US":
            return (0, 0)
        return (1, -(x.get("ppp_bn") or 0))
    return sorted(rows, key=key)


def aggregates(monthly, weights, cpi_monthly, months, skip=None):
    """Per month: banks with a rate, how many ended the month higher/lower than the month before and than a year
    before, the economy-weighted average and the median rate, and the median real rate. skip holds (area, year)
    pairs whose month-to-month changes are left out of the hiking/cutting counts (years the series was a market rate)."""
    skip = skip or set()
    out = []
    for ym in months:
        prev, ago = shift_month(ym, -1), shift_month(ym, -12)
        n = up = dn = up12 = dn12 = n12 = 0
        vals, wsum, wv, reals = [], 0.0, 0.0, []
        for a, ser in monthly.items():
            v = ser.get(ym)
            if v is None:
                continue
            n += 1
            vals.append(v)
            w = weights.get(a) or 0
            if w:
                wsum += w
                wv += w * v
            p = ser.get(prev)
            if p is not None and (a, ym[:4]) not in skip:
                if v - p >= MONTH_MIN:
                    up += 1
                elif p - v >= MONTH_MIN:
                    dn += 1
            q = ser.get(ago)
            if q is not None:
                n12 += 1
                if v - q >= MONTH_MIN:
                    up12 += 1
                elif q - v >= MONTH_MIN:
                    dn12 += 1
            c = (cpi_monthly.get(a) or {}).get(ym)
            if c is not None:
                reals.append(v - c)
        if not n:
            continue
        out.append([ym, n, up, dn, n12, up12, dn12,
                    r(wv / wsum) if wsum else None,
                    r(statistics.median(vals)),
                    r(statistics.median(reals)) if len(reals) >= 5 else None])
    return out


AGG_FIELDS = ["month", "banks", "hiking", "cutting", "banks_12m", "higher_12m", "lower_12m",
              "weighted_rate", "median_rate", "median_real_rate"]


def summary(rows, agg):
    """The few lines that open the page."""
    live = [x for x in rows if not x.get("stale")]
    last = agg[-1] if agg else None
    cut12 = sum(1 for x in live if (x.get("chg_12m") or 0) <= -4)
    hike12 = sum(1 for x in live if (x.get("chg_12m") or 0) >= 4)
    hold = len(live) - cut12 - hike12
    out = {"banks": len(live), "lower_than_a_year_ago": cut12, "higher_than_a_year_ago": hike12,
           "same_as_a_year_ago": hold}
    if last:
        out["month"] = last[0]
        out["weighted_rate"] = last[7]
        out["median_rate"] = last[8]
        real = [x for x in agg if x[9] is not None]
        if real:
            out["median_real_rate"] = real[-1][9]
            out["real_month"] = real[-1][0]
    reals = [x["real"] for x in live if x.get("real") is not None]
    if reals:
        out["negative_real"] = sum(1 for v in reals if v < 0)
        out["with_real"] = len(reals)
    return out
