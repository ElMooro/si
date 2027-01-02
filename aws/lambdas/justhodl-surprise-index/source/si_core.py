"""Pure parts of the economic surprise index (no network, no AWS); unit tested.

A release counts when the calendar has both its actual figure and the consensus estimate. Each release's surprise
(actual minus estimate) is scaled by how big that same release's surprises have been before it (only earlier
releases, so no look-ahead), clipped at 3, signed so that positive means a stronger economy (a lower unemployment
rate counts as a beat), and weighted by the calendar's impact level. The index on a day is the weighted average of
the scaled surprises over the last 90 days, newer releases counting more (half-life 30 days), times 100. Inflation
releases go into their own index (positive = prices above what was expected), as in Citigroup's surprise indices.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
import math
import re

WINDOW_DAYS = 90
HALF_LIFE = 30.0
MIN_PRIOR = 6
PRIOR_KEEP = 40
CLIP = 3.0
MIN_RELEASES = 8
BAND = 20.0
IMPACT_W = {"high": 3.0, "medium": 2.0, "low": 1.0}

# Not economic news: positions, inventories of oil, auctions, speeches, policy decisions, weekly mortgage surveys.
SKIP = re.compile(r"auction|rig count|cftc|speculative|crude|gasoline|distillate|heating oil|natural gas|cushing|"
                  r"refinery|stocks change|speech|testimony|holiday|interest rate decision|rate decision|deposit facility|"
                  r"lending facility|reserve requirement|loan prime rate|mba |mortgage applications|mortgage rate|"
                  r"redbook|bond yield|bill yield|note yield|\b\d+-year\b|\b\d+-month\b|\b\d+-week\b|fed balance|"
                  r"foreign exchange reserves|fx reserves|gold reserves|money supply|m1|m2|m3|budget|treasury|"
                  r"meeting minutes|monetary policy|press conference|summary of projections|election|inventories|"
                  r"tankan.*outlook|eia ", re.I)
INFLATION = re.compile(r"\bcpi\b|\bppi\b|\bpce price|price index|inflation|deflator|\bhicp\b|import prices|export prices|"
                       r"producer prices|consumer prices|wholesale prices|\brpi\b|core pce", re.I)
# Lower than expected is the stronger outcome.
LOWER_BETTER = re.compile(r"unemployment|jobless|claimant|job cuts|initial claims|continuing claims|layoff|"
                          r"redundanc|bankruptc|insolvenc", re.I)
FAMILY = [
    ("Labor", re.compile(r"payroll|employment|unemployment|jobless|claims|job|hours|earnings|wage|labor|labour|claimant", re.I)),
    ("Housing", re.compile(r"housing|home|building permits|construction|mortgage|pending|existing|new home|house price|nahb", re.I)),
    ("Business", re.compile(r"pmi|ism|manufactur|industrial|factory|durable|orders|production|capacity|business|empire|"
                            r"philadelphia|richmond|kansas|dallas|chicago|ifo|zew|tankan|services", re.I)),
    ("Consumer", re.compile(r"retail|consumer|sentiment|confidence|spending|personal income|sales|michigan", re.I)),
    ("Output and trade", re.compile(r"gdp|trade|balance|exports|imports|current account|output", re.I)),
]

COUNTRY_NAMES = {
    "US": "United States", "EU": "Euro area", "UK": "United Kingdom", "JP": "Japan", "CN": "China", "DE": "Germany",
    "FR": "France", "IT": "Italy", "ES": "Spain", "CA": "Canada", "AU": "Australia", "NZ": "New Zealand",
    "CH": "Switzerland", "SE": "Sweden", "NO": "Norway", "KR": "South Korea", "IN": "India", "BR": "Brazil",
    "MX": "Mexico", "ZA": "South Africa", "TR": "Turkey", "ID": "Indonesia", "SG": "Singapore", "HK": "Hong Kong",
    "TW": "Taiwan", "PL": "Poland", "RU": "Russia", "NL": "Netherlands", "IE": "Ireland", "DK": "Denmark",
    "AM": "Armenia", "AR": "Argentina", "AT": "Austria", "BE": "Belgium", "BG": "Bulgaria", "CL": "Chile", "CO": "Colombia",
    "CY": "Cyprus", "CZ": "Czech Republic", "EE": "Estonia", "FI": "Finland", "GE": "Georgia", "GR": "Greece",
    "HR": "Croatia", "HU": "Hungary", "IL": "Israel", "IS": "Iceland", "LT": "Lithuania", "LV": "Latvia",
    "MY": "Malaysia", "PH": "Philippines", "PT": "Portugal", "RO": "Romania", "RS": "Serbia", "SA": "Saudi Arabia",
    "SI": "Slovenia", "SK": "Slovakia", "TH": "Thailand", "VN": "Vietnam", "PE": "Peru", "EG": "Egypt", "NG": "Nigeria",
    "KE": "Kenya", "PK": "Pakistan", "AE": "United Arab Emirates", "QA": "Qatar", "KW": "Kuwait", "LU": "Luxembourg",
    "MT": "Malta", "UA": "Ukraine", "KZ": "Kazakhstan", "MA": "Morocco", "BD": "Bangladesh", "LK": "Sri Lanka",
}
# Weights for the world line, roughly each economy's share of world output (only the economies read are used).
WORLD_W = {"US": 25, "CN": 18, "EU": 15, "JP": 5, "IN": 4, "UK": 3, "CA": 2, "KR": 2, "BR": 2, "AU": 2, "MX": 1.5,
           "CH": 1, "SE": 0.6, "NO": 0.5, "NZ": 0.3}
TOP = ["US", "EU", "UK", "JP", "CN", "DE", "CA", "AU"]


def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def as_num(v):
    if is_num(v):
        return float(v)
    if isinstance(v, str):
        try:
            f = float(v.replace(",", "").strip())
            return f if math.isfinite(f) else None
        except ValueError:
            return None
    return None


def series_name(event):
    """'Retail Sales MoM (Nov)' -> 'Retail Sales MoM'; 'Initial Jobless Claims (Dec/06)' -> 'Initial Jobless Claims'."""
    s = re.sub(r"\s*\([^)]*\)\s*$", "", str(event or "")).strip()
    return re.sub(r"\s+", " ", s)


def kind_of(name):
    if SKIP.search(name):
        return None
    return "inflation" if INFLATION.search(name) else "growth"


def family_of(name):
    for fam, rx in FAMILY:
        if rx.search(name):
            return fam
    return "Other"


def parse_day(v):
    s = str(v or "")[:10]
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


def releases(rows):
    """Calendar rows -> releases with an actual and an estimate, oldest first, one per country, series and day."""
    out, seen = [], set()
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        a, e = as_num(r.get("actual")), as_num(r.get("estimate"))
        d = parse_day(r.get("date"))
        c = str(r.get("country") or "").strip().upper()
        name = series_name(r.get("event"))
        if a is None or e is None or d is None or not c or not name:
            continue
        kind = kind_of(name)
        if not kind:
            continue
        k = (c, name, d.isoformat())
        if k in seen:
            continue
        seen.add(k)
        out.append({"c": c, "s": name, "d": d.isoformat(), "t": str(r.get("date") or "")[11:16], "a": a, "e": e,
                    "p": as_num(r.get("previous")), "u": str(r.get("unit") or "").strip()[:8],
                    "w": IMPACT_W.get(str(r.get("impact") or "").strip().lower(), 0.5), "k": kind,
                    "ev": str(r.get("event") or "")[:90]})
    out.sort(key=lambda x: (x["d"], x["t"], x["c"], x["s"]))
    return out


def score(rel):
    """Adds z (scaled, signed surprise) to each release that has enough earlier releases of the same series."""
    hist = {}
    for r in rel:
        key = (r["c"], r["s"])
        past = hist.setdefault(key, [])
        raw = r["a"] - r["e"]
        z = None
        if len(past) >= MIN_PRIOR:
            m = sum(past) / len(past)
            sd = math.sqrt(sum((x - m) ** 2 for x in past) / (len(past) - 1))
            if sd > 0:
                z = max(-CLIP, min(CLIP, raw / sd))
                if r["k"] == "growth" and LOWER_BETTER.search(r["s"]):
                    z = -z
                z = round(z, 3)
        r["z"] = z
        past.append(raw)
        if len(past) > PRIOR_KEEP:
            del past[0]
    return rel


def index_at(rel_sorted, day, country=None, kind="growth", start=0, min_n=MIN_RELEASES):
    """Weighted decayed average of z over the 90 days to `day` (inclusive), times 100. Returns (value, releases)."""
    lo = (day - timedelta(days=WINDOW_DAYS)).isoformat()
    hi = day.isoformat()
    num = den = 0.0
    n = 0
    for r in rel_sorted[start:]:
        if r["d"] > hi:
            break
        if r["d"] <= lo or r["z"] is None or r["k"] != kind or (country and r["c"] != country):
            continue
        age = (day - date.fromisoformat(r["d"])).days
        w = r["w"] * 0.5 ** (age / HALF_LIFE)
        num += w * r["z"]
        den += w
        n += 1
    if n < min_n or den <= 0:
        return None, n
    return round(100 * num / den, 1), n


def fridays(first, last):
    d = first + timedelta(days=(4 - first.weekday()) % 7)
    out = []
    while d <= last:
        out.append(d)
        d += timedelta(days=7)
    return out


def weekly(rel, first, last, countries, kinds=("growth", "inflation")):
    """{country: {kind: [[day, value], ...]}} on each Friday plus the last day."""
    days = fridays(first, last)
    if not days or days[-1] != last:
        days.append(last)
    by_c = {}
    for r in rel:
        by_c.setdefault(r["c"], []).append(r)
    out = {}
    for c in countries:
        rs = by_c.get(c) or []
        out[c] = {}
        for k in kinds:
            pts, start = [], 0
            for d in days:
                lo = (d - timedelta(days=WINDOW_DAYS)).isoformat()
                while start < len(rs) and rs[start]["d"] <= lo:
                    start += 1
                v, _ = index_at(rs, d, None, k, start)
                pts.append([d.isoformat(), v])
            out[c][k] = pts
    return out


def world_line(hist, kind="growth"):
    """GDP-weighted average of the country lines that have a value on each day."""
    days = None
    for c in WORLD_W:
        if c in hist:
            days = [p[0] for p in hist[c][kind]]
            break
    if not days:
        return []
    out = []
    for i, d in enumerate(days):
        num = den = 0.0
        for c, w in WORLD_W.items():
            pts = (hist.get(c) or {}).get(kind) or []
            if i < len(pts) and pts[i][0] == d and is_num(pts[i][1]):
                num += w * pts[i][1]
                den += w
        out.append([d, round(num / den, 1) if den >= 40 else None])
    return out


def band(v):
    if not is_num(v):
        return None
    return "Beating" if v >= BAND else "Missing" if v <= -BAND else "In line"


def ago(pts, weeks):
    """Value `weeks` points before the last non-empty one."""
    vals = [p for p in pts if is_num(p[1])]
    if len(vals) <= weeks:
        return None
    return vals[-1 - weeks][1]


def corr(xs, ys):
    pairs = [(x, y) for x, y in zip(xs, ys) if is_num(x) and is_num(y)]
    n = len(pairs)
    if n < 20:
        return None, n
    mx = sum(p[0] for p in pairs) / n
    my = sum(p[1] for p in pairs) / n
    sxy = sum((p[0] - mx) * (p[1] - my) for p in pairs)
    sx = math.sqrt(sum((p[0] - mx) ** 2 for p in pairs))
    sy = math.sqrt(sum((p[1] - my) ** 2 for p in pairs))
    if sx == 0 or sy == 0:
        return None, n
    return round(sxy / (sx * sy), 3), n


def on_or_before(series, day):
    """Last value at or before `day` from a sorted [[iso, value], ...] list (binary search)."""
    lo, hi = 0, len(series) - 1
    best = None
    while lo <= hi:
        mid = (lo + hi) // 2
        if series[mid][0] <= day:
            best = series[mid][1]
            lo = mid + 1
        else:
            hi = mid - 1
    return best


def test_us(line, spx, ten):
    """What the US growth line has meant: S&P 500 over the next 13 weeks by band, the line's own pull back toward zero,
    and how it moves with the 10-year yield over the same 13 weeks. Weekly points overlap, so treat as a guide."""
    days = [p[0] for p in line]
    vals = [p[1] for p in line]
    shift = lambda d, w: (date.fromisoformat(d) + timedelta(days=7 * w)).isoformat()
    fwd_spx, chg_line, chg_ten, back_line = [], [], [], []
    for i, d in enumerate(days):
        s0, s1 = on_or_before(spx, d), on_or_before(spx, shift(d, 13))
        ok_future = shift(d, 13) <= days[-1]
        fwd_spx.append(round(100 * (s1 / s0 - 1), 2) if ok_future and is_num(s0) and is_num(s1) and s0 > 0 else None)
        chg_line.append(vals[i + 13] - vals[i] if i + 13 < len(vals) and is_num(vals[i]) and is_num(vals[i + 13]) else None)
        t0, tb = on_or_before(ten, d), on_or_before(ten, shift(d, -13))
        chg_ten.append(round(t0 - tb, 3) if is_num(t0) and is_num(tb) else None)
        back_line.append(vals[i] - vals[i - 13] if i >= 13 and is_num(vals[i]) and is_num(vals[i - 13]) else None)
    buckets = []
    for name, test in (("Missing (-20 and below)", lambda v: v <= -BAND), ("In line (-20 to 20)", lambda v: -BAND < v < BAND),
                       ("Beating (20 and up)", lambda v: v >= BAND)):
        r = [f for v, f in zip(vals, fwd_spx) if is_num(v) and is_num(f) and test(v)]
        buckets.append({"range": name, "weeks": len(r), "avg_pct": round(sum(r) / len(r), 2) if r else None,
                        "up_share": round(100 * sum(1 for x in r if x > 0) / len(r)) if r else None})
    c_spx = corr(vals, fwd_spx)
    c_rev = corr(vals, chg_line)
    c_ten = corr(vals, chg_ten)
    c_ten_chg = corr(back_line, chg_ten)
    return {"spx_next_13w": {"corr": c_spx[0], "weeks": c_spx[1], "buckets": buckets},
            "mean_reversion": {"corr": c_rev[0], "weeks": c_rev[1]},
            "ten_year_same_13w": {"corr": c_ten[0], "weeks": c_ten[1], "corr_change": c_ten_chg[0]}}


def mean_abs(xs):
    xs = [abs(x) for x in xs if is_num(x)]
    return sum(xs) / len(xs) if xs else None


def to_day(v):
    if isinstance(v, date):
        return v
    if isinstance(v, datetime):
        return v.date()
    return date.fromisoformat(str(v)[:10])
