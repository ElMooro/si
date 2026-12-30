"""mu_build - US municipal bond yields from the daily holdings of the largest muni index fund (Bloomberg MUNI / BVAL muni curve
for JustHodl, 2026-12-30, on Khalid's "Keep adding all the features from Bloomberg that my system dont have yet").

Pure functions, no I/O, no clock. MSRB's own trade data (EMMA) is closed to automated reading by its terms, so the yields here are
the yields BlackRock prints for each bond held by the iShares National Muni Bond fund (MUB): about 8,000 investment-grade,
tax-exempt bonds of every state. Month-end holdings go back to October 2007 (few bonds the first year).
  rows(payload) -> day, [[state, sector, coupon, maturity, years, yield, value], ...]  (yield to worst; to maturity when worst is blank)
  curve(rows)   -> value-weighted yield in maturity buckets
  states(rows), sectors(rows), month_row(...), ratios(...)
"""
from __future__ import annotations

import math
import re
from datetime import date

BUCKETS = [(0, 2, 1), (2, 4, 3), (4, 6, 5), (6, 8, 7), (8, 12, 10), (12, 17, 15), (17, 22, 20), (22, 40, 30)]
MIN_BONDS = 5                   # a bucket with fewer bonds stays blank
TOP_RATE = 40.8                 # top federal rate plus the 3.8% investment income tax, for the taxable-equivalent yield
TREASURY = {1: "DGS1", 3: "DGS3", 5: "DGS5", 7: "DGS7", 10: "DGS10", 20: "DGS20", 30: "DGS30"}

NAMES = [("DISTRICT COLUMBIA", "DC"), ("DIST COLUMBIA", "DC"), ("D C", "DC"), ("PUERTO RICO", "PR"), ("P R", "PR"),
         ("NEW YORK", "NY"), ("N Y", "NY"), ("NEW JERSEY", "NJ"), ("N J", "NJ"), ("NEW HAMPSHIRE", "NH"), ("N H", "NH"),
         ("NEW MEXICO", "NM"), ("N MEX", "NM"), ("NORTH CAROLINA", "NC"), ("N C", "NC"), ("NORTH DAKOTA", "ND"), ("N D", "ND"),
         ("SOUTH CAROLINA", "SC"), ("S C", "SC"), ("SOUTH DAKOTA", "SD"), ("S D", "SD"), ("RHODE ISLAND", "RI"), ("R I", "RI"),
         ("WEST VIRGINIA", "WV"), ("W VA", "WV"), ("ALABAMA", "AL"), ("ALA", "AL"), ("ALASKA", "AK"), ("ARIZONA", "AZ"), ("ARIZ", "AZ"),
         ("ARKANSAS", "AR"), ("ARK", "AR"), ("CALIFORNIA", "CA"), ("CALIF", "CA"), ("COLORADO", "CO"), ("COLO", "CO"),
         ("CONNECTICUT", "CT"), ("CONN", "CT"), ("DELAWARE", "DE"), ("DEL", "DE"), ("FLORIDA", "FL"), ("FLA", "FL"), ("GEORGIA", "GA"),
         ("HAWAII", "HI"), ("IDAHO", "ID"), ("ILLINOIS", "IL"), ("ILL", "IL"), ("INDIANA", "IN"), ("IND", "IN"), ("IOWA", "IA"),
         ("KANSAS", "KS"), ("KANS", "KS"), ("KENTUCKY", "KY"), ("LOUISIANA", "LA"), ("MAINE", "ME"), ("MARYLAND", "MD"),
         ("MASSACHUSETTS", "MA"), ("MASS", "MA"), ("MICHIGAN", "MI"), ("MICH", "MI"), ("MINNESOTA", "MN"), ("MINN", "MN"),
         ("MISSISSIPPI", "MS"), ("MISS", "MS"), ("MISSOURI", "MO"), ("MONTANA", "MT"), ("MONT", "MT"), ("NEBRASKA", "NE"), ("NEB", "NE"),
         ("NEVADA", "NV"), ("NEV", "NV"), ("OHIO", "OH"), ("OKLAHOMA", "OK"), ("OKLA", "OK"), ("OREGON", "OR"), ("ORE", "OR"),
         ("PENNSYLVANIA", "PA"), ("TENNESSEE", "TN"), ("TENN", "TN"), ("TEXAS", "TX"), ("TEX", "TX"), ("UTAH", "UT"),
         ("VERMONT", "VT"), ("VIRGINIA", "VA"), ("WASHINGTON", "WA"), ("WASH", "WA"), ("WISCONSIN", "WI"), ("WIS", "WI"),
         ("WYOMING", "WY"), ("WYO", "WY"), ("GUAM", "GU")]
POSTAL = {"AL", "AK", "AZ", "AR", "CA", "CT", "FL", "GA", "HI", "ID", "IL", "IA", "KS", "KY", "MD", "MA", "MI", "MN", "MS", "MT", "NE", "NV",
          "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY", "DC", "PR", "MO"}
STATE_NAMES = {"AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas", "CA": "California", "CO": "Colorado", "CT": "Connecticut",
               "DE": "Delaware", "DC": "District of Columbia", "FL": "Florida", "GA": "Georgia", "HI": "Hawaii", "ID": "Idaho", "IL": "Illinois",
               "IN": "Indiana", "IA": "Iowa", "KS": "Kansas", "KY": "Kentucky", "LA": "Louisiana", "ME": "Maine", "MD": "Maryland",
               "MA": "Massachusetts", "MI": "Michigan", "MN": "Minnesota", "MS": "Mississippi", "MO": "Missouri", "MT": "Montana",
               "NE": "Nebraska", "NV": "Nevada", "NH": "New Hampshire", "NJ": "New Jersey", "NM": "New Mexico", "NY": "New York",
               "NC": "North Carolina", "ND": "North Dakota", "OH": "Ohio", "OK": "Oklahoma", "OR": "Oregon", "PA": "Pennsylvania",
               "PR": "Puerto Rico", "RI": "Rhode Island", "SC": "South Carolina", "SD": "South Dakota", "TN": "Tennessee", "TX": "Texas",
               "UT": "Utah", "VT": "Vermont", "VA": "Virginia", "WA": "Washington", "WV": "West Virginia", "WI": "Wisconsin", "WY": "Wyoming",
               "GU": "Guam", "?": "State not named"}
_PATS = [(re.compile(r"(?<![A-Z])" + re.escape(t) + r"(?![A-Z])"), c, len(t)) for t, c in NAMES]
CITY_AFTER = re.compile(r"^\s+(CITY|BEACH|SPRINGS)\b")


def fin(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def state_of(name):
    """the state a muni bond's issuer name points to: the earliest state word, a city named after another state skipped"""
    s = " " + re.sub(r"[^A-Z0-9 ]", " ", str(name or "").upper()) + " "
    s = re.sub(r"\s+", " ", s)
    if re.search(r"(?<![A-Z])(D C|DIST COLUMBIA|DISTRICT COLUMBIA)(?![A-Z])", s):
        return "DC"
    best = None
    for p, code, ln in _PATS:
        for m in p.finditer(s):
            if ln > 4 and CITY_AFTER.match(s[m.end():]):
                continue                                   # KANSAS CITY MO, IOWA CITY: the city, not the state
            k = (m.start(), -ln)
            if best is None or k < best[0]:
                best = (k, code)
            break
    if best:
        return best[1]
    for w in s.split():                     # two-letter postal codes, the ones that aren't ordinary words (CO, IN, OR, ME, DE, LA are left out)
        if w in POSTAL:
            return w
    return "?"


def ymd(v):
    t = str(v or "")
    return "%s-%s-%s" % (t[:4], t[4:6], t[6:8]) if len(t) == 8 and t.isdigit() else None


def rows(payload):
    """BlackRock's holdings payload -> (day, [[state, sector, coupon, maturity, years, yield, value], ...]); bonds with no yield or price left out"""
    p = payload["componentsByNameMap"]["holdings"]["containersByNameMap"]["all"]["dataPointsByNameMap"]
    day = ymd((p.get("asOfDate") or {}).get("value"))

    def col(name):
        v = (p.get(name) or {}).get("value")
        return v if isinstance(v, list) else []
    cols = {k: col(k) for k in ("issueName", "assetClass", "sectorName", "couponRate", "maturityDate", "yieldToWorst", "yieldToMaturity", "yieldToCall", "marketValue", "unitPrice")}
    n = len(cols["issueName"])
    out = []
    if not day:
        return None, out
    d0 = date.fromisoformat(day)

    def g(k, i):
        return cols[k][i] if i < len(cols[k]) else None
    for i in range(n):
        if g("assetClass", i) != "Fixed Income":
            continue
        mat = ymd(g("maturityDate", i))
        mv, px = g("marketValue", i), g("unitPrice", i)
        if not mat or not fin(mv) or mv <= 0 or not fin(px) or px <= 0:
            continue
        y = g("yieldToWorst", i)
        if not fin(y):
            ym, yc = g("yieldToMaturity", i), g("yieldToCall", i)
            y = min(ym, yc) if fin(ym) and fin(yc) else ym if fin(ym) else None
        if not fin(y) or y <= -1 or y > 25:
            continue
        yrs = (date.fromisoformat(mat) - d0).days / 365.25
        if yrs <= 0:
            continue
        c = g("couponRate", i)
        out.append([state_of(g("issueName", i)), g("sectorName", i) or "Other", round(c, 3) if fin(c) else None, mat, round(yrs, 2), round(y, 3), round(mv)])
    return day, out


def _wavg(rs):
    v = sum(r[6] for r in rs)
    return round(sum(r[5] * r[6] for r in rs) / v, 3) if v > 0 else None


def curve(rs):
    """[[point years, yield, bonds, value]] in maturity buckets; a bucket with too few bonds gives a blank yield"""
    out = []
    for lo, hi, pt in BUCKETS:
        b = [r for r in rs if lo <= r[4] < hi]
        out.append([pt, _wavg(b) if len(b) >= MIN_BONDS else None, len(b), round(sum(r[6] for r in b))])
    return out


def point(cv, years):
    for pt, y, n, v in cv:
        if pt == years:
            return y
    return None


def ratios(cv, treasury):
    """muni yield as a % of the Treasury yield of the same tenor; treasury {years: yield}"""
    out = {}
    for yrs in TREASURY:
        m, t = point(cv, yrs), treasury.get(yrs)
        out[yrs] = round(100.0 * m / t, 1) if fin(m) and fin(t) and t > 0.2 else None
    return out


def tax_equiv(y, rate=TOP_RATE):
    return round(y / (1 - rate / 100.0), 3) if fin(y) else None


def groups(rs, key, ref_cv=None):
    """by state (key 0) or sector (key 1): [name, bonds, value share %, yield, average years, 10-year bucket yield, its gap to all bonds in bp]"""
    tot = sum(r[6] for r in rs) or 1
    by = {}
    for r in rs:
        by.setdefault(r[key], []).append(r)
    ref10 = point(ref_cv or curve(rs), 10)
    out = []
    for k, b in by.items():
        v = sum(r[6] for r in b)
        mid = [r for r in b if 8 <= r[4] < 12]
        y10 = _wavg(mid) if len(mid) >= 3 else None
        out.append([k, len(b), round(100.0 * v / tot, 2), _wavg(b), round(sum(r[4] * r[6] for r in b) / v, 1) if v else None, y10,
                    round(100 * (y10 - ref10)) if fin(y10) and fin(ref10) else None])
    out.sort(key=lambda x: -x[2])
    return out


def month_row(day, rs, treasury):
    """one month of history: [day, bonds, all yield, 1y, 5y, 10y, 20y, 30y, 10y ratio %, 30y ratio %, 30y minus 1y in bp]"""
    cv = curve(rs)
    r = ratios(cv, treasury)
    p1, p30 = point(cv, 1), point(cv, 30)
    return [day, len(rs), _wavg(rs), p1, point(cv, 5), point(cv, 10), point(cv, 20), p30, r.get(10), r.get(30),
            round(100 * (p30 - p1)) if fin(p30) and fin(p1) else None]


def yoy(hist, col):
    """[day, value, change on a year in points] from month rows"""
    by = {h[0][:7]: h[col] for h in hist}
    out = []
    for h in hist:
        y = "%d%s" % (int(h[0][:4]) - 1, h[0][4:7])
        prev = by.get(y)
        out.append([h[0], h[col], round(h[col] - prev, 3) if fin(h[col]) and fin(prev) else None])
    return out


def month_ends(first, today):
    """('YYYY-MM', last calendar day) for each month from first ('YYYY-MM') through the month before today's"""
    y, m = int(first[:4]), int(first[5:7])
    out = []
    while (y, m) < (today.year, today.month):
        nm = date(y + (m == 12), m % 12 + 1, 1)
        out.append(("%04d-%02d" % (y, m), (nm.toordinal() - 1)))
        y, m = nm.year, nm.month
    return [(k, date.fromordinal(o).isoformat()) for k, o in out]


def read_line(doc):
    cv = doc.get("curve") or []
    r = doc.get("ratios") or {}
    p10 = point(cv, 10)
    bits = []
    if fin(p10):
        bits.append("10-year munis yield about %.2f%% (%.2f%% taxable-equivalent at the top rate)" % (p10, tax_equiv(p10)))
    if fin(r.get("10")) or fin(r.get(10)):
        v = r.get("10") if fin(r.get("10")) else r.get(10)
        bits.append("%.0f%% of the 10-year Treasury yield" % v)
    hist = doc.get("history") or []
    if len(hist) >= 13 and fin(hist[-1][5]) and fin(hist[-13][5]):
        ch = hist[-1][5] - hist[-13][5]
        bits.append("%s %.2f points on a year" % ("up" if ch >= 0 else "down", abs(ch)))
    return "; ".join(bits) + "." if bits else "No yields read yet."
