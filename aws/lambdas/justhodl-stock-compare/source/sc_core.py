"""sc_core - the pure arithmetic of justhodl-stock-compare: one stock against its industry, its industry fund and the
S&P 500, from figures the platform already keeps. Nothing here reads or writes the bucket or asks a provider.

Khalid, 2026-12-13: "when i search any stock under this stock it should show stock dillution. By what percentage did
stock issuance or numbers of stocks percentage change in 1 week, 1 month, 1 quarter, 6 month, 1 year. Also it should
display its market cap and its important metrics suck as p/e p/s etc and also show the industry etf average metrics
and show that stock industry etf performance and hownits holding, appreciating or depreciating vs sp500. Wether its a
leader or a small cap etc in that industry. Whether its growth numbers and other performance number match , its other
industry peers numbers, outperform them or underperform them and by what percentage. Basically i want to be
able.based on that to come to the conclusion whether its smarter to hold that stock, its etf or just the sp500. ...
Also retail buying ir selling ... measure that based on stock mentions in google trends, x and teddit or other
sources."

Rules kept here:
  - a figure that is not reported stays None; nothing is estimated or filled in;
  - share counts are the company's own filed counts; a window shows a change only when a newer count was filed;
  - the industry average is the industry's stocks combined (sum of market values over sum of earnings or revenue),
    the way a fund that holds them by size adds up; the median sits beside it;
  - the verdict is a scorecard of where things stand today, not a forecast, and says so.
"""
from __future__ import annotations

from datetime import date, timedelta
import math

VERSION = "1.0.0"

# The SPDR sector fund for each sector, and a fund that follows the industry more closely where a widely traded one
# exists. Names as the smart money engine spells the sectors and industries (the desktop app keeps the same list).
SECTOR_ETF = {
    "Technology": "XLK", "Communication Services": "XLC", "Healthcare": "XLV", "Consumer Cyclical": "XLY",
    "Industrials": "XLI", "Financial Services": "XLF", "Energy": "XLE", "Consumer Defensive": "XLP",
    "Utilities": "XLU", "Basic Materials": "XLB", "Real Estate": "XLRE",
}
INDUSTRY_ETF = {
    "Semiconductors": ("SMH", "semiconductors"),
    "Software - Infrastructure": ("IGV", "software"), "Software - Application": ("IGV", "software"), "Software - Services": ("IGV", "software"),
    "Internet Content & Information": ("FDN", "internet"),
    "Biotechnology": ("XBI", "biotech"),
    "Banks - Regional": ("KRE", "regional banks"), "Banks - Diversified": ("KBE", "banks"),
    "Aerospace & Defense": ("ITA", "aerospace and defense"),
    "Oil & Gas Exploration & Production": ("XOP", "oil and gas producers"),
    "Oil & Gas Equipment & Services": ("OIH", "oil services"), "Oil & Gas Drilling": ("OIH", "oil services"),
    "Oil & Gas Midstream": ("AMLP", "pipelines"),
    "Gold": ("GDX", "gold miners"), "Other Precious Metals": ("GDX", "gold miners"), "Silver": ("SIL", "silver miners"),
    "Copper": ("COPX", "copper miners"), "Steel": ("SLX", "steel"), "Aluminum": ("XME", "metals and mining"),
    "Industrial Materials": ("XME", "metals and mining"), "Coal": ("XME", "metals and mining"),
    "Uranium": ("URA", "uranium"), "Solar": ("TAN", "solar"),
    "Medical - Devices": ("IHI", "medical devices"), "Medical - Instruments & Supplies": ("IHI", "medical devices"),
    "Medical - Healthcare Plans": ("IHF", "health care providers"), "Medical - Care Facilities": ("IHF", "health care providers"),
    "Drug Manufacturers - General": ("XPH", "pharmaceuticals"), "Drug Manufacturers - Specialty & Generic": ("XPH", "pharmaceuticals"),
    "Medical - Pharmaceuticals": ("XPH", "pharmaceuticals"),
    "Specialty Retail": ("XRT", "retail"), "Apparel - Retail": ("XRT", "retail"), "Discount Stores": ("XRT", "retail"),
    "Department Stores": ("XRT", "retail"), "Home Improvement": ("XRT", "retail"), "Grocery Stores": ("XRT", "retail"),
    "Auto - Dealerships": ("XRT", "retail"),
    "Residential Construction": ("ITB", "homebuilders"),
    "Airlines, Airports & Air Services": ("JETS", "airlines"),
    "Insurance - Diversified": ("KIE", "insurance"), "Insurance - Property & Casualty": ("KIE", "insurance"),
    "Insurance - Life": ("KIE", "insurance"), "Insurance - Brokers": ("KIE", "insurance"),
    "Insurance - Reinsurance": ("KIE", "insurance"), "Insurance - Specialty": ("KIE", "insurance"),
    "Asset Management": ("KCE", "capital markets"), "Financial - Capital Markets": ("KCE", "capital markets"),
    "Investment - Banking & Investment Services": ("KCE", "capital markets"), "Financial - Data & Stock Exchanges": ("KCE", "capital markets"),
    "Railroads": ("IYT", "transports"), "Trucking": ("IYT", "transports"), "Integrated Freight & Logistics": ("IYT", "transports"),
    "Telecommunications Services": ("IYZ", "telecom"),
    "REIT - Mortgage": ("REM", "mortgage REITs"),
    "Engineering & Construction": ("PAVE", "infrastructure"), "Construction Materials": ("PAVE", "infrastructure"),
    "Agricultural Inputs": ("MOO", "agribusiness"),
}
BENCH = "SPY"
SPANS = (("w1", 7), ("m1", 30), ("q1", 91), ("m6", 182), ("y1", 365))       # calendar days
RET_SPANS = (("w1", 7), ("m1", 30), ("m3", 91), ("m6", 182), ("y1", 365))
SIZE = ((200e9, "mega cap"), (10e9, "large cap"), (2e9, "mid cap"), (300e6, "small cap"), (0, "micro cap"))
MIN_PEERS = 5                       # fewer stocks than this in an industry: compare with the sector instead
STALE_COUNT_DAYS = 550                       # newest filed quarter-end older than this: no current count


def num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def rnd(v, d=1):
    return None if v is None else round(v, d)


def pct(a, b):
    """a against b, in percent (a/b - 1); None unless both are positive."""
    return None if a is None or b is None or a <= 0 or b <= 0 else 100.0 * (a / b - 1)


def median(xs):
    xs = sorted(x for x in xs if x is not None)
    n = len(xs)
    if not n:
        return None
    return xs[n // 2] if n % 2 else 0.5 * (xs[n // 2 - 1] + xs[n // 2])


def size_class(mcap):
    if not mcap:
        return None
    for floor, label in SIZE:
        if mcap >= floor:
            return label
    return None


def fund_for(sector, industry, ticker=""):
    """{"t", "what", "level"} - the fund that follows the stock's industry, else its SPDR sector fund."""
    hit = INDUSTRY_ETF.get(str(industry or "").strip())
    if hit and hit[0] != ticker:
        return {"t": hit[0], "what": hit[1], "level": "industry"}
    s = SECTOR_ETF.get(str(sector or "").strip())
    if s and s != ticker:
        return {"t": s, "what": str(sector).lower() + " sector", "level": "sector"}
    return None


# ------------------------------------------------------------------------------------------------ the filings
def cell(c):
    """A filed cell: [value, filed] or [first, filed, newest, day] -> (newest value, filed date of the first)."""
    if isinstance(c, list) and c:
        v = num(c[2]) if len(c) >= 4 else num(c[0])
        f = str(c[1]) if len(c) >= 2 and c[1] else ""
        return v, f
    return num(c), ""


def _q(fh, key):
    it = ((fh or {}).get("items") or {}).get(key) or {}
    arr = it.get("q") if isinstance(it.get("q"), list) else []
    return [cell(c) for c in arr]


def _qa(fh, key, n):
    it = ((fh or {}).get("items") or {}).get(key) or {}
    if isinstance(it.get("qa"), list) and len(it["qa"]) == n:
        return [(num(v), "") for v in it["qa"]]
    return _q(fh, key)


def _sum(vals, i0, i1):
    if i0 < 0:
        return None
    s = 0.0
    for v in vals[i0:i1]:
        if v is None:
            return None
        s += v
    return s


def fundamentals(fh, price, shares):
    """The last four quarters from the company's own filings, priced at `price` with `shares` outstanding.
    -> None, or {quarter, quarter_end, filed, mcap, pe, ps, pfcf, eps_ttm, loss, rev_ttm, rev_ttm_yoy, rev_q_yoy,
                 eps_q_yoy, ni_ttm, fcf_ttm, gross, operating, net}"""
    qs = (fh or {}).get("quarters")
    if not isinstance(qs, list) or not qs:
        return None
    n = len(qs)
    rev = [v for v, _ in _q(fh, "revenue")]
    if len(rev) != n:
        return None
    eps = [v for v, _ in _qa(fh, "eps_diluted", n)]
    ni = [v for v, _ in _q(fh, "net_income")]
    ocf = [v for v, _ in _q(fh, "operating_cash_flow")]
    capex = [v for v, _ in _q(fh, "capex")]
    end = n
    while end > 0 and rev[end - 1] is None:
        end -= 1
    if end < 4:
        return None
    q = qs[end - 1] or {}
    rev_ttm, rev_before = _sum(rev, end - 4, end), _sum(rev, end - 8, end - 4)
    eps_ttm = _sum(eps, end - 4, end) if len(eps) == n else None
    ni_ttm = _sum(ni, end - 4, end) if len(ni) == n else None
    fcf = None
    if len(ocf) == n and len(capex) == n and _sum(ocf, end - 4, end) is not None:
        fcf = _sum(ocf, end - 4, end) - sum(abs(c or 0.0) for c in capex[end - 4:end])
    mcap = price * shares if price and shares else None

    def yoy(arr):
        if len(arr) != n or end < 5 or arr[end - 1] is None or arr[end - 5] is None or arr[end - 5] <= 0:
            return None
        return rnd(100.0 * (arr[end - 1] / arr[end - 5] - 1))

    m = ((fh or {}).get("metrics") or {}).get("q") or {}

    def mat(k):
        a = m.get(k)
        return rnd(num(a[end - 1])) if isinstance(a, list) and len(a) == n else None

    pe = None
    if eps_ttm is not None and eps_ttm > 0 and price:
        pe = price / eps_ttm
    elif eps_ttm is None and ni_ttm and ni_ttm > 0 and mcap:
        pe = mcap / ni_ttm
    loss = (eps_ttm is not None and eps_ttm <= 0) or (eps_ttm is None and ni_ttm is not None and ni_ttm <= 0)
    return {
        "quarter": "%s Q%s" % (q.get("fy"), q.get("q")) if q.get("fy") else "", "quarter_end": str(q.get("end") or ""),
        "filed": str(q.get("filed") or ""), "mcap": mcap,
        "pe": rnd(pe), "ps": rnd(mcap / rev_ttm if mcap and rev_ttm and rev_ttm > 0 else None),
        "pfcf": rnd(mcap / fcf if mcap and fcf and fcf > 0 else None),
        "eps_ttm": rnd(eps_ttm, 2), "loss": bool(loss),
        "rev_ttm": rev_ttm, "rev_before": rev_before,
        "rev_ttm_yoy": rnd(pct(rev_ttm, rev_before)), "rev_q_yoy": yoy(rev), "eps_q_yoy": yoy(eps),
        "ni_ttm": ni_ttm, "fcf_ttm": fcf,
        "gross": mat("gross_margin_pct"), "operating": mat("operating_margin_pct"),
        "net": mat("net_margin_pct") if mat("net_margin_pct") is not None else rnd(100.0 * ni_ttm / rev_ttm if ni_ttm is not None and rev_ttm else None),
    }


def share_counts(fh, today, cover=None):
    """The company's filed share counts and their change over 1 week, 1 month, 1 quarter, 6 months and 1 year.

    The counts are the balance-sheet counts of each quarter, as later filings state them (so a split is already
    taken into the older counts). 1 quarter, 6 months and 1 year compare the newest quarter-end count with the one
    that far before it. 1 week and 1 month compare the count known today with the count known that many days ago,
    by filing date: they move only when the company filed a new count in that time.
    -> None, or {"points": [[quarter end, count, filed]], "newest": {...}, "chg": {span: pct or None},
                 "base": {span: quarter end or filed date compared with}, "new_count_in": {span: bool}}"""
    qs = (fh or {}).get("quarters")
    if not isinstance(qs, list) or not qs:
        return None
    vals = _q(fh, "shares_outstanding")
    if len(vals) != len(qs):
        return None
    pts = []
    for qd, (v, filed) in zip(qs, vals):
        e = str((qd or {}).get("end") or "")
        f = filed or str((qd or {}).get("filed") or "")
        if v and v > 0 and len(e) == 10:
            pts.append([e, v, f[:10]])
    if not pts:
        return None
    pts.sort(key=lambda p: p[0])
    newest = pts[-1]
    tday = date.fromisoformat(today)
    if (tday - date.fromisoformat(newest[0])).days > STALE_COUNT_DAYS:
        return None                                   # no count filed for a quarter in the last ~18 months: not current
    chg, base, fresh = {}, {}, {}
    for name, days in SPANS:
        if days >= 91:
            want = date.fromisoformat(newest[0]) - timedelta(days=days)
            near = [p for p in pts[:-1] if abs((date.fromisoformat(p[0]) - want).days) <= 20]
            if near:
                b = min(near, key=lambda p: abs((date.fromisoformat(p[0]) - want).days))
                chg[name], base[name] = rnd(pct(newest[1], b[1]), 2), b[0]
            else:
                chg[name], base[name] = None, None
            fresh[name] = None
        else:
            cut = (tday - timedelta(days=days)).isoformat()
            known_now = [p for p in pts if p[2] and p[2] <= today]
            known_then = [p for p in pts if p[2] and p[2] <= cut]
            if not known_now or not known_then:
                chg[name], base[name], fresh[name] = None, None, None
                continue
            a = max(known_now, key=lambda p: (p[0], p[2]))
            b = max(known_then, key=lambda p: (p[0], p[2]))
            chg[name], base[name], fresh[name] = rnd(pct(a[1], b[1]), 2), b[0], a is not b
    out = {"points": pts[-9:], "newest": {"end": newest[0], "count": newest[1], "filed": newest[2]},
           "chg": chg, "base": base, "new_count_in": fresh}
    if cover and cover > 0:
        out["cover"] = cover          # the newest count on a filing's cover or the reference shelf, for the market value
    return out


def share_read(sc, flow):
    """One plain word for the share count over a year: buying back, steady, diluting, heavy dilution."""
    y = (sc or {}).get("chg", {}).get("y1") if sc else None
    if y is None and flow:
        y = num(flow.get("sh_yoy_pct"))
    if y is None:
        return None, None
    word = ("heavy dilution" if y >= 10 else "diluting" if y >= 2 else "steady" if y > -1 else
            "buying back" if y > -4 else "heavy buybacks")
    return word, y


# --------------------------------------------------------------------------------------------- price history
def returns(closes_at, spans=RET_SPANS):
    """closes_at(days) -> (entry close, exit close) on one share basis, or None. -> {span: percent}"""
    out = {}
    for name, days in spans:
        pair = closes_at(days)
        out[name] = rnd(pct(pair[1], pair[0])) if pair else None
    return out


def trend(xs):
    """Above or below a rising or falling 200-day average, from at least 220 closes on one share basis."""
    if not xs or len(xs) < 220:
        return None
    c = xs[-1]
    m50 = sum(xs[-50:]) / 50.0
    m200 = sum(xs[-200:]) / 200.0
    m200_ago = sum(xs[-221:-21]) / 200.0
    rising = m200 > m200_ago
    label = "sideways"
    if c > m200 and m50 > m200 and rising:
        label = "up"
    elif c < m200 and m50 < m200 and not rising:
        label = "down"
    return {"label": label, "vs200": rnd(100.0 * (c / m200 - 1)), "rising200": rising, "above50": c > m50}


def relative(a, b):
    """{span: a's return minus b's, in percentage points}"""
    return {k: (None if a.get(k) is None or b.get(k) is None else rnd(a[k] - b[k])) for k in set(a) | set(b)}


# ---------------------------------------------------------------------------------------------- the industry
def aggregate(members):
    """The industry's stocks combined. members: dicts with mcap, ni_ttm, rev_ttm, rev_before, fcf_ttm, pe, ps,
    rev_ttm_yoy, eps_q_yoy, net, sh_y1, ret {span}.
    -> {n, cap, pe (sum cap / sum earnings), ps, pfcf, rev_growth (combined), and medians, ret medians and size-weighted}"""
    ms = [m for m in members if m.get("mcap")]
    if not ms:
        return None
    cap = sum(m["mcap"] for m in ms)
    e = [m for m in ms if m.get("ni_ttm") is not None]
    r = [m for m in ms if m.get("rev_ttm")]
    f = [m for m in ms if m.get("fcf_ttm") is not None]
    rg = [m for m in ms if m.get("rev_ttm") and m.get("rev_before")]
    sum_e = sum(m["ni_ttm"] for m in e)
    out = {
        "n": len(ms), "cap": cap,
        "pe": rnd(sum(m["mcap"] for m in e) / sum_e) if e and sum_e > 0 else None,
        "ps": rnd(sum(m["mcap"] for m in r) / sum(m["rev_ttm"] for m in r)) if r and sum(m["rev_ttm"] for m in r) > 0 else None,
        "pfcf": rnd(sum(m["mcap"] for m in f) / sum(m["fcf_ttm"] for m in f)) if f and sum(m["fcf_ttm"] for m in f) > 0 else None,
        "rev_growth": rnd(pct(sum(m["rev_ttm"] for m in rg), sum(m["rev_before"] for m in rg))) if rg else None,
        "net": _net(ms),
        "med": {
            "pe": rnd(median([m.get("pe") for m in ms if m.get("pe") and m["pe"] > 0])),
            "ps": rnd(median([m.get("ps") for m in ms])),
            "rev_growth": rnd(median([m.get("rev_ttm_yoy") for m in ms])),
            "eps_q_yoy": rnd(median([m.get("eps_q_yoy") for m in ms])),
            "net": rnd(median([m.get("net") for m in ms])),
            "sh_y1": rnd(median([m.get("sh_y1") for m in ms]), 2),
        },
        "ret": {}, "ret_med": {},
    }
    for name, _ in RET_SPANS:
        got = [(m["mcap"], m["ret"][name]) for m in ms if (m.get("ret") or {}).get(name) is not None]
        out["ret"][name] = rnd(sum(c * v for c, v in got) / sum(c for c, _ in got)) if got else None
        out["ret_med"][name] = rnd(median([v for _, v in got]))
    return out


def _net(ms):
    """Combined net margin: total earnings over total sales of the stocks that report both."""
    both = [m for m in ms if m.get("ni_ttm") is not None and m.get("rev_ttm")]
    rev = sum(m["rev_ttm"] for m in both)
    return rnd(100.0 * sum(m["ni_ttm"] for m in both) / rev) if len(both) >= 3 and rev > 0 else None


def rank_in(ticker, members):
    """Where the stock sits by market value in its group: {rank, of, share_pct, size, leader}"""
    ms = sorted((m for m in members if m.get("mcap")), key=lambda m: -m["mcap"])
    cap = sum(m["mcap"] for m in ms)
    for i, m in enumerate(ms):
        if m["t"] == ticker:
            share = 100.0 * m["mcap"] / cap if cap else None
            return {"rank": i + 1, "of": len(ms), "share_pct": rnd(share), "size": size_class(m["mcap"]),
                    "leader": bool(i < 3 or (share or 0) >= 10.0)}
    return None


def versus(stock, agg):
    """The stock's figures against its group's, with the gap: {key: [stock, group, gap, gap kind]}"""
    if not agg:
        return {}
    med = agg.get("med") or {}
    out = {}

    def ratio_gap(k, mine, theirs):
        if mine is not None and theirs and mine > 0 and theirs > 0:
            out[k] = [mine, theirs, rnd(100.0 * (mine / theirs - 1)), "pct"]
        elif theirs is not None:
            out[k] = [mine, theirs, None, "pct"]

    def pts_gap(k, mine, theirs):
        if theirs is not None:
            out[k] = [mine, theirs, None if mine is None else rnd(mine - theirs), "pts"]

    ratio_gap("pe", stock.get("pe"), agg.get("pe"))
    ratio_gap("ps", stock.get("ps"), agg.get("ps"))
    ratio_gap("pfcf", stock.get("pfcf"), agg.get("pfcf"))
    pts_gap("rev_growth", stock.get("rev_ttm_yoy"), agg.get("rev_growth") if agg.get("rev_growth") is not None else med.get("rev_growth"))
    pts_gap("eps_q_yoy", stock.get("eps_q_yoy"), med.get("eps_q_yoy"))
    pts_gap("net", stock.get("net"), agg.get("net") if agg.get("net") is not None else med.get("net"))
    pts_gap("sh_y1", stock.get("sh_y1"), med.get("sh_y1"))
    for name in ("m6", "y1"):
        pts_gap("ret_" + name, (stock.get("ret") or {}).get(name), (agg.get("ret") or {}).get(name))
    return out


# --------------------------------------------------------------------------------------------- the verdict
def verdict(stock, vs_ind, fund, bench):
    """Stock, its industry fund, or the S&P 500 - a scorecard of where each stands today.

    stock: {ret, trend, sh_y1, mcap, loss, smart}; vs_ind: versus(stock, industry); fund: {ret, trend, agg};
    bench: {ret, trend, agg}. Each measure scores +1 (favours the first) or -1 (favours the second).
    -> {choice, stock_score, fund_score, for_stock, against_stock, for_fund, against_fund, line, caveat}"""
    s_pts, f_pts = [], []

    def add(lst, score, text):
        if score:
            lst.append([score, text])

    sr, fr, br = stock.get("ret") or {}, (fund or {}).get("ret") or {}, (bench or {}).get("ret") or {}
    fname = (fund or {}).get("t") or "the industry fund"
    # 1. stock against its industry fund: price
    for k, label in (("m6", "6 months"), ("y1", "a year")):
        a, b = sr.get(k), fr.get(k)
        if a is not None and b is not None:
            gap = a - b
            add(s_pts, 1 if gap >= 10 else -1 if gap <= -10 else 0,
                "%s %s %s by %.0f points over %s" % ("beat" if gap > 0 else "trailed", fname, "", abs(gap), label))
    t = stock.get("trend") or {}
    if t.get("label") == "up":
        add(s_pts, 1, "in an uptrend above a rising 200-day average")
    elif t.get("label") == "down":
        add(s_pts, -1, "in a downtrend below a falling 200-day average")
    # 2. against the industry's stocks: value, growth, profit, dilution
    g = (vs_ind.get("rev_growth") or [None, None, None])[2]
    if g is not None:
        add(s_pts, 1 if g >= 10 else -1 if g <= -10 else 0, "sales growing %.0f points %s the industry" % (abs(g), "faster than" if g > 0 else "slower than"))
    pe = vs_ind.get("pe") or [None, None, None]
    ps = vs_ind.get("ps") or [None, None, None]
    val = pe if pe[2] is not None else ps
    word = "P/E" if val is pe else "P/S"
    if val[2] is not None:
        prem = val[2]
        growth_ok = g is not None and g >= 10
        if prem <= -25:
            add(s_pts, 1, "%s %.0f%% below the industry's" % (word, abs(prem)))
        elif prem >= 50 and not growth_ok:
            add(s_pts, -1, "%s %.0f%% above the industry's without faster growth" % (word, prem))
    elif stock.get("loss"):
        add(s_pts, -1, "losing money")
    nm = (vs_ind.get("net") or [None, None, None])
    if nm[2] is not None:
        add(s_pts, 1 if nm[2] >= 5 else -1 if nm[2] <= -5 else 0, "net margin %.0f points %s the industry" % (abs(nm[2]), "above" if nm[2] > 0 else "below"))
    sh = stock.get("sh_y1")
    if sh is not None:
        add(s_pts, -1 if sh >= 5 else 1 if sh <= -2 else 0, "share count %s%.1f%% over a year" % ("+" if sh > 0 else "", sh))
    if stock.get("smart") in ("BUYING", "STRONG_BUYING"):
        add(s_pts, 1, "smart money buying")
    elif stock.get("smart") in ("SELLING", "STRONG_SELLING"):
        add(s_pts, -1, "smart money selling")
    # 3. the industry fund against the S&P 500
    for k, label in (("m6", "6 months"), ("y1", "a year")):
        a, b = fr.get(k), br.get(k)
        if a is not None and b is not None:
            gap = a - b
            add(f_pts, 1 if gap >= 5 else -1 if gap <= -5 else 0, "%s %s the S&P 500 by %.0f points over %s" % (fname, "beat" if gap > 0 else "trailed", abs(gap), label))
    ft = (fund or {}).get("trend") or {}
    if ft.get("label") == "up":
        add(f_pts, 1, "%s in an uptrend" % fname)
    elif ft.get("label") == "down":
        add(f_pts, -1, "%s in a downtrend" % fname)
    fa, ba = (fund or {}).get("agg") or {}, (bench or {}).get("agg") or {}
    if fa.get("rev_growth") is not None and ba.get("rev_growth") is not None:
        gap = fa["rev_growth"] - ba["rev_growth"]
        add(f_pts, 1 if gap >= 5 else -1 if gap <= -5 else 0, "the industry's sales growing %.0f points %s the S&P 500's" % (abs(gap), "faster than" if gap > 0 else "slower than"))
    if fa.get("pe") and ba.get("pe"):
        prem = 100.0 * (fa["pe"] / ba["pe"] - 1)
        if prem >= 40 and not (fa.get("rev_growth") is not None and ba.get("rev_growth") is not None and fa["rev_growth"] - ba["rev_growth"] >= 5):
            add(f_pts, -1, "the industry priced %.0f%% above the S&P 500 on earnings without faster growth" % prem)
        elif prem <= -25:
            add(f_pts, 1, "the industry priced %.0f%% below the S&P 500 on earnings" % abs(prem))
    s_score, f_score = sum(p[0] for p in s_pts), sum(p[0] for p in f_pts)
    small_risk = (stock.get("mcap") or 0) < 300e6 or bool(stock.get("loss"))
    if s_score >= 2 and not (small_risk and s_score < 3):
        choice = "stock"
    elif f_score >= 1:
        choice = "fund"
    else:
        choice = "sp500"
    names = {"stock": stock.get("t") or "the stock", "fund": fname, "sp500": "the S&P 500"}
    clean = lambda txt: " ".join(txt.split())
    pro_s = [clean(x[1]) for x in s_pts if x[0] > 0]
    con_s = [clean(x[1]) for x in s_pts if x[0] < 0]
    pro_f = [clean(x[1]) for x in f_pts if x[0] > 0]
    con_f = [clean(x[1]) for x in f_pts if x[0] < 0]
    if choice == "stock":
        why = pro_s[:3]
    elif choice == "fund":
        why = (pro_f[:2] + con_s[:1]) if s_score < 2 else pro_f[:3]
    else:
        why = (con_s[:2] + con_f[:1]) or ["neither the stock nor its industry stands out against the S&P 500"]
    line = "%s looks like the better hold today: %s." % (names[choice][0].upper() + names[choice][1:], "; ".join(why) if why else "the measures lean that way")
    return {
        "choice": choice, "hold": names[choice], "stock_score": s_score, "fund_score": f_score,
        "for_stock": pro_s, "against_stock": con_s, "for_fund": pro_f, "against_fund": con_f,
        "measures": {"stock_vs_fund": len(s_pts), "fund_vs_sp500": len(f_pts)},
        "line": line,
        "caveat": "A scorecard of where things stand today, not a forecast. A single stock swings more than a fund."
                  + (" This one is small or losing money, which adds risk." if small_risk else ""),
    }


# ------------------------------------------------------------------------------------------- retail interest
def attention(views, today):
    """Wikipedia page views per day [[YYYY-MM-DD, n]] -> how many people look the company up now against before.
    -> None, or {"d7", "d90", "ratio", "pct_of_year", "label", "since", "weekly": [[week, avg per day]] (1 year)}"""
    rows = sorted((str(d)[:10], num(v)) for d, v in (views or []) if num(v) is not None)
    if len(rows) < 120:
        return None
    vals = [v for _, v in rows]
    d7 = sum(vals[-7:]) / 7.0
    base = vals[-97:-7]
    d90 = sum(base) / len(base) if base else None
    if not d90:
        return None
    ratio = d7 / d90
    year = vals[-365:]
    roll = [sum(year[i - 6:i + 1]) / 7.0 for i in range(6, len(year))]
    below = sum(1 for x in roll if x < d7)
    pct_y = 100.0 * below / len(roll) if roll else None
    label = ("surging" if ratio >= 2.0 else "rising" if ratio >= 1.3 else "fading" if ratio <= 0.7 else "normal")
    weekly, acc = [], {}
    for d, v in rows[-371:]:
        wk = (date.fromisoformat(d) - timedelta(days=date.fromisoformat(d).weekday())).isoformat()
        acc.setdefault(wk, []).append(v)
    for wk in sorted(acc):
        weekly.append([wk, rnd(sum(acc[wk]) / len(acc[wk]), 0)])
    return {"d7": rnd(d7, 0), "d90": rnd(d90, 0), "ratio": rnd(ratio, 2), "pct_of_year": rnd(pct_y, 0), "label": label,
            "since": rows[0][0], "through": rows[-1][0], "weekly": weekly[-53:]}


def retail_read(att, reddit, twits, dark, r1w):
    """Put the attention measures side by side in plain words. Nobody publishes whether retail traders bought or
    sold; this says how much attention the stock draws, the mood of tagged posts where they exist, and how the
    price moved, and leaves buying or selling unsaid."""
    parts, tone = [], 0
    if att:
        parts.append("Wikipedia views %s (%.1fx their 3-month average, higher than %d%% of the past year's weeks)"
                     % (att["label"], att["ratio"], att["pct_of_year"] or 0))
        tone += 1 if att["label"] in ("rising", "surging") else -1 if att["label"] == "fading" else 0
    if reddit:
        m, ch = reddit.get("mentions"), reddit.get("change_pct")
        parts.append("Reddit mentions %s in a day (rank %s%s)" % (m, reddit.get("rank"), ", %+.0f%% on the day before" % ch if ch is not None else ""))
        if ch is not None:
            tone += 1 if ch >= 50 else -1 if ch <= -50 else 0
    if twits and twits.get("bull_pct") is not None:
        parts.append("%.0f%% of tagged StockTwits posts bullish (%s tagged)" % (twits["bull_pct"], twits.get("classified")))
    if dark and dark.get("retail") is not None:
        parts.append("about %.0f%% of volume filled off-exchange outside dark pools, where most retail orders go" % dark["retail"])
    if not parts:
        return None
    level = "high and rising" if tone >= 2 else "rising" if tone == 1 else "falling" if tone <= -1 else "steady"
    mv = ""
    if r1w is not None and tone >= 1:
        mv = " while the price %s %.1f%% this week" % ("rose" if r1w >= 0 else "fell", abs(r1w))
    return {"level": level, "line": "Retail attention is %s%s." % (level, mv), "parts": parts,
            "note": "No free source shows whether retail traders bought or sold. These show attention and mood, not trades. X (Twitter) has no free feed."}
