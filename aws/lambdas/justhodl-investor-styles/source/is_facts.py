"""is_facts - what a company's statements said on a given day, in the measures the investor styles ask for. Pure functions, no I/O.

Two sources give the same rows: the private Sharadar bank (statements as first reported, dead companies included; used only for the
test) and the companies' own SEC filings (justhodl-fundamentals-history; used for every pick that is shown).  A figure counts from the
day after it was filed.  A measure whose inputs are missing is missing, never guessed; a style that needs it passes the company over."""
from array import array
from datetime import date

NAN = float("nan")
KEYS = ("rev", "ebit", "ebitda", "ni", "eps", "sh", "dps", "cfo", "capex", "ta", "ca", "tl", "cl", "eq", "debt", "cash", "intang", "inv", "rec")
SF1 = {"rev": "revenue", "ebit": "ebit", "ebitda": "ebitda", "ni": "netinccmn", "eps": "epsdil", "sh": "shareswadil", "dps": "dps", "cfo": "ncfo", "capex": "capex", "ta": "assets", "ca": "assetsc",
       "tl": "liabilities", "cl": "liabilitiesc", "eq": "equity", "debt": "debt", "cash": "cashneq", "intang": "intangibles", "inv": "inventory", "rec": "receivables"}
SEC = {"rev": "revenue", "ni": "net_income", "dps": "dividends_per_share", "cfo": "operating_cash_flow", "capex": "capex", "ta": "assets", "ca": "current_assets", "tl": "liabilities",
       "cl": "current_liabilities", "eq": "equity", "debt": "total_debt", "cash": "cash", "inv": "inventory", "rec": "receivables"}
FINANCIAL, UTILITY, PROPERTY = "Financial Services", "Utilities", "Real Estate"

# the columns of a month's row
COLS = ("px", "mcap", "rs", "r63", "r126", "r252", "off_hi", "off_lo", "lo_age", "dvol", "above200", "pe", "roe_min", "roe_avg", "roe_n", "roe2", "debt_cap", "eq_ta", "ni_ttm", "oe_yield", "value_ratio", "g_dcf",
        "retained_test", "ev_ebitda", "fcf_ev", "debt_ebitda", "ebit_ev", "roc", "g_long", "g_years", "eps_ttm_yoy", "epsq", "epsq_was", "revq", "revq_was", "rev_ttm_yoy", "rev_ttm_was", "inv_gap", "dy", "eps_up3", "eps_cagr3",
        "roe_ttm", "debt_yoy", "sh_yoy", "fcf_ttm", "age_days")
F = {n: i for i, n in enumerate(COLS)}


def rows_sf1(doc, fields):
    """packed Sharadar statements -> (years, quarters), each a list of {known, end, ...} by the day known"""
    ix = {f: i for i, f in enumerate(fields)}
    out = []
    for ax in ("years", "quarters"):
        rows = []
        for r in (doc or {}).get(ax) or []:
            if not r[ix["datekey"]] or not r[ix["reportperiod"]]:
                continue
            x = {k: r[ix[v]] for k, v in SF1.items()}
            if x["ni"] is None:
                x["ni"] = r[ix["netinc"]]
            if x["eps"] is None:
                x["eps"] = r[ix["eps"]]
            x["known"], x["end"] = r[ix["datekey"]][:10], r[ix["reportperiod"]][:10]
            rows.append(x)
        out.append(tidy(rows))
    return out[0], out[1]


def rows_sec(doc):
    """one company of justhodl-fundamentals-history -> (years, quarters) in the same shape; per-share figures and share counts on today's
    shares, every other figure as first filed"""
    items, out = (doc or {}).get("items") or {}, []
    first = lambda c: c[0] if c else None  # noqa: E731
    for ax, name in (("y", "years"), ("q", "quarters")):
        rows = []
        for i, p in enumerate((doc or {}).get(name) or []):
            if not p.get("filed") or not p.get("end"):
                continue
            g = lambda ln: first(((items.get(ln) or {}).get(ax) or [None] * (i + 1))[i])  # noqa: E731
            t = lambda ln: ((items.get(ln) or {}).get(ax + "a") or [None] * (i + 1))[i]  # noqa: E731
            x = {k: g(v) for k, v in SEC.items()}
            x["eps"], x["sh"] = t("eps_diluted"), t("shares_diluted")
            if x["sh"] is None:
                x["sh"] = t("shares_basic") or t("shares_outstanding")
            x["out"] = t("shares_outstanding")
            if t("dividends_per_share") is not None:
                x["dps"] = t("dividends_per_share")
            op, dep = g("operating_income"), g("depreciation")
            if op is None and g("pretax_income") is not None:
                op = g("pretax_income") + abs(g("interest_expense") or 0)
            x["ebit"], x["ebitda"] = op, None if op is None or dep is None else op + dep
            x["intang"] = None if g("goodwill") is None and g("intangibles") is None else (g("goodwill") or 0) + (g("intangibles") or 0)
            if x["tl"] is None and x["ta"] is not None and x["eq"] is not None:
                x["tl"] = x["ta"] - x["eq"]
            x["known"], x["end"] = p["filed"][:10], p["end"][:10]
            rows.append(x)
        out.append(tidy(rows))
    return out[0], out[1]


def tidy(rows):
    """by period end, one row a period, the earliest filing of it"""
    by = {}
    for x in rows:
        o = by.get(x["end"])
        if o is None or x["known"] < o["known"]:
            by[x["end"]] = x
    return [by[k] for k in sorted(by)]


FLOWS = ("rev", "ebit", "ebitda", "ni", "eps", "dps", "cfo", "capex")


def settle(Y, Q, debt_share=None):
    """Two faults of filings read by machine, put right.  A last quarter that carries the whole year's figure becomes the year less the
    three quarters before it.  Debt that misses a part of it (filed under a line of the company's own) is lifted to the share of
    assets a second source counts; the larger of the two is used, so a company never looks cheaper or safer for a line not read."""
    ends = {y["end"]: y for y in Y}
    for i, q in enumerate(Q):
        y, three = ends.get(q["end"]), Q[max(0, i - 3):i]
        if not y or len(three) < 3 or days(three[0]["end"], q["end"]) > 300:
            continue
        for k in FLOWS:
            a, b, v = q.get(k), y.get(k), [x.get(k) for x in three]
            if a is None or not b or any(z is None for z in v) or abs(a / b - 1) > 0.005 or abs(sum(v)) < 0.1 * abs(b):
                continue
            q[k] = b - sum(v)
    if debt_share:
        for x in Y + Q:
            if x.get("ta"):
                x["debt"] = max(x.get("debt") or 0.0, debt_share * x["ta"])
    return Y, Q


def dearer(m, pe, ev_ebitda):
    """the ratios of today beside a second source's: where ours is less than six tenths of theirs the dearer one counts, and where
    they see a loss there is no price to earnings"""
    a = m.get("pe")
    if a and pe is not None and pe < 0:
        for k in ("pe", "oe_yield", "value_ratio", "g_dcf"):
            m.pop(k, None)
    elif a and pe and a < 0.6 * pe:
        k = a / pe
        m["pe"], m["ni_ttm"] = pe, m["ni_ttm"] * k
        if m.get("oe_yield"):
            m["oe_yield"], m["value_ratio"] = m["oe_yield"] * k, m["value_ratio"] / k
    a = m.get("ev_ebitda")
    if a and ev_ebitda is not None and ev_ebitda < 0:
        for k in ("ev_ebitda", "debt_ebitda"):
            m.pop(k, None)
    elif a and ev_ebitda and a < 0.6 * ev_ebitda:
        k = a / ev_ebitda
        m["ev_ebitda"] = ev_ebitda
        for n in ("ebit_ev", "fcf_ev"):
            if m.get(n) is not None and m[n] > 0:
                m[n] *= k
    return m


def days(a, b):
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def seen(rows, day):
    return [x for x in rows if x["known"] < day]


def total(rows, key):
    """the sum of four quarters that follow one another, or None"""
    if len(rows) < 4 or days(rows[0]["end"], rows[-1]["end"]) > 300:
        return None
    v = [x[key] for x in rows]
    return None if any(z is None for z in v) else sum(v)


def ratio(a, b):
    return a / b if a is not None and b is not None and b > 0 else None


def grow(a, b):
    """a against b, only from a positive start"""
    return a / b - 1 if a is not None and b is not None and b > 0 else None


def cagr(a, b, n):
    return (a / b) ** (1.0 / n) - 1 if a and b and a > 0 and b > 0 and n > 0 else None


def worth(oe, g):
    """What a business is worth to an owner on simple, cautious sums: ten years of owner earnings growing at g, then 3% for good, all
    discounted at 9% a year (our figures; Buffett gives the method, not the numbers)."""
    v, x, r = 0.0, oe, 0.09
    for n in range(1, 11):
        x *= 1 + g
        v += x / (1 + r) ** n
    return v + x * 1.03 / (r - 0.03) / (1 + r) ** 10


def measures(Y, Q, day, mcap, sector, mcap5=None):
    """{column: value or None} of the statement measures on `day` for a company worth `mcap` dollars"""
    y, q = seen(Y, day), seen(Q, day)
    m = {}
    if not y and len(q) < 4:
        return m
    fin = sector == FINANCIAL
    q4, p4, w4, v4 = q[-4:], q[-8:-4], q[-6:-2], q[-10:-6]
    old = bool(q) and days(q[-1]["end"], day) > 270
    b = q[-1] if q and not old else (y[-1] if y else None)
    if b is None or days(b["end"], day) > 600:
        return m
    m["age_days"] = days(b["end"], day)
    ly = y[-1] if y else {}
    fresh = ly and days(ly["end"], day) < 500

    def ttm(k):
        z = total(q4, k) if not old else None
        return z if z is not None else (ly.get(k) if fresh else None)

    def before(k):
        z = total(p4, k) if not old and total(q4, k) is not None else None
        return z if z is not None else (y[-2].get(k) if fresh and len(y) > 1 and total(q4, k) is None else None)
    ni, rev, ebit, ebitda, cfo, cap = (ttm(k) for k in ("ni", "rev", "ebit", "ebitda", "cfo", "capex"))
    fcf = None if cfo is None else cfo - abs(cap or 0)
    eq, debt, cash, ta = b.get("eq"), b.get("debt"), b.get("cash"), b.get("ta")
    m["ni_ttm"], m["fcf_ttm"] = ni, fcf
    m["pe"] = mcap / ni if ni and ni > 0 else None
    m["eq_ta"] = ratio(eq, ta)
    if eq is not None and eq > 0:
        m["debt_cap"] = (debt or 0) / ((debt or 0) + eq)
        m["roe_ttm"] = None if ni is None else ni / eq
    ev = mcap + (debt or 0) - (cash or 0)
    if ev > 0 and not fin:
        m["ev_ebitda"] = ev / ebitda if ebitda and ebitda > 0 else None
        m["ebit_ev"] = None if ebit is None else ebit / ev
        m["fcf_ev"] = None if fcf is None else fcf / ev
        if ebitda and ebitda > 0:
            m["debt_ebitda"] = ((debt or 0) - (cash or 0)) / ebitda
        ca, cl = b.get("ca"), b.get("cl")
        if ebit is not None and ca is not None and cl is not None and ta:
            tied = max(0.0, ca - (cash or 0) - cl) + max(0.0, ta - ca - (b.get("intang") or 0))
            m["roc"] = ebit / tied if tied > 0.01 * ta else None
    # ten years of return on equity
    r = []
    for i, x in enumerate(y[-11:]):
        prev = y[-11:][i - 1]["eq"] if i else None
        if x["ni"] is None or x["eq"] is None or x["eq"] <= 0:
            r.append(None)
        else:
            r.append(x["ni"] / ((x["eq"] + prev) / 2 if prev and prev > 0 else x["eq"]))
    r = r[-10:]
    if r and all(z is not None for z in r):
        m["roe_min"], m["roe_avg"], m["roe_n"] = min(r), sum(r) / len(r), len(r)
        m["roe2"] = sum(r[-2:]) / len(r[-2:])
    # owner earnings: profit plus depreciation less the spending needed to stay where it is (all of it, averaged over three years)
    last3 = [x for x in y[-3:]]
    oe = None
    if ni is not None:
        if fin:
            oe = ni
        elif len(last3) == 3 and all(x["ebitda"] is not None and x["ebit"] is not None and x["capex"] is not None for x in last3):
            oe = ni + sum(x["ebitda"] - x["ebit"] - abs(x["capex"]) for x in last3) / 3
    if oe is not None and oe > 0 and len(y) >= 5:
        a, z = y[-min(10, len(y)):][0], y[-1]
        n = max(1, round(days(a["end"], z["end"]) / 365.25))
        g = cagr(z["ni"], a["ni"], n)
        g2 = cagr(z["rev"], a["rev"], n)
        if g is not None and g2 is not None:
            g = max(0.0, min(0.10, g, g2 + 0.02))
            m["oe_yield"], m["g_dcf"] = oe / mcap, g
            m["value_ratio"] = mcap / worth(oe, g)
    if mcap5 and len(y) >= 6:                              # a dollar kept must have made at least a dollar of market value (five years)
        kept = [((x["ni"] or 0) - (x["dps"] or 0) * (x["sh"] or 0)) for x in y[-5:]]
        if sum(kept) > 0:
            m["retained_test"] = (mcap - mcap5) / sum(kept)
    # growth
    e = [x["eps"] for x in y[-6:]]
    if len(e) >= 4 and all(z is not None and z > 0 for z in e):
        m["g_long"], m["g_years"] = cagr(e[-1], e[0], len(e) - 1), len(e) - 1
    if len(y) >= 4:
        e = [x["eps"] for x in y[-4:]]
        if all(z is not None for z in e):
            m["eps_up3"] = 1.0 if e[0] < e[1] < e[2] < e[3] else 0.0
            m["eps_cagr3"] = cagr(e[3], e[0], 3)
    m["eps_ttm_yoy"] = grow(ttm("eps"), before("eps"))
    m["rev_ttm_yoy"], m["rev_ttm_was"] = grow(rev, before("rev")), grow(total(w4, "rev"), total(v4, "rev"))
    if len(q) >= 6 and not old:
        year = lambda i: next((x for x in q[:i][-6:] if 330 <= days(x["end"], q[i]["end"]) <= 400), {})  # noqa: E731
        i = len(q) - 1
        m["epsq"], m["revq"] = grow(q[i]["eps"], year(i).get("eps")), grow(q[i]["rev"], year(i).get("rev"))
        m["epsq_was"], m["revq_was"] = grow(q[i - 1]["eps"], year(i - 1).get("eps")), grow(q[i - 1]["rev"], year(i - 1).get("rev"))
        g = grow(q[i]["inv"], year(i).get("inv")) if q[i]["inv"] else None
        if g is not None and m["revq"] is not None and rev and q[i]["inv"] > 0.03 * rev:
            m["inv_gap"] = g - m["revq"]
        m["debt_yoy"] = grow(q[i]["debt"], year(i).get("debt"))
        m["sh_yoy"] = grow(q[i]["sh"], year(i).get("sh"))
    d = ttm("dps")
    if d is not None and b.get("sh"):
        m["dy"] = d * b["sh"] / mcap
    return m


def month_row(s, k, mcap, m):
    """one company at one month end: the price columns and the statement measures as a row of floats"""
    r = array("f", [NAN]) * len(COLS)
    c = s.c

    def put(n, x):
        if x is not None:
            r[F[n]] = x
    put("px", c[k]), put("mcap", mcap)
    put("r63", s.ret(k, 63)), put("r126", s.ret(k, 126)), put("r252", s.ret(k, 252))
    if k >= 252:                                          # the last quarter counts twice, as in the rating O'Neil's paper prints
        q = [s.a[k - 63 * j] / s.a[k - 63 * (j + 1)] - 1 for j in range(4)]
        put("rs", 0.4 * q[0] + 0.2 * (q[1] + q[2] + q[3]))
        put("off_hi", c[k] / s.hi[k] - 1), put("off_lo", c[k] / s.lo[k] - 1), put("lo_age", k - s.lo_day(k))
    if k >= 20:
        put("dvol", sum(s.v[j] * c[j] for j in range(k - 19, k + 1)) / 20)
    if s.m200[k] == s.m200[k]:
        put("above200", 1.0 if c[k] > s.m200[k] else 0.0)
    for n, x in m.items():
        put(n, x)
    return r
