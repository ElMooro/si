"""wb_build - pure rules of the "Who is buying" desk (justhodl-who-buys). No I/O.

Khalid, 2026-12-24 00:10 UTC: "Anymore critical data we need to get from nasdaq especially institutional data and institutional
buying and selling and rtf buying and selling ...".

Two groups that must report what they do, over their whole record:
  insiders      officers and directors buying or selling their own company's stock on the open market (SEC Form 4, codes P and S,
                since 2008). People are counted, not dollars: one founder selling a billion says less than five directors buying.
  big funds     every manager with $100 million or more (SEC Form 13F, since June 2013). The number of managers who must file grows
                every year and a new filer did not buy everything it holds that day, so only funds that filed in BOTH quarters are
                compared (Chen, Hong and Stein 2002): how many started, added, trimmed or sold out.
A 13F is due 45 days after the quarter ends, so every test uses a quarter only from two month-ends later.

The rules tested were set from published research before any test here (nothing fitted):
  cluster       two or more officers or directors bought in the last three months, and more bought than sold
                (Lakonishok and Lee 2001; Cohen, Malloy and Pomorski 2012)
  arriving      the fifth of companies whose number of holders grew most over a year among funds that filed both times
                (Chen, Hong and Stein 2002)
  leaving       the fifth where it fell most
  both          cluster, among companies in the upper half of "arriving"
The field is every company in the same group that month, equal parts; names and prices are as they were at the time."""
from __future__ import annotations

import zlib

VERSION = "1.0.0"
RULE = {"window_months": 3, "cluster_buyers": 2, "fund_change_quarters": 4, "min_holders": 40, "fifth": 0.2, "fund_lag_months": 2, "fitted": False,
        "min_trade": 1000, "max_trade": 5e9, "small_cap_m": 300}


def ym_add(m, n):
    y, k = divmod(int(m[:4]) * 12 + int(m[5:7]) - 1 + n, 12)
    return "%04d-%02d" % (y, k + 1)


def months(a, b):
    out = []
    while a <= b:
        out.append(a)
        a = ym_add(a, 1)
    return out


def yes(x):
    return str(x or "").strip().upper() in ("Y", "1", "TRUE", "YES")


# ---------------------------------------------------------------- insiders
def insider_month(columns, rows):
    """{ticker: [buyer ids, seller ids, dollars bought, dollars sold]} from one month of filings. Open-market trades of common
    stock by officers and directors only; ids are a hash of the name, so no name is kept here."""
    ix = {c: i for i, c in enumerate(columns)}
    out = {}
    for r in rows:
        code = str(r[ix["transactioncode"]] or "").strip().upper()
        if code not in ("P", "S") or not str(r[ix["formtype"]] or "").startswith("4"):
            continue
        if str(r[ix["securityadcode"]] or "N").upper().startswith("D"):      # derivative table: options, not stock
            continue
        if not (yes(r[ix["isofficer"]]) or yes(r[ix["isdirector"]])):
            continue
        v = r[ix["transactionvalue"]]
        if v is None:
            sh, px = r[ix["transactionshares"]], r[ix["transactionpricepershare"]]
            v = sh * px if sh is not None and px is not None else None
        if v is None or not RULE["min_trade"] <= abs(v) <= RULE["max_trade"]:
            continue
        who = zlib.crc32(str(r[ix["ownername"]] or "").upper().encode())
        x = out.setdefault(r[ix["ticker"]], [set(), set(), 0.0, 0.0])
        k = 0 if code == "P" else 1
        x[k].add(who)
        x[k + 2] += abs(v)
    return {t: [sorted(a), sorted(b), round(c), round(d)] for t, (a, b, c, d) in out.items()}


def insider_window(ins, m, n=None):
    """{ticker: (buyers, sellers, bought $, sold $)} over the n months ending with m; one person counts once"""
    acc = {}
    for i in range(n or RULE["window_months"]):
        for t, (a, b, c, d) in (ins.get(ym_add(m, -i)) or {}).items():
            x = acc.setdefault(t, [set(), set(), 0, 0])
            x[0].update(a)
            x[1].update(b)
            x[2] += c
            x[3] += d
    return {t: (len(x[0]), len(x[1]), x[2], x[3]) for t, x in acc.items()}


def buy_share(win, names):
    """of the companies with any officer or director trading, the share where more bought than sold; and how many traded"""
    up = n = 0
    for t in names:
        x = win.get(t)
        if x and (x[0] or x[1]):
            n += 1
            up += x[0] > x[1]
    return (up / n if n else None), n


def is_cluster(x):
    return bool(x) and x[0] >= RULE["cluster_buyers"] and x[0] > x[1]


# ---------------------------------------------------------------- big funds
def fund_quarter(columns, rows, filers, mcap):
    """{ticker: (share of filers holding it, share of the company they own or None, put share of options or None)}"""
    ix = {c: i for i, c in enumerate(columns)}
    out = {}
    for r in rows:
        t, h = r[ix["ticker"]], (r[ix["shrholders"]] or 0) + (r[ix["fndholders"]] or 0)
        if not t or not filers:
            continue
        val = (r[ix["shrvalue"]] or 0) + (r[ix["fndvalue"]] or 0)
        mc = mcap.get(t)
        own = val / mc if mc and 0 < val / mc <= 1.6 else None
        p, c = r[ix["putvalue"]] or 0, r[ix["cllvalue"]] or 0
        out[t] = (h / filers, own, p / (p + c) if p + c > 0 else None)
    return out


def fund_totals(columns, rows):
    ix = {c: i for i, c in enumerate(columns)}
    s = lambda k: sum(r[ix[k]] or 0 for r in rows)  # noqa: E731
    put, call = s("putvalue"), s("cllvalue")
    return {"put_share": put / (put + call) if put + call else None}


def quarter_for(m, quarters):
    """the newest quarter whose 13Fs were all due by the end of month m (two month-ends after the quarter)"""
    lim = ym_add(m, -RULE["fund_lag_months"])
    ok = [q for q in quarters if q[:7] <= lim]
    return ok[-1] if ok else None


HC = {"was": 0, "now": 1, "start": 2, "out": 3, "add": 4, "trim": 5, "was_y": 6, "now_y": 7}


def change(moves, q, names, year=True):
    """{ticker: relative change in holders} among funds that filed both times, over a year or over the quarter; at least 40
    holders to start from, so one fund more or less does not decide it"""
    m = moves.get(q) or {}
    i, j = (HC["was_y"], HC["now_y"]) if year else (HC["was"], HC["now"])
    return {t: m[t][j] / m[t][i] - 1 for t in names if t in m and m[t][i] >= RULE["min_holders"]}


def net_buy(x):
    """of the funds that changed their holding this quarter, the share that bought (started or added)"""
    if not x:
        return None
    up, dn = x[HC["start"]] + x[HC["add"]], x[HC["out"]] + x[HC["trim"]]
    return up / (up + dn) if up + dn >= 20 else None


def fifths(ch):
    """(top fifth, bottom fifth, upper half) of {ticker: value}"""
    s = sorted(ch, key=lambda t: (ch[t], t))
    k = max(1, int(len(s) * RULE["fifth"]))
    return s[-k:], s[:k], s[len(s) // 2:]


# ---------------------------------------------------------------- tests
def ret(px, t, m):
    """return over month m+1, from the last close of m to the last close there was in m+1 (a stock that died that month
    keeps its last price); no price at all in m+1 = left before it, not counted"""
    x = px.get(t)
    a, b = (x.get(m), x.get(ym_add(m, 1))) if x else (None, None)
    r = b / a - 1 if a and b and a > 0 else None
    return r if r is not None and r <= 10 else None      # over +1,000% in a month: a bad print


def test_rows(ms, names_at, pick_at, px, min_names=5):
    """[(month, picks, pick return, field return)] for strict_test"""
    rows = []
    for m in ms:
        field = {t: r for t in names_at(m) for r in [ret(px, t, m)] if r is not None}
        picks = [t for t in (pick_at(m) or []) if t in field]
        if len(field) < 50 or len(picks) < min_names:
            rows.append((ym_add(m, 1), [], None, None))
            continue
        rows.append((ym_add(m, 1), sorted(picks), sum(field[t] for t in picks) / len(picks), sum(field.values()) / len(field)))
    return rows


def after_readings(series, bench, first, horizons=(3, 6, 12), warm=36):
    """What the S&P 500 did after months when the reading stood in the top or bottom fifth of its own past (known then).
    series [(month, value)], bench {month: price}. {high/low/any: {n, h: [avg, share up]}}"""
    acc = {"high": [], "low": [], "any": []}
    vals = [(m, v) for m, v in series if v is not None]
    for i, (m, v) in enumerate(vals):
        if m < first or i < warm:
            continue
        past = sorted(x for _, x in vals[:i + 1])
        p = sum(1 for x in past if x <= v) / len(past)
        acc["any"].append(m)
        if p >= 0.8:
            acc["high"].append(m)
        elif p <= 0.2:
            acc["low"].append(m)
    out = {}
    for k, ms in acc.items():
        row = {"n": len(ms), "episodes": sum(1 for i, m in enumerate(ms) if not i or ym_add(ms[i - 1], 6) < m)}
        for h in horizons:
            rs = [bench[ym_add(m, h)] / bench[m] - 1 for m in ms if bench.get(m) and bench.get(ym_add(m, h))]
            row["m%d" % h] = [round(sum(rs) / len(rs), 4), round(sum(1 for r in rs if r > 0) / len(rs), 3), len(rs)] if rs else None
        out[k] = row
    return out


def pct_rank(vals, v):
    xs = [x for x in vals if x is not None]
    return sum(1 for x in xs if x <= v) / len(xs) if xs and v is not None else None


# ---------------------------------------------------------------- today's board
def insider_state(x):
    if not x or not (x[0] or x[1]):
        return "quiet"
    if is_cluster(x):
        return "cluster"
    if x[0] > x[1]:
        return "buying"
    if x[1] >= 3 and not x[0]:
        return "selling"
    return "mixed" if x[0] else "some selling"


def fund_state(rank):
    return None if rank is None else "arriving" if rank >= 0.8 else "leaving" if rank <= 0.2 else "steady"


def read(ins, fund):
    """one line for both groups together"""
    b = ins in ("cluster", "buying")
    if b and fund == "arriving":
        return "both"
    if b:
        return "insiders"
    if fund == "arriving":
        return "funds"
    if ins == "selling" and fund == "leaving":
        return "leaving"
    return "none"
