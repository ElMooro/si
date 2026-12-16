"""Pure arithmetic of justhodl-liquidity-history: US net liquidity (Fed balance sheet less the Treasury's account less the
Fed's overnight reverse repo) week by week since the Fed's weekly balance sheet starts (December 2002), its legs, bank
reserves, the long monetary base (monthly, shown from 1996), the three big central banks in dollars, the dollar, repo
pressure, dealers' Treasury fails, and the S&P 500 and Bitcoin beside it.

Every figure is a reported number or a plain sum, difference or ratio of reported numbers. The study figures (how stocks
moved after weeks like this one, correlation by lead and lag) are counts over the kept record; they are descriptions of
the past, not forecasts. No randomness, no fitted model.

build(inputs) -> document (dict). inputs: {"fred": {ID: [[date, value], ...]}, "yf": {SYMBOL: [[unix, close], ...]},
"dealers": the fails desk's dealers document or None}.
"""
from bisect import bisect_right
from datetime import date, datetime, timedelta, timezone
import math

VERSION = "1.0.0"
CONTRACT = "liquidity-history.v1"
WINDOWS = (("1w", 1), ("4w", 4), ("13w", 13), ("26w", 26), ("52w", 52))
LONG_START = "1996-01-01"
RRP_DAILY_FROM = "2013-09-23"


def _f(v):
    try:
        v = float(v)
    except (TypeError, ValueError):
        return None
    return v if v == v and abs(v) != float("inf") else None


def clean(rows):
    out = []
    for r in rows or []:
        if not isinstance(r, (list, tuple)) or len(r) < 2:
            continue
        v = _f(r[1])
        if v is None or not r[0]:
            continue
        out.append((str(r[0])[:10], v))
    out.sort()
    ded = []
    for d, v in out:
        if ded and ded[-1][0] == d:
            ded[-1] = (d, v)
        else:
            ded.append((d, v))
    return ded


def from_unix(rows):
    out = []
    for r in rows or []:
        try:
            t, c = r[0], _f(r[1])
            if c is None:
                continue
            d = datetime.fromtimestamp(int(t), tz=timezone.utc)
            # Yahoo stamps a US session at its 09:30 ET open (13:30/14:30 UTC); a coin at 00:00 UTC: the UTC date is the day.
            out.append((d.date().isoformat(), c))
        except (TypeError, ValueError, OverflowError, OSError):
            continue
    return clean(out)


class AsOf:
    """Last value on or before a date; None when the series has not started or is stale beyond max_days."""

    def __init__(self, rows, max_days=None):
        self.d = [r[0] for r in rows]
        self.v = [r[1] for r in rows]
        self.max_days = max_days

    def __call__(self, day):
        i = bisect_right(self.d, day) - 1
        if i < 0:
            return None
        if self.max_days is not None:
            gap = (date.fromisoformat(day) - date.fromisoformat(self.d[i])).days
            if gap > self.max_days:
                return None
        return self.v[i]

    @property
    def first(self):
        return self.d[0] if self.d else None

    @property
    def last(self):
        return self.d[-1] if self.d else None


def r1(v, n=1):
    return None if v is None else round(v, n)


def pct(a, b):
    if a is None or b is None or b == 0:
        return None
    return (a / b - 1.0) * 100.0


def diff(a, b):
    if a is None or b is None:
        return None
    return a - b


def rank_pct(values, x):
    """Share of kept values at or below x, 0..100 (ties counted half)."""
    vals = [v for v in values if v is not None]
    if x is None or len(vals) < 20:
        return None
    lo = sum(1 for v in vals if v < x)
    eq = sum(1 for v in vals if v == x)
    return 100.0 * (lo + 0.5 * eq) / len(vals)


def corr(xs, ys):
    pairs = [(x, y) for x, y in zip(xs, ys) if x is not None and y is not None]
    n = len(pairs)
    if n < 30:
        return None, n
    mx = sum(p[0] for p in pairs) / n
    my = sum(p[1] for p in pairs) / n
    sxx = sum((p[0] - mx) ** 2 for p in pairs)
    syy = sum((p[1] - my) ** 2 for p in pairs)
    sxy = sum((p[0] - mx) * (p[1] - my) for p in pairs)
    if sxx <= 0 or syy <= 0:
        return None, n
    return sxy / math.sqrt(sxx * syy), n


def median(xs):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    m = len(xs) // 2
    return xs[m] if len(xs) % 2 else (xs[m - 1] + xs[m]) / 2.0


def change_series(vals, k, mode):
    out = []
    for i, v in enumerate(vals):
        b = vals[i - k] if i >= k else None
        out.append(pct(v, b) if mode == "pct" else diff(v, b))
    return out


def forward(vals, k):
    return [pct(vals[i + k], vals[i]) if i + k < len(vals) else None for i in range(len(vals))]


def to_mn_b(v):
    return None if v is None else v / 1000.0


def weekly_frame(fred, yf):
    walcl = clean(fred.get("WALCL"))
    if len(walcl) < 200:
        raise ValueError("Fed balance sheet (WALCL) has %d weeks" % len(walcl))
    days = [d for d, _ in walcl]
    A = {k: AsOf(clean(fred.get(k)), md) for k, md in (
        ("WALCL", 3), ("WTREGEN", 10), ("RRPONTSYD", 7), ("WRESBAL", 10), ("WLCFLL", 10), ("WCURCIR", 10),
        ("ECBASSETSW", 12), ("JPNASSETS", 70), ("DEXUSEU", 10), ("DEXJPUS", 10), ("DTWEXBGS", 10),
        ("SOFR", 10), ("IORB", 10), ("IOER", 10), ("M2SL", 70), ("WSHOSHO", 10))}
    rrp_first = A["RRPONTSYD"].first
    spx = AsOf(from_unix(yf.get("^GSPC")), 7)
    btc = AsOf(from_unix(yf.get("BTC-USD")), 7)
    W = {k: [] for k in ("walcl", "tga", "rrp", "net", "reserves", "fed_lending", "currency", "securities", "fed_usd",
                         "ecb_usd", "boj_usd", "global_usd", "dollar", "sofr_iorb_bp", "m2", "spx", "btc")}
    for d in days:
        walcl_b = to_mn_b(A["WALCL"](d))
        tga_b = to_mn_b(A["WTREGEN"](d))
        rrp = A["RRPONTSYD"](d)
        if rrp is None and d < RRP_DAILY_FROM:
            rrp = 0.0  # before the overnight facility ran every business day (Sept 2013), FRED lists only days with an operation; other days it held nothing
        net = walcl_b - tga_b - rrp if None not in (walcl_b, tga_b, rrp) else None
        W["walcl"].append(r1(walcl_b))
        W["tga"].append(r1(tga_b))
        W["rrp"].append(r1(rrp))
        W["net"].append(r1(net))
        W["reserves"].append(r1(to_mn_b(A["WRESBAL"](d))))
        W["fed_lending"].append(r1(to_mn_b(A["WLCFLL"](d)), 2))
        W["currency"].append(r1(to_mn_b(A["WCURCIR"](d))))
        W["securities"].append(r1(to_mn_b(A["WSHOSHO"](d))))
        eur, usd_eur = A["ECBASSETSW"](d), A["DEXUSEU"](d)
        jpy, jpy_usd = A["JPNASSETS"](d), A["DEXJPUS"](d)
        ecb = eur / 1000.0 * usd_eur if eur is not None and usd_eur else None
        boj = jpy * 1e8 / jpy_usd / 1e9 if jpy is not None and jpy_usd else None  # 100 million yen -> $ billions
        W["fed_usd"].append(r1(walcl_b))
        W["ecb_usd"].append(r1(ecb))
        W["boj_usd"].append(r1(boj))
        W["global_usd"].append(r1(walcl_b + ecb + boj) if None not in (walcl_b, ecb, boj) else None)
        W["dollar"].append(r1(A["DTWEXBGS"](d), 2))
        sofr = A["SOFR"](d)
        floor = A["IORB"](d) if A["IORB"](d) is not None else A["IOER"](d)
        if d >= "2021-07-29":
            floor = A["IORB"](d)
        W["sofr_iorb_bp"].append(r1((sofr - floor) * 100.0) if sofr is not None and floor is not None else None)
        W["m2"].append(r1(A["M2SL"](d)))
        W["spx"].append(r1(spx(d), 2))
        W["btc"].append(r1(btc(d), 0))
    return days, W


def monthly_long(fred, yf, weeks, W):
    """One row a month from 1996: monetary base, reserves, S&P 500, and net liquidity once the weekly record starts."""
    base = AsOf(clean(fred.get("BOGMBASE")), 45)
    tres = AsOf(clean(fred.get("TOTRESNS")), 45)
    m2 = AsOf(clean(fred.get("M2SL")), 45)
    spx_rows = from_unix(yf.get("^GSPC"))
    spx = AsOf(spx_rows, 10)
    netA = AsOf([(d, v) for d, v in zip(weeks, W["net"]) if v is not None], 10)
    last_month = max(x for x in (base.last, tres.last, spx.last) if x)[:7]
    out = {"months": [], "base": [], "reserves": [], "m2": [], "spx": [], "net": []}
    y, m = 1996, 1
    while "%04d-%02d" % (y, m) <= last_month:
        first = "%04d-%02d-01" % (y, m)
        nm = (y + (m == 12), 1 if m == 12 else m + 1)
        end = (date(nm[0], nm[1], 1) - timedelta(days=1)).isoformat()
        out["months"].append("%04d-%02d" % (y, m))
        out["base"].append(r1(base(first)))
        out["reserves"].append(r1(tres(first)))
        out["m2"].append(r1(m2(first)))
        out["spx"].append(r1(spx(end), 2))
        out["net"].append(r1(netA(end)) if end >= weeks[0] else None)
        y, m = nm
    # how closely the monetary base followed net liquidity where both exist (levels and yearly change)
    pairs = [(b, n) for b, n in zip(out["base"], out["net"]) if b is not None and n is not None]
    c_lvl, n_lvl = corr([p[0] for p in pairs], [p[1] for p in pairs])
    by = change_series(out["base"], 12, "pct")
    ny = change_series(out["net"], 12, "pct")
    c_yoy, n_yoy = corr(by, ny)
    out["base_vs_net"] = {"level_corr": r1(c_lvl, 3), "level_months": n_lvl, "yoy_corr": r1(c_yoy, 3), "yoy_months": n_yoy}
    return out


def lead_lag(x, y, lags=26):
    """corr(x[t], y[t+k]) for k in -lags..lags; k > 0: x leads y by k weeks."""
    out = []
    n = len(x)
    for k in range(-lags, lags + 1):
        xs, ys = [], []
        for t in range(n):
            u = t + k
            if 0 <= u < n:
                xs.append(x[t])
                ys.append(y[u])
        c, m = corr(xs, ys)
        out.append({"lag_weeks": k, "corr": r1(c, 3), "n": m})
    return out


def regime_study(weeks, net, asset, chg_weeks=13, fwd_weeks=(4, 13, 26), name="spx"):
    """Weeks sorted into thirds by net liquidity's 13-week % change; what the asset did over the following weeks."""
    nchg = change_series(net, chg_weeks, "pct")
    fw = {k: forward(asset, k) for k in fwd_weeks}
    keep = [i for i, v in enumerate(nchg) if v is not None and asset[i] is not None]
    if len(keep) < 60:
        return None
    vals = sorted(nchg[i] for i in keep)
    lo, hi = vals[len(vals) // 3], vals[2 * len(vals) // 3]
    groups = {"draining": [], "flat": [], "rising": []}
    for i in keep:
        g = "draining" if nchg[i] < lo else ("rising" if nchg[i] > hi else "flat")
        groups[g].append(i)
    res = {"asset": name, "change_weeks": chg_weeks, "cut_low_pct": r1(lo, 2), "cut_high_pct": r1(hi, 2),
           "from": weeks[keep[0]], "groups": {}}
    for g, idx in groups.items():
        row = {"weeks": len(idx)}
        for k in fwd_weeks:
            xs = [fw[k][i] for i in idx if fw[k][i] is not None]
            row["fwd_%dw" % k] = {"n": len(xs), "mean_pct": r1(sum(xs) / len(xs), 2) if xs else None,
                                  "median_pct": r1(median(xs), 2), "up_pct": r1(100.0 * sum(1 for v in xs if v > 0) / len(xs), 1) if xs else None}
        res["groups"][g] = row
    allx = {k: [fw[k][i] for i in keep if fw[k][i] is not None] for k in fwd_weeks}
    res["all"] = {"fwd_%dw" % k: {"n": len(v), "mean_pct": r1(sum(v) / len(v), 2) if v else None,
                                  "up_pct": r1(100.0 * sum(1 for x in v if x > 0) / len(v), 1) if v else None} for k, v in allx.items()}
    return res, nchg, lo, hi


def heat_row(key, label, unit, sign, mode, dates, vals, kmap):
    """One driver: its change over each window, ranked against every change of that length in its own record."""
    if not vals or all(v is None for v in vals):
        return None
    last_i = max(i for i, v in enumerate(vals) if v is not None)
    cells = {}
    for wname, k in WINDOWS:
        kk = kmap.get(wname, k) if kmap else k
        if kk is None:
            cells[wname] = None
            continue
        ch = change_series(vals, kk, mode)
        cur = ch[last_i]
        rk = rank_pct(ch, cur)
        adds = None if rk is None else (rk if sign > 0 else 100.0 - rk)
        cells[wname] = {"change": r1(cur, 2), "rank": r1(rk, 1), "adds": r1(adds, 1)}
    return {"key": key, "label": label, "unit": unit, "direction": sign, "mode": mode,
            "as_of": dates[last_i], "level": vals[last_i], "cells": cells}


MONTHLY_K = {"1w": None, "4w": 1, "13w": 3, "26w": 6, "52w": 12}


def heat(weeks, W, fails_full, long):
    """Each driver's change over 1, 4, 13, 26 and 52 weeks, ranked against every change of that length in its own record.
    'adds' is the rank turned so that a high number always means more liquidity (a smaller Treasury account, a smaller
    reverse repo, a weaker dollar, calmer repo, fewer fails, less emergency lending score high)."""
    specs = [
        ("net", "Net liquidity", "usd_bn", 1, "diff"),
        ("walcl", "Fed balance sheet", "usd_bn", 1, "diff"),
        ("tga", "Treasury account", "usd_bn", -1, "diff"),
        ("rrp", "Reverse repo", "usd_bn", -1, "diff"),
        ("reserves", "Bank reserves", "usd_bn", 1, "diff"),
        ("global_usd", "Fed + ECB + BoJ, in dollars", "usd_bn", 1, "diff"),
        ("dollar", "Broad dollar index", "pct", -1, "pct"),
        ("sofr_iorb_bp", "Repo pressure (SOFR less IORB)", "bp", -1, "diff"),
        ("fed_lending", "Fed lending to banks", "usd_bn", -1, "diff"),
    ]
    out = []
    for key, label, unit, sign, mode in specs:
        row = heat_row(key, label, unit, sign, mode, weeks, W[key], None)
        if row:
            out.append(row)
    if fails_full:
        tot = [a + b if a is not None and b is not None else None for a, b in zip(fails_full["deliver_bn"], fails_full["receive_bn"])]
        row = heat_row("fails", "Dealers' Treasury fails", "pct", -1, "pct", fails_full["weeks"], tot, None)
        if row:
            out.append(row)
    if long and long.get("m2"):
        row = heat_row("m2", "M2 money supply", "pct", 1, "pct", [m + "-01" for m in long["months"]], long["m2"], MONTHLY_K)
        if row:
            out.append(row)
    return out


def fails_on_grid(weeks, dealers):
    """Dealers' Treasury fails (to deliver + to receive, $ millions) on the balance sheet's Wednesdays, and the full
    weekly record since 1990 for its own chart."""
    if not dealers or not dealers.get("weeks"):
        return [None] * len(weeks), None
    cols = dealers.get("cols") or {}
    dl, rc = cols.get("treasury.deliver") or [], cols.get("treasury.receive") or []
    rows = []
    for i, w in enumerate(dealers["weeks"]):
        a = _f(dl[i]) if i < len(dl) else None
        b = _f(rc[i]) if i < len(rc) else None
        rows.append((str(w)[:10], a, b, (a + b) if a is not None and b is not None else None))
    tot = AsOf([(r[0], r[3]) for r in rows if r[3] is not None], 10)
    grid = [r1(tot(d) / 1000.0, 2) if tot(d) is not None else None for d in weeks]
    full = {"weeks": [r[0] for r in rows], "deliver_bn": [r1(r[1] / 1000.0, 2) if r[1] is not None else None for r in rows],
            "receive_bn": [r1(r[2] / 1000.0, 2) if r[2] is not None else None for r in rows],
            "as_of": dealers.get("as_of"), "source": "data/fails-to-deliver/dealers.json (New York Fed primary dealer statistics)"}
    return grid, full


def read_now(weeks, W, study):
    net = W["net"]
    i = max(j for j, v in enumerate(net) if v is not None)
    c4 = change_series(net, 4, "diff")
    c13 = change_series(net, 13, "diff")
    p13 = change_series(net, 13, "pct")
    y52 = change_series(net, 52, "pct")
    r4, r13 = rank_pct(c4, c4[i]), rank_pct(c13, c13[i])
    if study:
        res, nchg, lo, hi = study
        g = "draining" if p13[i] < lo else ("rising" if p13[i] > hi else "flat")
    else:
        res, g = None, ("rising" if (c13[i] or 0) > 0 else "draining")
    word = {"rising": "RISING", "draining": "DRAINING", "flat": "FLAT"}[g]
    turning = None
    if c4[i] is not None and c13[i] is not None:
        if c4[i] > 0 > c13[i]:
            turning = "up"
        elif c4[i] < 0 < c13[i]:
            turning = "down"
    return {"as_of": weeks[i], "net_bn": net[i], "word": word, "group": g, "turning": turning,
            "chg_4w_bn": r1(c4[i]), "chg_4w_rank": r1(r4, 1), "chg_13w_bn": r1(c13[i]), "chg_13w_pct": r1(p13[i], 2),
            "chg_13w_rank": r1(r13, 1), "yoy_pct": r1(y52[i], 2), "high_bn": max(v for v in net if v is not None),
            "high_date": weeks[max(range(len(net)), key=lambda j: net[j] if net[j] is not None else -1e18)]}


def build(inputs, now=None):
    fred, yf = inputs.get("fred") or {}, inputs.get("yf") or {}
    weeks, W = weekly_frame(fred, yf)
    fails, fails_full = fails_on_grid(weeks, inputs.get("dealers"))
    W["fails"] = fails
    long = monthly_long(fred, yf, weeks, W)
    # Two spans. Since 2013-09 the Fed's overnight reverse repo runs every day and the balance sheet moves with policy,
    # not crisis lending; across 2003-2013 the balance sheet jumped during the 2008 crash, which hides the relation.
    cut = next((i for i, d in enumerate(weeks) if d >= RRP_DAILY_FROM), 0)
    studies, rel = {}, {}
    spx_full = regime_study(weeks, W["net"], W["spx"], name="spx")
    spx_now = regime_study(weeks[cut:], W["net"][cut:], W["spx"][cut:], name="spx")
    btc_study = regime_study(weeks, W["net"], W["btc"], name="btc")
    if spx_now:
        studies["spx"] = dict(spx_now[0], span="since 2013")
    if spx_full:
        studies["spx_since_2003"] = dict(spx_full[0], span="since 2003")
    if btc_study:
        studies["btc"] = dict(btc_study[0], span="since " + btc_study[0]["from"][:4])
    if spx_now:
        res, nchg, lo, hi = spx_now
        now_read = read_now(weeks, W, (res, [None] * cut + nchg, lo, hi))
    else:
        now_read = read_now(weeks, W, spx_full)

    def relation(a, start):
        x13, y13 = change_series(W["net"], 13, "pct")[start:], change_series(a, 13, "pct")[start:]
        x52, y52 = change_series(W["net"], 52, "pct")[start:], change_series(a, 52, "pct")[start:]
        c13, n13 = corr(x13, y13)
        c52, n52 = corr(x52, y52)
        ll = lead_lag(x13, y13)
        best = max((r for r in ll if r["corr"] is not None), key=lambda r: abs(r["corr"]), default=None)
        return {"from": weeks[start], "corr_13w": r1(c13, 3), "n_13w": n13, "corr_52w": r1(c52, 3), "n_52w": n52, "lead_lag": ll,
                "best_lag_weeks": best["lag_weeks"] if best else None, "best_corr": best["corr"] if best else None}
    last5 = next((i for i, d in enumerate(weeks) if d >= "%d-01-01" % (int(weeks[-1][:4]) - 5)), 0)
    for nm in ("spx", "btc"):
        rel[nm] = dict(relation(W[nm], cut), since_2003=relation(W[nm], 0))
        rel[nm]["corr_13w_last5y"] = relation(W[nm], last5)["corr_13w"]
    for nm, key in (("spx", "spx"), ("btc", "btc")):
        st = studies.get(key)
        if st:
            g = st["groups"].get(now_read["group"], {})
            now_read[nm + "_after"] = {k: g.get(k) for k in ("fwd_4w", "fwd_13w", "fwd_26w")}
            now_read[nm + "_all"] = st["all"]
    if studies.get("spx_since_2003"):
        g = studies["spx_since_2003"]["groups"].get(now_read["group"], {})
        now_read["spx_after_since_2003"] = {k: g.get(k) for k in ("fwd_13w", "fwd_26w")}
    heat_rows = heat(weeks, W, fails_full, long)
    adds = [c["adds"] for r in heat_rows if r["key"] != "net" for w, c in r["cells"].items() if w in ("4w", "13w") and c and c["adds"] is not None]
    now_read["breadth_adds"] = r1(sum(adds) / len(adds), 1) if adds else None
    sources = {k: {"first": (clean(fred.get(k)) or [[None]])[0][0], "last": (clean(fred.get(k)) or [[None]])[-1][0], "n": len(clean(fred.get(k)))}
               for k in sorted(fred)}
    for s in sorted(yf):
        rows = from_unix(yf.get(s))
        sources[s] = {"first": rows[0][0] if rows else None, "last": rows[-1][0] if rows else None, "n": len(rows)}
    stamp = (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "contract": CONTRACT, "engine": "justhodl-liquidity-history", "version": VERSION, "generated_at": stamp,
        "as_of": now_read["as_of"], "unit": "usd_bn unless named",
        "formula": "Net liquidity = Fed total assets (WALCL, Wednesday) - Treasury General Account (WTREGEN, week average) - overnight reverse repo (RRPONTSYD, that Wednesday). Same three legs as the page's glance.",
        "now": now_read,
        "weekly": dict({"weeks": weeks}, **W),
        "long": long,
        "fails_since_1990": fails_full,
        "heat": heat_rows, "heat_windows": [w for w, _ in WINDOWS],
        "studies": studies, "relation": rel,
        "sources": sources,
        "notes": [
            "The Fed's weekly balance sheet (H.4.1 on FRED) starts on 2002-12-18, so net liquidity starts there. The long view from 1996 uses the monthly monetary base (currency plus bank reserves) and reserves, which follow net liquidity: see long.base_vs_net.",
            "Global = Fed + Eurosystem + Bank of Japan total assets, each turned into dollars at that week's exchange rate (BoJ is monthly).",
            "Repo pressure = SOFR less the Fed's interest on reserve balances (IOER before 2021-07-29), in basis points, from April 2018.",
            "Studies split every week into thirds by net liquidity's 13-week % change and count what the S&P 500 (and Bitcoin from 2014) did over the next 4, 13 and 26 weeks. They describe the past; weeks overlap, so the counts are not independent. The S&P 500 study and the read use weeks since 2013-09 (the overnight reverse repo runs daily and the balance sheet moves with policy); across 2003-2013 the balance sheet jumped during the 2008 crash and the pattern was weak, shown as studies.spx_since_2003.",
        ],
    }
