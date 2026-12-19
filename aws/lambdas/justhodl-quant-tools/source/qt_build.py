"""justhodl-quant-tools build step: plain series in, documents out. No input or output, no network.

build(inputs) takes {"px": {id: [(date, close), ...]}, "fx": {cur: [(date, dollars per unit), ...]},
"rates": {cur: {"YYYY-MM": annual %}}, "fred": {series: [(date, value), ...]}} and returns the four documents the
engine writes: the board (data/quant-tools.json), the history (data/quant-tools/history.json), the daily market regime
the chart pane draws (data/quant-tools/regime.json) and the carry file (data/quant-tools/carry.json)."""
from __future__ import annotations

import datetime as _dt
import math

import qt_build_more as BM
import qt_math as Q
import qt_records as R
import qt_universe as U

START = "1996-01-01"
TRAIN_END = "2010-12-31"
KAL_Q = R.RECORD["kalman"]["q_ratio"]
VT_CAP = 2.0
RULE = R.RECORD["regime"]["rule"]
STATE_NAMES = ["calm", "stressed", "crisis"]


def r4(x, nd=4):
    return round(x, nd) if Q.finite(x) else None


def clean(rows):
    out = {}
    for row in rows or []:
        try:
            d, v = row[0], float(row[1])
        except (TypeError, ValueError, IndexError):
            continue
        if isinstance(d, str) and len(d) >= 10 and Q.finite(v) and v > 0:
            out[d[:10]] = v
    days = sorted(out)
    return days, [out[d] for d in days]


def ordinal(d):
    return _dt.date.fromisoformat(d).toordinal()


def bond_tr(pts, dur):
    """Daily total return index of a constant-maturity Treasury from its yield: carry minus duration x yield change."""
    pts = [(d, v) for d, v in pts if Q.finite(v)]
    if len(pts) < 2:
        return []
    lvl, out = 100.0, [(pts[0][0], 100.0)]
    for (d0, y0), (d1, y1) in zip(pts, pts[1:]):
        lvl *= 1 + y0 / 100.0 * (ordinal(d1) - ordinal(d0)) / 365.0 - dur * (y1 - y0) / 100.0
        out.append((d1, lvl))
    return out


def fx_dollars(cur, pts):
    """H.10 quotes: dollars per unit for AUD/EUR/GBP/NZD, units per dollar for the rest; returns dollars per unit."""
    out = []
    for d, v in pts or []:
        if Q.finite(v) and v > 0:
            out.append((d, v if cur in U.USD_PER_UNIT else 1.0 / v))
    return out


# ------------------------------------------------------------------ per-asset reading

def percentile(xs, x):
    xs = [v for v in xs if Q.finite(v)]
    if not xs or not Q.finite(x):
        return None
    return round(100.0 * sum(1 for v in xs if v <= x) / len(xs), 1)


def garch_path(r, days):
    """GARCH(1,1) fitted on all returns since 1996 (the board's own fit), its conditional variances and tomorrow's."""
    idx = [i for i, d in enumerate(days) if d >= START and Q.finite(r[i])]
    fit = Q.garch_fit([r[i] for i in idx])
    if not fit:
        return None
    h, _ = Q.garch_filter(r, fit["omega"], fit["alpha"], fit["beta"])
    last = next((i for i in range(len(r) - 1, -1, -1) if Q.finite(r[i]) and h[i] is not None), None)
    if last is None:
        return None
    nxt = fit["omega"] + fit["alpha"] * r[last] ** 2 + fit["beta"] * h[last]
    return fit, h, nxt


def reading(days, px, carry=None):
    """Today's eight-tool reading for one market, plus a few series the history document keeps (S&P 500)."""
    n = len(px)
    if n < 600:
        return None, None
    r = Q.log_returns(px)
    g = garch_path(r, days)
    if not g:
        return None, None
    fit, h, nxt = g
    ann = [math.sqrt(v * 252) if v is not None else None for v in h]
    vol1 = math.sqrt(nxt * 252)
    v21 = Q.garch_horizon_var(nxt, fit["omega"], fit["alpha"], fit["beta"], 21)
    vol21 = math.sqrt(v21 / 21 * 252)
    lr_vol = math.sqrt(fit["var"] * 252)
    hist_ann = [a for i, a in enumerate(ann) if a is not None and days[i] >= START]
    med = sorted(hist_ann)[len(hist_ann) // 2] if hist_ann else None
    vt = min(VT_CAP, med / vol21) if med and vol21 else None
    # 12-1 momentum at the last complete month end, and live (21 to 252 trading days back)
    ends = Q.month_ends(days)
    j = len(ends) - 2 if ends and ends[-1] == n - 1 and days[-1][8:] < "25" else len(ends) - 1
    mom = Q.tsmom_signal(px, ends, j) if j >= 12 else None
    mom_live = px[n - 22] / px[n - 253] - 1 if n > 253 else None
    m12 = px[ends[j]] / px[ends[j - 12]] - 1 if j >= 12 else None
    # Kalman trend on log prices
    tr = [x for i, x in enumerate(r) if Q.finite(x) and days[i] >= START]
    sd2 = Q.stdev(tr) ** 2
    lev, slo = Q.kalman_trend([math.log(v) for v in px], sd2 * 1e-4, (KAL_Q ** 2) * sd2, sd2)
    up = slo[-1] > 0
    since = 0
    for i in range(n - 1, 0, -1):
        if (slo[i] > 0) != up:
            break
        since += 1
    # Hurst on the last 252 days, and its own monthly history
    hu = Q.hurst_vr(r[-252:], lags=(1, 2, 4, 8, 16))
    hu_hist = [Q.hurst_vr(r[e - 251:e + 1], lags=(1, 2, 4, 8, 16)) for e in ends if e >= 260 and days[e] >= START]
    # CVaR: filtered historical simulation (returns over their own GARCH volatility, scaled to tomorrow's)
    zs = [r[k] / math.sqrt(h[k]) for k in range(max(1, n - 500), n) if Q.finite(r[k]) and h[k]]
    zv, zc = Q.var_cvar(zs, 0.05)
    hv, hc = Q.var_cvar([x for x in r[-500:] if Q.finite(x)], 0.05)
    sd1 = math.sqrt(nxt)
    simple = lambda lg: 1 - math.exp(-lg) if Q.finite(lg) else None   # log loss -> simple % loss
    out = {
        "px": r4(px[-1], 6), "d": days[-1], "first": days[0],
        "momentum": {"m12_1": r4(mom), "live": r4(mom_live), "m12": r4(m12), "signal": (1 if mom > 0 else -1) if Q.finite(mom) else 0,
                     "month": days[ends[j]][:7] if j >= 0 else None},
        "garch": {"vol_1d": r4(vol1), "vol_21d": r4(vol21), "long_run": r4(lr_vol), "pct": percentile(hist_ann, vol21),
                  "alpha": r4(fit["alpha"]), "beta": r4(fit["beta"]), "half_life": r4(fit["half_life"], 1)},
        "voltarget": {"size": r4(vt, 3), "normal_vol": r4(med), "cap": VT_CAP},
        "kalman": {"up": bool(up), "days": since, "slope_yr": r4(slo[-1] * 252), "line": r4(math.exp(lev[-1]), 6)},
        "hurst": {"h": r4(hu, 3), "pct": percentile(hu_hist, hu),
                  "read": None if not Q.finite(hu) else ("trending" if hu > 0.55 else ("mean-reverting" if hu < 0.45 else "random walk"))},
        "cvar": {"var_1d": r4(simple(zv * sd1)) if zv is not None else None, "cvar_1d": r4(simple(zc * sd1)) if zc is not None else None,
                 "cvar_21d": r4(simple(2.063 * math.sqrt(v21))),   # 21 days: GARCH's 21-day volatility, normal tail
                 "hist_cvar_1d": r4(simple(hc)) if hc is not None else None},
        "carry": carry,
    }
    series = {"days": days, "ann": ann, "kal_up": [s is not None and s > 0 for s in slo], "kal_line": lev, "med": med,
              "r": r, "h": h, "fit": fit, "ends": ends}
    return out, series


# ------------------------------------------------------------------ market regimes (S&P 500 hidden Markov model)

def regime(days, px):
    r = Q.log_returns(px)
    train = [r[i] for i in range(len(r)) if Q.finite(r[i]) and days[i] <= TRAIN_END]
    m_train = Q.hmm_fit(train, k=3, iters=80)
    year0 = days[-1][:4] + "-01-01"
    prod = [r[i] for i in range(len(r)) if Q.finite(r[i]) and days[i] < year0]
    m_prod = Q.hmm_fit(prod, k=3, iters=80)
    P = Q.hmm_filter(r, m_prod)
    Pt = Q.hmm_filter(r, m_train)
    # record of the exposure rule with the train-only model, next-day returns
    simple = [None] + [px[i] / px[i - 1] - 1 for i in range(1, len(px))]
    rec = {}
    for half, lo, hi in (("train", START, TRAIN_END), ("test", "2011-01-01", "9999")):
        hold, rule = [], []
        for i in range(1, len(px)):
            if not (lo <= days[i] <= hi) or not Q.finite(simple[i]):
                continue
            w = sum(Pt[i - 1][j] * RULE[STATE_NAMES[j]] for j in range(3))
            hold.append(simple[i])
            rule.append(w * simple[i])
        a, b = Q.perf(hold), Q.perf(rule)
        if a and b:
            rec[half] = {"hold": {"cagr": r4(a["cagr"] * 100, 1), "sharpe": r4(a["sharpe"], 2), "mdd": r4(a["mdd"] * 100, 1)},
                         "rule": {"cagr": r4(b["cagr"] * 100, 1), "sharpe": r4(b["sharpe"], 2), "mdd": r4(b["mdd"] * 100, 1)}}
    p = P[-1]
    s = max(range(3), key=lambda j: p[j])
    A = m_prod["A"]
    model = {"mu_yr": [r4(m * 252 * 100, 1) for m in m_prod["mu"]], "vol_yr": [r4(math.sqrt(v * 252) * 100, 1) for v in m_prod["var"]],
             "stay_days": [r4(1 / max(1e-9, 1 - A[j][j]), 0) for j in range(3)], "A": [[r4(x, 4) for x in row] for row in A],
             "fit_through": prod and days[max(i for i in range(len(days)) if days[i] < year0)]}
    now = {"state": STATE_NAMES[s], "p": [r4(x, 3) for x in p], "exposure": r4(sum(p[j] * RULE[STATE_NAMES[j]] for j in range(3)), 2),
           "d": days[-1]}
    since = 0
    for i in range(len(P) - 1, 0, -1):
        if max(range(3), key=lambda j: P[i][j]) != s:
            break
        since += 1
    now["days"] = since
    return {"now": now, "model": model, "record_live": rec, "P": P}


def regime_table(P_by_day, px_map, names):
    """Average yearly return and volatility of each market on the day after each S&P 500 state, since 1996."""
    rows = []
    for k, (days, px) in px_map.items():
        acc = {0: [], 1: [], 2: []}
        for i in range(1, len(days)):
            if days[i] < START:
                continue
            p = P_by_day.get(days[i - 1])
            if p is None:
                continue
            acc[max(range(3), key=lambda j: p[j])].append(px[i] / px[i - 1] - 1)
        row = {"id": k, "n": names.get(k, k)}
        for j, nm in enumerate(STATE_NAMES):
            v = acc[j]
            if len(v) >= 60:
                m, sd = Q.mean(v) * 252, Q.stdev(v) * math.sqrt(252)
                row[nm] = {"ret": r4(m * 100, 1), "vol": r4(sd * 100, 1), "ratio": r4(m / sd if sd else None, 2), "days": len(v)}
        if any(nm in row for nm in STATE_NAMES):
            rows.append(row)
    return rows


# ------------------------------------------------------------------ monthly portfolios: time-series momentum, carry

def by_month(days, px):
    out = {}
    for d, v in zip(days, px):
        out[d[:7]] = (d, v)
    return out


def tsmom_portfolio(markets, rates):
    """markets: id -> (class, days, px). Monthly; each market sized to 10% yearly volatility, equal risk across markets."""
    usd = rates.get("USD", {})
    M = {k: (cls, by_month(days, px), days, px, Q.log_returns(px), {d: i for i, d in enumerate(days)}) for k, (cls, days, px) in markets.items()}
    months = sorted({m for v in M.values() for m in v[1] if m >= "1994-01"})

    def mret(k, m0, m1):
        cls, BM = M[k][0], M[k][1]
        if m0 not in BM or m1 not in BM:
            return None
        x = BM[m1][1] / BM[m0][1] - 1
        if cls == "currency":
            rf, ru = rates.get(k[3:], {}).get(m0), usd.get(m0)
            if rf is None or ru is None:
                return None
            x += (rf - ru) / 1200.0
        elif cls == "bond":
            ru = usd.get(m0)
            if ru is None:
                return None
            x -= ru / 1200.0
        return x

    def vol(k, m):
        cls, BM, days, px, lr, idx = M[k]
        if m not in BM:
            return None
        i = idx[BM[m][0]]
        xs = [x for x in lr[max(1, i - 62):i + 1] if Q.finite(x)]
        return Q.stdev(xs) * math.sqrt(252) if len(xs) > 40 else None

    def sig(k, j):
        acc = 1.0
        for t in range(j - 12, j - 1):
            x = mret(k, months[t], months[t + 1])
            if x is None:
                return None
            acc *= 1 + x
        return acc - 1

    series, live = [], []
    for j in range(13, len(months)):
        m = months[j]
        picks = []
        for k in M:
            s, v = sig(k, j), vol(k, m)
            if s is None or v is None or v <= 0:
                continue
            picks.append((k, s, v))
        if len(picks) < 8:
            continue
        if j == len(months) - 1:
            live = picks
            break
        nx = months[j + 1]
        got = [(k, s, v, mret(k, m, nx)) for k, s, v in picks]
        got = [x for x in got if x[3] is not None]
        if len(got) < 8:
            continue
        n = len(got)
        ls = sum((1 if s > 0 else -1) * 0.10 / v * x for _, s, v, x in got) / n
        lf = sum((1 if s > 0 else 0) * 0.10 / v * x for _, s, v, x in got) / n
        lo = sum(0.10 / v * x for _, s, v, x in got) / n
        series.append([nx, r4(ls, 5), r4(lf, 5), r4(lo, 5)])
    rec = {}
    for half, lo_, hi in (("train", "1996-01", "2010-12"), ("test", "2011-01", "9999")):
        rows = [x for x in series if lo_ <= x[0] <= hi]
        if len(rows) >= 24:
            rec[half] = {nm: _perf_row([x[c] for x in rows]) for c, nm in ((1, "long_short"), (2, "long_flat"), (3, "hold"))}
    pos = [{"id": k, "signal": 1 if s > 0 else -1, "m12_1": r4(s), "vol": r4(v), "size": r4(0.10 / v, 3)} for k, s, v in live]
    pos.sort(key=lambda x: (x["id"] != "^GSPC", -x["signal"], -(x["m12_1"] or 0)))
    return {"series": series, "record_live": rec, "positions": pos, "as_of_month": months[-1] if months else None}


def _perf_row(xs):
    p = Q.perf(xs, 12)
    return {"cagr": r4(p["cagr"] * 100, 2), "vol": r4(p["vol"] * 100, 2), "sharpe": r4(p["sharpe"], 2), "mdd": r4(p["mdd"] * 100, 1)} if p else None


def carry_basket(fx, rates):
    curs = [c for c in U.CARRY_G10 + U.CARRY_EM if c in fx]
    usd = rates.get("USD", {})
    F = {c: {d[:7]: v for d, v in fx[c]} for c in curs}
    months = sorted(set(F.get("JPY", {})) & set(usd))

    def leg(c, m0, m1):
        if m0 not in F[c] or m1 not in F[c]:
            return None
        rf, ru = rates.get(c, {}).get(m0), usd.get(m0)
        if rf is None or ru is None:
            return None
        return F[c][m1] / F[c][m0] - 1 + (rf - ru) / 1200.0, rf - ru

    series = []
    for j in range(len(months) - 1):
        m, nx = months[j], months[j + 1]
        legs = [(c,) + leg(c, m, nx) for c in curs if leg(c, m, nx)]
        if len(legs) < 2 * U.CARRY_K:
            continue
        legs.sort(key=lambda x: -x[2])
        top, bot = legs[:U.CARRY_K], legs[-U.CARRY_K:]
        series.append([nx, r4(sum(x[1] for x in top) / U.CARRY_K - sum(x[1] for x in bot) / U.CARRY_K, 5)])
    rec = {}
    for half, lo_, hi in (("train", "1996-01", "2010-12"), ("test", "2011-01", "9999")):
        rows = [x[1] for x in series if lo_ <= x[0] <= hi]
        if len(rows) >= 24:
            rec[half] = _perf_row(rows)
    # today's ranks: latest rate gap with the dollar
    last_m = max((m for c in curs for m in rates.get(c, {})), default=None)
    now = []
    for c in curs:
        rc = rates.get(c, {})
        ks = sorted(k for k in rc if k <= (last_m or "9999"))
        if not ks or not usd:
            continue
        mu = max(k for k in usd)
        gap = rc[ks[-1]] - usd[mu]
        now.append({"cur": c, "rate": r4(rc[ks[-1]], 2), "rate_month": ks[-1], "usd": r4(usd[mu], 2), "gap": r4(gap, 2)})
    now.sort(key=lambda x: -x["gap"])
    for i, x in enumerate(now):
        x["side"] = "long" if i < U.CARRY_K else ("short" if i >= len(now) - U.CARRY_K else "")
    return {"series": series, "record_live": rec, "now": now}


# ------------------------------------------------------------------ the documents

def weekly(days, vals, from_day=START, nd=4):
    """Last value of each week (Friday or the last trading day), from from_day."""
    out_d, out_v = [], []
    for i, d in enumerate(days):
        if d < from_day or vals[i] is None:
            continue
        wk = _dt.date.fromisoformat(d).isocalendar()[:2]
        if out_d and _dt.date.fromisoformat(out_d[-1]).isocalendar()[:2] == wk:
            out_d[-1], out_v[-1] = d, r4(vals[i], nd)
        else:
            out_d.append(d)
            out_v.append(r4(vals[i], nd))
    return out_d, out_v


def build(inputs, now_iso=""):
    px = inputs.get("px") or {}
    fx_raw = inputs.get("fx") or {}
    rates = inputs.get("rates") or {}
    fred = inputs.get("fred") or {}
    fx = {c: fx_dollars(c, pts) for c, pts in fx_raw.items()}
    series = {k: clean(v) for k, v in px.items()}
    for k, (sid, dur) in U.UST.items():
        series[k] = clean(bond_tr(fred.get(sid) or [], dur))
    for c, pts in fx.items():
        series["FX:" + c] = clean(pts)
    usd = rates.get("USD", {})
    term_spread = None
    y10 = clean(fred.get("DGS10") or [])
    b3 = clean(fred.get("DTB3") or fred.get("DGS3MO") or [])
    if y10[0] and b3[0]:
        term_spread = {"d": y10[0][-1], "spread": r4(y10[1][-1] - b3[1][-1], 2), "y10": r4(y10[1][-1], 2), "bill": r4(b3[1][-1], 2)}
    names = {row[0]: row[1] for row in U.BOARD}
    latest = max((ordinal(v[0][-1]) for v in series.values() if v[0]), default=0)
    board, notes, spx_series, srs_by_id = [], {}, None, {}
    for aid, name, cls, src, sym in U.BOARD:
        days, vals = series.get(aid, ([], []))
        carry = None
        if cls == "currency" and aid.startswith("FX:"):
            c = aid[3:]
            rc = rates.get(c, {})
            if rc and usd:
                carry = {"kind": "rate gap with the dollar", "gap": r4(rc[max(rc)] - usd[max(usd)], 2), "month": max(rc)}
        elif cls == "bond" and aid in ("TLT", "IEF", "UST10Y") and term_spread:
            carry = {"kind": "10-year yield minus the 3-month bill", "gap": term_spread["spread"], "month": term_spread["d"][:7]}
        try:
            rd, srs = reading(days, vals, carry)
        except Exception as e:  # noqa: BLE001 - one market's bad history never stops the board
            rd, srs = None, None
            notes[aid] = "error %s" % type(e).__name__
        if not rd:
            notes.setdefault(aid, "history too short (%d days)" % len(days))
            continue
        if days and ordinal(days[-1]) < latest - 10:
            rd["stale"] = True
        board.append(dict(rd, id=aid, n=name, cls=cls))
        srs_by_id[aid] = {"r": srs["r"], "h": srs["h"]}
        if aid == "SPY":
            spx_series = srs
    # regime on the S&P 500 index (from 1990)
    gd, gv = series.get("^GSPC", ([], []))
    reg = regime(gd, gv) if len(gd) > 4000 else None
    P_by_day = {gd[i]: reg["P"][i] for i in range(len(gd))} if reg else {}
    table = regime_table(P_by_day, {row["id"]: series[row["id"]] for row in board}, names) if reg else []
    # monthly portfolios
    tsm_mk = {}
    for k in U.TSMOM:
        d, v = series.get(k, ([], []))
        if len(d) > 1000:
            cls = "currency" if k.startswith("FX:") else ("bond" if k.startswith("UST") else ("commodity" if k.endswith("USD") else "equity"))
            tsm_mk[k] = (cls, d, v)
    tsm = tsmom_portfolio(tsm_mk, rates) if len(tsm_mk) >= 10 else None
    cb = carry_basket(fx, rates) if fx and usd else None
    stocks = {k: clean(v) for k, v in (inputs.get("stocks") or {}).items()}
    market, spx_file, more_notes = BM.build_more(series, srs_by_id, fred, stocks, board)
    notes.update(more_notes)
    as_of = max((b["d"] for b in board), default=None)
    doc = {
        "engine": "justhodl-quant-tools", "generated_at": now_iso, "as_of": as_of,
        "board": board, "tools": R.TOOLS, "record": R.RECORD, "tools_more": R.TOOLS_MORE, "record_more": R.RECORD_MORE,
        "market_now": (market or {}).get("now"),
        "regime": {k: v for k, v in reg.items() if k != "P"} if reg else None, "regime_table": table,
        "momentum_portfolio": {k: v for k, v in tsm.items() if k != "series"} if tsm else None,
        "carry": {"basket": {k: v for k, v in cb.items() if k != "series"} if cb else None, "bonds": term_spread},
        "coverage": {"board": len(board), "of": len(U.BOARD), "notes": notes, "tsmom_markets": sorted(tsm_mk)},
    }
    hist = {"engine": "justhodl-quant-tools", "as_of": as_of}
    if spx_series:
        s = spx_series
        days = s["days"]
        vt = [min(VT_CAP, s["med"] / a) if a else None for a in s["ann"]]
        cvar = [None] * len(days)
        zbuf = []
        for k in range(1, len(days)):
            if s["h"][k] and Q.finite(s["r"][k]):
                zbuf.append(s["r"][k] / math.sqrt(s["h"][k]))
                if len(zbuf) > 500:
                    zbuf.pop(0)
            if days[k] >= START and len(zbuf) >= 400 and k + 1 < len(days) and s["h"][k + 1]:
                _, zc = Q.var_cvar(zbuf, 0.05)
                cvar[k] = 1 - math.exp(-zc * math.sqrt(s["h"][k + 1]))
        wd, wv = weekly(days, s["ann"])
        hist["spx"] = {"d": wd, "vol": wv,
                       "size": weekly(days, vt, nd=3)[1],
                       "cvar": weekly(days, cvar)[1],
                       "trend": weekly(days, [1 if u else -1 for u in s["kal_up"]], nd=0)[1]}
        mh = []
        for e in s["ends"]:
            if days[e] >= START and e >= 260:
                mh.append([days[e][:7], r4(Q.hurst_vr(s["r"][e - 251:e + 1], lags=(1, 2, 4, 8, 16)), 3)])
        hist["spx"]["hurst_m"] = mh
    if reg:
        wd, _ = weekly(gd, [0] * len(gd))
        pw = {}
        for i, d in enumerate(gd):
            if d >= START:
                pw[d] = reg["P"][i]
        hist["regime"] = {"d": wd, "p": [[int(round(x * 100)) for x in pw[d]] for d in wd if d in pw]}
    if tsm:
        hist["momentum_portfolio"] = [x for x in tsm["series"] if x[0] >= "1996-01"]
    if cb:
        hist["carry_basket"] = [x for x in cb["series"] if x[0] >= "1996-01"]
    # chart files
    regime_file = None
    if reg:
        dd, pp = [], []
        for i, d in enumerate(gd):
            if d >= START:
                dd.append(d)
                pp.append([int(round(x * 100)) for x in reg["P"][i]])
        regime_file = {"engine": "justhodl-quant-tools", "as_of": gd[-1], "states": STATE_NAMES, "rule": RULE,
                       "now": reg["now"], "model": reg["model"], "d": dd, "p": pp}
    carry_file = {"engine": "justhodl-quant-tools", "as_of": as_of, "gap": {}, "basket": hist.get("carry_basket") or [],
                  "term": [], "now": (cb or {}).get("now") or []}
    for c in set(U.CARRY_G10 + U.CARRY_EM):
        rc = rates.get(c, {})
        rows = [[m, r4(rc[m] - usd[m], 2)] for m in sorted(rc) if m in usd and m >= "1996-01"]
        if rows:
            carry_file["gap"][c] = rows
    if y10[0] and b3[0]:
        bm = {d[:7]: v for d, v in zip(*b3)}
        tm = {}
        for d, v in zip(*y10):
            if d >= START and d[:7] in bm:
                tm[d[:7]] = r4(v - bm[d[:7]], 2)
        carry_file["term"] = [[m, tm[m]] for m in sorted(tm)]
    if market:
        wd, _ = weekly(market["d"], [0] * len(market["d"]))
        ix = {d: i for i, d in enumerate(market["d"])}
        hist["market"] = {"d": wd}
        for key in ("vrp", "vix", "garch21", "spread", "spread_vs_1y", "turb_pct", "ar", "ar_shift"):
            arr = market.get(key) or []
            if arr:
                hist["market"][key] = [arr[ix[d]] for d in wd]
    return doc, hist, regime_file, carry_file, market, spx_file
