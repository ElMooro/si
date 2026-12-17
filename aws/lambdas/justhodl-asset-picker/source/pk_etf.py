"""pk_etf - the fund scorecard: cost, size, trading, money in and out, return for the risk, trend, tracking
against the category's largest fund, overlap with the S&P 500, and an estimate of the next 12 months.

Pure functions. Inputs:
  funds     rows of data/etf-universe/funds.json as dicts (t, name, issuer, cls, cat, focus, lev, aum, fee,
            w20, w60, p20, n_hold, inception, current)
  series    {t: [(month_end, close with dividends in)]}
  holdings  {t: {ticker: weight_pct}} where known
The estimate uses pk_assets' same-regime, same-trend history of the fund itself (only funds with enough
history); the record of the fund ranking is tested on funds alive today, so it flatters (said on the page).
"""
from __future__ import annotations

import math
import re

import pk_assets as A

MIN_AUM = 1e9
SKIP = re.compile(r"\b(short|inverse|bear|ultra|2x|3x|-1x|-2x|-3x|volatility|vix)\b", re.I)


def eligible(f, today):
    if not f.get("current") or f.get("lev") in (True, "True") or (f.get("aum") or 0) < MIN_AUM:
        return False
    if SKIP.search(f.get("name") or ""):
        return False
    inc = f.get("inception") or "9999"
    return inc <= "%04d%s" % (int(today[:4]) - 3, today[4:])


def overlap(hold, sp500):
    """Share of the fund's holdings (by weight) in today's S&P 500 members, or None without holdings."""
    if not hold:
        return None
    tot = sum(w for w in hold.values() if w and w > 0)
    if tot <= 0:
        return None
    return sum(w for t, w in hold.items() if w and w > 0 and t in sp500) / tot


def tracking(a, b, months=36):
    """Yearly tracking error between two monthly series over the last `months` they share."""
    ra, rb = A.returns(a), A.returns(b)
    common = sorted(set(ra) & set(rb))[-months:]
    if len(common) < 24:
        return None
    d = [ra[k] - rb[k] for k in common]
    m = sum(d) / len(d)
    return math.sqrt(sum((x - m) ** 2 for x in d) / (len(d) - 1) * 12)


def stats(m, cash, last_me):
    """3-year return, volatility, Sharpe, worst drawdown and 1-year change from month-end values."""
    v = dict(m)
    if last_me not in v:
        return None
    r = A.returns(m)
    xs = [(d, r[d]) for d in sorted(r) if A.shift(last_me, -36) < d <= last_me]
    if len(xs) < 30:
        return None
    ex = [x - (cash.get(d) or 0) for d, x in xs]
    mu = sum(ex) / len(ex)
    sd = math.sqrt(sum((e - mu) ** 2 for e in ex) / (len(ex) - 1))
    g, peak, mdd = 1.0, 1.0, 0.0
    for _, x in xs:
        g *= 1 + x
        peak = max(peak, g)
        mdd = min(mdd, g / peak - 1)
    y1 = v.get(A.shift(last_me, -12))
    return {"ret3y": round(g ** (12 / len(xs)) - 1, 4), "vol": round(sd * math.sqrt(12), 4),
            "sharpe3y": round(mu / sd * math.sqrt(12), 3) if sd else None, "mdd3y": round(mdd, 4),
            "ret1y": round(v[last_me] / y1 - 1, 4) if y1 else None}


def scorecard(funds, series, holdings, sp500, regimes, cash, cash_now, last_me, today):
    rows = []
    groups = {}
    for f in funds:
        if not eligible(f, today) or f["t"] not in series:
            continue
        groups.setdefault((f.get("cls"), f.get("cat"), f.get("focus")), []).append(f)
    leader = {k: max(v, key=lambda f: f.get("aum") or 0)["t"] for k, v in groups.items()}
    for key, members in groups.items():
        for f in members:
            m = series[f["t"]]
            st = stats(m, cash, last_me)
            if not st:
                continue
            a = A.Asset(f["t"], f.get("name"), f.get("cls"), m, "total return")
            a.prepare(regimes, cash)
            sc = A.score(a, regimes, cash, last_me) if last_me in regimes else None
            lead = leader[key]
            te = None if lead == f["t"] else tracking(m, series[lead])
            ov = overlap(holdings.get(f["t"]), sp500)
            exp = None if sc is None else sc["exp"] + cash_now
            rows.append({
                "sym": f["t"], "name": f.get("name"), "issuer": f.get("issuer"), "class": f.get("cls"), "cat": f.get("cat"),
                "focus": f.get("focus"), "aum": f.get("aum"), "fee": f.get("fee"), "n_hold": f.get("n_hold"),
                "flow_20d": f.get("w20"), "flow_60d": f.get("w60"), "flow_20d_pct": f.get("p20"),
                "leader": lead, "tracking_vs_leader": None if te is None else round(te, 4),
                "sp500_overlap": None if ov is None else round(ov, 4), "trend_up": a.trend(last_me) is not None and a.trend(last_me) > 0,
                "exp_12m": None if exp is None else round(exp, 4), "win": None if not sc or sc.get("win") is None else round(sc["win"], 3),
                "same_months": sc["same_n"] if sc else None,
                "ret_risk": None if not sc else round(sc["score"], 4), "score": None if not sc else round(sc["score"], 4),
                **st})
    # cost-aware order: the estimate per unit of risk, less the fee per unit of risk
    for r in rows:
        if r["ret_risk"] is not None and r.get("vol"):
            r["ret_risk"] = round(r["ret_risk"] - (r.get("fee") or 0) / 100.0 / r["vol"], 4)
            r["score"] = r["ret_risk"]
    spy = [r for r in rows if r["sym"] == "SPY"]
    rest = sorted([r for r in rows if r["sym"] != "SPY"], key=lambda r: -(r["ret_risk"] if r["ret_risk"] is not None else -9))
    return spy + rest


def backtest(series, regimes, cash, top_n=10, start="2006-12-31"):
    """Funds alive today ranked by the same estimate each month; top_n held a month vs all of them equally."""
    assets = []
    for t, m in series.items():
        a = A.Asset(t, t, "Fund", m, "total return")
        a.prepare(regimes, cash)
        assets.append(a)
    rows, _ = A.backtest(assets, regimes, cash, start=start, method="state", top_n=top_n)
    return rows
