"""Sell rules: indicators, exits and the record of each rule. Pure arithmetic: no input or output, no clock.

A series is (days, closes, volumes): days are ISO dates in order, closes are dividend-adjusted where the source has them,
volumes may be None. Every rule looks only at closes up to the day it decides; a rule that decides at a close sells at
the NEXT close. Between the sale and the end of the twelve months the money earns Treasury bills.

Two kinds of rule:
  * state rules (trend breaks, momentum, relative strength, volatility shock, distribution, stretched price, market
    regime) depend only on the series, so each is a yes/no per day worked out once;
  * path rules (stops from the buy price, trailing stops from the highest close since the buy, profit targets, the time
    stop) depend on the buy, so they are walked trade by trade.
"""
from __future__ import annotations

from array import array
import math

H = 252             # twelve months of sessions: every buy is judged over this window
H_CRYPTO = 365      # coins trade every day
WARM = 260          # sessions of history a series needs before its first buy (200-day average, one year of volatility)
INF = 1 << 30

# Rule catalogue. kind "state": a yes/no per day; kind "path": walked from the buy; kind "stack": first of its parts.
# "month": decided at month-end closes only. Numbers are the textbook settings, fixed before any test (no tuning).
RULES = [
    {"id": "stop8", "kind": "path", "family": "Stop loss", "name": "Cut at 8% below the buy",
     "how": "Sell when the close is 8% or more under the buy price.",
     "src": "William O'Neil's 7-8% rule; Kaminski and Lo (2014), When do stop-loss rules stop losses?"},
    {"id": "stop15", "kind": "path", "family": "Stop loss", "name": "Cut at 15% below the buy",
     "how": "Sell when the close is 15% or more under the buy price.",
     "src": "Common hedge fund single-position loss limit; Lo and Remorov (2017)"},
    {"id": "trail20", "kind": "path", "family": "Trailing stop", "name": "Trailing stop 20% from the high",
     "how": "Sell when the close is 20% under the highest close since the buy.",
     "src": "Clare, Seaton, Smith and Thomas (2013), trend following and stop losses"},
    {"id": "chand3", "kind": "path", "family": "Volatility stop", "name": "Chandelier stop (3 x daily range)",
     "how": "Sell when the close falls below the highest close since the buy less three times the average daily move of the last 22 sessions.",
     "src": "Chuck LeBeau's chandelier exit; volatility-scaled stops used by trend-following funds"},
    {"id": "ma50", "kind": "state", "family": "Trend break", "name": "Two closes under the 50-day average",
     "how": "Sell after two closes in a row under the 50-day average.",
     "src": "Moving-average trend rules, Brock, Lakonishok and LeBaron (1992)"},
    {"id": "ma200", "kind": "state", "family": "Trend break", "name": "Two closes under the 200-day average",
     "how": "Sell after two closes in a row under the 200-day average.",
     "src": "Siegel (1994), Brock, Lakonishok and LeBaron (1992)"},
    {"id": "sma10m", "kind": "state", "month": True, "family": "Trend break", "name": "Month end under the 10-month average",
     "how": "Sell when a month closes under the average of the last ten month-end closes.",
     "src": "Faber (2007), A quantitative approach to tactical asset allocation"},
    {"id": "death", "kind": "state", "family": "Trend break", "name": "Death cross (50-day under 200-day)",
     "how": "Sell when the 50-day average crosses under the 200-day average.",
     "src": "Classic chartist rule; tested widely as a market timing signal"},
    {"id": "tsmom", "kind": "state", "month": True, "family": "Momentum", "name": "12-month return under cash",
     "how": "Sell when, at a month end, the last twelve months returned less than Treasury bills.",
     "src": "Moskowitz, Ooi and Pedersen (2012), time series momentum; Antonacci's absolute momentum"},
    {"id": "rs3m", "kind": "state", "month": True, "family": "Relative strength", "name": "Trails the S&P 500 by 10 points over 3 months",
     "how": "Sell when, at a month end, the last three months trail the S&P 500 by 10 percentage points or more (rotate out of laggards).",
     "src": "Jegadeesh and Titman (1993) momentum; relative-strength rotation used by long-only funds"},
    {"id": "volshock", "kind": "state", "family": "Volatility", "name": "Volatility doubles",
     "how": "Sell when 20-day volatility is twice its average of the last year.",
     "src": "Moreira and Muir (2017), volatility-managed portfolios; Daniel and Moskowitz (2016), momentum crashes"},
    {"id": "dist", "kind": "state", "family": "Distribution", "name": "Distribution days pile up",
     "how": "Sell when five or more of the last 25 sessions closed down 0.2% or more on higher volume than the day before, and the close is under its 21-day average.",
     "src": "William O'Neil's distribution-day count; Wyckoff distribution (selling into strength)"},
    {"id": "ext50", "kind": "state", "family": "Take profit", "name": "Stretched 50% above the 200-day average",
     "how": "Sell when the close is 50% or more above its 200-day average (climax or blow-off).",
     "src": "Climax-top rules (O'Neil, Wyckoff buying climax); mean reversion of extreme extensions"},
    {"id": "tp25", "kind": "path", "family": "Take profit", "name": "Take profit at +25%",
     "how": "Sell when the close is 25% or more above the buy price.",
     "src": "William O'Neil's 20-25% profit rule; price-target exits used by fundamental funds"},
    {"id": "tp25trail", "kind": "path", "family": "Take profit", "name": "After +25%, trail 10% from the high",
     "how": "Once the close is 25% above the buy, sell when it falls 10% from the highest close since the buy.",
     "src": "Scale-out and trailing-profit practice of discretionary funds"},
    {"id": "time3m", "kind": "path", "family": "Time stop", "name": "Not up after 3 months",
     "how": "Sell three months (63 sessions) after the buy if the price is not above the buy price.",
     "src": "Time stops used by hedge funds and CTAs: dead money is cut"},
    {"id": "regime", "kind": "state", "month": True, "family": "Market regime", "name": "S&P 500 under its 10-month average",
     "how": "Sell when, at a month end, the S&P 500 closes under its 10-month average (de-risk everything).",
     "src": "Faber (2007); gross de-risking on market regime used by multi-strategy funds"},
    {"id": "stack_trend", "kind": "stack", "family": "Combined", "name": "Chandelier stop or 10-month trend break",
     "parts": ["chand3", "sma10m"],
     "how": "Sell on the first of: the chandelier stop, or a month end under the 10-month average.",
     "src": "How trend-following funds pair a price stop with a slower trend filter"},
    {"id": "stack_full", "kind": "stack", "family": "Combined", "name": "Institutional stack",
     "parts": ["chand3", "sma10m", "time3m", "rs3m"],
     "how": "Sell on the first of: the chandelier stop, a month end under the 10-month average, not up after 3 months, or trailing the S&P 500 by 10 points over 3 months.",
     "src": "A combination of price, trend, time and relative-strength exits as hedge funds run them"},
]
RULE_IDS = [r["id"] for r in RULES]
BY_ID = {r["id"]: r for r in RULES}
STATE_IDS = [r["id"] for r in RULES if r["kind"] == "state"]
PATH_IDS = [r["id"] for r in RULES if r["kind"] == "path"]


# ------------------------------------------------------------------------------------------------- indicators
def rolling_mean(x, w):
    n = len(x)
    out = [None] * n
    s = 0.0
    for k in range(n):
        s += x[k]
        if k >= w:
            s -= x[k - w]
        if k >= w - 1:
            out[k] = s / w
    return out


def month_ends(days):
    """Indexes of the last session of each month (the newest month counts only once it is over: not the last row)."""
    return [k for k in range(len(days) - 1) if days[k][:7] != days[k + 1][:7]]


def indicators(days, c, v, spx=None):
    """Everything the state rules and the path rules need, worked out once for a series.

    spx: the S&P 500's close on each of this series' days (None where it has none), for relative strength."""
    n = len(c)
    ma21, ma50, ma200 = rolling_mean(c, 21), rolling_mean(c, 50), rolling_mean(c, 200)
    move = [0.0] + [abs(c[k] - c[k - 1]) for k in range(1, n)]
    atr = rolling_mean(move, 22)
    lr = [0.0] + [math.log(c[k] / c[k - 1]) if c[k] > 0 and c[k - 1] > 0 else 0.0 for k in range(1, n)]
    vol20 = [None] * n
    s = s2 = 0.0
    for k in range(n):
        s += lr[k]
        s2 += lr[k] * lr[k]
        if k >= 20:
            s -= lr[k - 20]
            s2 -= lr[k - 20] * lr[k - 20]
        if k >= 20:
            m = s / 20
            vol20[k] = math.sqrt(max(0.0, s2 / 20 - m * m))
    vbase = [None] * n
    acc, cnt, q = 0.0, 0, []
    for k in range(n):
        if vol20[k] is not None:
            q.append(vol20[k])
            acc += vol20[k]
            if len(q) > 252:
                acc -= q[-253]
            cnt = min(len(q), 252)
            if cnt >= 126:
                vbase[k] = acc / cnt
    dist = [0] * n
    if v is not None:
        flag = [0] * n
        for k in range(1, n):
            if c[k] <= c[k - 1] * 0.998 and v[k] and v[k - 1] and v[k] > v[k - 1]:
                flag[k] = 1
        run = 0
        for k in range(n):
            run += flag[k]
            if k >= 25:
                run -= flag[k - 25]
            dist[k] = run
    me = month_ends(days)
    return {"n": n, "ma21": ma21, "ma50": ma50, "ma200": ma200, "atr": atr, "vol20": vol20, "vbase": vbase,
            "dist": dist, "me": me, "has_vol": v is not None, "spx": spx}


def month_state(days, c, ind, cash_ret, spx_regime):
    """Per-month-end yes/no for the month rules, laid on days (True from that month end until the next one).

    cash_ret(d0, d1): Treasury bill growth between two dates, minus one. spx_regime: {YYYY-MM: True when the S&P 500
    closed that month under its 10-month average}."""
    n, me = ind["n"], ind["me"]
    sma10m, tsmom, rs3m, regime = [False] * n, [False] * n, [False] * n, [False] * n
    spx = ind["spx"]
    for j, k in enumerate(me):
        if j >= 9:
            avg = sum(c[me[i]] for i in range(j - 9, j + 1)) / 10.0
            sma10m[k] = c[k] < avg
        if j >= 12:
            k0 = me[j - 12]
            tsmom[k] = c[k] / c[k0] - 1 < cash_ret(days[k0], days[k])
        if spx is not None and j >= 3:
            k0 = me[j - 3]
            if spx[k] and spx[k0]:
                rs3m[k] = (c[k] / c[k0] - 1) - (spx[k] / spx[k0] - 1) <= -0.10
        regime[k] = bool(spx_regime.get(days[k][:7]))
    return {"sma10m": sma10m, "tsmom": tsmom, "rs3m": rs3m, "regime": regime}


def state_flags(c, ind, ms):
    """Day-by-day yes/no for every state rule (month rules are only true on their month-end days)."""
    n = ind["n"]
    ma50, ma200, ma21 = ind["ma50"], ind["ma200"], ind["ma21"]
    out = {i: [False] * n for i in STATE_IDS}
    for k in range(1, n):
        a50, b50, a200, b200 = ma50[k], ma50[k - 1], ma200[k], ma200[k - 1]
        if a50 is not None and b50 is not None:
            out["ma50"][k] = c[k] < a50 and c[k - 1] < b50
        if a200 is not None and b200 is not None:
            out["ma200"][k] = c[k] < a200 and c[k - 1] < b200
            if a50 is not None and b50 is not None:
                out["death"][k] = a50 < a200 and b50 >= b200
            out["ext50"][k] = c[k] >= 1.5 * a200
        vb, vv = ind["vbase"][k], ind["vol20"][k]
        if vb and vv is not None:
            out["volshock"][k] = vv >= 2.0 * vb
        if ind["has_vol"] and ma21[k] is not None:
            out["dist"][k] = ind["dist"][k] >= 5 and c[k] < ma21[k]
    for key in ("sma10m", "tsmom", "rs3m", "regime"):
        out[key] = ms[key]
    return out


def next_true(flags):
    """nxt[k] = first index j >= k where flags[j] is true (INF if none)."""
    n = len(flags)
    nxt = array("i", [INF]) * (n + 1)
    for k in range(n - 1, -1, -1):
        nxt[k] = k if flags[k] else nxt[k + 1]
    return nxt


# ------------------------------------------------------------------------------------------------- one trade
def walk(c, e, end, atr):
    """Walk one buy from index e (bought at that close) to end (the last close of the window, inclusive).

    Returns ({rule id: decision index or None} for the path rules, worst) where worst[k - e] is the worst drawdown from
    the high since the buy up to index k. A decision at index k sells at k + 1."""
    p0 = c[e]
    peak = p0
    cur = 0.0
    worst = [0.0]
    lo8, lo15, hi25 = p0 * 0.92, p0 * 0.85, p0 * 1.25
    out = {"stop8": None, "stop15": None, "trail20": None, "chand3": None, "tp25": None, "tp25trail": None,
           "time3m": None}
    armed = False
    t3 = e + 63
    for k in range(e + 1, end + 1):
        x = c[k]
        if x > peak:
            peak = x
        dd = x / peak - 1.0
        if dd < cur:
            cur = dd
        worst.append(cur)
        if out["stop8"] is None and x <= lo8:
            out["stop8"] = k
        if out["stop15"] is None and x <= lo15:
            out["stop15"] = k
        if out["trail20"] is None and x <= peak * 0.80:
            out["trail20"] = k
        a = atr[k]
        if out["chand3"] is None and a is not None and x <= peak - 3.0 * a:
            out["chand3"] = k
        if x >= hi25:
            if out["tp25"] is None:
                out["tp25"] = k
            armed = True
        if out["tp25trail"] is None and armed and x <= peak * 0.90:
            out["tp25trail"] = k
        if k == t3 and x <= p0:
            out["time3m"] = k
    return out, worst


def trade(days, c, e, end, atr, nxt, cash_ret):
    """Results of every rule for one buy: {rule id: (result over the window, sessions held, worst drawdown held, sold)}.

    end: the window's last index (twelve months on, or the series' last close when it stopped trading: every rule and
    the holder leave there)."""
    dec, worst = walk(c, e, end, atr)
    hold = c[end] / c[e] - 1.0
    res = {"_hold": (hold, end - e, worst[-1], False)}
    for rid in STATE_IDS:
        f = nxt[rid]
        j = f[e + 1] if e + 1 < len(f) else INF
        dec[rid] = j if j <= end else None
    for r in RULES:
        if r["kind"] == "stack":
            hits = [dec[p] for p in r["parts"] if dec.get(p) is not None]
            dec[r["id"]] = min(hits) if hits else None
    for rid in RULE_IDS:
        d = dec.get(rid)
        if d is None or d + 1 > end:
            res[rid] = res["_hold"]
            continue
        x = d + 1                          # decided at close d, sold at the next close
        grow = (c[x] / c[e]) * (1.0 + cash_ret(days[x], days[end])) - 1.0
        res[rid] = (grow, x - e, worst[d - e], True)
    return res


# ------------------------------------------------------------------------------------------------- the record
def cvar(sorted_xs, q=0.05):
    if not sorted_xs:
        return None
    m = max(1, int(len(sorted_xs) * q))
    return sum(sorted_xs[:m]) / m


def stats(out, hold, held, pain, hpain, sold, idx):
    """Summary of one rule over the trades in idx against holding the full twelve months."""
    if not idx:
        return None
    o = sorted(out[i] for i in idx)
    h = sorted(hold[i] for i in idx)
    n = len(idx)
    mo, mh = sum(o) / n, sum(h) / n

    def sd(xs, m):
        return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1)) if len(xs) > 1 else 0.0
    co, ch = cvar(o), cvar(h)
    los = [i for i in idx if hold[i] < -0.20]
    win = [i for i in idx if hold[i] > 0.30]
    return {
        "n": n,
        "mean": round(mo, 5), "mean_hold": round(mh, 5),
        "median": round(o[n // 2], 5), "median_hold": round(h[n // 2], 5),
        "sd": round(sd(o, mo), 5), "sd_hold": round(sd(h, mh), 5),
        "cvar5": round(co, 5), "cvar5_hold": round(ch, 5),
        "win": round(sum(1 for x in o if x > 0) / n, 4), "win_hold": round(sum(1 for x in h if x > 0) / n, 4),
        "days": round(sum(held[i] for i in idx) / n, 1),
        "pain": round(sum(pain[i] for i in idx) / n, 5), "pain_hold": round(sum(hpain[i] for i in idx) / n, 5),
        "losers": len(los), "saved": round(sum(out[i] - hold[i] for i in los) / len(los), 5) if los else None,
        "winners": len(win), "given_up": round(sum(out[i] - hold[i] for i in win) / len(win), 5) if win else None,
        "rr": ratio(mo, co), "rr_hold": ratio(mh, ch),
        "sold": round(sum(1 for i in idx if sold[i]) / n, 4),
    }


def ratio(m, cv):
    """Reward for the risk: average twelve-month result over the average of the worst 5% (as a loss)."""
    if cv is None:
        return None
    if cv >= 0:
        return None
    return round(m / -cv, 4)


def verdict(halves, full):
    """works / mixed / hurts from the reward-for-risk against holding, in both halves of the history.

    works: better reward for the risk than holding in both halves, a smaller worst 5% overall, and an average result
    no more than 1.5 points a year under holding. hurts: worse reward for the risk in both halves. Else mixed."""
    if not full or any(h is None for h in halves):
        return "untested"

    def better(s):
        if s["rr"] is None or s["rr_hold"] is None:
            return s["mean"] >= s["mean_hold"] and s["cvar5"] >= s["cvar5_hold"]
        return s["rr"] > s["rr_hold"]
    b = [better(h) for h in halves]
    if all(b) and full["cvar5"] > full["cvar5_hold"] and full["mean"] - full["mean_hold"] >= -0.015:
        return "works"
    if not any(b):
        return "hurts"
    return "mixed"
