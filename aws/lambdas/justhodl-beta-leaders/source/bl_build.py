"""Pure logic of justhodl-beta-leaders: high-beta stocks running while the leaders go sideways.

No network, no AWS, no clock: every function takes daily closes and returns plain data.

Method (chosen on 1996-2010 data only, then checked on 2011-2026; see RULE):
  * Leaders = the S&P 500 (cap weighted, so its biggest companies drive it).
  * High beta = until 2012-05-31 an equal-weight basket of the third of BASKET with the highest 1-year beta to the
    S&P 500 (ranked at each month end, held the next month); from 2012-06-01 the real Invesco S&P 500 High Beta fund
    (SPHB), which began in May 2011. The replica tracks SPHB closely where both exist (daily correlation about 0.9).
  * Beta run = high beta's 21-day return minus the S&P 500's 21-day return, in percentage points.
  * Run percentile = where today's run sits among every run since the start, up to and including today (no look-ahead).
  * Signal = run percentile >= 80 while the S&P 500 is within 3% of where it was 21 trading days ago (sideways),
    after 21 trading days with no qualifying day. Strong = percentile >= 90.
"""
from __future__ import annotations

import bisect
import math

VERSION = "1.0.0"
BASKET = ["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "AVGO", "TSLA", "BRK-B", "JPM", "LLY", "V", "XOM", "WMT",
          "UNH", "MA", "PG", "JNJ", "HD", "COST", "ORCL", "NFLX", "CRM", "AMD", "ADBE", "CSCO", "INTC", "QCOM", "TXN",
          "MU", "IBM", "KO", "PEP", "MRK", "PFE", "ABT", "AMGN", "GE", "CAT", "BA", "C", "BAC", "WFC", "GS", "AIG",
          "CVX", "DIS", "MCD", "NKE", "SBUX", "HPQ", "DELL", "EBAY", "BKNG", "ISRG", "AMAT", "LRCX", "KLAC", "GILD",
          "CMCSA", "T", "VZ"]
LEADER = "^GSPC"
FUND = "SPHB"
SPLICE = "2012-05-31"          # replica through this day, SPHB returns after it
RULE = {"window": 21, "pct": 80, "strong": 90, "sideways": 3.0, "gap": 21, "beta_days": 252, "beta_min_obs": 200,
        "top_share": 1 / 3, "min_names": 6, "min_history": 504, "train_end": "2010-12-31", "test_start": "2011-01-01"}
HORIZONS = [5, 21, 63, 126]
CLIP = (-0.6, 1.5)


# ------------------------------------------------------------------------------------------------ basics
def clean(rows):
    """[(date, close)] -> sorted, one row per date, positive closes only."""
    out = {}
    for d, c in rows or []:
        try:
            c = float(c)
        except (TypeError, ValueError):
            continue
        if c > 0 and math.isfinite(c):
            out[str(d)[:10]] = c
    return sorted(out.items())


def align(rows, cal):
    """Closes on the leader's calendar (None where the symbol has no bar that day; off-calendar bars dropped)."""
    m = dict(rows)
    return [m.get(d) for d in cal]


def rets(px):
    out = [None]
    for a, b in zip(px, px[1:]):
        if a and b:
            r = b / a - 1
            out.append(min(max(r, CLIP[0]), CLIP[1]))
        else:
            out.append(None)
    return out


def month_ends(cal):
    out = []
    for i, d in enumerate(cal):
        if i + 1 == len(cal) or cal[i + 1][:7] != d[:7]:
            out.append(i)
    return out


def beta(y, x, min_obs):
    pairs = [(a, b) for a, b in zip(y, x) if a is not None and b is not None]
    if len(pairs) < min_obs:
        return None
    n = len(pairs)
    my = sum(a for a, _ in pairs) / n
    mx = sum(b for _, b in pairs) / n
    cov = sum((a - my) * (b - mx) for a, b in pairs) / (n - 1)
    var = sum((b - mx) ** 2 for _, b in pairs) / (n - 1)
    return cov / var if var > 0 else None


def betas_at(i, R, rm, rule=RULE):
    """1-year beta of every basket stock to the S&P 500 as of calendar index i (inclusive)."""
    w = rule["beta_days"]
    if i < w:
        return {}
    x = rm[i - w + 1:i + 1]
    out = {}
    for s, r in R.items():
        b = beta(r[i - w + 1:i + 1], x, rule["beta_min_obs"])
        if b is not None:
            out[s] = b
    return out


def top_names(bmap, rule=RULE):
    ranked = sorted(bmap.items(), key=lambda kv: (-kv[1], kv[0]))
    n = max(rule["min_names"], int(round(len(ranked) * rule["top_share"])))
    return [s for s, _ in ranked[:n]] if len(ranked) >= rule["min_names"] else []


def replica_returns(cal, R, rm, last_day, rule=RULE):
    """Daily returns of the high-beta replica (None before the first month end with enough history).
    Names picked at a month end are held from the next day to the next month end. Only month ends up to last_day."""
    n = len(cal)
    out = [None] * n
    me = [i for i in month_ends(cal) if cal[i] <= last_day]
    for k, i in enumerate(me):
        names = top_names(betas_at(i, R, rm, rule), rule)
        if not names:
            continue
        i1 = me[k + 1] if k + 1 < len(me) else min(n - 1, _idx_after(cal, last_day))
        for j in range(i + 1, i1 + 1):
            out[j] = sum((R[s][j] or 0.0) for s in names) / len(names)
    return out


def _idx_after(cal, day):
    k = bisect.bisect_right(cal, day)
    return k if k < len(cal) else len(cal) - 1


def high_beta_index(cal, replica, fund_px, splice=SPLICE):
    """Level of the spliced high-beta index: replica returns through `splice`, the fund's returns after.
    None before the replica starts."""
    fr = rets(fund_px)
    lvl, out = None, []
    for i, d in enumerate(cal):
        r = replica[i] if d <= splice else fr[i]
        if lvl is None:
            if d <= splice and replica[i] is not None:
                lvl = 100.0 * (1 + r)
            out.append(lvl)
            continue
        lvl = lvl * (1 + (r or 0.0))
        out.append(lvl)
    return out


def change(px, i, n):
    if i - n < 0 or px[i] is None or px[i - n] is None or not px[i - n]:
        return None
    return px[i] / px[i - n] - 1


def expanding_pct(vals, min_history):
    """Percent (0-100) of all values to date, today included, at or below today's. None until min_history values."""
    hist, out = [], []
    for v in vals:
        if v is None:
            out.append(None)
            continue
        bisect.insort(hist, v)
        out.append(100.0 * bisect.bisect_right(hist, v) / len(hist) if len(hist) >= min_history else None)
    return out


def signals(pct, sideways, gap):
    """Indexes of fresh signals: qualifying day after `gap` days with no qualifying day."""
    out, last = [], -10 ** 9
    for i, (p, s) in enumerate(zip(pct, sideways)):
        ok = p is not None and s and p >= RULE["pct"]
        if ok and i - last > gap:
            out.append(i)
        if ok:
            last = i
    return out


# ------------------------------------------------------------------------------------------------ record
def forward(spx, i, h):
    j = i + h
    if j >= len(spx) or spx[i] is None or spx[j] is None:
        return None
    return spx[j] / spx[i] - 1


def worst_dip(spx, i, h=63):
    if i + h >= len(spx) or spx[i] is None:
        return None
    lo = min(v for v in spx[i + 1:i + h + 1] if v is not None)
    return min(0.0, lo / spx[i] - 1)


def stats(idx, spx, hb):
    """Average forward S&P 500 move, share up, high-beta minus S&P, worst 63-day dip, for a set of day indexes."""
    out = {"n": len(idx)}
    for h in HORIZONS:
        f = [x for x in (forward(spx, i, h) for i in idx) if x is not None]
        g = [a - b for a, b in ((forward(hb, i, h), forward(spx, i, h)) for i in idx) if a is not None and b is not None]
        out["h%d" % h] = {
            "n": len(f),
            "avg": round(100 * sum(f) / len(f), 2) if f else None,
            "median": round(100 * sorted(f)[len(f) // 2], 2) if f else None,
            "up": round(100 * sum(1 for x in f if x > 0) / len(f), 1) if f else None,
            "hb_vs_spx": round(100 * sum(g) / len(g), 2) if g else None,
        }
    d = [x for x in (worst_dip(spx, i) for i in idx) if x is not None]
    out["dip63"] = round(100 * sum(d) / len(d), 2) if d else None
    return out


def record(cal, spx, hb, pct, sig, rule=RULE):
    first = next((i for i, p in enumerate(pct) if p is not None), len(cal))
    periods = {
        "train": (rule.get("train_start", "1996-01-01"), rule["train_end"]),
        "test": (rule["test_start"], "9999-12-31"),
        "all": (rule.get("train_start", "1996-01-01"), "9999-12-31"),
    }
    out = {}
    for name, (a, b) in periods.items():
        days = [i for i in range(first, len(cal)) if a <= cal[i] <= b]
        s = [i for i in sig if a <= cal[i] <= b]
        strong = [i for i in s if pct[i] >= rule["strong"]]
        out[name] = {"from": a, "to": min(b, cal[-1]), "signal": stats(s, spx, hb), "strong": stats(strong, spx, hb),
                     "every_day": stats(days, spx, hb)}
    return out


def verdict(rec):
    """Plain words on whether the edge held out of sample at 3 months."""
    t = rec["test"]
    s, b = t["signal"]["h63"], t["every_day"]["h63"]
    if not s["n"] or s["avg"] is None:
        return "Too few signals after 2010 to judge."
    better = s["avg"] > b["avg"] and s["up"] >= b["up"]
    shallower = (t["signal"]["dip63"] or 0) > (t["every_day"]["dip63"] or 0)
    if better and shallower:
        return "Held up after 2010: better 3-month odds and shallower dips than an ordinary day."
    if better:
        return "Held up after 2010 on 3-month returns, but dips were not shallower."
    return "Did not beat an ordinary day after 2010 at 3 months."


def compact(rec):
    """The chart tooltip's short record: 3-month S&P 500 move after signals against any day, per period."""
    out = {}
    for name in ("train", "test", "all"):
        p = rec.get(name) or {}
        sg, ev = p.get("signal") or {}, p.get("every_day") or {}
        a, b = sg.get("h63") or {}, ev.get("h63") or {}
        out[name] = {"from": p.get("from"), "to": p.get("to"), "n": sg.get("n", 0),
                     "sig63": a.get("avg"), "up63": a.get("up"), "base63": b.get("avg"), "baseup63": b.get("up"),
                     "dip": sg.get("dip63"), "basedip": ev.get("dip63")}
    return out


# ------------------------------------------------------------------------------------------------ build
def build(closes, as_of=None, rule=RULE):
    """closes: {symbol: [(date, close)]} with LEADER, FUND and BASKET names. Returns (doc, series)."""
    spx_rows = clean(closes.get(LEADER))
    if len(spx_rows) < 2000:
        raise ValueError("S&P 500 history too short: %d bars" % len(spx_rows))
    cal = [d for d, _ in spx_rows if d >= "1990-01-01"]
    spx = align(spx_rows, cal)
    rm = rets(spx)
    R = {}
    have = []
    for s in BASKET:
        rows = clean(closes.get(s))
        if len(rows) < 300:
            continue
        R[s] = rets(align(rows, cal))
        have.append(s)
    fund = align(clean(closes.get(FUND)), cal)
    fund_n = sum(1 for v in fund if v)
    if fund_n < 500:
        raise ValueError("%s history too short: %d bars" % (FUND, fund_n))
    replica = replica_returns(cal, R, rm, SPLICE, rule)
    hb = high_beta_index(cal, replica, fund, SPLICE)
    n = rule["window"]
    hb21 = [change(hb, i, n) for i in range(len(cal))]
    sp21 = [change(spx, i, n) for i in range(len(cal))]
    run = [None if a is None or b is None else a - b for a, b in zip(hb21, sp21)]
    pct = expanding_pct(run, rule["min_history"])
    side = [b is not None and abs(b) * 100 <= rule["sideways"] for b in sp21]
    sig = signals(pct, side, rule["gap"])
    rec = record(cal, spx, hb, pct, sig, rule)

    i = len(cal) - 1
    today_b = betas_at(i, R, rm, rule)
    top_now = [{"s": s, "beta": round(today_b[s], 2)} for s in top_names(today_b, rule)]
    last_sig = sig[-1] if sig else None
    state = ("strong" if pct[i] is not None and pct[i] >= rule["strong"] else "running") if (pct[i] or 0) >= rule["pct"] else "quiet"
    lead = "sideways" if side[i] else ("rising" if (sp21[i] or 0) > 0 else "falling")
    if side[i] and (pct[i] or 0) >= rule["pct"]:
        word = "SIGNAL" if last_sig == i else "ON"
    else:
        word = "OFF"
    reading = {
        "date": cal[i], "run_pts": _r(run[i], 100), "pct": _r(pct[i], 1, 1), "hb21": _r(hb21[i], 100),
        "spx21": _r(sp21[i], 100), "leaders": lead, "beta_state": state, "signal": word,
        "fresh_signal": last_sig == i,
        "days_since_signal": (i - last_sig) if last_sig is not None else None,
        "last_signal": cal[last_sig] if last_sig is not None else None,
        "text": plain(state, lead, word, pct[i], sp21[i], run[i]),
    }
    events = []
    for k in sig:
        e = {"d": cal[k], "pct": _r(pct[k], 1, 1), "run": _r(run[k], 100), "spx21": _r(sp21[k], 100),
             "strong": pct[k] >= rule["strong"]}
        for h in HORIZONS:
            e["f%d" % h] = _r(forward(spx, k, h), 100)
        e["dip63"] = _r(worst_dip(spx, k), 100)
        e["sample"] = "train" if cal[k] <= rule["train_end"] else "test"
        events.append(e)
    start = next((k for k, p in enumerate(pct) if p is not None), i)
    series = {"d": cal[start:], "pct": [_r(p, 1, 1) for p in pct[start:]], "run": [_r(x, 100) for x in run[start:]],
              "spx21": [_r(x, 100) for x in sp21[start:]], "side": [1 if s else 0 for s in side[start:]]}
    doc = {
        "engine": "justhodl-beta-leaders", "build_version": VERSION, "as_of": as_of or cal[i],
        "title": "High beta running while leaders go sideways",
        "reading": reading, "rule": dict(rule), "splice": SPLICE, "leader": "S&P 500", "fund": FUND,
        "basket": have, "basket_missing": [s for s in BASKET if s not in have], "high_beta_now": top_now,
        "record": rec, "verdict": verdict(rec), "events": events,
        "method": METHOD,
    }
    return doc, series


def plain(state, lead, word, p, sp, run):
    if p is None:
        return "Not enough history yet."
    a = "High-beta stocks are %s the S&P 500 by %+.1f points over 21 days (%s percentile of history)" % (
        "beating" if (run or 0) >= 0 else "lagging", 100 * (run or 0), ordinal(round(p)))
    b = "while the S&P 500 is %s (%+.1f%% in 21 days)" % (lead, 100 * (sp or 0))
    if word == "SIGNAL":
        c = "New signal today."
    elif word == "ON":
        c = "Signal conditions hold."
    elif lead != "sideways":
        c = "No signal: the leaders are not moving sideways."
    else:
        c = "No signal: the high-beta run is not strong enough (needs the 80th percentile)."
    return "%s %s. %s" % (a, b, c)


def ordinal(n):
    n = int(n)
    suf = "th" if 10 <= n % 100 <= 20 else {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th")
    return "%d%s" % (n, suf)


def _r(x, mult=1.0, nd=2):
    return None if x is None else round(x * mult, nd)


METHOD = [
    "Leaders: the S&P 500. It is weighted by company size, so its largest companies set its direction.",
    "High beta: before June 2012 an equal-weight basket of the third of 62 large US stocks with the highest 1-year beta to "
    "the S&P 500, re-ranked every month end; from June 2012 the Invesco S&P 500 High Beta fund (SPHB).",
    "Beta run: high beta's 21-day return minus the S&P 500's, in points, ranked against every reading since 1993 up to "
    "that day (no look-ahead).",
    "Signal: the run is in the top 20% of its history while the S&P 500 is within 3% of where it was 21 trading days "
    "ago, after 21 days without one. Strong: top 10%.",
    "The rule was picked on 1996-2010 only and checked on 2011 to today. The basket uses today's large companies, so "
    "its early years carry some survivor bias.",
]
