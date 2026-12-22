"""of_build - the opportunity finder's arithmetic. Pure: no network, no AWS, no clock.

Every method is judged by the same trade, so their odds can be compared:
  bought at the close on a month-end, held up to H trading days (63, about three months);
  stop = entry x (1 - STOP_K x three-month volatility), target = entry + 2 x (entry - stop);
  result in R (the stop distance): +2 when the target is touched first, -1 when the stop is touched first,
  otherwise the move to the last day in R, clipped to [-1, +2].
Ranks are taken only against an asset's own earlier month-ends (never later data). A neighbour or a training row is
used only once its own outcome window had closed. Thresholds are picked on 1996-2010 and checked on 2011 on.
"""
import heapq
import math
import operator
import time

H = 63                       # trading days held
STOP_K = 0.75                # stop distance in three-month standard deviations
REWARD = 2.0                 # target distance in stops
CASH_VOL = 0.01 / (STOP_K * math.sqrt(H / 252.0))   # ~2.7% a year: below it the 1% stop floor binds every month,
#                              so cash and very short bonds would score as sure wins; they are listed, not scored
SPLIT = "2011-01-01"         # tuned before, checked from here on
START = "1996-01-01"
RANK_WIN = 60                # month-ends in an own-history rank
RANK_MIN = 24
T_MIN = 2.0                  # a method counts as proven only when its 2011-on edge is two error bars from zero
KNN = 20
KNN_MIN = 40
ANALOG_FEATS = ("m1", "m3", "m6", "m12", "stretch", "dd", "volr")
ML_FEATS = ("m1", "m3", "m6", "m12", "stretch", "dd", "volr", "rsi", "stretch_rk", "dd_rk", "vol_rk", "mom_rk",
            "ivrv", "iv_rk", "cot_rk", "mood_rk", "carry_rk", "val_rk")
SPX = "^GSPC"


# ------------------------------------------------------------------------------------------------ small helpers
def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def pct_rank(v, hist):
    """share of hist strictly below v plus half the ties, in 0..100; None when hist is too short."""
    if v is None:
        return None
    h = [x for x in hist if x is not None]
    if len(h) < RANK_MIN:
        return None
    lo = sum(1 for x in h if x < v)
    eq = sum(1 for x in h if x == v)
    return round(100.0 * (lo + 0.5 * eq) / len(h), 1)


def clean(rows):
    """[(iso, float>0)] sorted, one per day."""
    out = {}
    for r in rows or []:
        try:
            d, c = str(r[0])[:10], float(r[1])
        except (TypeError, ValueError, IndexError):
            continue
        if c > 0 and math.isfinite(c):
            out[d] = c
    return sorted(out.items())


def month_end_index(dates):
    """indexes of the last trading day of each month."""
    out = []
    for i, d in enumerate(dates):
        if i + 1 == len(dates) or dates[i + 1][:7] != d[:7]:
            out.append(i)
    return out


def last_on_or_before(pts, d):
    """value of the newest point dated on or before d (pts sorted [(iso, v)]); None if none."""
    lo, hi = 0, len(pts)
    while lo < hi:
        mid = (lo + hi) // 2
        if pts[mid][0] <= d:
            lo = mid + 1
        else:
            hi = mid
    return pts[lo - 1][1] if lo else None


# ------------------------------------------------------------------------------------------------ daily features
def daily_stats(closes):
    """rolling arrays over one asset's closes: daily log returns' standard deviation over 21/63/252 days, 200-day
    average, 252-day high, RSI(14). Index i uses closes up to and including day i."""
    n = len(closes)
    lr = [0.0] + [math.log(closes[i] / closes[i - 1]) for i in range(1, n)]
    c1 = [0.0] * (n + 1)
    c2 = [0.0] * (n + 1)
    cp = [0.0] * (n + 1)
    for i in range(n):
        c1[i + 1] = c1[i] + lr[i]
        c2[i + 1] = c2[i] + lr[i] * lr[i]
        cp[i + 1] = cp[i] + closes[i]

    def sd(i, w):
        if i < w:
            return None
        s1, s2 = c1[i + 1] - c1[i + 1 - w], c2[i + 1] - c2[i + 1 - w]
        v = (s2 - s1 * s1 / w) / (w - 1)
        return math.sqrt(v) if v > 0 else None

    sma200 = [None] * n
    for i in range(199, n):
        sma200[i] = (cp[i + 1] - cp[i - 199]) / 200.0
    hi252 = [None] * n
    from collections import deque
    dq = deque()
    for i in range(n):
        while dq and closes[dq[-1]] <= closes[i]:
            dq.pop()
        dq.append(i)
        while dq[0] <= i - 252:
            dq.popleft()
        hi252[i] = closes[dq[0]]
    rsi = [None] * n
    g = l = 0.0
    for i in range(1, n):
        ch = closes[i] - closes[i - 1]
        up, dn = max(ch, 0.0), max(-ch, 0.0)
        if i <= 14:
            g += up / 14.0
            l += dn / 14.0
            if i == 14:
                rsi[i] = 100.0 if l == 0 else 100.0 - 100.0 / (1 + g / l)
        else:
            g = (g * 13 + up) / 14.0
            l = (l * 13 + dn) / 14.0
            rsi[i] = 100.0 if l == 0 else 100.0 - 100.0 / (1 + g / l)
    return {"lr": lr, "sd": sd, "sma200": sma200, "hi252": hi252, "rsi": rsi}


def features_at(closes, st, i):
    """the vol-scaled features on day i, or None when the history is too short (needs 252 days)."""
    if i < 252:
        return None
    s63 = st["sd"](i, 63)
    s21 = st["sd"](i, 21)
    s252 = st["sd"](i, 252)
    if not s63 or not s21 or not s252:
        return None
    lp = math.log(closes[i])

    def m(n):
        return (lp - math.log(closes[i - n])) / (s63 * math.sqrt(n))
    sma = st["sma200"][i]
    return {
        "m1": m(21), "m3": m(63), "m6": m(126),
        "m12": (math.log(closes[i - 21]) - math.log(closes[i - 252])) / (s63 * math.sqrt(231)),   # 12-1 momentum
        "stretch": (lp - math.log(sma)) / (s63 * math.sqrt(63)) if sma else 0.0,
        "dd": (lp - math.log(st["hi252"][i])) / (s63 * math.sqrt(63)),
        "volr": s21 / s252,
        "rsi": st["rsi"][i],
        "vol": s63 * math.sqrt(252),
        "above200": bool(sma and closes[i] > sma),
        "ret12": closes[i - 21] / closes[i - 252] - 1,
    }


def levels(entry, vol_ann):
    """(stop, target) prices for a buy at entry with annual volatility vol_ann."""
    dist = STOP_K * vol_ann * math.sqrt(H / 252.0)
    dist = min(max(dist, 0.01), 0.6)
    stop = entry * (1 - dist)
    return stop, entry + REWARD * (entry - stop)


def outcome(closes, dates, i, vol_ann):
    """the trade's result from day i: dict(r, hit "target"|"stop"|"time", days, end) or None while open."""
    if i + H >= len(closes):
        return None
    e = closes[i]
    stop, target = levels(e, vol_ann)
    for j in range(i + 1, i + H + 1):
        c = closes[j]
        if c <= stop:
            return {"r": -1.0, "hit": "stop", "days": j - i, "end": dates[j]}
        if c >= target:
            return {"r": REWARD, "hit": "target", "days": j - i, "end": dates[j]}
    r = (closes[i + H] - e) / (e - stop)
    return {"r": max(-1.0, min(REWARD, r)), "hit": "time", "days": H, "end": dates[i + H]}


# ------------------------------------------------------------------------------------------------ one asset
def asset_rows(sym, rows, ivx=None, cot=None, mood=None, carry=None, val=None):
    """month-end rows (and today's row last, flagged live) with features, own-history ranks and outcomes.
    ivx / cot / mood / carry: [(iso, value)] side series (implied vol in %, specs' net share of open interest,
    market mood 0-100, carry in % a year, val = margin of safety where higher is cheaper); each read as of the row's date only (the caller lags release dates)."""
    pts = clean(rows)
    if len(pts) < 400:
        return []
    dates = [d for d, _ in pts]
    closes = [c for _, c in pts]
    st = daily_stats(closes)
    idx = month_end_index(dates)          # always ends with the newest day (the live row)
    out = []
    hist = {"stretch": [], "dd": [], "vol": [], "mom": [], "iv": [], "ivrv": [], "cot": [], "mood": [], "carry": [], "val": []}
    for i in idx:
        f = features_at(closes, st, i)
        if not f:
            continue
        d = dates[i]
        row = dict(f)
        row.update({"sym": sym, "d": d, "i": i, "px": closes[i]})
        row["stretch_rk"] = pct_rank(f["stretch"], hist["stretch"][-RANK_WIN:])
        row["dd_rk"] = pct_rank(f["dd"], hist["dd"][-RANK_WIN:])
        row["vol_rk"] = pct_rank(f["vol"], hist["vol"][-RANK_WIN:])
        row["mom_rk"] = pct_rank(f["m12"], hist["mom"][-RANK_WIN:])
        iv = last_on_or_before(ivx, d) if ivx else None
        rv21 = st["sd"](i, 21)
        row["iv"] = iv
        row["ivrv"] = (iv / 100.0) / (rv21 * math.sqrt(252)) if iv and rv21 else None
        row["iv_rk"] = pct_rank(iv, hist["iv"][-36:]) if iv else None
        row["ivrv_rk"] = pct_rank(row["ivrv"], hist["ivrv"][-36:]) if row["ivrv"] else None
        cv = last_on_or_before(cot, d) if cot else None
        row["cot"] = cv
        row["cot_rk"] = pct_rank(cv, hist["cot"][-36:]) if cv is not None else None
        mv = last_on_or_before(mood, d) if mood else None
        row["mood"] = mv
        row["mood_rk"] = pct_rank(mv, hist["mood"][-RANK_WIN:]) if mv is not None else None
        ca = last_on_or_before(carry, d) if carry else None
        row["carry"] = ca
        row["carry_rk"] = pct_rank(ca, hist["carry"][-RANK_WIN:]) if ca is not None else None
        vv = last_on_or_before(val, d) if val else None
        row["val"] = vv
        row["val_rk"] = pct_rank(vv, hist["val"][-120:]) if vv is not None else None
        row["stop"], row["target"] = levels(closes[i], f["vol"])
        row["out"] = outcome(closes, dates, i, f["vol"])
        row["live"] = i == len(dates) - 1
        # a live row is not added to the rank history (it is not a month-end yet)
        if not row["live"]:
            hist["stretch"].append(f["stretch"])
            hist["dd"].append(f["dd"])
            hist["vol"].append(f["vol"])
            hist["mom"].append(f["m12"])
            hist["iv"].append(iv)
            hist["ivrv"].append(row["ivrv"])
            hist["cot"].append(cv)
            hist["mood"].append(mv)
            hist["carry"].append(ca)
            hist["val"].append(vv)
        out.append(row)
    return out


# ------------------------------------------------------------------------------------------------ the methods
def analog(rows, k):
    """kNN odds for rows[k] from the same asset's earlier rows whose outcome had closed by rows[k]'s date."""
    me = rows[k]
    pool = [r for r in rows[:k] if r["out"] and r["out"]["end"] < me["d"]]
    if len(pool) < KNN_MIN:
        return None
    # scale each feature by its spread in the pool
    sc = {}
    for f in ANALOG_FEATS:
        vs = [r[f] for r in pool]
        mu = sum(vs) / len(vs)
        s = math.sqrt(sum((v - mu) ** 2 for v in vs) / len(vs)) or 1.0
        sc[f] = s
    dist = []
    for r in pool:
        dd = 0.0
        for f in ANALOG_FEATS:
            z = (me[f] - r[f]) / sc[f]
            dd += z * z
        dist.append((dd, r))
    dist.sort(key=lambda x: x[0])
    near = [r for _, r in dist[:KNN]]
    hit = sum(1 for r in near if r["out"]["hit"] == "target")
    stop = sum(1 for r in near if r["out"]["hit"] == "stop")
    ev = sum(r["out"]["r"] for r in near) / len(near)
    return {"p": hit / len(near), "p_stop": stop / len(near), "ev": ev, "n": len(near), "pool": len(pool),
            "dates": [r["d"] for r in near[:8]]}


def analog_all(rows, start=START):
    """analog() for every row dated start or later, in one pass: the pool of closed earlier rows only grows, so its
    feature spreads are running sums and each row only measures distances. Same answers as analog(rows, k)."""
    nf = len(ANALOG_FEATS)
    vec = [tuple(float(r[f]) for f in ANALOG_FEATS) for r in rows]
    order = sorted((r["out"]["end"], i) for i, r in enumerate(rows) if r["out"])
    pool, ptr = [], 0
    s1, s2 = [0.0] * nf, [0.0] * nf
    res = {}
    for k, me in enumerate(rows):
        while ptr < len(order) and order[ptr][0] < me["d"]:
            i = order[ptr][1]
            pool.append(i)
            for j, v in enumerate(vec[i]):
                s1[j] += v
                s2[j] += v * v
            ptr += 1
        if me["d"] < start or len(pool) < KNN_MIN:
            continue
        m = float(len(pool))
        w = []
        for j in range(nf):
            mu = s1[j] / m
            var = s2[j] / m - mu * mu
            sc = math.sqrt(var) if var > 1e-18 else 0.0
            sc = sc or 1.0
            w.append(1.0 / (sc * sc))
        a = vec[k]
        if nf == 7:
            a0, a1, a2, a3, a4, a5, a6 = a
            w0, w1, w2, w3, w4, w5, w6 = w
            cand = ((w0 * (a0 - b[0]) ** 2 + w1 * (a1 - b[1]) ** 2 + w2 * (a2 - b[2]) ** 2 + w3 * (a3 - b[3]) ** 2
                     + w4 * (a4 - b[4]) ** 2 + w5 * (a5 - b[5]) ** 2 + w6 * (a6 - b[6]) ** 2, i)
                    for i, b in ((i, vec[i]) for i in pool))
        else:
            cand = ((sum(wj * (x - y) ** 2 for wj, x, y in zip(w, a, vec[i])), i) for i in pool)
        near = [rows[i] for _, i in heapq.nsmallest(KNN, cand)]
        hit = sum(1 for r in near if r["out"]["hit"] == "target")
        stop = sum(1 for r in near if r["out"]["hit"] == "stop")
        ev = sum(r["out"]["r"] for r in near) / len(near)
        res[k] = {"p": hit / len(near), "p_stop": stop / len(near), "ev": ev, "n": len(near), "pool": len(pool),
                  "dates": [r["d"] for r in near[:8]]}
    return res


RULES = {
    # name: (label, method, test(row) -> bool)
    "analog": ("History of similar setups says up", "analog", None),           # filled by threshold
    "washout": ("Price stretched far below its average", "extreme",
                lambda r: r.get("stretch_rk") is not None and r["stretch_rk"] <= 5 and (r.get("rsi") or 50) < 35),
    "drawdown": ("Deepest fall from its high in 5 years", "extreme",
                 lambda r: r.get("dd_rk") is not None and r["dd_rk"] <= 5),
    "cot_short": ("Speculators most short in 3 years (futures)", "extreme",
                  lambda r: r.get("cot_rk") is not None and r["cot_rk"] <= 10),
    "fear": ("Market mood in its most fearful tenth", "extreme",
             lambda r: r.get("mood_rk") is not None and r["mood_rk"] <= 10),
    "vol_spike": ("Implied volatility in its top tenth (panic)", "extreme",
                  lambda r: r.get("iv_rk") is not None and r["iv_rk"] >= 90),
    "trend": ("Uptrend with calm volatility", "trend",
              lambda r: r.get("above200") and r.get("m12", 0) > 0 and (r.get("volr") or 9) <= 1.2),
    "carry": ("Pays you to hold, in its top third, trend not down", "carry",
              lambda r: r.get("carry") is not None and r["carry"] > 0 and r.get("carry_rk") is not None
              and r["carry_rk"] >= 67 and r.get("above200")),
    "value": ("Cheap against its own valuation history (margin of safety)", "value",
              lambda r: r.get("val_rk") is not None and r["val_rk"] >= 80),
    "cheap_opt": ("Options cheap next to how much it moves", "options",
                  lambda r: r.get("ivrv_rk") is not None and r["ivrv_rk"] <= 20 and r.get("iv_rk") is not None
                  and r["iv_rk"] <= 40),
    "ml": ("Machine learning ensemble odds in its top fifth", "ml", None),
}
METHOD_ORDER = ["cheap_opt", "analog", "washout", "drawdown", "cot_short", "fear", "vol_spike", "trend", "carry", "value", "ml"]


def month_t(on, base):
    """how many error bars the edge stands from zero. Assets move together inside a month and a three-month trade overlaps
    the next two starts, so each month is one reading (method's average result less every asset's) with two lags of overlap."""
    a, b = {}, {}
    for r in on:
        a.setdefault(r["d"][:7], []).append(r["out"]["r"])
    for r in base:
        b.setdefault(r["d"][:7], []).append(r["out"]["r"])
    x = [sum(v) / len(v) - sum(b[m]) / len(b[m]) for m, v in sorted(a.items()) if b.get(m)]
    n = len(x)
    if n < 12:
        return None
    mu = sum(x) / n
    e = [v - mu for v in x]
    s = sum(v * v for v in e)
    for lag in (1, 2):
        s += 2 * (1 - lag / 3.0) * sum(e[i] * e[i - lag] for i in range(lag, n))
    return round(mu / math.sqrt(s / n / n), 2) if s > 0 else None


def summarize(rs):
    """record of a set of closed outcomes."""
    rs = [r for r in rs if r]
    n = len(rs)
    if not n:
        return {"n": 0}
    hit = sum(1 for r in rs if r["hit"] == "target")
    stop = sum(1 for r in rs if r["hit"] == "stop")
    return {"n": n, "hit": round(100.0 * hit / n, 1), "stop": round(100.0 * stop / n, 1),
            "time": round(100.0 * (n - hit - stop) / n, 1), "ev": round(sum(r["r"] for r in rs) / n, 3),
            "win": round(100.0 * sum(1 for r in rs if r["r"] > 0) / n, 1)}


def record(rows_all, flag):
    """in-sample / out-of-sample record of rows where flag(row) holds, beside every closed row of the same assets."""
    ins = [r for r in rows_all if r["out"] and r["d"] < SPLIT and r["d"] >= START]
    oos = [r for r in rows_all if r["out"] and r["d"] >= SPLIT]
    on_i = [r for r in ins if flag(r)]
    on_o = [r for r in oos if flag(r)]
    syms = {r["sym"] for r in on_i + on_o}
    base_i = [r for r in ins if r["sym"] in syms]
    base_o = [r for r in oos if r["sym"] in syms]
    rec = {"in": summarize([r["out"] for r in on_i]), "out": summarize([r["out"] for r in on_o]),
           "base_in": summarize([r["out"] for r in base_i]), "base_out": summarize([r["out"] for r in base_o])}
    rec["edge_in"] = _edge(rec["in"], rec["base_in"])
    rec["edge_out"] = _edge(rec["out"], rec["base_out"])
    rec["t_in"], rec["t_out"] = month_t(on_i, base_i), month_t(on_o, base_o)
    rec["passed"] = bool((rec["t_out"] or 0) >= T_MIN and rec["edge_in"] is not None and rec["edge_out"] is not None and rec["edge_in"] > 0
                         and rec["edge_out"] > 0 and rec["out"]["n"] >= 20)
    return rec


def _edge(a, b):
    if not a.get("n") or not b.get("n") or a["n"] < 10:
        return None
    return round(a["ev"] - b["ev"], 3)


def pick_threshold(rows_all, key, grid, min_n=60):
    """the lowest value on grid whose in-sample (before SPLIT) rows with key >= value earn the best average R,
    needing min_n rows. Picked on 1996-2010 only."""
    ins = [r for r in rows_all if r["out"] and START <= r["d"] < SPLIT and r.get(key) is not None]
    best, best_ev = None, None
    for g in grid:
        on = [r["out"]["r"] for r in ins if r[key] >= g]
        if len(on) < min_n:
            continue
        ev = sum(on) / len(on)
        if best_ev is None or ev > best_ev + 1e-9:
            best, best_ev = g, ev
    return best


def yearly(rows_all, flag):
    """{year: summary} of flagged closed rows by the year the trade was opened."""
    by = {}
    for r in rows_all:
        if r["out"] and r["d"] >= START and flag(r):
            by.setdefault(r["d"][:4], []).append(r["out"])
    return {y: summarize(v) for y, v in sorted(by.items())}


# ------------------------------------------------------------------------------------------------ cheap options
def bs_call(s, k, t, vol):
    if t <= 0 or vol <= 0:
        return max(s - k, 0.0)
    d1 = (math.log(s / k) + 0.5 * vol * vol * t) / (vol * math.sqrt(t))
    d2 = d1 - vol * math.sqrt(t)
    nd = lambda x: 0.5 * (1 + math.erf(x / math.sqrt(2)))  # noqa: E731
    return s * nd(d1) - k * nd(d2)


def option_trades(pts_close, ivx, days=21):
    """month-end one-month at-the-money call priced at the index's implied volatility (no rates, no fees):
    [(iso, call_return, straddle_return)] from the closes [(iso, close)] and ivx [(iso, iv%)]."""
    dates = [d for d, _ in pts_close]
    closes = [c for _, c in pts_close]
    out = []
    for i in month_end_index(dates):
        if i + days >= len(closes):
            break
        iv = last_on_or_before(ivx, dates[i])
        if not iv:
            continue
        s = closes[i]
        t = days / 252.0
        c = bs_call(s, s, t, iv / 100.0)
        if c <= 0:
            continue
        st = closes[i + days]
        call = max(st - s, 0.0) / c - 1
        strad = (abs(st - s)) / (2 * c) - 1      # a put at the money costs the same as the call with no rates
        out.append((dates[i], call, strad))
    return out


def option_record(trades_by_sym, cheap_by_sym):
    """call and straddle returns when flagged cheap vs all months, in and out of sample."""
    def agg(rows):
        if not rows:
            return {"n": 0}
        cs = [c for _, c, _ in rows]
        ss = [s for _, _, s in rows]
        return {"n": len(rows), "call": round(sum(cs) / len(cs), 3), "straddle": round(sum(ss) / len(ss), 3),
                "call_win": round(100.0 * sum(1 for c in cs if c > 0) / len(cs), 1),
                "straddle_win": round(100.0 * sum(1 for s in ss if s > 0) / len(ss), 1)}
    allr = {"in": [], "out": []}
    cheap = {"in": [], "out": []}
    for sym, tr in trades_by_sym.items():
        flags = cheap_by_sym.get(sym) or set()
        for t in tr:
            if t[0] < START:
                continue
            part = "in" if t[0] < SPLIT else "out"
            allr[part].append(t)
            if t[0] in flags:
                cheap[part].append(t)
    return {"cheap_in": agg(cheap["in"]), "cheap_out": agg(cheap["out"]), "all_in": agg(allr["in"]),
            "all_out": agg(allr["out"])}


# ------------------------------------------------------------------------------------------------ machine learning
def _x(r, feats, mu, sd):
    v = []
    for f in feats:
        x = r.get(f)
        if x is None or isinstance(x, bool):
            x = mu[f] if not isinstance(x, bool) else float(x)
        v.append(max(-6.0, min(6.0, (float(x) - mu[f]) / sd[f])))
    return v


def _norm(train, feats):
    mu, sd = {}, {}
    for f in feats:
        vs = [float(r[f]) for r in train if r.get(f) is not None and not isinstance(r.get(f), bool)]
        if len(vs) < 30:
            mu[f], sd[f] = 0.0, 1.0
            continue
        m = sum(vs) / len(vs)
        s = math.sqrt(sum((v - m) ** 2 for v in vs) / len(vs)) or 1.0
        mu[f], sd[f] = m, s
    return mu, sd


def fit_logistic(X, y, l2=1.0, iters=120, lr=0.5):
    """full-batch gradient descent on log loss with a light L2 pull; column-wise sums for speed (pure Python)."""
    n, p = len(X), len(X[0])
    cols = [[xi[j] for xi in X] for j in range(p)]
    w = [0.0] * (p + 1)
    exp = math.exp
    for _ in range(iters):
        z = [w[p]] * n
        for j in range(p):
            wj = w[j]
            if wj:
                z = [a + wj * b for a, b in zip(z, cols[j])]
        e = [1.0 / (1.0 + exp(-(30.0 if v > 30.0 else (-30.0 if v < -30.0 else v)))) - yi for v, yi in zip(z, y)]
        g = [sum(map(operator.mul, e, cols[j])) for j in range(p)]
        gb = sum(e)
        for j in range(p):
            w[j] -= lr * (g[j] / n + l2 * w[j] / n)
        w[p] -= lr * gb / n
    return w


def pred_logistic(w, x):
    p = len(x)
    z = w[p] + sum(a * b for a, b in zip(w, x))
    return 1.0 / (1.0 + math.exp(-max(-30.0, min(30.0, z))))


def fit_stumps(X, y, rounds=30, bins=12, shrink=0.3):
    """gradient-boosted one-split trees on log loss, features cut at training quantiles. Each value is binned once
    (bin(v) <= b exactly when v <= cuts[b]), so a round only adds up gradients per bin."""
    n, p = len(X), len(X[0])
    cuts, B = [], []
    for j in range(p):
        col = sorted(x[j] for x in X)
        cj = sorted({col[int(n * q / bins)] for q in range(1, bins)})
        cuts.append(cj)
        B.append([_bin(x[j], cj) for x in X])
    base = sum(y) / n
    base = min(max(base, 1e-3), 1 - 1e-3)
    f0 = math.log(base / (1 - base))
    F = [f0] * n
    model = []
    exp = math.exp
    for _ in range(rounds):
        P = [1.0 / (1.0 + exp(-(30.0 if v > 30.0 else (-30.0 if v < -30.0 else v)))) for v in F]
        G = [yi - pi for yi, pi in zip(y, P)]            # negative gradient
        Hs = [pi * (1 - pi) for pi in P]
        best = None
        tg, th = sum(G), sum(Hs)
        for j in range(p):
            cj = cuts[j]
            if not cj:
                continue
            gs = [0.0] * (len(cj) + 1)
            hs = [0.0] * (len(cj) + 1)
            for b, gi, hi in zip(B[j], G, Hs):
                gs[b] += gi
                hs[b] += hi
            gl = hl = 0.0
            for b in range(len(cj)):
                gl += gs[b]
                hl += hs[b]
                gr, hr = tg - gl, th - hl
                if hl < 5 or hr < 5:
                    continue
                gain = gl * gl / hl + gr * gr / hr
                if best is None or gain > best[0]:
                    best = (gain, j, b, gl / hl, gr / hr)
        if not best:
            break
        _, j, bcut, vl, vr = best
        vl, vr = shrink * vl, shrink * vr
        model.append((j, cuts[j][bcut], vl, vr))
        F = [f + (vl if b <= bcut else vr) for f, b in zip(F, B[j])]
    return {"f0": f0, "trees": model}


def _bin(v, cuts):
    lo, hi = 0, len(cuts)
    while lo < hi:
        m = (lo + hi) // 2
        if v <= cuts[m]:
            hi = m
        else:
            lo = m + 1
    return lo


def pred_stumps(m, x):
    f = m["f0"]
    for j, c, vl, vr in m["trees"]:
        f += vl if x[j] <= c else vr
    return 1.0 / (1.0 + math.exp(-max(-30.0, min(30.0, f))))


def auc(scores, labels):
    pairs = sorted(zip(scores, labels))
    pos = sum(labels)
    neg = len(labels) - pos
    if not pos or not neg:
        return None
    rank_sum, i = 0.0, 0
    while i < len(pairs):
        j = i
        while j < len(pairs) and pairs[j][0] == pairs[i][0]:
            j += 1
        avg = (i + j + 1) / 2.0
        rank_sum += avg * sum(l for _, l in pairs[i:j])
        i = j
    return round((rank_sum - pos * (pos + 1) / 2.0) / (pos * neg), 3)


def walk_forward_ml(rows_all, first_year=2003, max_train=8000, feats=ML_FEATS, cache=None, max_new=30, deadline=None):
    """refit every January on rows whose outcome had closed before 1 January, predict that year's rows.
    Sets r['ml'] (probability the target comes first, average of the two models) on every row from first_year,
    live rows with the newest fit. Returns (per-year record, latest model description). cache: {year: model}
    kept between runs (a year's training rows never change once the year has begun)."""
    cache = cache if cache is not None else {}
    years = sorted({int(r["d"][:4]) for r in rows_all if r["d"][:4] >= str(first_year)})
    per_year = {}
    model = None
    new = 0
    for yr in years:
        cut = "%d-01-01" % yr
        key = str(yr)
        if key in cache and cache[key].get("v") == 2:
            model = cache[key]
        else:
            if new >= max_new or (deadline and time.time() > deadline):
                model = None            # the rest is fitted on the next runs (the cache keeps each year's model)
                continue
            train = [r for r in rows_all if r["out"] and r["out"]["end"] < cut and r["d"] >= "1990-01-01"]
            if len(train) < 500:
                continue
            new += 1
            if len(train) > max_train:
                step = len(train) / float(max_train)
                train = [train[int(i * step)] for i in range(max_train)]
            mu, sd = _norm(train, feats)
            X = [_x(r, feats, mu, sd) for r in train]
            y = [1 if r["out"]["hit"] == "target" else 0 for r in train]
            model = {"v": 2, "mu": mu, "sd": sd, "w": fit_logistic(X, y), "st": fit_stumps(X, y), "n": len(train),
                     "base": sum(y) / len(y)}
            cache[key] = model
        if model is None:
            continue
        test = [r for r in rows_all if r["d"][:4] == key and not r.get("live")]
        sc, lab = [], []
        for r in test:
            x = _x(r, feats, model["mu"], model["sd"])
            p = 0.5 * pred_logistic(model["w"], x) + 0.5 * pred_stumps(model["st"], x)
            r["ml"] = round(p, 4)
            if r["out"]:
                sc.append(p)
                lab.append(1 if r["out"]["hit"] == "target" else 0)
        if sc:
            per_year[key] = {"n": len(sc), "auc": auc(sc, lab), "base": round(100.0 * sum(lab) / len(lab), 1),
                             "trained_on": model["n"]}
    # rows after the last year in `years` (none) and live rows already covered by the loop's last model
    desc = None
    if model:
        desc = {"trained_on": model["n"], "base": round(100 * model["base"], 1),
                "weights": {f: round(model["w"][i], 3) for i, f in enumerate(feats)},
                "splits": [[feats[j], round(c, 3), round(vl, 3), round(vr, 3)] for j, c, vl, vr in model["st"]["trees"][:12]]}
    return per_year, desc


def ml_flag_cut(rows_all):
    """the top-fifth line for the ensemble's odds, set per month across that month's assets (a relative call), so
    it needs no threshold tuned on later data."""
    by_m = {}
    for r in rows_all:
        if r.get("ml") is not None:
            by_m.setdefault(r["d"][:7] if not r.get("live") else "live", []).append(r)
    for m, rs in by_m.items():
        vs = sorted(r["ml"] for r in rs)
        cut = vs[int(len(vs) * 0.8)] if len(vs) >= 5 else 9
        for r in rs:
            r["ml_top"] = r["ml"] >= cut


def refit_now(rows_all, month, cache, feats=ML_FEATS):
    """a model fit on every closed row up to this month, for today's rows (kept per month in cache)."""
    key = "now-" + month
    if key in cache and cache[key].get("v") == 2:
        m = cache[key]
    else:
        train = [r for r in rows_all if r["out"] and r["d"] >= "1990-01-01"]
        if len(train) < 500:
            return None
        if len(train) > 8000:
            step = len(train) / 8000.0
            train = [train[int(i * step)] for i in range(8000)]
        mu, sd = _norm(train, feats)
        X = [_x(r, feats, mu, sd) for r in train]
        y = [1 if r["out"]["hit"] == "target" else 0 for r in train]
        m = {"v": 2, "mu": mu, "sd": sd, "w": fit_logistic(X, y), "st": fit_stumps(X, y), "n": len(train),
             "base": sum(y) / len(y)}
        for k in [k for k in cache if k.startswith("now-")]:
            del cache[k]
        cache[key] = m
    for r in rows_all:
        if r.get("live"):
            x = _x(r, feats, m["mu"], m["sd"])
            r["ml"] = round(0.5 * pred_logistic(m["w"], x) + 0.5 * pred_stumps(m["st"], x), 4)
    return {"trained_on": m["n"], "base": round(100 * m["base"], 1),
            "weights": {f: round(m["w"][i], 3) for i, f in enumerate(feats)},
            "splits": [[feats[j], round(c, 3), round(vl, 3), round(vr, 3)] for j, c, vl, vr in m["st"]["trees"][:12]]}


def calibration(rows_all, key="ml", parts=5):
    """out-of-sample (2011 on) realized results by fifth of the ensemble's odds, cut on the odds themselves."""
    oos = [r for r in rows_all if r["out"] and r["d"] >= SPLIT and r.get(key) is not None]
    if len(oos) < parts * 20:
        return []
    vs = sorted(r[key] for r in oos)
    cuts = [vs[int(len(vs) * q / parts)] for q in range(1, parts)]
    out = []
    for b in range(parts):
        lo = cuts[b - 1] if b else -1
        hi = cuts[b] if b < parts - 1 else 2
        rs = [r["out"] for r in oos if lo < r[key] <= hi] if b else [r["out"] for r in oos if r[key] <= hi]
        s = summarize(rs)
        s.update({"lo": round(lo if b else vs[0], 4), "hi": round(hi if b < parts - 1 else vs[-1], 4),
                  "pred": round(100 * mean([r[key] for r in oos if (lo < r[key] <= hi if b else r[key] <= hi)]) or 0, 1)})
        out.append(s)
    return out


def bucket_of(v, cal):
    for i, b in enumerate(cal):
        if v <= b["hi"] or i == len(cal) - 1:
            return i
    return None


def _r(x, n=3):
    return None if x is None else round(x, n)


# ------------------------------------------------------------------------------------------------ the document
def flags_of(r, rules):
    return [k for k in METHOD_ORDER if k in rules and rules[k](r)]


def assemble(assets, side, as_of, ml_cache=None, log=print, deadline=None):
    """assets: [{sym, name, group, group_name, kind, rows}]; side: {ivx:{sym:pts}, cot:{sym:pts}, mood:{sym:pts},
    carry:{sym:pts}}; returns (doc, signals, history, per_asset)."""
    ml_cache = ml_cache if ml_cache is not None else {}
    meta = {a["sym"]: a for a in assets}
    per = {}
    for a in assets:
        s = a["sym"]
        rs = asset_rows(s, a["rows"], ivx=(side.get("ivx") or {}).get(s), cot=(side.get("cot") or {}).get(s),
                        mood=(side.get("mood") or {}).get(s), carry=(side.get("carry") or {}).get(s),
                        val=(side.get("val") or {}).get(s))
        if rs:
            per[s] = rs
    cash_like = []                         # T-bill and money-market funds: a 1% stop on a 4% yield is no bet
    for s in list(per):
        vols = sorted(r["vol"] for r in per[s] if r.get("vol"))
        if vols and vols[len(vols) // 2] < CASH_VOL:
            cash_like.append({"s": s, "n": meta[s].get("name") or s, "vol": round(100 * vols[len(vols) // 2], 2)})
            del per[s]
    if cash_like:
        log("[of] cash-like, left out: %s" % ", ".join(c["s"] for c in cash_like))
    log("[of] %d assets with rows, %d rows" % (len(per), sum(len(v) for v in per.values())))
    # analog odds on every row from 1996 on (needs 40 closed earlier rows of the same asset)
    for s, rs in per.items():
        for k, an in analog_all(rs).items():
            r = rs[k]
            r["an"] = an
            r["an_ev"] = an["ev"]
            r["an_p"] = an["p"]
    allr = [r for rs in per.values() for r in rs]
    thr = pick_threshold(allr, "an_ev", [0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.8])
    log("[of] analog line picked on 1996-2010: %s" % thr)
    ml_deadline = (deadline - 150) if deadline else None     # leave time for the records and today's rows
    per_year, _ = walk_forward_ml(allr, cache=ml_cache, deadline=ml_deadline)
    log("[of] ML years fitted or cached: %d, cache holds %d" % (len(per_year), sum(1 for k in ml_cache if k[:1].isdigit())))
    month = as_of[:7]
    now_model = refit_now(allr, month, ml_cache)
    ml_flag_cut(allr)
    rules = {k: v[2] for k, v in RULES.items() if v[2]}
    rules["analog"] = (lambda r, t=thr: t is not None and r.get("an_ev") is not None and r["an_ev"] >= t
                       and r["an"]["n"] >= KNN)
    rules["ml"] = lambda r: bool(r.get("ml_top"))
    methods = []
    for k in METHOD_ORDER:
        f = rules[k]
        rec = record(allr, f)
        yrs = yearly(allr, f)
        live_on = [r["sym"] for r in allr if r.get("live") and f(r)]
        closed = sorted([r for r in allr if r["out"] and r["d"] >= START and f(r)], key=lambda r: r["d"])
        last = [{"s": r["sym"], "d": r["d"], "px": _r(r["px"], 4), "hit": r["out"]["hit"], "r": _r(r["out"]["r"], 2),
                 "days": r["out"]["days"]} for r in closed[-30:]][::-1]
        open_ = [{"s": r["sym"], "d": r["d"], "px": _r(r["px"], 4)} for r in allr
                 if not r["out"] and not r.get("live") and f(r)]
        methods.append({"id": k, "name": RULES[k][0], "family": RULES[k][1], "record": rec, "years": yrs,
                        "now": live_on, "last": last, "open": open_[-20:],
                        "line": thr if k == "analog" else None})
    passed = {m["id"] for m in methods if m["record"]["passed"]}
    # cheap options: what a one-month at-the-money call / straddle bought at the volatility index paid back
    opt = None
    ivx = side.get("ivx") or {}
    if ivx:
        trades, cheap = {}, {}
        for s in per:
            if ivx.get(s):
                trades[s] = option_trades(clean(meta[s]["rows"]), ivx[s])
                cheap[s] = {r["d"] for r in per[s] if rules["cheap_opt"](r)}
        opt = option_record(trades, cheap)
        opt["assets"] = sorted(trades)
    cal = calibration(allr)
    # today's rows
    live = [r for r in allr if r.get("live")]
    rows = []
    for r in live:
        a = meta[r["sym"]]
        on = flags_of(r, rules)
        ev = p = None
        if cal and r.get("ml") is not None:
            b = cal[bucket_of(r["ml"], cal)]
            ev, p = b.get("ev"), b.get("hit")
        rows.append({
            "s": r["sym"], "n": a.get("name") or r["sym"], "g": a.get("group"), "k": a.get("kind"), "d": r["d"],
            "px": _r(r["px"], 6), "stop": _r(r["stop"], 6), "target": _r(r["target"], 6),
            "stop_pct": _r(100 * (r["stop"] / r["px"] - 1), 1), "target_pct": _r(100 * (r["target"] / r["px"] - 1), 1),
            "vol": _r(100 * r["vol"], 1), "ml": r.get("ml"), "ml_top": bool(r.get("ml_top")),
            "p_hit": p, "ev": ev, "on": on, "proven": [k for k in on if k in passed],
            "an": ({"p": _r(100 * r["an"]["p"], 0), "stop": _r(100 * r["an"]["p_stop"], 0), "ev": _r(r["an"]["ev"], 2),
                    "dates": r["an"]["dates"], "pool": r["an"]["pool"]} if r.get("an") else None),
            "f": {"m12": _r(r["ret12"] * 100, 1), "stretch_rk": r.get("stretch_rk"), "dd_rk": r.get("dd_rk"),
                  "rsi": _r(r.get("rsi"), 0), "iv": _r(r.get("iv"), 1), "ivrv": _r(r.get("ivrv"), 2),
                  "iv_rk": r.get("iv_rk"), "ivrv_rk": r.get("ivrv_rk"), "cot_rk": r.get("cot_rk"),
                  "mood_rk": r.get("mood_rk"), "carry": _r(r.get("carry"), 2), "carry_rk": r.get("carry_rk"),
                  "val": _r(r.get("val"), 2), "val_rk": r.get("val_rk"),
                  "above200": r.get("above200"), "volr": _r(r.get("volr"), 2)},
            "stale": r["d"] < _days_before(as_of, 7),
        })
    rows.sort(key=lambda x: (x["s"] != SPX, -len(x["proven"]), -(x["ml"] or 0)))
    # breadth by month since 1996: how many assets had at least one proven method on
    months = {}
    for r in allr:
        if r["d"] < START or r.get("live"):
            continue
        m = r["d"][:7]
        e = months.setdefault(m, {"n": 0, "on": 0, "by": {}})
        e["n"] += 1
        on = [k for k in flags_of(r, rules) if k in passed]
        if on:
            e["on"] += 1
        for k in on:
            e["by"][k] = e["by"].get(k, 0) + 1
    hist = [{"m": m, "n": v["n"], "on": v["on"], "by": v["by"]} for m, v in sorted(months.items())]
    signals = {"as_of": as_of, "horizon_days": H, "stop_rule": "%.2f x 3-month volatility" % STOP_K,
               "reward_to_risk": REWARD,
               "rows": [{"s": x["s"], "g": x["g"], "px": x["px"], "stop": x["stop"], "target": x["target"],
                         "p_target": x["p_hit"], "ev_r": x["ev"], "ml": x["ml"], "methods": x["proven"],
                         "all_methods": x["on"]} for x in rows]}
    detail = {}
    for s, rs in per.items():
        detail[s] = [{"d": r["d"], "px": _r(r["px"], 6), "on": [k for k in flags_of(r, rules)],
                      "ml": r.get("ml"), "an": _r(r.get("an_ev"), 2),
                      "o": ([{"target": "t", "stop": "s"}.get(r["out"]["hit"], "x"), _r(r["out"]["r"], 2), r["out"]["days"]] if r["out"] else None)}
                     for r in rs if r["d"] >= START]
    doc = {"as_of": as_of, "horizon_days": H, "stop_k": STOP_K, "reward": REWARD, "split": SPLIT, "start": START,
           "analog_line": thr, "options": opt, "rows": rows, "cash_like": cash_like, "methods": methods, "passed": sorted(passed),
           "ml": {"years": per_year, "now": now_model, "calibration": cal, "features": list(ML_FEATS)},
           "base": {"in": summarize([r["out"] for r in allr if r["out"] and START <= r["d"] < SPLIT]),
                    "out": summarize([r["out"] for r in allr if r["out"] and r["d"] >= SPLIT])}}
    return doc, signals, hist, detail


def _days_before(iso, n):
    import datetime as _dt
    return (_dt.date.fromisoformat(iso[:10]) - _dt.timedelta(days=n)).isoformat()
