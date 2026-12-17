"""Hedge fund crowding: the arithmetic. Pure: no network, no bucket, no clock.

A quarter's books: {cik: {"style", "name", "positions": {ticker: [shares, value]}}} - long shares only, one fund's
values in one unit, so a fund's weight in a stock is value / the fund's whole book whatever unit it filed in.

Per stock and quarter:
  n       followed hedge funds that hold it
  nf      of them, stock pickers and activists
  t10     stock pickers and activists that have it among their ten largest holdings (the crowded-trade count)
  sh      shares the followed funds hold together
  w       the stock's weight in the average followed fund (each fund counts the same, whatever its size)

Forced-exit risk, crowded longs: how many funds would have to sell (t10, n), how much of the company they own (share of
shares outstanding), how long selling it would take (days of trading at a fifth of the daily volume), and how fragile
the stock is now (volatility, a falling price over the last month, short sellers and borrow cost leaning on it). Each
part is a percentile among the board's stocks; the score is their weighted mean, 0 to 100.

Forced-exit risk, crowded shorts (a squeeze): short interest as a share of the float, days to cover, borrow fee, and a
rising price over the last month.
"""
from bisect import bisect_left, bisect_right

LONG_PARTS = {"top10": 0.22, "holders": 0.13, "owned": 0.18, "exit_days": 0.17, "volatility": 0.10, "falling": 0.12, "short": 0.04, "borrow": 0.04}
SHORT_PARTS = {"short": 0.35, "cover_days": 0.20, "borrow": 0.25, "rising": 0.20}
LEVELS = ((80, "Very high"), (65, "High"), (50, "Elevated"), (0, "Normal"))
PARTICIPATION = 0.20          # days to exit = funds' shares / (a fifth of the average daily share volume)
LONG_MIN_CAP, LONG_MIN_HOLDERS = 1e9, 3
SHORT_MIN_CAP = 3e8
BASKET_N = 20
LAG_MONTHS = 2                # a quarter's reports are public 45 days after it ends: the basket starts two month-ends later


# ----------------------------------------------------------------------------------------------- small helpers
def pct_rank(values):
    """{key: value} -> {key: percentile 0..100 among the values} (ties share the middle rank); None values stay out."""
    vals = sorted(v for v in values.values() if v is not None)
    n = len(vals)
    out = {}
    for k, v in values.items():
        if v is None or n == 0:
            continue
        lo, hi = bisect_left(vals, v), bisect_right(vals, v)
        out[k] = 100.0 * ((lo + hi) / 2.0) / n if n > 1 else 50.0
    return out


def level(score):
    if score is None:
        return None
    for floor, word in LEVELS:
        if score >= floor:
            return word
    return LEVELS[-1][1]


def weighted(parts, ranks, key):
    num = den = 0.0
    for name, wt in parts.items():
        r = ranks.get(name, {}).get(key)
        if r is not None:
            num += wt * r
            den += wt
    return (num / den) if den >= 0.5 else None


def month_add(ym, k):
    y, m = int(ym[:4]), int(ym[5:7]) - 1 + k
    return "%04d-%02d" % (y + m // 12, m % 12 + 1)


# ----------------------------------------------------------------------------------------------- one quarter
def fund_weights(positions):
    total = sum(v for _sh, v in positions.values() if v > 0)
    return {t: v / total for t, (_sh, v) in positions.items() if v > 0} if total > 0 else {}


def quarter_stats(books, is_stock, top10_styles=("fundamental", "activist")):
    """-> ({ticker: {n, nf, t10, sh, w}}, summary) for one quarter."""
    stats, tops, nfunds = {}, [], 0
    for cik, b in books.items():
        wts = fund_weights(b.get("positions") or {})
        if not wts:
            continue
        nfunds += 1
        picker = b.get("style") in top10_styles
        stock_w = sorted(((w, t) for t, w in wts.items() if is_stock(t)), reverse=True)
        top = {t for _w, t in stock_w[:10]}
        if picker:
            tops.append(top)
        for t, w in wts.items():
            if not is_stock(t):
                continue
            s = stats.setdefault(t, {"n": 0, "nf": 0, "t10": 0, "sh": 0.0, "w": 0.0})
            s["n"] += 1
            s["sh"] += b["positions"][t][0]
            s["w"] += w
            if picker:
                s["nf"] += 1
                s["t10"] += t in top
    for s in stats.values():
        s["w"] = s["w"] / nfunds if nfunds else 0.0
    ranked = sorted(stats.items(), key=lambda kv: (-kv[1]["t10"], -kv[1]["nf"], -kv[1]["n"], -kv[1]["w"], kv[0]))
    total_w = sum(s["w"] for s in stats.values())
    top20 = sum(s["w"] for _t, s in ranked[:20])
    pairs = overlap = 0
    for i in range(len(tops)):
        for j in range(i + 1, len(tops)):
            a, b = tops[i], tops[j]
            if a and b:
                overlap += len(a & b) / float(len(a | b))
                pairs += 1
    summary = {"funds": nfunds, "pickers": len(tops), "stocks": len(stats),
               "top20_share": round(100.0 * top20 / total_w, 2) if total_w else None,
               "overlap": round(100.0 * overlap / pairs, 2) if pairs else None,
               "top20_t10_avg": round(sum(s["t10"] for _t, s in ranked[:20]) / 20.0, 2) if len(ranked) >= 20 else None}
    return stats, summary


def basket(stats, n=BASKET_N, ok=None):
    """The n most crowded stocks of a quarter (most stock pickers' top tens, then most pickers, then most funds)."""
    rows = [(t, s) for t, s in stats.items() if ok is None or ok(t)]
    rows.sort(key=lambda kv: (-kv[1]["t10"], -kv[1]["nf"], -kv[1]["n"], -kv[1]["w"], kv[0]))
    return [t for t, _s in rows[:n]]


def sector_weights(stats, sector_of):
    out = {}
    for t, s in stats.items():
        k = sector_of(t) or "Other"
        out[k] = out.get(k, 0.0) + s["w"]
    total = sum(out.values())
    return {k: round(100.0 * v / total, 2) for k, v in out.items()} if total else {}


# ----------------------------------------------------------------------------------------------- the boards
def long_board(stats, prev, market):
    """market: {ticker: {mcap, close, adv_sh, short_pct, dtc, ret1m, ret3m, vol, fee}} (any may be None).
    -> [row], most at risk first."""
    cand = {}
    for t, s in stats.items():
        m = market.get(t) or {}
        if (m.get("mcap") or 0) < LONG_MIN_CAP or s["n"] < LONG_MIN_HOLDERS:
            continue
        out_sh = (m["mcap"] / m["close"]) if m.get("close") else None
        owned = 100.0 * s["sh"] / out_sh if out_sh else None
        if owned is not None and owned > 60:          # a split or another share class between the report and today
            owned = None
        exit_days = s["sh"] / (PARTICIPATION * m["adv_sh"]) if m.get("adv_sh") else None
        p = (prev or {}).get(t) or {}
        cand[t] = {"t": t, "n": s["n"], "nf": s["nf"], "t10": s["t10"], "w": s["w"], "owned": owned, "exit_days": exit_days,
                   "dn": (s["n"] - p["n"]) if p else None, "dt10": (s["t10"] - p.get("t10", 0)) if p else None,
                   "dsh": (100.0 * (s["sh"] / p["sh"] - 1.0)) if p and p.get("sh") else None,
                   "mcap": m.get("mcap"), "vol": m.get("vol"), "ret1m": m.get("ret1m"), "ret3m": m.get("ret3m"),
                   "short_pct": m.get("short_pct"), "dtc": m.get("dtc"), "fee": m.get("fee")}
    ranks = {"top10": pct_rank({t: r["t10"] for t, r in cand.items()}),
             "holders": pct_rank({t: r["n"] for t, r in cand.items()}),
             "owned": pct_rank({t: r["owned"] for t, r in cand.items()}),
             "exit_days": pct_rank({t: r["exit_days"] for t, r in cand.items()}),
             "volatility": pct_rank({t: r["vol"] for t, r in cand.items()}),
             "falling": pct_rank({t: (-r["ret1m"] if r["ret1m"] is not None else None) for t, r in cand.items()}),
             "short": pct_rank({t: r["short_pct"] for t, r in cand.items()}),
             "borrow": pct_rank({t: r["fee"] for t, r in cand.items()})}
    for t, r in cand.items():
        sc = weighted(LONG_PARTS, ranks, t)
        r["score"] = round(sc, 1) if sc is not None else None
        r["level"] = level(sc)
        r["parts"] = {k: round(ranks[k][t], 1) for k in LONG_PARTS if t in ranks[k]}
    return sorted(cand.values(), key=lambda r: (-(r["score"] or 0), -r["t10"], r["t"]))


def short_board(market, stats=None):
    cand = {}
    for t, m in market.items():
        if (m.get("mcap") or 0) < SHORT_MIN_CAP or m.get("short_pct") is None:
            continue
        s = (stats or {}).get(t) or {}
        cand[t] = {"t": t, "short_pct": m["short_pct"], "dtc": m.get("dtc"), "fee": m.get("fee"), "ret1m": m.get("ret1m"),
                   "ret3m": m.get("ret3m"), "vol": m.get("vol"), "mcap": m.get("mcap"), "n": s.get("n", 0), "t10": s.get("t10", 0)}
    ranks = {"short": pct_rank({t: r["short_pct"] for t, r in cand.items()}),
             "cover_days": pct_rank({t: r["dtc"] for t, r in cand.items()}),
             "borrow": pct_rank({t: r["fee"] for t, r in cand.items()}),
             "rising": pct_rank({t: r["ret1m"] for t, r in cand.items()})}
    for t, r in cand.items():
        sc = weighted(SHORT_PARTS, ranks, t)
        r["score"] = round(sc, 1) if sc is not None else None
        r["level"] = level(sc)
        r["parts"] = {k: round(ranks[k][t], 1) for k in SHORT_PARTS if t in ranks[k]}
    return sorted(cand.values(), key=lambda r: (-(r["score"] or 0), r["t"]))


# ----------------------------------------------------------------------------------------------- history
def basket_months(baskets, closes, bench, last_month):
    """baskets: [(period 'YYYY-MM-DD', [tickers])] oldest first; closes: {ticker: {'YYYY-MM': month-end close}};
    bench: {'YYYY-MM': close}. Each basket is held equal-weight (rebalanced every month) from two month-ends after its
    quarter until the next basket starts. -> [{m, basket, bench, n, period}] monthly, oldest first."""
    out = []
    for i, (period, names) in enumerate(baskets):
        start = month_add(period[:7], LAG_MONTHS)
        stop = month_add(baskets[i + 1][0][:7], LAG_MONTHS) if i + 1 < len(baskets) else month_add(last_month, 0)
        m = start
        while m < stop and m <= last_month:
            nxt = month_add(m, 1)
            if nxt > last_month:
                break
            rets = []
            for t in names:
                c = closes.get(t) or {}
                a, b = c.get(m), c.get(nxt)
                if a and b and a > 0:
                    r = b / a - 1.0
                    if -0.95 < r < 5.0:
                        rets.append(r)
            ba, bb = bench.get(m), bench.get(nxt)
            if rets and ba and bb:
                out.append({"m": nxt, "basket": sum(rets) / len(rets), "bench": bb / ba - 1.0, "n": len(rets), "period": period})
            m = nxt
    return out


def growth(rows, key):
    g, peak, out = 1.0, 1.0, []
    for r in rows:
        g *= 1.0 + r[key]
        peak = max(peak, g)
        out.append((round(g, 5), round(100.0 * (g / peak - 1.0), 2)))
    return out


def yearly(rows):
    by = {}
    for r in rows:
        y = r["m"][:4]
        e = by.setdefault(y, [1.0, 1.0, 0])
        e[0] *= 1.0 + r["basket"]
        e[1] *= 1.0 + r["bench"]
        e[2] += 1
    return [{"year": y, "basket": round(100.0 * (a - 1.0), 2), "bench": round(100.0 * (b - 1.0), 2),
             "spread": round(100.0 * (a - b), 2), "months": n} for y, (a, b, n) in sorted(by.items())]


def rolling12(rows):
    out = []
    for i in range(11, len(rows)):
        a = b = 1.0
        for r in rows[i - 11:i + 1]:
            a *= 1.0 + r["basket"]
            b *= 1.0 + r["bench"]
        out.append({"m": rows[i]["m"], "basket": round(100.0 * (a - 1.0), 2), "bench": round(100.0 * (b - 1.0), 2),
                    "spread": round(100.0 * (a - b), 2)})
    return out


def quarter_change(series, key):
    """[{period, key...}] -> the same rows with <key>_yoy: change against the same quarter a year before."""
    by = {r["period"]: r for r in series}
    for r in series:
        y = str(int(r["period"][:4]) - 1) + r["period"][4:]
        a, b = r.get(key), (by.get(y) or {}).get(key)
        r[key + "_yoy"] = round(a - b, 2) if a is not None and b is not None else None
    return series
