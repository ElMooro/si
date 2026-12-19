"""justhodl-combined-score, stocks side: the S&P 500 members scored every month end since 1996. Pure Python, no I/O.

Inputs per stock: the picking models' monthly ranks (value+momentum+quality blend and the defensive blend, both percentiles
among the members that month, from data/pick-models/s/<T>.json) and the stock's own monthly dividend-adjusted closes (the
asset picker's bank). The same rule as the assets side: each tool on a 1996-2010 z-scale, weighted by its 1996-2010
t-statistic (payoff = tool x next month's return over the members' average, divided by the stock's volatility), frozen,
checked on 2011 onward. Ranks are within the month: buy = top fifth of members, sell = bottom fifth (the picking models'
tested cut).

Honest limit: the members are today's (the picking models keep symbol files for current members only), so the early years
carry survivorship; the test compares top and bottom fifths of the same group, which the bias touches far less than the
level of returns."""
from __future__ import annotations

import cs_core as C

STOCK_TOOLS = ["vmq", "def", "mom", "trend", "high", "rev", "lowvol"]
NAMES = {"vmq": "Value + momentum + quality blend (picking models)", "def": "Defensive blend (picking models)",
         "mom": "12-1 month momentum", "trend": "Price against its 10-month average", "high": "Distance from the 12-month high",
         "rev": "Last month's move, reversed", "lowvol": "Calm against its own history"}
BUY = 80.0
SELL = 20.0


def build_stocks(stocks, rf, today_month):
    """stocks: {T: {"closes": {month: (date, close)}, "ranks": {month: (vmq, def)}, "name", "sector"}}."""
    months = C.month_range("1994-01", today_month)
    y, m = int(today_month[:4]), int(today_month[5:7])
    last_full = "%04d-%02d" % (y - (m == 1), 12 if m == 1 else m - 1)
    rets, panel, vols = {}, {}, {}
    for t, s in stocks.items():
        r = C.price_returns(s.get("closes") or {})
        if len(r) < C.VOL_MIN + 2:
            continue
        own, v = C.own_signals(r, rf, months)
        for k, (vq, df) in (s.get("ranks") or {}).items():
            if k in own:
                if C.finite(vq):
                    own[k]["vmq"] = vq
                if C.finite(df):
                    own[k]["def"] = df
        rets[t], panel[t], vols[t] = r, own, v
    # target: next month's return over the members' average that month, over the stock's volatility
    avg = {}
    for k in months:
        xs = [rets[t][k] for t in rets if C.finite(rets[t].get(k))]
        if len(xs) >= 20:
            avg[k] = C.mean(xs)
    fwd = {}
    for t in rets:
        f = {}
        for k, nk in zip(months, months[1:]):
            if k in vols[t] and C.finite(rets[t].get(nk)) and nk in avg:
                f[k] = (rets[t][nk] - avg[nk]) / vols[t][k]
        fwd[t] = f
    sc = C.standardize_fit(panel, STOCK_TOOLS, months)
    zp = {t: {k: {x: C.zval(s.get(x), sc.get(x)) for x in STOCK_TOOLS} for k, s in panel[t].items()} for t in panel}
    pay = C.tool_payoffs(zp, fwd, STOCK_TOOLS, months)
    w, t_train = C.weights_from(pay)
    _, t_test = C.weights_from(pay, "2011-01", last_full)
    raw = {t: {k: C.score_of(z, w) for k, z in zp[t].items() if "vmq" in panel[t][k]} for t in zp}
    # cross-sectional percentile each month
    pct = {t: {} for t in raw}
    for k in months:
        live = [(raw[t][k], t) for t in raw if C.finite(raw[t].get(k))]
        if len(live) < 20:
            continue
        live.sort()
        n = len(live)
        for i, (_, t) in enumerate(live):
            pct[t][k] = round(100.0 * (i + 0.5) / n, 1)
    record = {}
    for name, lo, hi in (("train", C.TRAIN_START, C.TRAIN_END), ("test", "2011-01", last_full)):
        top, bot, allm, vmq_top, ics = [], [], [], [], []
        for k in [q for q in months if lo <= q <= hi]:
            nk = C.next_month(k)
            live = [(pct[t][k], rets[t][nk], panel[t][k].get("vmq")) for t in pct
                    if pct[t].get(k) is not None and C.finite(rets[t].get(nk))]
            if len(live) < 50:
                continue
            c = rf.get(nk) or 0.0
            top.append((C.mean([r for p, r, _ in live if p >= BUY]), c))
            bot.append((C.mean([r for p, r, _ in live if p <= SELL]), c))
            allm.append((C.mean([r for _, r, _ in live]), c))
            vq = [r for _, r, v in live if C.finite(v) and v >= BUY]
            if vq:
                vmq_top.append((C.mean(vq), c))
            ic = C.spearman([p for p, _, _ in live], [r for _, r, _ in live])
            if C.finite(ic):
                ics.append(ic)
        record[name] = {"top_fifth": C.excess_perf(top, None), "bottom_fifth": C.excess_perf(bot, None),
                        "all_equal": C.excess_perf(allm, None), "vmq_top_fifth": C.excess_perf(vmq_top, None),
                        "ic": round(C.mean(ics), 3) if ics else None, "ic_t": round(C.tstat(ics), 2) if C.tstat(ics) else None,
                        "months": len(allm)}
    te = record.get("test") or {}
    tp, al, vq = (te.get("top_fifth") or {}), (te.get("all_equal") or {}), (te.get("vmq_top_fifth") or {})
    beats_all = C.finite(tp.get("cagr")) and C.finite(al.get("cagr")) and tp["cagr"] > al["cagr"]
    record["verdict"] = "edge" if (beats_all and C.finite(te.get("ic_t")) and te["ic_t"] >= 2.0) else (
        "risk" if (C.finite(tp.get("mdd")) and C.finite(al.get("mdd")) and tp["mdd"] > al["mdd"] + 0.03) else "none")
    record["beats_vmq"] = bool(C.finite(tp.get("cagr")) and C.finite(vq.get("cagr")) and tp["cagr"] > vq["cagr"])
    tools = []
    for x in STOCK_TOOLS:
        tr, ts = t_train.get(x), t_test.get(x)
        tools.append({"id": x, "n": NAMES[x], "w": round(w.get(x, 0.0), 4), "t_train": round(tr, 3) if C.finite(tr) else None,
                      "t_test": round(ts, 3) if C.finite(ts) else None,
                      "verdict": "edge" if (C.finite(tr) and tr >= C.T_MIN and C.finite(ts) and ts >= 1.0) else (
                          "faded" if (C.finite(tr) and tr >= C.T_MIN) else "none")})
    tools.sort(key=lambda x: -x["w"])
    rows = []
    for t, s in stocks.items():
        if not pct.get(t):
            continue
        k = max(pct[t])
        p = pct[t][k]
        z = zp[t][k]
        prev = pct[t].get(next((q for q in sorted(pct[t], reverse=True) if q < k), ""))
        rows.append({"t": t, "n": s.get("name"), "sector": s.get("sector"), "month": k, "score": p,
                     "read": "buy" if p >= BUY else ("sell" if p <= SELL else "hold"),
                     "chg_1m": round(p - prev, 1) if C.finite(prev) else None,
                     "vmq": panel[t][k].get("vmq"), "def": panel[t][k].get("def"),
                     "parts": sorted(({"t": x, "c": round(w[x] * z.get(x, 0.0), 3)} for x in w if w[x] > 0),
                                     key=lambda q: -abs(q["c"]))[:4]})
    rows.sort(key=lambda r: -r["score"])
    hist = {t: [[k, pct[t][k]] for k in sorted(pct[t]) if k >= "1996-01"] for t in pct if pct[t]}
    return {"rows": rows, "tools": tools, "weights": {x: round(v, 4) for x, v in w.items() if v > 0},
            "record": record, "history": hist, "members": len(rows)}
