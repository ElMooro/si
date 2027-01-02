"""justhodl-combined-score, assets side: the 53 markets (stock indexes and funds, sectors, Treasuries, credit, commodities,
currencies, crypto) scored every month end since 1996. Pure Python, no input or output.

build_assets(inp) -> dict with the board (today's read, S&P 500 first), the tools table (weights and tested edges), the record
(1996-2010 where the weights were set, 2011 onward untouched) and the monthly history of every asset's score."""
from __future__ import annotations

import math

import cs_core as C
import strict_test as S
import cs_universe as U
from short_rates import carry_forward

LIVE_MIN_DAYS = 3   # a running month is read live once it has this many trading days


def ewma_vol(rows, lam=0.94):
    """{month: annualised EWMA volatility (%) of daily log returns at the month's last day}."""
    rows = sorted((d, c) for d, c in rows if C.finite(c) and c > 0)
    out, var, prev = {}, None, None
    for d, c in rows:
        if prev is not None:
            r = math.log(c / prev)
            var = r * r if var is None else lam * var + (1 - lam) * r * r
            out[d[:7]] = math.sqrt(var * 252) * 100
        prev = c
    return out


def market_tools(inp, months):
    """{month: {tool: value}} for the market-wide tools, from raw series only (no fitted model)."""
    mk = inp.get("market") or {}
    tm = inp.get("timing") or {}
    out = {k: {} for k in months}
    vix = C.month_last(zip(mk.get("d", []), mk.get("vix", [])))
    rv = ewma_vol(inp.get("spx_daily") or [])
    for k in months:
        if k in vix and k in rv:
            out[k]["vrp"] = vix[k] - rv[k]
    sp = C.month_last(zip(mk.get("d", []), mk.get("spread_vs_1y", [])))
    for k, v in sp.items():
        if k in out:
            out[k]["credit"] = -v
    vts = C.month_last(zip(tm.get("d", []), tm.get("vts", [])))
    for k, v in vts.items():
        if k in out:
            out[k]["vts"] = -(v - 1.0)
    lq = C.month_last(zip(tm.get("d", []), tm.get("liq_ch", [])))
    for k, v in lq.items():
        if k in out:
            out[k]["liq"] = v
    ra = C.month_last(zip(tm.get("d", []), tm.get("rai", [])))
    for k, v in ra.items():
        if k in out:
            out[k]["rai"] = v
    sig = sorted(d for d, _ in (inp.get("blead_signals") or []) if isinstance(d, str))
    first = inp.get("blead_first")
    for i, k in enumerate(months):
        if first and k < first[:7]:
            continue
        win = set(months[max(0, i - 2):i + 1])
        out[k]["blead"] = 1.0 if any(d[:7] in win for d in sig) else 0.0
    return out


def asset_series(inp, months):
    """{id: monthly total returns}, the bill return per month, carry per asset, each asset's last close date."""
    bill = inp.get("bill") or {}              # {month: annual % (3-month bill, month average)}
    rf = {}
    for k in months:
        pk = None
        y, m = int(k[:4]), int(k[5:7])
        pk = "%04d-%02d" % (y - (m == 1), 12 if m == 1 else m - 1)
        if C.finite(bill.get(pk)):
            rf[k] = bill[pk] / 1200.0
    ylds = inp.get("yields") or {}            # {"5"/"10"/"30": {month: month-end yield %}}
    r3 = inp.get("r3") or {}                  # {cur: {month: 3-month rate %}} incl. USD
    rets, carry, last = {}, {}, {}

    usd = carry_forward(r3.get("USD") or {}, months)     # a rate older than 3 months is no reading
    for aid, _n, cls, src, sym in U.ASSETS:
        if src in ("bank", "ap"):
            rows = (inp.get("daily") or {}).get(sym) or []
            mc = C.month_closes(rows)
            if mc:
                last[aid] = max(v[0] for v in mc.values())
            rets[aid] = C.price_returns(mc)
        elif src == "fx":
            rows = (inp.get("fx") or {}).get(sym) or []
            rows = [(d, v if sym in U.USD_PER_UNIT else 1.0 / v) for d, v in rows if C.finite(v) and v > 0]
            mc = C.month_closes(rows)
            if mc:
                last[aid] = max(v[0] for v in mc.values())
            fr = carry_forward(r3.get(sym) or {}, months)
            gap_known = {}
            gap_now = {}
            for i, k in enumerate(months):
                if k in fr and k in usd:
                    gap_now[k] = fr[k] - usd[k]
                if i and months[i - 1] in gap_now:
                    gap_known[k] = gap_now[months[i - 1]]
            rets[aid] = C.fx_returns(mc, gap_known)
            carry[aid] = {k: v / 100.0 for k, v in gap_now.items()}
        elif src == "ust":
            y = ylds.get(sym) or {}
            rets[aid] = C.bond_returns(y, U.UST_DUR[sym])
            if y:
                last[aid] = (inp.get("yield_day") or {}).get(sym) or max(y)
            carry[aid] = {k: (y[k] - bill[k]) / 100.0 for k in y if C.finite(bill.get(k))}
        if aid in ("IEF", "TLT"):
            y = ylds.get("10" if aid == "IEF" else "30") or {}
            carry[aid] = {k: (y[k] - bill[k]) / 100.0 for k in y if C.finite(bill.get(k))}
    return rets, rf, carry, last


def build_assets(inp, today_month, live_closes=None):
    """inp: see lambda_function.read_inputs; today_month: the running calendar month 'YYYY-MM'. Months up to the last
    complete month are scored as of their month end; the running month is read live (latest close as if month end)."""
    last_full = None
    y, m = int(today_month[:4]), int(today_month[5:7])
    last_full = "%04d-%02d" % (y - (m == 1), 12 if m == 1 else m - 1)
    months = C.month_range("1993-01", today_month)
    rets, rf, carry, last = asset_series(inp, months)
    mkt = market_tools(inp, months)
    classes = {a[0]: a[2] for a in U.ASSETS}
    names = {a[0]: a[1] for a in U.ASSETS}
    panel, vols, fwd = {}, {}, {}
    for aid in rets:
        if len(rets[aid]) < C.VOL_MIN + 2:
            continue
        own, v = C.own_signals(rets[aid], rf, months, carry.get(aid))
        risky = classes[aid] in U.RISK_CLASSES
        for k in own:
            if risky:
                own[k].update(mkt.get(k, {}))
        panel[aid], vols[aid] = own, v
        fwd[aid] = C.forward(rets[aid], rf, v, months)
    tools = C.OWN_TOOLS + C.MARKET_TOOLS
    sc = C.standardize_fit(panel, tools, months)
    zp = {a: {k: {t: C.zval(s.get(t), sc.get(t)) for t in tools} for k, s in panel[a].items()} for a in panel}

    def mask(a, t):
        return t in C.OWN_TOOLS or classes[a] in U.RISK_CLASSES

    pay = C.tool_payoffs(zp, fwd, tools, months, mask)
    w, t_train = C.weights_from(pay)
    _, t_test = C.weights_from(pay, "2011-01", last_full)
    scores = {a: {k: C.score_of(z, w) for k, z in zp[a].items()} for a in zp}
    ref = sorted(v for a in scores for k, v in scores[a].items() if C.TRAIN_START <= k <= C.TRAIN_END)
    pct = {a: {k: C.percentile_of(ref, v) for k, v in scores[a].items()} for a in scores}
    record = test_record(pct, scores, fwd, rets, rf, months, last_full, classes)
    tools_out = []
    for t in tools:
        tr, te = t_train.get(t), t_test.get(t)
        verdict = "edge" if (C.finite(tr) and tr >= C.T_MIN and C.finite(te) and te >= 1.0) else (
            "faded" if (C.finite(tr) and tr >= C.T_MIN) else "none")
        tools_out.append({"id": t, "n": C.TOOL_NAMES[t], "kind": "own" if t in C.OWN_TOOLS else "market",
                          "w": round(w.get(t, 0.0), 4), "t_train": r3(tr), "t_test": r3(te), "verdict": verdict,
                          "scale": [r6(sc[t][0]), r6(sc[t][1])] if sc.get(t) else None})
    tools_out.sort(key=lambda x: -x["w"])
    board = []
    for aid, n, cls, _s, _sym in U.ASSETS:
        if aid not in pct:
            continue
        ks = sorted(k for k in pct[aid] if k <= today_month)
        if not ks:
            continue
        k = ks[-1]
        p = pct[aid][k]
        z = zp[aid][k]
        parts = sorted(({"t": t, "c": round(w[t] * z.get(t, 0.0), 3)} for t in w if w[t] > 0),
                       key=lambda x: -abs(x["c"]))
        prev = next((pct[aid][q] for q in reversed(ks[:-1]) if pct[aid].get(q) is not None), None)
        yago = pct[aid].get("%04d-%s" % (int(k[:4]) - 1, k[5:7]))
        board.append({"id": aid, "n": n, "c": cls, "month": k, "live": k == today_month, "score": p,
                      "read": C.read_of(p), "prev": prev, "chg_1m": r1(p - prev) if C.finite(p) and C.finite(prev) else None,
                      "chg_1y": r1(p - yago) if C.finite(p) and C.finite(yago) else None,
                      "parts": parts[:6], "as_of": last.get(aid)})
    spx = next((b for b in board if b["id"] == "SPY"), None)
    rest = sorted((b for b in board if b["id"] != "SPY"), key=lambda b: -(b["score"] if C.finite(b["score"]) else -1))
    board = ([spx] if spx else []) + rest
    hist = {a: [[k, pct[a][k]] for k in sorted(pct[a]) if k >= "1996-01" and pct[a][k] is not None] for a in pct}
    record["spx_verdict"] = spx_verdict(record.get("test"))
    record["curve"], record["years"] = top_third_curve(scores, rets, months, last_full)
    return {"board": board, "tools": tools_out, "weights": {t: round(v, 4) for t, v in w.items() if v > 0},
            "record": record, "history": hist, "names": names, "classes": classes,
            "ref_n": len(ref), "last_full": last_full}


def spx_verdict(te):
    """what the score did for the S&P 500 itself from 2011: held unless it read sell, against always held. edge = a better
    return for the risk, risk = only a smaller worst fall, none = neither. The verdict across all markets says nothing on it."""
    sp = (te or {}).get("spx") or {}
    h, r = sp.get("hold") or {}, sp.get("rule") or {}
    if not all(C.finite(x.get(k)) for x in (h, r) for k in ("sharpe", "mdd")):
        return None
    if r["sharpe"] > h["sharpe"] + 0.05:
        return "edge"
    return "risk" if r["mdd"] >= 0.8 * h["mdd"] and r["sharpe"] >= h["sharpe"] - 0.05 else "none"


def top_third_curve(scores, rets, months, last_full):
    """growth of 1 since 1996: the top third of markets by score each month (equal weight) against all markets."""
    lv_t, lv_a, curve, yrs = 1.0, 1.0, [], {}
    for k in months:
        if k < "1995-12" or k >= last_full:
            continue
        nk = C.next_month(k)
        live = [(scores[a][k], rets[a][nk]) for a in scores if C.finite(scores[a].get(k)) and C.finite(rets[a].get(nk))]
        if len(live) < 9:
            continue
        live.sort(key=lambda x: -x[0])
        n3 = max(3, len(live) // 3)
        rt, ra = C.mean([r for _, r in live[:n3]]), C.mean([r for _, r in live])
        lv_t *= 1 + rt
        lv_a *= 1 + ra
        curve.append([nk, round(lv_t, 4), round(lv_a, 4)])
        y = yrs.setdefault(nk[:4], [1.0, 1.0])
        y[0] *= 1 + rt
        y[1] *= 1 + ra
    return curve, [[y, round(v[0] - 1, 4), round(v[1] - 1, 4)] for y, v in sorted(yrs.items())]


def strict_top_third(scores, rets, months, last_full):
    """The fund risk officer's bar (aws/shared/strict_test.py, 2026-12-23) on the top third of markets: trading costs from the
    markets replaced each month (fund cost table), markets as they traded at the time (no survivors), and the luck bar."""
    rows = []
    for k in months:
        if not (C.TRAIN_START <= k <= last_full):
            continue
        nk = C.next_month(k)
        live = [(scores[a][k], rets[a][nk], a) for a in scores if C.finite(scores[a].get(k)) and C.finite(rets[a].get(nk))]
        if len(live) < 9:
            continue
        live.sort(key=lambda x: (-x[0], x[2]))
        n3 = max(3, len(live) // 3)
        rows.append((k, [a for _, _, a in live[:n3]], C.mean([r for _, r, _ in live[:n3]]), C.mean([r for _, r, _ in live])))
    try:
        return S.strict_record(rows, kind="funds", survivor="free", set_from=C.TRAIN_START,
                               note="markets, funds, bonds, commodities and coins as they traded each month")
    except Exception as e:  # noqa: BLE001 - never stop the daily file
        return {"error": str(e)[:200]}


def test_record(pct, scores, fwd, rets, rf, months, last_full, classes):
    out = {}
    for name, lo, hi in (("train", C.TRAIN_START, C.TRAIN_END), ("test", "2011-01", last_full)):
        ks = [k for k in months if lo <= k <= hi]
        ics, buckets = [], {"buy": [], "hold": [], "sell": []}
        spread_m = []
        for k in ks:
            xs, ys = [], []
            by = {"buy": [], "sell": []}
            for a in scores:
                s, y = scores[a].get(k), fwd[a].get(k)
                if C.finite(s) and C.finite(y):
                    xs.append(s)
                    ys.append(y)
                    rd = C.read_of(pct[a].get(k))
                    nk = C.next_month(k)
                    ex = rets[a].get(nk)
                    if rd and C.finite(ex):
                        buckets[rd].append(ex - (rf.get(nk) or 0.0))
                        if rd in by:
                            by[rd].append(y)
            ic = C.spearman(xs, ys)
            if C.finite(ic):
                ics.append(ic)
            if by["buy"] and by["sell"]:
                spread_m.append(C.mean(by["buy"]) - C.mean(by["sell"]))
        b = {r: {"n": len(v), "yearly": r4(C.mean(v) * 12) if v else None} for r, v in buckets.items()}
        # long or cash: each asset held unless its read is sell, against holding it
        lf, sp = [], None
        for a in scores:
            hold_r, rule_r = [], []
            for k in ks:
                nk = C.next_month(k)
                r = rets[a].get(nk)
                if not C.finite(r) or pct[a].get(k) is None:
                    continue
                c = rf.get(nk) or 0.0
                hold_r.append((r, c))
                rule_r.append((c if C.read_of(pct[a][k]) == "sell" else r, c))
            if len(hold_r) >= 60:
                h, ru = C.excess_perf(hold_r, None), C.excess_perf(rule_r, None)
                if h and ru:
                    lf.append((a, h, ru))
                    if a == "SPY":
                        sp = {"hold": h, "rule": ru}
        med = lambda xs: sorted(xs)[len(xs) // 2] if xs else None  # noqa: E731
        lfo = None
        if lf:
            lfo = {"markets": len(lf),
                   "sharpe": [med([h["sharpe"] for _, h, _ in lf if h["sharpe"] is not None]),
                              med([r["sharpe"] for _, _, r in lf if r["sharpe"] is not None])],
                   "mdd": [med([h["mdd"] for _, h, _ in lf]), med([r["mdd"] for _, _, r in lf])],
                   "sharpe_better_pct": round(100.0 * sum(1 for _, h, r in lf if (r["sharpe"] or 0) > (h["sharpe"] or 0)) / len(lf)),
                   "mdd_better_pct": round(100.0 * sum(1 for _, h, r in lf if r["mdd"] > h["mdd"]) / len(lf))}
        # top third of markets by score, equal weight, against all markets equal weight
        top, allm = [], []
        for k in ks:
            nk = C.next_month(k)
            live = [(scores[a][k], rets[a][nk]) for a in scores
                    if C.finite(scores[a].get(k)) and C.finite(rets[a].get(nk))]
            if len(live) < 9:
                continue
            live.sort(key=lambda x: -x[0])
            c = rf.get(nk) or 0.0
            n3 = max(3, len(live) // 3)
            top.append((C.mean([r for _, r in live[:n3]]), c))
            allm.append((C.mean([r for _, r in live]), c))
        out[name] = {"months": len(ks), "ic": r3(C.mean(ics)), "ic_t": r3(C.tstat(ics)),
                     "ic_pos_pct": round(100.0 * sum(1 for x in ics if x > 0) / len(ics)) if ics else None,
                     "buy_minus_sell_t": r3(C.tstat(spread_m)), "buckets": b, "long_or_cash": lfo, "spx": sp,
                     "top_third": C.excess_perf(top, None), "all_equal": C.excess_perf(allm, None)}
    out["strict"] = strict_top_third(scores, rets, months, last_full)
    te = out.get("test") or {}
    ok_ic = C.finite(te.get("ic_t")) and te["ic_t"] >= 2.0
    bk = te.get("buckets") or {}
    by_, sy = (bk.get("buy") or {}).get("yearly"), (bk.get("sell") or {}).get("yearly")
    spread_ok = C.finite(by_) and C.finite(sy) and by_ > sy
    lfo = te.get("long_or_cash") or {}
    cut = lfo.get("mdd") and lfo["mdd"][1] is not None and lfo["mdd"][0] is not None and lfo["mdd"][1] > lfo["mdd"][0] + 0.03
    out["verdict"] = "edge" if (ok_ic and spread_ok) else ("risk" if cut else "none")
    return out


def r1(x):
    return round(x, 1) if C.finite(x) else None


def r3(x):
    return round(x, 3) if C.finite(x) else None


def r4(x):
    return round(x, 4) if C.finite(x) else None


def r6(x):
    return round(x, 6) if C.finite(x) else None
