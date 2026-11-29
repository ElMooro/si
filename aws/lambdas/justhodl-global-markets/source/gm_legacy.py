"""Global Markets: the first engine's document, kept for the engines and pages that read it.

The fifteen funds, the fields and the arithmetic are the first engine's (1.0.0); _mean, _stdev and composite_analysis
below are its own lines, unchanged.  What changed is where the closes come from: the warehouse's end-of-day bank
instead of a provider asked on every run.  `current` is the last banked close (the first engine used a live quote) and
`change_1d_pct` is that close against the one before it.
"""
from datetime import datetime, timezone

HISTORY = 185           # the first engine kept the newest 185 daily rows of each fund


def _mean(xs):
    return sum(xs) / len(xs) if xs else 0.0


def _stdev(xs):
    if len(xs) < 2: return 0.0
    m = _mean(xs)
    return (sum((x - m) ** 2 for x in xs) / (len(xs) - 1)) ** 0.5


def composite_analysis(results):
    by_sym = {r["sym"]: r for r in results}
    spy = by_sym.get("SPY") or {}
    spy_5d = spy.get("ret_5d") or 0
    spy_20d = spy.get("ret_20d") or 0
    spy_60d = spy.get("ret_60d") or 0

    valid = [r for r in results if not r.get("err")]

    # Add RS-vs-SPY to each
    for r in valid:
        if r["sym"] == "SPY": continue
        for k in ("5d", "20d", "60d"):
            ret_etf = r.get(f"ret_{k}") or 0
            ret_spy = (spy.get(f"ret_{k}") or 0)
            r[f"rs_vs_spy_{k}"] = round(ret_etf - ret_spy, 2)

    # Top/bottom by 20d
    ranked_20d = sorted(valid, key=lambda x: x.get("ret_20d", -999) or -999, reverse=True)
    ranked_5d = sorted(valid, key=lambda x: x.get("ret_5d", -999) or -999, reverse=True)
    ranked_ytd = sorted(valid, key=lambda x: x.get("ret_ytd", -999) or -999, reverse=True)

    # Regional pair signals
    eem = by_sym.get("EEM", {}).get("ret_20d") or 0
    efa = by_sym.get("EFA", {}).get("ret_20d") or 0
    qqq = by_sym.get("QQQ", {}).get("ret_20d") or 0
    iwm = by_sym.get("IWM", {}).get("ret_20d") or 0

    pairs = {
        "qqq_minus_spy_20d": round(qqq - spy_20d, 2),  # tech leadership
        "iwm_minus_spy_20d": round(iwm - spy_20d, 2),  # small-cap leadership
        "eem_minus_spy_20d": round(eem - spy_20d, 2),  # EM vs US
        "efa_minus_spy_20d": round(efa - spy_20d, 2),  # DM ex-US vs US
        "eem_minus_efa_20d": round(eem - efa, 2),     # EM vs DM
    }

    # Composite regime
    n_positive_20d = sum(1 for r in valid if (r.get("ret_20d") or 0) > 0)
    n_total = len(valid)
    pct_positive = n_positive_20d / n_total if n_total else 0

    intl_avg = _mean([r.get("ret_20d") or 0 for r in valid
                       if r["sym"] not in ("SPY", "QQQ", "IWM", "ACWI") and not r.get("err")])
    us_intl_diff = spy_20d - intl_avg

    if pct_positive < 0.3:
        regime = "GLOBAL_BROAD_BEAR"
        signal = f"Only {n_positive_20d}/{n_total} regions positive 20d — broad risk-off"
    elif pct_positive < 0.5 and us_intl_diff > 3:
        regime = "US_LED_BULL"
        signal = f"US leading by {us_intl_diff:+.1f}pp over intl avg ({intl_avg:.1f}%) — narrow leadership"
    elif pct_positive < 0.5 and us_intl_diff < -3:
        regime = "ROW_LED_BULL"
        signal = f"ROW leading by {-us_intl_diff:+.1f}pp over US ({spy_20d:.1f}%) — rotation underway"
    elif pct_positive >= 0.7 and abs(us_intl_diff) <= 3:
        regime = "GLOBAL_BROAD_BULL"
        signal = f"{n_positive_20d}/{n_total} regions positive 20d, US-intl gap {us_intl_diff:+.1f}pp — synchronized advance"
    elif pct_positive >= 0.5 and us_intl_diff >= 3:
        regime = "US_LED_BULL"
        signal = f"US leading by {us_intl_diff:+.1f}pp — narrow but firm leadership"
    elif pct_positive >= 0.5 and us_intl_diff <= -3:
        regime = "ROW_LED_BULL"
        signal = f"ROW leading by {-us_intl_diff:+.1f}pp — possible US underperformance regime"
    else:
        regime = "DIVERGENT"
        signal = f"{n_positive_20d}/{n_total} positive · US vs intl spread {us_intl_diff:+.1f}pp — mixed signals"

    return {
        "ranked_20d": [{"sym": r["sym"], "name": r["name"], "region": r["region"],
                          "ret_20d": r.get("ret_20d"), "ret_5d": r.get("ret_5d"),
                          "ret_60d": r.get("ret_60d"), "ret_ytd": r.get("ret_ytd"),
                          "vol_60d_ann_pct": r.get("vol_60d_ann_pct"),
                          "rs_vs_spy_20d": r.get("rs_vs_spy_20d")}
                         for r in ranked_20d],
        "top_3_by_20d": [r["sym"] for r in ranked_20d[:3]],
        "bottom_3_by_20d": [r["sym"] for r in ranked_20d[-3:]],
        "top_3_by_5d": [r["sym"] for r in ranked_5d[:3]],
        "top_3_by_ytd": [r["sym"] for r in ranked_ytd[:3]],
        "pairs": pairs,
        "spy_20d": spy_20d,
        "intl_avg_20d": round(intl_avg, 2),
        "us_minus_intl_20d_pp": round(us_intl_diff, 2),
        "n_positive_20d": n_positive_20d,
        "n_total": n_total,
        "pct_positive": round(pct_positive * 100, 1),
        "composite_regime": regime,
        "composite_signal": signal,
    }


def analyze(meta, series, now=None):
    """One fund's row from its banked closes [(date, close)], by the first engine's formulas."""
    result = {"sym": meta["sym"], "name": meta["name"], "kind": meta["kind"], "region": meta["region"]}
    history = (series or [])[-HISTORY:]
    if len(history) < 30:
        result["err"] = f"insufficient history ({len(history)})"
        return result
    closes = [c for _, c in history]
    dates = [d for d, _ in history]

    def ret_pct(n):
        if len(closes) < n + 1: return None
        return round((closes[-1] / closes[-1-n] - 1) * 100, 2)

    cur_year = (now or datetime.now(timezone.utc)).year
    ytd_anchor = None
    for d, c in history:
        if d.startswith(str(cur_year)):
            ytd_anchor = c
            break
    daily_rets = []
    for i in range(1, min(60, len(closes))):
        prev = closes[-i-1]
        cur = closes[-i]
        if prev > 0: daily_rets.append((cur - prev) / prev)
    result.update({
        "current": round(closes[-1], 2),
        "change_1d_pct": round((closes[-1] / closes[-2] - 1) * 100, 2),
        "ret_5d": ret_pct(5),
        "ret_20d": ret_pct(20),
        "ret_60d": ret_pct(60),
        "ret_ytd": round((closes[-1] / ytd_anchor - 1) * 100, 2) if ytd_anchor else None,
        "vol_60d_ann_pct": round(_stdev(daily_rets) * (252 ** 0.5) * 100, 1) if daily_rets else None,
        "n_history_days": len(history),
        "last_date": dates[-1],
        "closes_last_60": [round(c, 2) for c in closes[-60:]],
        "dates_last_60": dates[-60:],
    })
    return result


def document(universe, funds, prior_regime, started, now):
    """The first engine's payload, key for key."""
    import time
    results = [analyze(m, funds.get(m["sym"]), now) for m in universe]
    composite = composite_analysis(results)
    by_sym = {r["sym"]: {k: v for k, v in r.items() if k not in ("closes_last_60", "dates_last_60")} for r in results}
    return {
        "generated_at": now.isoformat(),
        "generated_at_unix": int(now.timestamp()),
        "version": "2.0.0",
        "source": "the site's own end-of-day bank (data/warm/polygon-full/eod/), read by justhodl-global-markets; no provider is asked",
        "elapsed_seconds": round(time.time() - started, 1),
        "n_etfs": len(universe),
        "n_with_data": sum(1 for r in results if not r.get("err")),
        "n_with_err": sum(1 for r in results if r.get("err")),
        "by_sym": by_sym,
        "composite": composite,
        "composite_regime": composite["composite_regime"],
        "composite_signal": composite["composite_signal"],
        "regime_changed_from_prior": (prior_regime != composite["composite_regime"]) if prior_regime else False,
        "history_60d": {r["sym"]: {"dates": r.get("dates_last_60", []), "closes": r.get("closes_last_60", [])} for r in results if not r.get("err")},
    }
