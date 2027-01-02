"""justhodl-quant-tools, second batch: plain series in, readings out. No input or output, no network.

build_more(series, srs_by_id, fred, stocks) adds to the board (per market: pain, correlation and crash link with the S&P 500,
CUSUM trend break) and returns the market-wide file data/quant-tools/market.json (volatility risk premium, credit spread trend,
absorption ratio, turbulence; daily since 1996, read by the chart panes and the page) and data/quant-tools/spx.json (S&P 500
daily closes since 1990, which the correlation pane lines up with the chart's own bars)."""
from __future__ import annotations

import bisect
import math

import qt_math as Q
import qt_more as M
import qt_records as R

START = "1996-01-01"
CREDIT_SID = "BAMLH0A3HYC"   # was BAA10Y (Moody's Baa minus the 10-year) until 2026-12-19

TURB_SET = ["^GSPC", "^RUT", "^NDX", "^N225", "^FTSE", "^GDAXI", "^HSI", "^GSPTSE", "GCUSD", "CLUSD", "HGUSD", "UST10Y", "DX-Y.NYB"]
# 41 large US stocks with daily history from before 1993 (the absorption ratio study set)
AR_SET = ["AAPL", "MSFT", "AMD", "INTC", "CSCO", "ORCL", "IBM", "ADBE", "QCOM", "TXN", "MU", "JPM", "BAC", "WFC", "C", "CVX",
          "COP", "SLB", "OXY", "JNJ", "PFE", "MRK", "UNH", "LLY", "KO", "PEP", "WMT", "COST", "HD", "LOW", "MCD", "NKE", "SBUX",
          "DIS", "BA", "CAT", "DE", "GE", "F", "T", "VZ"]


def r4(x, nd=4):
    return round(x, nd) if Q.finite(x) else None


def on_days(base_days, days, px, max_gap=5):
    """Closes on base_days (last close on or before each day, at most max_gap calendar days old), None otherwise."""
    import datetime as _dt
    out = []
    j = -1
    for d in base_days:
        while j + 1 < len(days) and days[j + 1] <= d:
            j += 1
        if j >= 0 and (_dt.date.fromisoformat(d) - _dt.date.fromisoformat(days[j])).days <= max_gap:
            out.append(px[j])
        else:
            out.append(None)
    return out


def logret(vals):
    out = [None]
    for a, b in zip(vals, vals[1:]):
        out.append(math.log(b / a) if (a and b and a > 0 and b > 0) else None)
    return out


def per_market(days, px, srs, spx_days, spx_r):
    """Pain, correlation / crash link with the S&P 500 and the CUSUM state for one market (daily closes)."""
    out = {}
    p = M.pain_stats(px, 252, 3)
    if p:
        out["pain"] = {"dd": r4(p["dd"]), "high_d": days[p["high_i"]], "mdd": r4(p["mdd"]), "ulcer": r4(p["ulcer"]),
                       "ret3": r4(p["ret3"]), "martin": r4(p["martin"], 2), "sortino": r4(p["sortino"], 2),
                       "calmar": r4(p["calmar"], 2), "mdd3": r4(p["mdd3"])}
    x = logret(on_days(spx_days, days, px))
    cf = M.corr_forecast(x, spx_r)
    lk = M.crash_link(x, spx_r)
    y1 = M.rolling_corr(x, spx_r, 252)
    if cf and cf[-1] is not None:
        out["corr"] = {"forecast": r4(cf[-1], 3), "last_year": r4(y1[-1], 3) if y1[-1] is not None else None}
        if lk:
            out["corr"].update({"capture": r4(lk["capture"], 2), "dbeta": r4(lk["dbeta"], 2), "beta": r4(lk["beta"], 2),
                                "tail": r4(lk["tail"], 2)})
    if srs and srs.get("h"):
        r, h = srs["r"], srs["h"]
        z = [r[i] / math.sqrt(h[i]) if (Q.finite(r[i]) and h[i]) else None for i in range(len(r))]
        st, sp, sn = M.cusum_state(z)
        since = 0
        for i in range(len(st) - 1, 0, -1):
            if st[i] != st[-1]:
                break
            since += 1
        out["cusum"] = {"state": st[-1], "up": r4(sp[-1], 2), "down": r4(sn[-1], 2), "h": M.CUSUM_H, "days": since,
                        "since": days[len(days) - 1 - since] if since < len(days) else days[0]}
    return out


def market_file(series, fred, stocks, spx_srs):
    """The market-wide daily file: volatility risk premium, credit spread trend, absorption ratio and turbulence."""
    gd, gv = series.get("^GSPC", ([], []))
    if len(gd) < 3000:
        return None
    days = gd
    rS = Q.log_returns(gv)
    out = {"engine": "justhodl-quant-tools", "as_of": days[-1], "now": {}}
    # --- volatility risk premium: VIX^2 - GARCH 21-day variance (both yearly %^2), on S&P 500 days
    vix = dict((d, v) for d, v in (fred.get("VIXCLS") or []) if Q.finite(v))
    vk = sorted(vix)
    tr = [rS[i] for i in range(len(rS)) if Q.finite(rS[i]) and days[i] >= START]
    fit = Q.garch_fit(tr)
    vrp, vx, g21 = [None] * len(days), [None] * len(days), [None] * len(days)
    if fit and vk:
        h, _ = Q.garch_filter(rS, fit["omega"], fit["alpha"], fit["beta"])
        for i in range(len(days)):
            if not h[i]:
                continue
            hn = fit["omega"] + fit["alpha"] * (rS[i] ** 2 if Q.finite(rS[i]) else h[i]) + fit["beta"] * h[i]
            g = math.sqrt(Q.garch_horizon_var(hn, fit["omega"], fit["alpha"], fit["beta"], 21) / 21 * 252) * 100
            j = bisect.bisect_right(vk, days[i]) - 1
            if j < 0 or days[i] > vk[-1]:
                continue                    # the VIX of a day comes a day late: yesterday's VIX is not today's
            import datetime as _dt
            if (_dt.date.fromisoformat(days[i]) - _dt.date.fromisoformat(vk[j])).days > 5:
                continue
            vx[i], g21[i] = vix[vk[j]], g
            vrp[i] = vix[vk[j]] ** 2 - g * g
    # --- credit spread trend
    # CCC & lower high-yield spread (Khalid, 2026-12-19 14:37 UTC: "In the credit spread trebd instead of baa use below CCC")
    cs = dict((d, v) for d, v in (fred.get(CREDIT_SID) or []) if Q.finite(v))
    ck = sorted(cs)
    spread = []
    for d in days:
        j = bisect.bisect_right(ck, d) - 1
        spread.append(cs[ck[j]] if j >= 0 and d <= ck[-1] else None)
    ctr = M.credit_trend(spread)
    # --- turbulence across 13 markets
    cols = []
    for k in TURB_SET:
        dk, vk2 = series.get(k, ([], []))
        cols.append(logret(on_days(days, dk, vk2)) if dk else [None] * len(days))
    turb = None
    if all(sum(1 for v in c if v is not None) > 3000 for c in cols):
        rows = [[c[i] for c in cols] for i in range(len(days))]
        turb = M.expanding_pct(M.smooth(M.turbulence(rows), M.TURB_SMOOTH))
    # --- absorption ratio across 41 large US stocks
    ar = sh = None
    have = [s for s in AR_SET if s in stocks and len(stocks[s][0]) > 3000]
    if len(have) >= 30:
        cols = [logret(on_days(days, stocks[s][0], stocks[s][1], max_gap=4)) for s in have]
        rows = [[c[i] for c in cols] for i in range(len(days))]
        ar = M.absorption(rows)
        sh = M.ar_shift(ar)
    # --- the daily file from 1996
    i0 = next((i for i, d in enumerate(days) if d >= START), 0)
    out["d"] = days[i0:]
    out["vrp"] = [r4(v, 1) for v in vrp[i0:]]
    out["vix"] = [r4(v, 2) for v in vx[i0:]]
    out["garch21"] = [r4(v, 2) for v in g21[i0:]]
    out["spread"] = [r4(v, 2) for v in spread[i0:]]
    out["spread_vs_1y"] = [r4(v, 3) for v in ctr[i0:]]
    out["turb_pct"] = [r4(v, 1) for v in turb[i0:]] if turb else []
    out["ar"] = [r4(v, 4) for v in ar[i0:]] if ar else []
    out["ar_shift"] = [r4(v, 2) for v in sh[i0:]] if sh else []
    out["ar_markets"] = len(have)

    def last(arr):
        for v in reversed(arr or []):
            if v is not None:
                return v
        return None

    def pct_of(arr, v):
        xs = sorted(a for a in arr if a is not None)
        return round(100.0 * bisect.bisect_right(xs, v) / len(xs), 1) if xs and v is not None else None
    def last_day(arr):
        return next((out["d"][i] for i in range(len(arr) - 1, -1, -1) if arr[i] is not None), None)
    v_now = last(out["vrp"])
    out["now"]["vrp"] = {"vrp": v_now, "vix": last(out["vix"]), "garch21": last(out["garch21"]), "pct": pct_of(out["vrp"], v_now), "d": last_day(out["vrp"]),
                         "hold": (v_now is not None and v_now > 0)}
    c_now = last(out["spread_vs_1y"])
    out["credit_series"] = {"id": CREDIT_SID, "name": "ICE BofA CCC & lower US high yield spread (option-adjusted, %)",
                            "from": next((days[i] for i, v in enumerate(spread) if v is not None), None)}
    out["now"]["credit"] = {"spread": last(out["spread"]), "vs_1y": c_now, "widening": (c_now is not None and c_now > 0), "d": last_day(out["spread_vs_1y"]),
                            "pct": pct_of(out["spread"], last(out["spread"]))}
    out["now"]["fragility"] = {"ar": last(out["ar"]), "ar_shift": last(out["ar_shift"]), "turb_pct": last(out["turb_pct"]),
                               "markets": len(have)}
    return out


def build_more(series, srs_by_id, fred, stocks, board):
    """Adds the per-market readings to each board row in place; returns (market file, S&P 500 closes file, notes)."""
    notes = {}
    gd, gv = series.get("^GSPC", ([], []))
    spx_days = [d for d in gd if d >= "1990-01-01"]
    spx_px = gv[len(gd) - len(spx_days):]
    spx_r = logret(spx_px)
    for row in board:
        days, px = series.get(row["id"], ([], []))
        if len(days) < 400:
            continue
        try:
            row.update(per_market(days, px, srs_by_id.get(row["id"]), spx_days, spx_r))
        except Exception as e:  # noqa: BLE001 - one market never stops the board
            notes[row["id"]] = "second batch: %s" % type(e).__name__
    mk = None
    try:
        mk = market_file(series, fred, stocks, srs_by_id.get("SPY"))
    except Exception as e:  # noqa: BLE001
        notes["market"] = "market file: %s %s" % (type(e).__name__, str(e)[:120])
    spx = {"engine": "justhodl-quant-tools", "as_of": spx_days[-1] if spx_days else None, "d": spx_days,
           "c": [r4(v, 2) for v in spx_px]} if spx_days else None
    if mk is not None:
        mk["record"] = {k: R.RECORD_MORE[k]["verdict"] for k in R.TOOLS_MORE}
    return mk, spx, notes
