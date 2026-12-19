"""justhodl-combined-score: puts together the markets for the trend-fund replica and the funds for the simple trend rule,
then runs cs_cta. Pure Python, no I/O."""
from __future__ import annotations

import cs_assets as A
import cs_core as C
import cs_cta as T
import cs_universe as U


def _market(inp, mk, months, rf):
    """monthly return over cash for one replica market."""
    if mk.startswith("UST"):
        y = (inp.get("yields") or {}).get(mk[3:-1]) or {}
        r = C.bond_returns(y, U.UST_DUR.get(mk[3:-1], 8.3))
    elif mk.startswith("FX:"):
        cur = mk[3:]
        rows = (inp.get("fx") or {}).get(cur) or []
        rows = [(d, v if cur in U.USD_PER_UNIT else 1.0 / v) for d, v in rows if C.finite(v) and v > 0]
        r3 = inp.get("r3") or {}
        own, usd = r3.get(cur) or {}, r3.get("USD") or {}
        gap, cur_o, cur_u = {}, None, None
        for i, k in enumerate(months):
            if i:
                pk = months[i - 1]
                cur_o = own.get(pk, cur_o)
                cur_u = usd.get(pk, cur_u)
                if cur_o is not None and cur_u is not None:
                    gap[k] = cur_o - cur_u
        # the currency's excess return over dollar cash = price change + the rate gap
        return C.fx_returns(C.month_closes(rows), gap)
    else:
        r = C.price_returns(C.month_closes((inp.get("daily") or {}).get(mk) or []))
        return r   # index and commodity price changes stand in for futures returns (which are already over cash)
    return {k: v - (rf.get(k) or 0.0) for k, v in r.items()}


def build_trend(inp, today_month, asset_rets, rf, spx_rets):
    y, m = int(today_month[:4]), int(today_month[5:7])
    last_full = "%04d-%02d" % (y - (m == 1), 12 if m == 1 else m - 1)
    months = C.month_range("1993-01", last_full)
    excess = {}
    for mk in U.CTA:
        r = _market(inp, mk, months, rf)
        if len(r) >= 36:
            excess[mk] = r
    book, pos, scale = T.replica(excess, months)
    lo, _, _ = T.replica(excess, months, long_only=True)
    rec = T.summary(book, spx_rets, rf, last_full)
    rec_lo = T.summary(lo, spx_rets, rf, last_full)
    last_k = max(pos) if pos else None
    now = []
    if last_k:
        for mk, p in sorted(pos[last_k].items(), key=lambda x: -abs(x[1])):
            lev = scale.get(C.next_month(last_k)) or (scale[max(scale)] if scale else 1.0)
            now.append({"m": mk, "pos": round(p * lev, 4),
                        "side": "long" if p > 0 else ("short" if p < 0 else "flat"),
                        "sector": next((v for pre, v in U.CTA_SECTOR.items() if mk.startswith(pre)), "commodity")})
    # simple trend for funds: real fund when listed, the proxy before
    funds = {}
    for f, proxy in U.TREND_FUNDS:
        real = asset_rets.get(f) or {}
        prox = asset_rets.get(proxy) or {}
        start = min(real) if real else None
        spliced = {k: v for k, v in prox.items() if start is None or k < start}
        spliced.update(real)
        if spliced:
            funds[f] = spliced
    fb, fb_now = T.faber(funds, rf, months + [today_month])
    fb = {k: v for k, v in fb.items() if k <= last_full}
    ew = {}
    for k in months:
        legs = [funds[f][k] for f in funds if C.finite(funds[f].get(k))]
        if len(legs) >= 3:
            ew[k] = C.mean(legs)
    rec_fb = T.summary(fb, spx_rets, rf, last_full, cash_based=True)
    rec_ew = T.summary(ew, spx_rets, rf, last_full, cash_based=True)
    rec_spx = T.summary(spx_rets, spx_rets, rf, last_full, cash_based=True)
    verdict = "none"
    tr, te = (rec or {}).get("train") or {}, (rec or {}).get("test") or {}
    if C.finite(te.get("sharpe")) and te["sharpe"] >= 0.3 and C.finite(tr.get("sharpe")) and tr["sharpe"] >= 0.3:
        verdict = "edge"
    elif (rec or {}).get("corr_spx") is not None and rec["corr_spx"] < 0.2:
        verdict = "risk"
    return {"replica": rec, "long_only": rec_lo, "markets": sorted(excess), "positions": now, "positions_month": last_k,
            "faber": rec_fb, "faber_equal": rec_ew, "spx": rec_spx, "faber_now": fb_now,
            "funds": [[f, p] for f, p in U.TREND_FUNDS], "verdict": verdict}
