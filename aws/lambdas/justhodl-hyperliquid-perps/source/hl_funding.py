"""hl_funding · pure builder for data/crypto-funding.json from Hyperliquid (no I/O).

data/crypto-funding.json was written by justhodl-crypto-funding (OKX) until Sep 9 2026; that engine
was retired as a duplicate of this one. Seven engines and the /funding/ page still read the file, so
this module rebuilds it in the same shape from Hyperliquid's free public API:

  metaAndAssetCtxs   current hourly funding, open interest, mark / oracle / previous-day price
  fundingHistory     each coin's hourly funding for the last 20 days (z-score, means, momentum)
  predictedFundings  next funding on Hyperliquid, Binance and Bybit (cross-venue view)

Units. Hyperliquid funds every hour. current_funding_rate stays the venue's own hourly fraction
(funding_interval_hours 1). Every comparison (regimes, z-scores, means, current_funding_pct, the
thresholds) uses the 8-hour equivalent (hourly x 8), the same basis the OKX file used, so the
readers' thresholds keep their meaning. annualized_pct = hourly x 24 x 365 x 100.
"""
import math
from datetime import datetime, timezone

VERSION = "2.0.0"
SOURCE = "Hyperliquid api.hyperliquid.xyz/info (metaAndAssetCtxs + fundingHistory + predictedFundings)"
CORE = ["BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX", "LINK", "SUI", "HYPE", "LTC"]
N_COINS = 16
HISTORY_DAYS = 20

# Thresholds per 8h funding fraction (same as the OKX file).
HIGHLY_BULL, BULL, BEAR, HIGHLY_BEAR = 0.0003, 0.0001, -0.0001, -0.0003
VENUES = {"HlPerp": "Hyperliquid", "BinPerp": "Binance", "BybitPerp": "Bybit"}


def _f(x):
    try:
        v = float(x)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError):
        return None


def _mean(xs):
    return sum(xs) / len(xs) if xs else None


def _sd(xs):
    if len(xs) < 2:
        return None
    m = _mean(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def coin_rows(universe, ctxs):
    """Name -> current row from metaAndAssetCtxs. Delisted coins are skipped."""
    rows = {}
    for i, u in enumerate(universe or []):
        if i >= len(ctxs or []) or not isinstance(u, dict) or u.get("isDelisted"):
            continue
        c = ctxs[i] or {}
        name = u.get("name")
        mark, oracle, prev = _f(c.get("markPx")), _f(c.get("oraclePx")), _f(c.get("prevDayPx"))
        rate, oi = _f(c.get("funding")), _f(c.get("openInterest"))
        if not name or rate is None or not mark:
            continue
        rows[name] = {
            "coin": name, "rate_1h": rate, "mark": mark, "oracle": oracle,
            "oi_usd": (oi or 0.0) * mark, "oi_ccy": oi,
            "change_24h_pct": round((mark / prev - 1) * 100, 2) if prev else None,
            "premium_bps": round(_f(c.get("premium")) * 1e4, 1) if _f(c.get("premium")) is not None else None,
            "day_vol_usd": _f(c.get("dayNtlVlm")),
        }
    return rows


def pick_coins(rows, n=N_COINS):
    """The core list (where listed) then the largest open interest, n coins in all."""
    picked = [c for c in CORE if c in rows]
    for name, _ in sorted(rows.items(), key=lambda kv: -kv[1]["oi_usd"]):
        if len(picked) >= n:
            break
        if name not in picked:
            picked.append(name)
    return picked[:n]


def history_rates(items):
    """fundingHistory rows -> [(ms, hourly rate)] oldest first, one per hour."""
    seen = {}
    for it in items or []:
        if not isinstance(it, dict):
            continue
        t, r = _f(it.get("time")), _f(it.get("fundingRate"))
        if t is None or r is None:
            continue
        seen[int(t // 3600000)] = (int(t), r)
    return [seen[k] for k in sorted(seen)]


def funding_stats(hist, rate_1h):
    """8h-equivalent mean / sd / z over the history; 5-period = last 40 hours."""
    r8 = [r * 8 for _, r in hist]
    cur8 = rate_1h * 8
    out = {"normalized_funding_rate_8h": cur8, "n_history_periods": len(r8),
           "funding_30p_mean": None, "funding_5p_mean": None, "funding_momentum": None,
           "funding_30p_stdev": None, "funding_z_score": None}
    if len(r8) >= 48:
        m, sd = _mean(r8), _sd(r8)
        m5 = _mean(r8[-40:])
        out.update(funding_30p_mean=m, funding_30p_stdev=sd, funding_5p_mean=m5, funding_momentum=m5 - m,
                   funding_z_score=round((cur8 - m) / sd, 2) if sd else 0.0)
    return out


def daily_history(hist):
    """Hourly history -> [[YYYY-MM-DD, annualized %]] (day mean), full days only."""
    days = {}
    for ms, r in hist:
        d = datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
        days.setdefault(d, []).append(r)
    return [[d, round(_mean(v) * 24 * 365 * 100, 2)] for d, v in sorted(days.items()) if len(v) >= 20]


def venue_rates(predicted):
    """predictedFundings -> coin -> {venue: annualized %}. A venue is used only when its interval is known."""
    out, missing = {}, 0
    for item in predicted or []:
        if not (isinstance(item, (list, tuple)) and len(item) == 2):
            continue
        coin, venues = item
        row = {}
        for v in venues or []:
            if not (isinstance(v, (list, tuple)) and len(v) == 2) or not isinstance(v[1], dict):
                continue
            name, d = v
            if name not in VENUES:
                continue
            rate = _f(d.get("fundingRate"))
            hours = _f(d.get("fundingIntervalHours"))
            if hours is None and name == "HlPerp":
                hours = 1.0
            if rate is None:
                continue
            if not hours or hours <= 0 or hours > 24:
                missing += 1
                continue
            row[VENUES[name]] = round(rate / hours * 24 * 365 * 100, 2)
        if row:
            out[coin] = row
    return out, missing


def coin_regime(r8):
    if r8 > HIGHLY_BULL:
        return "HIGHLY_BULLISH_LEVERAGE"
    if r8 > BULL:
        return "BULLISH_LEVERAGE"
    if r8 > BEAR:
        return "BALANCED"
    if r8 > HIGHLY_BEAR:
        return "BEARISH_LEVERAGE"
    return "HIGHLY_BEARISH_LEVERAGE"


def composite(valid):
    rates = [r["normalized_funding_rate_8h"] for r in valid]
    oi_total = sum(r["oi_usd"] for r in valid)
    vw = sum(r["normalized_funding_rate_8h"] * r["oi_usd"] for r in valid) / oi_total if oi_total > 0 else _mean(rates)
    s = sorted(rates)
    med = (s[(len(s) - 1) // 2] + s[len(s) // 2]) / 2
    disp = max(rates) - min(rates)
    zs = [r["funding_z_score"] for r in valid if r["funding_z_score"] is not None]
    n_hb = sum(1 for r in valid if r["regime"] == "HIGHLY_BULLISH_LEVERAGE")
    n_hbe = sum(1 for r in valid if r["regime"] == "HIGHLY_BEARISH_LEVERAGE")
    vw_ann = vw * 3 * 365 * 100
    if n_hb >= 3:
        reg, sig = "EUPHORIC_LEVERAGE", "%d coins at extreme bullish funding: long squeeze risk is high" % n_hb
    elif n_hbe >= 3:
        reg, sig = "CAPITULATION_LEVERAGE", "%d coins at extreme bearish funding: short squeeze setup" % n_hbe
    elif vw_ann > 20:
        reg, sig = "BULLISH_LEVERAGE_DOMINANT", "Most money is leveraged long: trend higher, with pullback risk on news"
    elif vw_ann < -20:
        reg, sig = "BEARISH_LEVERAGE_DOMINANT", "Most money is leveraged short: short squeeze risk on good news"
    elif disp > 0.0010:
        reg, sig = "HIGH_DISPERSION", "Coins disagree on funding: trade single coins, not the whole market"
    else:
        reg, sig = "BALANCED", "Funding balanced across coins: no major positioning tilt"
    mc = {
        "n_coins_analyzed": len(valid), "n_interval_unknown": 0, "status": "READY",
        "vw_funding_per_8h": round(vw, 7), "vw_funding_annualized_pct": round(vw_ann, 2),
        "median_funding_per_8h": round(med, 7), "median_funding_annualized_pct": round(med * 3 * 365 * 100, 2),
        "funding_max": round(max(rates), 7), "funding_min": round(min(rates), 7),
        "funding_dispersion_pp": round(disp * 100, 4),
        "funding_weighting_basis": "open_interest_usd" if oi_total > 0 else "equal_weight_no_valid_oi",
        "total_oi_usd_billions": round(oi_total / 1e9, 2),
        "n_extreme_long_positioning": sum(1 for z in zs if z > 2),
        "n_extreme_short_positioning": sum(1 for z in zs if z < -2),
        "n_highly_bullish_leverage": n_hb, "n_highly_bearish_leverage": n_hbe,
        "n_bullish": sum(1 for r in valid if "BULLISH" in r["regime"]),
        "n_bearish": sum(1 for r in valid if "BEARISH" in r["regime"]),
        "oi_scope": "Hyperliquid perpetuals only (not all exchanges)",
    }
    return mc, reg, sig


def build_doc(rows, histories, predicted, prior_regime, now, elapsed_s=0.0, total_oi_usd=None):
    """rows: coin_rows() for the picked coins; histories: coin -> fundingHistory items."""
    venues, venue_missing = venue_rates(predicted)
    coins, valid = list(rows), []
    for c in coins:
        r = rows[c]
        hist = history_rates(histories.get(c))
        st = funding_stats(hist, r["rate_1h"])
        r.update(st)
        r["regime"] = coin_regime(st["normalized_funding_rate_8h"])
        r["crowding_flag"] = st["funding_z_score"] is not None and abs(st["funding_z_score"]) > 2
        r["history_daily"] = daily_history(hist)
        valid.append(r)
    if not valid:
        return None
    mc, reg, sig = composite(valid)
    if total_oi_usd:
        mc["venue_total_oi_usd_billions"] = round(total_oi_usd / 1e9, 2)
    squeeze = sorted([r for r in valid if r["funding_z_score"] is not None],
                     key=lambda r: -abs(r["funding_z_score"]))[:5]

    def r7(v):
        return round(v, 7) if v is not None else None

    by_coin = {}
    for r in sorted(valid, key=lambda r: -r["oi_usd"]):
        by_coin[r["coin"]] = {
            "instId": r["coin"] + "-USD-PERP", "venue": "Hyperliquid",
            "current_funding_rate": r["rate_1h"], "funding_interval_hours": 1, "interval_source": "venue_schedule",
            "funding_interval_source": "venue_schedule", "funding_rate_units": "fraction_per_observed_interval",
            "current_funding_pct": round(r["normalized_funding_rate_8h"] * 100, 5),
            "current_funding_pct_basis": "per 8 hours (hourly rate x 8)",
            "funding_moments_units": "fraction_per_8h_equivalent",
            "normalized_funding_rate_8h": r7(r["normalized_funding_rate_8h"]),
            "annualized_pct": round(r["rate_1h"] * 24 * 365 * 100, 2),
            "funding_z_score": r["funding_z_score"], "funding_5p_mean": r7(r["funding_5p_mean"]),
            "funding_30p_mean": r7(r["funding_30p_mean"]), "funding_momentum": r7(r["funding_momentum"]),
            "oi_usd": round(r["oi_usd"]), "oi_usd_b": round(r["oi_usd"] / 1e9, 2), "oi_ccy": r["oi_ccy"],
            "spot_price": r["oracle"] or r["mark"], "mark_price": r["mark"], "premium_bps": r["premium_bps"],
            "change_24h_pct": r["change_24h_pct"], "day_vol_usd": r["day_vol_usd"],
            "regime": r["regime"], "crowding_flag": r["crowding_flag"],
            "n_history_periods": r["n_history_periods"], "history_basis": "hourly, last %d days" % HISTORY_DAYS,
            "history_daily": r["history_daily"],
            "venues_annualized_pct": venues.get(r["coin"], {}),
        }
    return {
        "generated_at": now.isoformat(), "generated_at_unix": int(now.timestamp()),
        "version": VERSION, "source": SOURCE, "elapsed_seconds": round(elapsed_s, 2),
        "producer": "justhodl-hyperliquid-perps",
        "replaces": "justhodl-crypto-funding (OKX), retired; last OKX file 2026-09-09",
        "config": {
            "coins": coins, "n_history_periods": HISTORY_DAYS * 24,
            "rate_comparison_basis": "8h equivalent of Hyperliquid's hourly funding; not locked future carry",
            "thresholds_per_8h": {"highly_bullish": HIGHLY_BULL, "bullish": BULL, "bearish": BEAR, "highly_bearish": HIGHLY_BEAR},
            "venue_rates_note": "Next funding on each venue as reported by Hyperliquid; a venue is left out when its interval is not given",
            "venue_rates_left_out": venue_missing,
        },
        "market_composite": mc, "composite_regime": reg, "composite_signal": sig,
        "regime_changed_from_prior": (prior_regime != reg) if prior_regime else False,
        "squeeze_candidates": [{
            "coin": r["coin"], "regime": r["regime"], "z_score": r["funding_z_score"],
            "annualized_pct": round(r["rate_1h"] * 24 * 365 * 100, 2), "oi_usd_b": round(r["oi_usd"] / 1e9, 2),
            "spot": r["oracle"] or r["mark"], "change_24h_pct": r["change_24h_pct"],
        } for r in squeeze],
        "by_coin": by_coin,
    }


def snapshot_near(series, now, hours=24.0, tol=6.0):
    """The history snapshot closest to `hours` before now, if within tol hours of it."""
    best, gap = None, None
    for s in series or []:
        try:
            t = datetime.strptime(s["t"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        except (KeyError, TypeError, ValueError):
            continue
        g = abs((now - t).total_seconds() / 3600 - hours)
        if gap is None or g < gap:
            best, gap = s, g
    return best if gap is not None and gap <= tol else None
