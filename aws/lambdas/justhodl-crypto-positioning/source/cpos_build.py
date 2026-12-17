"""Pure builder for justhodl-crypto-positioning (no network, no AWS).

How crowded crypto leverage is, coin by coin, every day since Binance's public futures archive starts (September 2020):
open interest in dollars and against the coin's market value, the top traders' and all accounts' long/short ratios, taker
buy/sell ratio, the perpetual's premium over the index (the daily driver of funding) and realized funding by month, plus two
demand gauges with history from 2017: the Korea premium (Upbit won price against the dollar price times USD/KRW) and the
Coinbase premium (Coinbase BTC-USD against Binance BTC-USDT).

Every reading is ranked against the coin's own past (percentile) and blended into a crowding score 0-100; a point-in-time
test (only data known on each day) records what the coin did over the next 30 days after crowded-long and washed-out days.
"""
import bisect
import csv
import io
from datetime import date, datetime, timedelta, timezone

METRIC_COLS = {"sum_open_interest": "oi", "sum_open_interest_value": "oi_usd", "count_toptrader_long_short_ratio": "top_ls_acct",
               "sum_toptrader_long_short_ratio": "top_ls_pos", "count_long_short_ratio": "ls_acct",
               "sum_taker_long_short_vol_ratio": "taker_ratio"}


def _f(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v else None


def _day(v):
    s = str(v).strip()
    if s.replace(".", "").isdigit():
        t = float(s)
        if t > 1e14:
            t /= 1e6
        elif t > 1e11:
            t /= 1e3
        return datetime.fromtimestamp(t, timezone.utc).date().isoformat()
    return s[:10]


def metrics_day(text):
    """One day of Binance's 5-minute metrics file -> end-of-day open interest, day-average ratios."""
    rows = [r for r in csv.DictReader(io.StringIO(text)) if (r.get("create_time") or "").strip()]
    if not rows:
        return None
    # Binance's rows are not in time order (ops 10205: first 00:55, last 00:00); keep the file's own day, oldest first.
    rows.sort(key=lambda r: r["create_time"])
    days = {}
    for r in rows:
        days[r["create_time"][:10]] = days.get(r["create_time"][:10], 0) + 1
    main = max(days, key=days.get)
    rows = [r for r in rows if r["create_time"][:10] == main]
    out = {}
    for col, k in METRIC_COLS.items():
        vals = [_f(r.get(col)) for r in rows]
        vals = [v for v in vals if v is not None]
        if not vals:
            continue
        out[k] = vals[-1] if k in ("oi", "oi_usd") else sum(vals) / len(vals)
    return out or None


def funding_days(text):
    """Monthly fundingRate file -> {day: average 8-hour rate that day}."""
    acc = {}
    for r in csv.DictReader(io.StringIO(text)):
        t = r.get("calc_time") or r.get("fundingTime") or r.get("funding_time")
        v = _f(r.get("last_funding_rate") or r.get("fundingRate") or r.get("funding_rate"))
        if t is None or v is None:
            continue
        acc.setdefault(_day(t), []).append(v)
    return {d: sum(v) / len(v) for d, v in acc.items()}


def kline_close(text):
    """Daily kline file (header or not) -> {day: close}."""
    out = {}
    for line in text.splitlines():
        p = line.split(",")
        if len(p) < 5 or not p[0].strip().replace(".", "").isdigit():
            continue
        c = _f(p[4])
        if c is not None:
            out[_day(p[0])] = c
    return out


def ffill(series, days, limit=5):
    """Carry a value forward over gaps (weekends) up to `limit` days."""
    out, last, age = {}, None, 0
    for d in days:
        if d in series and series[d] is not None:
            last, age = series[d], 0
        else:
            age += 1
        if last is not None and age <= limit:
            out[d] = last
    return out


def premium(local, usd, fx=None):
    """% premium of a local price over the dollar price (times fx when the local price is in another currency)."""
    days = sorted(set(local) & set(usd))
    fxf = ffill(fx, sorted(set(days) | set(fx))) if fx is not None else None
    out = {}
    for d in days:
        base = usd[d] * (fxf.get(d) if fxf is not None else 1.0) if (fxf is None or fxf.get(d)) else None
        if base and local[d]:
            out[d] = (local[d] / base - 1) * 100
    return out


def pct_rank(v, arr):
    arr = [a for a in arr if a is not None]
    if v is None or not arr:
        return None
    return round(100.0 * sum(1 for a in arr if a <= v) / len(arr), 1)


def _avg(vals):
    vals = [v for v in vals if v is not None]
    return sum(vals) / len(vals) if vals else None


def _chg(series, days, i, n):
    if i - n < 0:
        return None
    a, b = series.get(days[i - n]), series.get(days[i])
    return (b / a - 1) * 100 if a and b is not None else None


def quadrant(px_chg, oi_chg):
    if px_chg is None or oi_chg is None:
        return None
    if px_chg >= 0 and oi_chg >= 0:
        return "new longs (price up, open interest up)"
    if px_chg < 0 and oi_chg >= 0:
        return "new shorts (price down, open interest up)"
    if px_chg >= 0:
        return "short covering (price up, open interest down)"
    return "long liquidation (price down, open interest down)"


def label(score):
    if score is None:
        return None
    return ("CROWDED LONG" if score >= 75 else "LEANING LONG" if score >= 60 else "WASHED OUT" if score <= 25
            else "LEANING SHORT" if score <= 40 else "BALANCED")


def estimate_funding(prem_idx, after):
    """8-hour funding estimated from the perpetual premium index for days after the last published funding day."""
    if not after:
        return {}
    out = {}
    for d in sorted(prem_idx):
        p = prem_idx[d]
        if d > after and p is not None:
            out[d] = p + min(max(0.0001 - p, -0.0005), 0.0005)
    return out


def build_coin(coin, px, mcap, metrics, prem_idx, funding, kimchi=None, cbprem=None, min_hist=180):
    """px, mcap: {day: usd}; metrics: {day: metrics_day()}; prem_idx: {day: perp premium close}; funding: {day: 8h rate}."""
    days = sorted(d for d in metrics if metrics[d] and metrics[d].get("oi_usd"))
    if not days:
        return {"coin": coin, "_err": "no futures metrics"}
    oi = {d: metrics[d]["oi_usd"] for d in days}
    ratio = {d: oi[d] / mcap[d] * 100 for d in days if mcap.get(d)}
    tls = {d: metrics[d].get("top_ls_pos") for d in days}
    # Binance publishes funding only in monthly files, so the current month is missing. Its formula is
    # funding = premium + clamp(0.01% - premium, -0.05%, +0.05%) per 8 hours; days after the last published month use it
    # on the daily premium index close, and are marked as estimated.
    actual_through = max(funding) if funding else None
    est = estimate_funding(prem_idx, actual_through)
    funding = dict(funding, **est)
    fund7 = {}
    fdays = sorted(funding)
    for i, d in enumerate(fdays):
        fund7[d] = _avg([funding[x] for x in fdays[max(0, i - 6):i + 1]]) * 3 * 365 * 100
    fund_on = ffill(fund7, days, limit=45)
    prem7 = {}
    for i, d in enumerate(days):
        prem7[d] = _avg([prem_idx.get(x) for x in days[max(0, i - 6):i + 1]])
    hist = {"dates": [], "px": [], "oi_usd": [], "oi_to_mcap_pct": [], "top_ls_pos": [], "ls_acct": [], "taker_ratio": [],
            "perp_premium_pct": [], "funding_ann_pct": [], "crowding": []}
    scores = {}
    seen = {"r": [], "t": [], "p": [], "f": []}
    for i, d in enumerate(days):
        # point in time: each percentile only over days already seen (sorted lists, insort as we go)
        ps = []
        for key, val in (("r", ratio.get(d)), ("t", tls.get(d)), ("p", prem7.get(d)), ("f", fund_on.get(d))):
            if val is None:
                continue
            bisect.insort(seen[key], val)
            if i >= min_hist:
                ps.append(100.0 * bisect.bisect_right(seen[key], val) / len(seen[key]))
        scores[d] = round(sum(ps) / len(ps), 1) if len(ps) >= 2 else None
        m = metrics[d]
        hist["dates"].append(d)
        hist["px"].append(px.get(d))
        hist["oi_usd"].append(round(oi[d]))
        hist["oi_to_mcap_pct"].append(round(ratio[d], 3) if d in ratio else None)
        hist["top_ls_pos"].append(round(m["top_ls_pos"], 3) if m.get("top_ls_pos") is not None else None)
        hist["ls_acct"].append(round(m["ls_acct"], 3) if m.get("ls_acct") is not None else None)
        hist["taker_ratio"].append(round(m["taker_ratio"], 3) if m.get("taker_ratio") is not None else None)
        hist["perp_premium_pct"].append(round(prem_idx[d] * 100, 4) if prem_idx.get(d) is not None else None)
        hist["funding_ann_pct"].append(round(fund_on[d], 2) if fund_on.get(d) is not None else None)
        hist["crowding"].append(scores[d])
    i = len(days) - 1
    d = days[-1]
    m = metrics[d]
    px_on = ffill(px, days, limit=3)
    yago = next((x for x in reversed(days) if x <= (date.fromisoformat(d) - timedelta(days=365)).isoformat()), None)
    latest = {
        "date": d, "price": px_on.get(d), "oi_usd": round(oi[d]), "oi_chg_7d_pct": _r(_chg(oi, days, i, 7)),
        "oi_chg_30d_pct": _r(_chg(oi, days, i, 30)), "px_chg_7d_pct": _r(_chg(px_on, days, i, 7)),
        "px_chg_30d_pct": _r(_chg(px_on, days, i, 30)),
        "oi_to_mcap_pct": _r(ratio.get(d), 3), "oi_to_mcap_pctile": pct_rank(ratio.get(d), list(ratio.values())),
        "top_ls_pos": _r(m.get("top_ls_pos"), 3), "top_ls_pctile": pct_rank(m.get("top_ls_pos"), list(tls.values())),
        "ls_acct": _r(m.get("ls_acct"), 3), "taker_ratio_7d": _r(_avg([metrics[x].get("taker_ratio") for x in days[-7:]]), 3),
        "perp_premium_7d_pct": _r(prem7.get(d) * 100 if prem7.get(d) is not None else None, 4),
        "perp_premium_pctile": pct_rank(prem7.get(d), list(prem7.values())),
        "funding_7d_ann_pct": _r(fund_on.get(d), 2), "funding_through": actual_through, "funding_estimated_days": len(est),
        "funding_pctile": pct_rank(fund_on.get(d), list(fund_on.values())),
        "crowding": scores.get(d), "crowding_label": label(scores.get(d)),
        "quadrant_7d": quadrant(_chg(px_on, days, i, 7), _chg(oi, days, i, 7)),
        "quadrant_30d": quadrant(_chg(px_on, days, i, 30), _chg(oi, days, i, 30)),
        "oi_usd_year_ago": round(oi[yago]) if yago else None,
        "oi_yoy_pct": _r((oi[d] / oi[yago] - 1) * 100) if yago and oi.get(yago) else None,
    }
    # forward 30 days after each crowding band, point in time
    pdays = sorted(px)
    ppos = {x: k for k, x in enumerate(pdays)}
    bands = {"CROWDED LONG": [], "LEANING LONG": [], "BALANCED": [], "LEANING SHORT": [], "WASHED OUT": []}
    for x in days:
        s, k = scores.get(x), ppos.get(x)
        if s is None or k is None or k + 30 >= len(pdays) or not px.get(x):
            continue
        bands[label(s)].append((px[pdays[k + 30]] / px[x] - 1) * 100)
    test = {b: {"days": len(v), "fwd30d_mean_pct": _r(_avg(v)), "fwd30d_hit_pct": _r(100.0 * sum(1 for a in v if a > 0) / len(v)) if v else None}
            for b, v in bands.items()}
    out = {"coin": coin, "first_date": days[0], "latest": latest, "forward_30d_by_crowding": test, "history": hist}
    for name, ser in (("korea_premium", kimchi), ("coinbase_premium", cbprem)):
        if ser:
            sd = sorted(ser)
            v = ser[sd[-1]]
            out[name] = {"date": sd[-1], "pct": _r(v, 3), "avg_7d_pct": _r(_avg([ser[x] for x in sd[-7:]]), 3),
                         "avg_30d_pct": _r(_avg([ser[x] for x in sd[-30:]]), 3), "pctile": pct_rank(v, list(ser.values())),
                         "first_date": sd[0], "history": {"dates": sd, "pct": [round(ser[x], 3) for x in sd]}}
    return out


def _r(v, n=2):
    return None if v is None else round(v, n)
