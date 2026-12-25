"""
justhodl-historical-analogs — Find historical dates whose market regime
most closely resembles today, and report what happened in the following weeks.

Methodology:
  1. Pull 25+ years of daily history from FRED for 6 dimensions:
       - VIX (volatility)
       - T10Y2Y (curve slope)
       - BAMLH0A0HYM2 (HY credit spread)
       - DTWEXBGS (USD index)
       - DGS10 (10Y nominal)
       - SP500 (1m rolling return)
  2. Build daily state vectors → normalize via rolling 252d z-score
  3. Today's vector = current state
  4. For each historical date (drop dates within last 90d), compute Euclidean
     distance to today
  5. Pick top-K=15 nearest neighbors
  6. For each neighbor, compute SPY forward returns (5d / 21d / 63d / 126d)
  7. Aggregate: mean / median / hit-rate (% positive) for each horizon
  8. Output regime classification + analog distribution

Output: data/historical-analogs.json
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

try:  # bank-first Polygon (aws/shared/polygon_bankfirst): /v2/aggs daily bars answered from the warehouse when complete, else live
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import os
import time
import urllib.request
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta, date
from statistics import mean, median, stdev
import boto3
import math
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials
try:
    import _fred_shim  # noqa: F401
except Exception:
    pass

S3 = boto3.client("s3", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
KEY = "data/historical-analogs.json"

FRED_KEY = managed_secret(('FRED_KEY', 'FRED_API_KEY'), ("/justhodl/fred/api-key",))
POLY_KEY = managed_secret(('POLYGON_KEY', 'POLYGON_API_KEY', 'POLY_KEY'), ("/justhodl/polygon/api-key",))



def s3_deep_spx():
    """Canonical deep S&P base (1927+) maintained in S3 by ops; splices recent SPY (ratio-scaled) on top."""
    try:
        doc = json.loads(S3.get_object(Bucket=BUCKET, Key="data/spx-history-deep.json")["Body"].read())
        base = {d: float(v) for d, v in doc.get("points", []) if v is not None}
        if len(base) < 5000:
            return None
        last = max(base)
        try:
            rec = dict(polygon_spy_closes())
            common = sorted(set(rec) & set(base))
            if common:
                ratio = base[common[-1]] / rec[common[-1]]
                for d in sorted(rec):
                    if d > last:
                        base[d] = round(rec[d] * ratio, 2)
        except Exception as e:
            print(f"[spx] splice skipped: {str(e)[:50]}")
        print(f"[spx] s3 deep base: {len(base)} pts {min(base)}->{max(base)}")
        return base
    except Exception as e:
        print(f"[spx] s3 deep failed: {str(e)[:60]}")
        return None

def yahoo_spx():
    """Deepest free S&P 500 daily closes: Yahoo ^GSPC range=max (1927+)."""
    try:
        u = ("https://query1.finance.yahoo.com/v8/finance/chart/%5EGSPC"
             "?range=max&interval=1d&events=history")
        raw = urllib.request.urlopen(
            urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (JustHodl research)"}),
            timeout=60).read()
        j = json.loads(raw)
        r0 = (j.get("chart", {}).get("result") or [{}])[0]
        ts = r0.get("timestamp") or []
        cl = ((r0.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
        out = {}
        for t, c in zip(ts, cl):
            if c is None:
                continue
            d = datetime.fromtimestamp(t, tz=timezone.utc).date().isoformat()
            out[d] = float(c)
        return out if len(out) > 8000 else None
    except Exception as e:
        print(f"[spx] yahoo failed: {str(e)[:70]}")
        return None


def stooq_spx():
    """Deep S&P 500 closes (^GSPC via Yahoo chart, 1927+). Stooq blocks Lambda; same contract."""
    try:
        u = ("https://query1.finance.yahoo.com/v8/finance/chart/%5EGSPC"
             "?range=max&interval=1d")
        raw = urllib.request.urlopen(
            urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"}), timeout=45).read()
        j = json.loads(raw)
        res = j["chart"]["result"][0]
        ts = res.get("timestamp") or []
        cl = ((res.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
        out = {}
        for t, c in zip(ts, cl):
            if c is None:
                continue
            d = datetime.utcfromtimestamp(t).strftime("%Y-%m-%d")
            out[d] = float(c)
        return out if len(out) > 5000 else None
    except Exception as e:
        print(f"[spx] yahoo-deep failed: {str(e)[:70]}")
        return None



def polygon_spy_closes():
    """SPY daily closes 1999→today via Polygon aggs (one call, 50k cap)."""
    try:
        end = date.today().isoformat()
        u = (f"https://api.polygon.io/v2/aggs/ticker/SPY/range/1/day/1999-01-01/{end}"
             f"?adjusted=true&sort=asc&limit=50000&apiKey={POLY_KEY}")
        j = json.loads(urllib.request.urlopen(u, timeout=45).read())
        out = {}
        for row in (j.get("results") or []):
            d = datetime.fromtimestamp(row["t"] / 1000, tz=timezone.utc).date().isoformat()
            out[d] = float(row["c"])
        return out if len(out) > 1000 else None
    except Exception as e:
        print(f"[analogs] polygon SPY failed: {str(e)[:80]}")
        return None

# Daily series with deep history (all 20+ years on FRED)
FEATURES = [
    ("VIXCLS",         "vix"),                  # CBOE VIX (1990-)
    ("T10Y2Y",         "twos_tens_bps"),        # 10Y-2Y spread (1976-)
    ("BAMLH0A0HYM2",   "hy_oas"),               # HY credit spread (1996-)
    ("DTWEXBGS",       "usd_index"),            # USD broad (2006-)  — alt: TWEXBMTH
    ("DGS10",          "ten_year_yield"),       # 10Y nominal (1962-)
    ("SP500",          "spx_close"),            # S&P 500 (2015-) — short, but we'll handle gracefully
]

# Use a longer-history SPX proxy too: fall back to FRED's spy daily series
# Forward horizons (trading days)
HORIZONS = [5, 21, 63, 126]

# Lookback for z-score normalization (trading days)
ZSCORE_LOOKBACK = 252

# How many nearest neighbors to use
K_NEIGHBORS = 15

# Earliest date considered (data quality cutoff)
MIN_DATE = "1997-01-01"

# Drop dates too close to today (avoid trivial matches)
EXCLUDE_RECENT_DAYS = 90


def fred_full(series_id, start=MIN_DATE):
    """Fetch full daily history from FRED."""
    url = (
        "https://api.stlouisfed.org/fred/series/observations?"
        + urllib.parse.urlencode({
            "series_id": series_id,
            "api_key": FRED_KEY,
            "file_type": "json",
            "observation_start": start,
            "limit": 100000,
        })
    )
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "justhodl-analogs/1.0"})
        with urllib.request.urlopen(req, timeout=30) as r:
            data = json.loads(r.read().decode())
        out = {}
        for o in data.get("observations", []):
            v = o.get("value", ".")
            if v in (".", ""):
                continue
            try:
                out[o["date"]] = float(v)
            except ValueError:
                continue
        return out
    except Exception as e:
        print(f"[fred] {series_id} failed: {e}")
        return {}


def rolling_zscore_dict(series_dict, lookback=ZSCORE_LOOKBACK):
    """Convert a date->value dict into date->zscore dict using rolling window."""
    sorted_dates = sorted(series_dict.keys())
    values = [series_dict[d] for d in sorted_dates]
    out = {}
    for i in range(len(values)):
        if i < 30:  # need minimum window
            continue
        start = max(0, i - lookback)
        window = values[start:i]
        if len(window) < 30:
            continue
        m = mean(window)
        sd = stdev(window) if len(window) > 1 else 0.0
        if sd == 0:
            continue
        out[sorted_dates[i]] = (values[i] - m) / sd
    return out


def compute_returns(spx_dict):
    """Compute 1-month rolling returns from SPX prices (252-day series)."""
    sorted_dates = sorted(spx_dict.keys())
    returns = {}
    for i in range(21, len(sorted_dates)):
        d_now = sorted_dates[i]
        d_then = sorted_dates[i - 21]
        if spx_dict[d_then] > 0:
            returns[d_now] = (spx_dict[d_now] / spx_dict[d_then] - 1) * 100
    return returns


def euclidean(v1, v2):
    """Squared Euclidean distance between two equal-length vectors."""
    return math.sqrt(sum((a - b) ** 2 for a, b in zip(v1, v2)))


def novelty_note(pct):
    """What today's distance from the past means for today, not the rule on its own."""
    if pct >= 97:
        return f"Further from the past than {pct}% of days: past playbooks are unreliable, so size down"
    return f"Further from the past than {pct}% of days; past playbooks are treated as unreliable from 97%"


def lambda_handler(event=None, context=None):
    started = time.time()
    print(f"[analogs] start")

    # 1. Fetch all FRED features in parallel
    raw = {}
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = {ex.submit(fred_full, sid): (sid, label) for sid, label in FEATURES}
        for f in as_completed(futs):
            sid, label = futs[f]
            obs = f.result()
            raw[label] = obs
            print(f"[analogs] {label} ({sid}): {len(obs)} obs")

    # 1b. USD splice: DTWEXBGS only starts 2006 and silently floored the pool.
    # Ratio-splice the discontinued major-currencies index (DTWEXM, 1973-2019) underneath.
    try:
        old_usd = fred_full("DTWEXM", start="1973-01-01")
        new_usd = raw.get("usd_index", {})
        if old_usd and new_usd:
            common = sorted(set(old_usd) & set(new_usd))
            if common:
                anchor = common[0]
                ratio = new_usd[anchor] / old_usd[anchor]
                spliced = {d: round(v * ratio, 4) for d, v in old_usd.items() if d < anchor}
                spliced.update(new_usd)
                raw["usd_index"] = spliced
                print(f"[analogs] usd spliced: {len(spliced)} obs from {min(spliced)} (anchor {anchor}, ratio {round(ratio,4)})")
    except Exception as e:
        print(f"[analogs] usd splice skipped: {str(e)[:60]}")

    # 1c. Credit splice: FRED's ICE BofA HY OAS is licensing-truncated to ~3y (785 obs)
    # and was silently flooring the whole pool at 2023. Splice Moody's Baa-10Y (1986+) underneath.
    try:
        deep_credit = fred_full("BAA10Y", start="1986-01-01")
        hy = raw.get("hy_oas", {})
        if deep_credit and hy:
            common = sorted(set(deep_credit) & set(hy))
            if common:
                anchor = common[0]
                ratio = hy[anchor] / deep_credit[anchor] if deep_credit[anchor] else 1.0
                spliced = {d: round(v * ratio, 4) for d, v in deep_credit.items() if d < anchor}
                spliced.update(hy)
                raw["hy_oas"] = spliced
                print(f"[analogs] credit spliced: {len(spliced)} obs from {min(spliced)} (BAA10Y<{anchor[:7]} scaled {round(ratio,3)}, HY OAS after)")
    except Exception as e:
        print(f"[analogs] credit splice skipped: {str(e)[:60]}")

    # 2. SPX closes — v2: Polygon SPY daily 1999+ (FRED SP500 only spans ~2015+,
    # which silently capped the whole analog pool). Fallback to FRED on failure.
    spx = s3_deep_spx() or yahoo_spx() or stooq_spx() or polygon_spy_closes() or raw.get("spx_close", {})
    print(f"[analogs] spx closes: {len(spx)} (source={'s3-deep/yahoo' if len(spx)>8000 else 'stooq' if len(spx)>6000 else 'polygon' if len(spx)>1000 else 'fred'})")
    spx_returns_1m = compute_returns(spx)

    # 3. Build feature dict: each feature -> dict of date -> z-score
    z_features = {}
    for label in ["vix", "twos_tens_bps", "hy_oas", "usd_index", "ten_year_yield"]:
        z_features[label] = rolling_zscore_dict(raw.get(label, {}))
    # SPX 1m return as feature (already in % so just z-score)
    z_features["spx_1m_ret"] = rolling_zscore_dict(spx_returns_1m)

    # 4. Find dates that have ALL features available
    common_dates = None
    for label, d in z_features.items():
        s = set(d.keys())
        common_dates = s if common_dates is None else common_dates & s
    common_dates = sorted(common_dates) if common_dates else []
    print(f"[analogs] common dates: {len(common_dates)}")

    if len(common_dates) < 200:
        return {"statusCode": 500, "body": "insufficient overlap in feature history"}

    # 5. Build vector for each common date
    feature_order = ["vix", "twos_tens_bps", "hy_oas", "usd_index", "ten_year_yield", "spx_1m_ret"]
    vectors = {}
    for d in common_dates:
        try:
            vec = [z_features[label][d] for label in feature_order]
            vectors[d] = vec
        except KeyError:
            continue

    # 6. Today vector = latest available
    today_date = common_dates[-1]
    today_vec = vectors[today_date]
    print(f"[analogs] today_date={today_date} vec={[round(v,2) for v in today_vec]}")

    # 6b. Unprecedentedness (item 16): how far is TODAY from the historical cloud?
    # z-features are already standardized → centroid distance percentile is a
    # Mahalanobis-lite novelty score. High = playbooks unreliable, cut size.
    try:
        dims = len(feature_order)
        centroid = [mean(v[i] for v in vectors.values()) for i in range(dims)]
        d_all = sorted(euclidean(v, centroid) for v in vectors.values())
        d_today = euclidean(today_vec, centroid)
        import bisect
        pct = round(100.0 * bisect.bisect_left(d_all, d_today) / len(d_all), 1)
        unprecedentedness = {"centroid_dist": round(d_today, 3),
                              "pctile_vs_history": pct,
                              "regime": ("UNCHARTED" if pct >= 97 else "RARE" if pct >= 85
                                          else "FAMILIAR" if pct <= 50 else "NORMAL"),
                              "note": novelty_note(pct)}
    except Exception as _e:
        unprecedentedness = {"error": str(_e)[:60]}

    # 7. Compute distance from today to every historical date (excluding last 90 days)
    cutoff_date = (date.fromisoformat(today_date) - timedelta(days=EXCLUDE_RECENT_DAYS)).isoformat()
    distances = []
    for d, vec in vectors.items():
        if d >= cutoff_date:
            continue
        dist = euclidean(today_vec, vec)
        distances.append((d, dist, vec))
    distances.sort(key=lambda x: x[1])

    # 8. Top K nearest neighbors — v2.1 DE-CLUSTERED: adjacent days of one
    # episode would let a single event masquerade as 8 independent analogs.
    # Enforce >=30 calendar days between selected neighbors.
    nearest = []
    for d_, dist_, vec_ in distances:
        dd_ = date.fromisoformat(d_)
        if all(abs((dd_ - date.fromisoformat(sd)).days) >= 30 for sd, _, _ in nearest):
            nearest.append((d_, dist_, vec_))
        if len(nearest) >= K_NEIGHBORS:
            break
    print(f"[analogs] top {K_NEIGHBORS} matches:")
    for d, dist, vec in nearest[:5]:
        print(f"   {d} dist={dist:.3f}")

    # 9. For each neighbor, compute SPY forward returns from FRED SP500 series
    sorted_spx_dates = sorted(spx.keys())
    spx_idx = {d: i for i, d in enumerate(sorted_spx_dates)}

    def forward_return(start_date, n_days):
        i = spx_idx.get(start_date)
        if i is None:
            return None
        if i + n_days >= len(sorted_spx_dates):
            return None
        end_date = sorted_spx_dates[i + n_days]
        p0 = spx[start_date]
        p1 = spx[end_date]
        if p0 <= 0:
            return None
        return ((p1 / p0) - 1) * 100

    analogs = []
    forward_returns_by_horizon = {h: [] for h in HORIZONS}
    for d, dist, vec in nearest:
        rets = {}
        for h in HORIZONS:
            r = forward_return(d, h)
            if r is not None:
                rets[f"forward_{h}d_pct"] = round(r, 2)
                forward_returns_by_horizon[h].append(r)
        analogs.append({
            "date": d,
            "distance": round(dist, 3),
            "similarity": round(max(0, 1 - dist / 5), 3),  # rough similarity 0-1
            "vector": {label: round(v, 2) for label, v in zip(feature_order, vec)},
            **rets,
        })

    # 10. Aggregate forward distribution
    forward_distribution = {}
    for h in HORIZONS:
        vals = forward_returns_by_horizon[h]
        if not vals:
            forward_distribution[f"{h}d"] = None
            continue
        n_pos = sum(1 for v in vals if v > 0)
        forward_distribution[f"{h}d"] = {
            "n": len(vals),
            "mean_pct": round(mean(vals), 2),
            "median_pct": round(median(vals), 2),
            "hit_rate_pct": round(n_pos / len(vals) * 100, 1),
            "min_pct": round(min(vals), 2),
            "max_pct": round(max(vals), 2),
            "stdev_pct": round(stdev(vals), 2) if len(vals) >= 2 else 0,
        }

    # 11. Today snapshot in absolute units (for human-readable display)
    today_snapshot = {
        "date": today_date,
        "vix": raw.get("vix", {}).get(today_date),
        "twos_tens_bps": raw.get("twos_tens_bps", {}).get(today_date),
        "hy_oas_pct": raw.get("hy_oas", {}).get(today_date),
        "usd_index": raw.get("usd_index", {}).get(today_date),
        "ten_year_yield_pct": raw.get("ten_year_yield", {}).get(today_date),
        "spx_close": spx.get(today_date),
        "spx_1m_return_pct": round(spx_returns_1m.get(today_date), 2) if spx_returns_1m.get(today_date) is not None else None,
        "z_scores": {label: round(today_vec[i], 2) for i, label in enumerate(feature_order)},
    }

    # 12. Direction call
    h21 = forward_distribution.get("21d")
    if h21 and h21.get("hit_rate_pct") is not None:
        hr = h21["hit_rate_pct"]
        if hr >= 70 and h21["mean_pct"] > 1:
            call = "BULLISH"
            call_desc = f"21d analogs: {hr}% positive, mean {h21['mean_pct']:+.2f}%"
        elif hr <= 30 and h21["mean_pct"] < -1:
            call = "BEARISH"
            call_desc = f"21d analogs: only {hr}% positive, mean {h21['mean_pct']:+.2f}%"
        else:
            call = "MIXED"
            call_desc = f"21d analogs split: {hr}% positive, mean {h21['mean_pct']:+.2f}%"
    else:
        call = "INSUFFICIENT_DATA"
        call_desc = "Could not compute 21d forward returns from analogs"

    out = {
        "version": "2.4.1",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "duration_s": round(time.time() - started, 2),
        "today": today_snapshot,
        "feature_order": feature_order,
        "n_historical_dates_evaluated": len(distances),
        "unprecedentedness": unprecedentedness,
        "k_neighbors": K_NEIGHBORS,
        "analogs": analogs,
        "forward_distribution": forward_distribution,
        "directional_call": call,
        "directional_description": call_desc,
        "methodology": "Euclidean distance (deep pool: S&P via Yahoo 1927+; neighbors de-clustered >=30d; USD = DTWEXM<2006 spliced to DTWEXBGS; credit = Baa-10Y<2023 spliced to HY OAS) over rolling 252d z-scores of [vix, 2s10s, HY OAS, USD, 10Y, SPX 1m return]",
        "data_sources": {"all": "FRED API (free)"},
    }

    body = json.dumps(out, default=str).encode("utf-8")
    S3.put_object(
        Bucket=BUCKET, Key=KEY, Body=body,
        ContentType="application/json", CacheControl="public, max-age=3600",
    )

    print(f"[analogs] call={call} hit_rate_21d={h21.get('hit_rate_pct') if h21 else 'n/a'}")
    print(f"[analogs] wrote s3://{BUCKET}/{KEY} — {len(body):,}b in {out['duration_s']}s")

    return {
        "statusCode": 200,
        "body": json.dumps({
            "n_analogs": len(analogs),
            "directional_call": call,
            "duration_s": out["duration_s"],
        }),
    }


if __name__ == "__main__":
    print(json.dumps(lambda_handler({}, None), indent=2, default=str))
