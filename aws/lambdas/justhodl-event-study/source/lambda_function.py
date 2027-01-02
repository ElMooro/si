"""
justhodl-event-study — Algorithmic event detection + forward-return distributions.

For 8 event types defined ALGORITHMICALLY from FRED data (no manual calendars
required), find every historical occurrence and compute SPY forward returns
at 1d/5d/21d/63d/126d.

EVENT TYPES:
  1. fed_first_cut        — first cut of the Fed's target after a hike
  2. fed_first_hike       — first hike of the Fed's target after a cut
  3. yield_curve_inverts  — 2s10s crosses below 0
  4. yield_curve_steepens — 2s10s crosses above 0 after being inverted
  5. vix_spike            — VIX crosses above 30 after 90+ days below 25
  6. vix_normalize        — VIX crosses below 20 after 30+ days above 25
  7. credit_blowout       — HY OAS crosses above 5% after period below
  8. credit_recover       — HY OAS crosses below 4% after blowout

For each event class:
  - List ALL historical occurrences (with dates)
  - Compute forward returns at 5 horizons
  - Aggregate: mean, median, hit-rate, stdev
  - Flag whether condition is currently active

Output: data/event-study.json
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import json
import os
import time
import urllib.request
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from statistics import mean, median, stdev
import boto3
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials
try:
    import _fred_shim  # noqa: F401
except Exception:
    pass

S3 = boto3.client("s3", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
KEY = "data/event-study.json"
VERSION = "1.0.1"
SPX_KEY = "data/quant-tools/spx.json"            # S&P 500 closes since 1990, written every night by justhodl-quant-tools
OLD_TARGET_KEY = "data/repo-history/DFEDTAR.json"  # the Fed's single target rate, a series that ended in December 2008

FRED_KEY = managed_secret(('FRED_KEY', 'FRED_API_KEY'), ("/justhodl/fred/api-key",))

HORIZONS = [1, 5, 21, 63, 126]
MIN_DATE = "1990-01-01"


def fred_full(series_id, start=MIN_DATE):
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
        req = urllib.request.Request(url, headers={"User-Agent": "justhodl-event-study/1.0"})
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


def detect_threshold_crosses(series_dict, threshold, direction="up", min_gap_days=30):
    """Return dates where the series crosses threshold in given direction.
    direction='up' = was below, now above. min_gap_days = require N days
    of opposite-side state before triggering."""
    sorted_dates = sorted(series_dict.keys())
    events = []
    last_event_idx = -10000
    for i in range(min_gap_days, len(sorted_dates)):
        d = sorted_dates[i]
        prev_d = sorted_dates[i - 1]
        cur = series_dict[d]
        prev = series_dict[prev_d]
        if direction == "up":
            crossed = (prev < threshold) and (cur >= threshold)
        else:
            crossed = (prev > threshold) and (cur <= threshold)
        if not crossed:
            continue
        # Require min_gap_days of opposite-side state
        window_start = max(0, i - min_gap_days)
        opposite_side = sum(
            1 for j in range(window_start, i)
            if (direction == "up" and series_dict.get(sorted_dates[j], 0) < threshold)
            or (direction == "down" and series_dict.get(sorted_dates[j], 0) > threshold)
        )
        if opposite_side >= min_gap_days * 0.7:
            if i - last_event_idx >= min_gap_days:
                events.append(d)
                last_event_idx = i
    return events


def bank_json(key):
    """A document this system already holds, or None."""
    try:
        return json.loads(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception as e:
        print(f"[bank] {key} failed: {e}")
        return None


def spx_closes(bank, fred):
    """({date: close}, source). The quant tools' S&P 500 closes since 1990 when they are readable, else FRED's SP500,
    which holds ten years only. FRED's newer days are added only when both agree on the last day they share."""
    d, c = (bank or {}).get("d") or [], (bank or {}).get("c") or []
    longer = {k: float(v) for k, v in zip(d, c) if v} if d and len(d) == len(c) else {}
    if not longer or (fred and min(longer) > min(fred)):
        return dict(fred), "FRED SP500"
    out, shared = dict(longer), max((k for k in fred if k in longer), default=None)
    if shared and abs(fred[shared] / longer[shared] - 1) < 0.002:
        out.update({k: v for k, v in fred.items() if k > max(longer)})
    return out, SPX_KEY


def fed_target(old_doc, upper):
    """{date: percent}: the Fed's single target rate up to 2008-12-15 (from the bank), then the top of its range."""
    out = {}
    for k, v in zip((old_doc or {}).get("dates") or [], (old_doc or {}).get("values") or []):
        if v is not None and k >= MIN_DATE:
            out[k] = float(v)
    first = min(upper) if upper else None
    return {**{k: v for k, v in out.items() if first is None or k < first}, **upper}


def detect_turning_points(target):
    """(first cuts, first hikes): the days the Fed's target moved the other way from its move before.
    The very first move of the record has nothing before it, so it is never called a turn."""
    days, cuts, hikes, before = sorted(target), [], [], None
    for a, b in zip(days, days[1:]):
        if target[a] == target[b]:
            continue
        way = "up" if target[b] > target[a] else "down"
        if before and way != before:
            (hikes if way == "up" else cuts).append(b)
        before = way
    return cuts, hikes


def forward_returns(start_date, sorted_spx_dates, spx_idx, spx_dict, horizons):
    # An event before the first close has no return: the first close is not its price.
    if not sorted_spx_dates or start_date < sorted_spx_dates[0]:
        return {h: None for h in horizons}
    i = spx_idx.get(start_date)
    # If exact date not in spx series (weekend/holiday), find next available
    if i is None:
        for j, d in enumerate(sorted_spx_dates):
            if d >= start_date:
                i = j
                break
        if i is None:
            return {h: None for h in horizons}
    rets = {}
    for h in horizons:
        if i + h >= len(sorted_spx_dates):
            rets[h] = None
            continue
        end_date = sorted_spx_dates[i + h]
        p0 = spx_dict[sorted_spx_dates[i]]
        p1 = spx_dict[end_date]
        if p0 <= 0:
            rets[h] = None
        else:
            rets[h] = round(((p1 / p0) - 1) * 100, 2)
    return rets


def aggregate_returns(events_with_returns, horizons):
    """For a list of {date, returns: {h: pct}} produce horizon-wise summary."""
    summary = {}
    for h in horizons:
        vals = [e["returns"].get(h) for e in events_with_returns if e["returns"].get(h) is not None]
        if not vals:
            summary[f"{h}d"] = None
            continue
        n_pos = sum(1 for v in vals if v > 0)
        summary[f"{h}d"] = {
            "n": len(vals),
            "mean_pct": round(mean(vals), 2),
            "median_pct": round(median(vals), 2),
            "hit_rate_pct": round(n_pos / len(vals) * 100, 1),
            "min_pct": round(min(vals), 2),
            "max_pct": round(max(vals), 2),
            "stdev_pct": round(stdev(vals), 2) if len(vals) >= 2 else 0,
        }
    return summary


def lambda_handler(event=None, context=None):
    started = time.time()
    print(f"[event-study] start")

    # Fetch all required series in parallel
    series_specs = {
        "fed_target_upper": "DFEDTARU",  # daily Fed target upper (since 2008)
        "two_tens": "T10Y2Y",         # daily 10Y - 2Y (1976-)
        "vix": "VIXCLS",              # daily VIX (1990-)
        "hy_oas": "BAMLH0A0HYM2",     # daily HY OAS (1996-)
        "spx": "SP500",               # daily S&P 500 (FRED holds the last ten years; the long record is SPX_KEY)
    }

    raw = {}
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = {ex.submit(fred_full, sid): label for label, sid in series_specs.items()}
        for f in as_completed(futs):
            label = futs[f]
            obs = f.result()
            raw[label] = obs
            print(f"[event-study] {label}: {len(obs)} obs")

    spx, spx_source = spx_closes(bank_json(SPX_KEY), raw.get("spx", {}))
    if not spx:
        return {"statusCode": 500, "body": "no SPX data"}

    sorted_spx_dates = sorted(spx.keys())
    spx_idx = {d: i for i, d in enumerate(sorted_spx_dates)}

    today = sorted_spx_dates[-1] if sorted_spx_dates else datetime.now(timezone.utc).date().isoformat()

    # ----- Detect events -----
    event_classes = {}

    # 1. fed_first_cut and 2. fed_first_hike — the Fed's own target, day by day. Until 1.0.1 this read the monthly
    # average of the funds rate with a look-back of 180 "days" that were 180 months: nothing before 2005 could be found,
    # and a one-basis-point wobble of the average (5.25 to 5.24 in December 2006) counted as a cut.
    upper = raw.get("fed_target_upper", {})
    if upper:
        target = fed_target(bank_json(OLD_TARGET_KEY), upper)
        cuts, hikes = detect_turning_points(target)
        event_classes["fed_first_cut"] = {"description": "First cut of the Fed's target rate after a hike", "dates": cuts}
        event_classes["fed_first_hike"] = {"description": "First hike of the Fed's target rate after a cut", "dates": hikes}

    # 3. yield_curve_inverts (2s10s crosses below 0)
    twos_tens = raw.get("two_tens", {})
    if twos_tens:
        inversions = detect_threshold_crosses(twos_tens, 0, direction="down", min_gap_days=180)
        steepens = detect_threshold_crosses(twos_tens, 0, direction="up", min_gap_days=90)
        event_classes["yield_curve_inverts"] = {"description": "2s10s crosses below 0 (recession warning)", "dates": inversions}
        event_classes["yield_curve_steepens"] = {"description": "2s10s crosses above 0 after inversion (often recession trigger)", "dates": steepens}

    # 4. vix_spike (above 30 after extended calm)
    vix = raw.get("vix", {})
    if vix:
        spikes = detect_threshold_crosses(vix, 30, direction="up", min_gap_days=60)
        normalizes = detect_threshold_crosses(vix, 20, direction="down", min_gap_days=30)
        event_classes["vix_spike"] = {"description": "VIX crosses above 30 (volatility regime change)", "dates": spikes}
        event_classes["vix_normalize"] = {"description": "VIX crosses below 20 after spike (calm restored)", "dates": normalizes}

    # 5. credit_blowout (HY OAS > 5%)
    hy_oas = raw.get("hy_oas", {})
    if hy_oas:
        blowouts = detect_threshold_crosses(hy_oas, 5.0, direction="up", min_gap_days=60)
        recovers = detect_threshold_crosses(hy_oas, 4.0, direction="down", min_gap_days=30)
        event_classes["credit_blowout"] = {"description": "HY OAS crosses above 5% (credit stress)", "dates": blowouts}
        event_classes["credit_recover"] = {"description": "HY OAS crosses below 4% after blowout (credit healing)", "dates": recovers}

    # ----- Compute forward returns for each event -----
    studies = {}
    today_status = {}

    for event_name, ec in event_classes.items():
        dates = ec["dates"]
        events_with_returns = []
        for d in dates:
            rets = forward_returns(d, sorted_spx_dates, spx_idx, spx, HORIZONS)
            events_with_returns.append({"date": d, "returns": rets})

        # Filter to events that have at least 21d forward (since we need real data)
        valid = [e for e in events_with_returns if e["returns"].get(21) is not None]

        summary = aggregate_returns(valid, HORIZONS)

        # Today status: how many days since most recent event of this class
        if dates:
            most_recent = dates[-1]
            try:
                days_since = (datetime.fromisoformat(today).date() - datetime.fromisoformat(most_recent).date()).days
            except Exception:
                days_since = None
        else:
            most_recent = None
            days_since = None

        studies[event_name] = {
            "description": ec["description"],
            "n_events": len(dates),
            "n_with_forward_data": len(valid),
            "all_dates": dates,
            "most_recent_date": most_recent,
            "days_since_most_recent": days_since,
            "currently_active": days_since is not None and days_since <= 21,
            "forward_return_summary": summary,
            "recent_events_sample": [
                {"date": e["date"], **{f"r{h}d_pct": e["returns"].get(h) for h in HORIZONS}}
                for e in events_with_returns[-5:]
            ],
        }
        today_status[event_name] = {
            "active": studies[event_name]["currently_active"],
            "days_since": days_since,
            "most_recent": most_recent,
        }

    # ----- Currently-active themes ----
    active_themes = [k for k, v in today_status.items() if v["active"]]

    # ----- Top expected forward call (combine active events) ----
    if active_themes:
        # For the union of active events, compute expected 21d forward return
        active_21d_means = []
        for ev in active_themes:
            summary = studies[ev]["forward_return_summary"].get("21d")
            if summary:
                active_21d_means.append(summary["mean_pct"])
        expected_21d = round(mean(active_21d_means), 2) if active_21d_means else None
    else:
        expected_21d = None

    out = {
        "version": VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "duration_s": round(time.time() - started, 2),
        "as_of_date": today,
        "horizons_trading_days": HORIZONS,
        "studies": studies,
        "active_themes": active_themes,
        "expected_21d_return_from_active_pct": expected_21d,
        "data_sources": {"all": "FRED API (free)", "sp500": spx_source, "fed_target": OLD_TARGET_KEY + ", then FRED DFEDTARU"},
        "price_history_from": sorted_spx_dates[0],
        "methodology": "Algorithmic event detection from FRED time series + S&P 500 forward returns at 1/5/21/63/126 trading days; "
                       "an event before the first close has no return and is left out of the averages and hit rates",
    }

    body = json.dumps(out, default=str).encode("utf-8")
    S3.put_object(
        Bucket=BUCKET, Key=KEY, Body=body,
        ContentType="application/json", CacheControl="public, max-age=3600",
    )
    print(f"[event-study] active_themes={active_themes} expected_21d={expected_21d}")
    print(f"[event-study] wrote s3://{BUCKET}/{KEY} — {len(body):,}b in {out['duration_s']}s")

    return {
        "statusCode": 200,
        "body": json.dumps({
            "n_event_classes": len(studies),
            "active_themes": active_themes,
            "expected_21d_return_from_active_pct": expected_21d,
            "duration_s": out["duration_s"],
        }),
    }


if __name__ == "__main__":
    print(json.dumps(lambda_handler({}, None), indent=2, default=str))
