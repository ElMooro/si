"""justhodl-ppi-acceleration v1.0 — CANARY #13.

An aggregate PPI print tells you nothing useful: it averages a heating input
against a cooling one and reports calm. The signal lives in NARROW lines —
one 6-digit industry whose price is not just rising but rising FASTER — because
that is a bottleneck forming in a specific supply chain, and it shows up months
before it reaches a company's cost line or an earnings call.

AUDIT (ops 3758/3759 — why this is not a duplicate):
  · supply-inflection-scanner pins 4 HAND-PICKED series (PCU33443344 semis,
    WPU101 steel, PCU334112334112 storage, WPU117409).
  · bottleneck-boom pins WPU101.
  Nobody SWEEPS the tree. A narrow input can heat for months and no engine
  sees it, because no engine is looking anywhere except at the 5 lines
  somebody chose in advance. This engine ranks the whole discovered universe
  by acceleration so the mover surfaces on its own.

SOURCE (probed, not assumed): 198 lines in config/ppi-lines.json, discovered
via FRED search (BLS bulk .series files are 403), all monthly, all fresh
within 120 days, aggregate parents dropped wherever a narrower child exists.
FRED and the BLS v2 batch return identical values (PCU334413334413 = 29.695
both ways, ops 3758), so FRED is used for the pull.

MATH — the 2nd derivative is the point
  yoy       12m % change (seasonality-neutral)
  prior_yoy the same 12m change measured a quarter ago
  accel_pp  yoy - prior_yoy  ->  is the rise SPEEDING UP or just high?
  m3_ann    last 3m annualised — the fast read that turns first
  z         vs the line's own 5y history of yoy, so a structurally volatile
            line is not mistaken for a moving one

LADDER (a level alone is never enough)
  ACCELERATING_CONFIRMED  yoy>0, accel>=THRESH, m3_ann>yoy  (all three agree)
  ACCELERATING_RAW        yoy>0 and accel>=THRESH
  INFLECTING_UP           accel>=THRESH but yoy still <=0 (turning off a base)
  DECELERATING / COOLING  the mirror cases — a cost tailwind, equally tradeable
GUARD: z requires >=36 monthly observations; below that the line reports its
level honestly and is excluded from the ranked board rather than being scored
against a base rate that does not exist yet.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import boto3
import urllib.request
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

VERSION = "1.2.1"
BUCKET = "justhodl-dashboard-live"
LINES_KEY = "config/ppi-lines.json"
OUT_KEY = "data/ppi-acceleration.json"
S3 = boto3.client("s3", region_name="us-east-1")
FRED_KEY = managed_secret(('FRED_KEY', 'FRED_API_KEY'), ("/justhodl/fred/api-key",))
UA = {"User-Agent": "JustHodl ppi-acceleration"}

ACCEL_THRESH_PP = 2.0     # percentage points of 2nd derivative
MIN_OBS_FOR_Z = 36
WORKERS = 4          # FRED rate-limits bursts; 4 is the stable ceiling


def _obs(series_id, tries=3):
    """ops 3761: 78 of 198 lines came back as fetch_error with the reason
    swallowed. FRED rate-limits bursts, so a single attempt at 8-way
    concurrency drops a third of the sweep. Retry with backoff and RETURN the
    error text so a failure is diagnosable instead of anonymous."""
    u = ("https://api.stlouisfed.org/fred/series/observations?series_id="
         + series_id + "&api_key=" + FRED_KEY
         + "&file_type=json&sort_order=desc&limit=80")
    last = ""
    for attempt in range(tries):
        try:
            j = json.loads(urllib.request.urlopen(
                urllib.request.Request(u, headers=UA), timeout=30).read())
            out = []
            for o in (j.get("observations") or []):
                v = o.get("value")
                if v in (".", None, ""):
                    continue
                try:
                    out.append((o.get("date"), float(v)))
                except ValueError:
                    continue
            return out            # newest first
        except Exception as e:
            last = "%s: %s" % (type(e).__name__, str(e)[:70])
            time.sleep(0.6 * (attempt + 1) + 0.15 * (hash(series_id) % 5))
    return {"_err": last}


def _pct(a, b):
    if b in (None, 0):
        return None
    return round(100 * (a / b - 1), 2)


def drop_repeats(rows):
    """One row per price line. FRED carries some lines under two codes (a
    group and its only member, or an industry and its commodity code): every
    rate and the z over five years agree. The longer code stays and names the
    others in `also_listed_as`. Returns (rows, removed ids)."""
    kept, removed = {}, []
    for r in sorted(rows, key=lambda r: (-len(r["series_id"]), r["series_id"])):
        rates = (r["yoy_pct"], r["prior_yoy_pct"], r["m3_ann_pct"],
                 r["z_vs_own_history"])
        key = (r["period"],) + rates if None not in rates else r["series_id"]
        if key in kept:
            kept[key].setdefault("also_listed_as", []).append(r["series_id"])
            removed.append(r["series_id"])
        else:
            kept[key] = r
    return list(kept.values()), removed


def lambda_handler(event=None, context=None):
    now = datetime.now(timezone.utc)
    degraded = []

    try:
        cfg = json.loads(S3.get_object(Bucket=BUCKET,
                                       Key=LINES_KEY)["Body"].read())
        lines = cfg.get("lines") or []
    except Exception as e:
        return {"statusCode": 500,
                "body": json.dumps({"error": "line universe missing: %s"
                                    % str(e)[:120]})}

    # ops 3760: coverage was 117/198 with the loss lumped into one opaque
    # `errs` counter — a sweep silently dropping 41% of its universe defeats
    # the canary AND hides why. Count each reason separately, and keep
    # short-history lines in the output (reported, excluded from ranking)
    # rather than deleting them.
    rows, errs = [], 0
    drop = {"fetch_error": 0, "short_history": 0, "exception": 0}
    dropped_ids = []
    err_msgs = {}
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(_obs, m["id"]): m for m in lines}
        for f in as_completed(futs):
            m = futs[f]
            try:
                o = f.result()
            except Exception:
                drop["exception"] += 1
                errs += 1
                dropped_ids.append(m["id"])
                continue
            if isinstance(o, dict):
                drop["fetch_error"] += 1
                errs += 1
                dropped_ids.append(m["id"])
                err_msgs[o.get("_err", "?")[:60]] = err_msgs.get(
                    o.get("_err", "?")[:60], 0) + 1
                continue
            if len(o) < 15:
                # real series, just too short for a 2nd derivative — say so
                drop["short_history"] += 1
                rows.append({
                    "series_id": m["id"],
                    "title": (m.get("title") or "").replace(
                        "Producer Price Index by Industry: ", ""),
                    "period": o[0][0] if o else None,
                    "level": round(o[0][1], 3) if o else None,
                    "yoy_pct": None, "prior_yoy_pct": None, "accel_pp": None,
                    "m3_ann_pct": None, "z_vs_own_history": None,
                    "n_obs": len(o), "base_rate_ready": False,
                    "signal": "INSUFFICIENT_HISTORY",
                })
                continue

            latest_d, latest_v = o[0]
            yoy = _pct(latest_v, o[12][1]) if len(o) > 12 else None
            prior_yoy = (_pct(o[3][1], o[15][1]) if len(o) > 15 else None)
            accel = (round(yoy - prior_yoy, 2)
                     if (yoy is not None and prior_yoy is not None) else None)
            m3 = (_pct(latest_v, o[3][1]) if len(o) > 3 else None)
            m3_ann = round(m3 * 4, 2) if m3 is not None else None

            # z of the CURRENT yoy vs this line's own yoy history
            z = None
            if len(o) >= MIN_OBS_FOR_Z + 12:
                hist = []
                for i in range(0, len(o) - 12):
                    h = _pct(o[i][1], o[i + 12][1])
                    if h is not None:
                        hist.append(h)
                if len(hist) >= MIN_OBS_FOR_Z and yoy is not None:
                    mu = sum(hist) / len(hist)
                    sd = (sum((x - mu) ** 2 for x in hist) / len(hist)) ** 0.5
                    if sd > 0:
                        z = round((yoy - mu) / sd, 2)

            sig = "FLAT"
            if accel is not None:
                if accel >= ACCEL_THRESH_PP and (yoy or 0) > 0:
                    sig = ("ACCELERATING_CONFIRMED"
                           if (m3_ann is not None and yoy is not None
                               and m3_ann > yoy)
                           else "ACCELERATING_RAW")
                elif accel >= ACCEL_THRESH_PP:
                    sig = "INFLECTING_UP"
                elif accel <= -ACCEL_THRESH_PP and (yoy or 0) < 0:
                    sig = ("DECELERATING_CONFIRMED"
                           if (m3_ann is not None and yoy is not None
                               and m3_ann < yoy)
                           else "DECELERATING_RAW")
                elif accel <= -ACCEL_THRESH_PP:
                    sig = "COOLING"

            rows.append({
                "series_id": m["id"],
                "title": (m.get("title") or "").replace(
                    "Producer Price Index by Industry: ", ""),
                "period": latest_d,
                "level": round(latest_v, 3),
                "yoy_pct": yoy,
                "prior_yoy_pct": prior_yoy,
                "accel_pp": accel,
                "m3_ann_pct": m3_ann,
                "z_vs_own_history": z,
                "n_obs": len(o),
                "base_rate_ready": bool(z is not None),
                "signal": sig,
            })

    if errs:
        degraded.append("%d of %d lines unreachable (fetch_error=%d "
                        "exception=%d)" % (errs, len(lines),
                                           drop["fetch_error"],
                                           drop["exception"]))
    if drop["short_history"]:
        degraded.append("%d lines have <15 observations — reported as "
                        "INSUFFICIENT_HISTORY, excluded from ranking rather "
                        "than silently dropped" % drop["short_history"])

    n_answered = len(rows)
    rows, repeats = drop_repeats(rows)

    order = {"ACCELERATING_CONFIRMED": 0, "ACCELERATING_RAW": 1,
             "INFLECTING_UP": 2, "FLAT": 3, "COOLING": 4,
             "DECELERATING_RAW": 5, "DECELERATING_CONFIRMED": 6,
             "INSUFFICIENT_HISTORY": 7}
    rows.sort(key=lambda r: (order.get(r["signal"], 9),
                             -(r["accel_pp"] or -999)))

    accelerating = [r for r in rows if r["signal"].startswith("ACCELERATING")]
    decelerating = [r for r in rows if r["signal"].startswith("DECELERATING")]

    out = {
        "version": VERSION,
        "generated_at": now.isoformat(),
        "n_lines": len(rows),
        "n_accelerating": len(accelerating),
        "n_decelerating": len(decelerating),
        "n_base_rate_ready": sum(1 for r in rows if r["base_rate_ready"]),
        "n_universe": len(lines),
        "coverage_pct": round(100 * n_answered / len(lines), 1) if lines else 0,
        "n_repeats": len(repeats),
        "repeated_ids": sorted(repeats),
        "drop_reasons": drop,
        "error_messages": err_msgs,
        "dropped_ids": dropped_ids[:40],
        "top_accelerating": accelerating[:15],
        "top_decelerating": decelerating[:10],
        "lines": rows,
        "degraded": degraded,
        "thresholds": {"accel_pp": ACCEL_THRESH_PP,
                       "min_obs_for_z": MIN_OBS_FOR_Z},
        "method": ("Ranks 198 DISCOVERED narrow PPI lines by the 2nd "
                   "derivative of price — accel_pp = yoy minus the yoy "
                   "measured a quarter ago — because a high level is old news "
                   "while an ACCELERATING narrow line is a bottleneck forming. "
                   "CONFIRMED requires level, acceleration and the 3m "
                   "annualised read to agree. z is computed against each "
                   "line's OWN yoy history so a structurally volatile series "
                   "is not mistaken for a moving one, and lines with fewer "
                   "than 36 observations are reported but excluded from "
                   "base-rate scoring rather than scored against a history "
                   "that does not exist."),
        "attribution": "BLS Producer Price Index via FRED; line universe "
                       "discovered ops 3759 (config/ppi-lines.json)",
    }

    S3.put_object(Bucket=BUCKET, Key=OUT_KEY,
                  Body=json.dumps(out, separators=(",", ":"), default=str),
                  ContentType="application/json")
    print("[ppi-accel] lines=%d accel=%d decel=%d errs=%d"
          % (len(rows), len(accelerating), len(decelerating), errs))
    return {"statusCode": 200,
            "body": json.dumps({"lines": len(rows),
                                "accelerating": len(accelerating)})}
