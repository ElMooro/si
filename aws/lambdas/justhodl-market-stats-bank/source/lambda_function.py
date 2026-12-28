"""justhodl-market-stats-bank 1.0.0 - free daily market statistics TradingView shows and no other JustHodl engine banked.

Khalid 2026-12-20 ("fill every single one"; the codes named by TradingView's own symbol search, ops 10381):
  * Cboe's own daily options statistics (cdn.cboe.com/data/us/options/market_statistics/daily/<date>_daily_options, free):
    equity, total, SPX and VIX put/call ratios -> INDEX:CPCS, USI:PCCE, INDEX:PCPS / PCP (call/put = 1 / put/call),
    INDEX:PCSX, INDEX:PCVI.  Each trading day is asked once; the last 7 days again (late corrections); history from about
    Oct 2019, walked back a few hundred days a run.
  * Bitfinex's public position statistics (api-pub.bitfinex.com/v2/stats1, free): BTC/USD margin longs and shorts ->
    BITFINEX:BTCUSDLONGS / BTCUSDSHORTS, one point a day (the last minute of the UTC day).

  BANK    data/warm/market-stats/cboe-days.json.gz   {date: {ratio name: value} | null}
          data/warm/market-stats/bitfinex.json.gz    {key: {date: value}}
  OUT     data/warm/free-lanes/index-breadth/<ID>.json + data/warm/free-lanes/market-stats.json (summary, read by symdir's
          free lanes like the breadth engines' files)
  STATE   data/warm/market-stats/_state.json
Daily 12:20 UTC.  No trading, nothing started, no key.
"""
from __future__ import annotations

import gzip
import json
import os
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import ms_core as M

ENGINE = "justhodl-market-stats-bank"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/market-stats/"
OUT_ROOT = "data/warm/free-lanes/index-breadth/"
SUMMARY = "data/warm/free-lanes/market-stats.json"
CBOE = "https://cdn.cboe.com/data/us/options/market_statistics/daily/%s_daily_options"
BFX = "https://api-pub.bitfinex.com/v2/stats1/%s/hist?limit=1&end=%d"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research market-stats-bank/1.0)", "Accept": "application/json"}
BUDGET_S = int(os.environ.get("MS_BUDGET_S", "600") or 600)
BACK_PER_RUN = int(os.environ.get("MS_BACK_PER_RUN", "500") or 500)
BFX_FIRST = date(2019, 10, 7)
BFX_PER_RUN = int(os.environ.get("MS_BFX_PER_RUN", "120") or 120)
BFX_PAUSE_S = float(os.environ.get("MS_BFX_PAUSE_S", "2.2") or 2.2)
_t0 = [time.time()]
_s3 = [None]


def s3():
    if _s3[0] is None:
        import boto3
        _s3[0] = boto3.client("s3", region_name="us-east-1")
    return _s3[0]


def left():
    return BUDGET_S - (time.time() - _t0[0])


def jget(key):
    try:
        raw = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def jput(key, obj, public=False):
    body = json.dumps(obj, separators=(",", ":")).encode()
    if key.endswith(".gz"):
        s3().put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(body, 6), ContentType="application/gzip", CacheControl="no-cache")
    else:
        s3().put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json",
                        CacheControl="public, max-age=3600" if public else "no-cache")


def get_json(url, timeout=30):
    """(status, parsed) - status "ok", "missing" (403/404: no file that day) or "error"."""
    for k in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return "ok", json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):
                return "missing", None
            if e.code not in (429, 500, 502, 503, 504):
                return "error", None
        except Exception:  # noqa: BLE001
            pass
        time.sleep(1.5 * (k + 1))
    return "error", None


def cboe_day(d):
    st, doc = get_json(CBOE % d)
    if st == "ok":
        r = M.ratios(doc)
        return d, (r or None), "ok"
    return d, None, st


def bfx_day(key, d):
    """(date, value or None, status): status "ok" (answered; None = no reading that day) or "error" (ask again later)."""
    end = int(datetime(d.year, d.month, d.day, 23, 59, 59, tzinfo=timezone.utc).timestamp() * 1000)
    time.sleep(BFX_PAUSE_S)                       # Bitfinex throttled 0.75 s spacing on Dec 20; about 27 requests a minute
    st, doc = get_json(BFX % (key, end))
    if st != "ok":
        return d.isoformat(), None, "error"
    if isinstance(doc, list) and doc and isinstance(doc[0], list) and len(doc[0]) >= 2:
        mts, v = doc[0][0], doc[0][1]
        if mts and v is not None and datetime.fromtimestamp(mts / 1000, timezone.utc).date() == d:
            return d.isoformat(), float(v), "ok"
    return d.isoformat(), None, "ok"


def weekdays(a, b):
    out, d = [], a
    while d <= b:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def lambda_handler(event=None, context=None):
    _t0[0] = time.time()
    event = event or {}
    state = jget(ROOT + "_state.json") or {}
    today = datetime.now(timezone.utc).date()
    run = {"started_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    # ---- Cboe: the last 7 days again, then any day not yet asked, newest first
    days = jget(ROOT + "cboe-days.json.gz") or {}
    want = weekdays(date.fromisoformat(M.CBOE_FIRST), today - timedelta(days=1))
    recent = set(want[-7:])
    todo = [d for d in reversed(want) if d in recent or d not in days][:BACK_PER_RUN + 7]
    got = miss = err = 0
    with ThreadPoolExecutor(max_workers=6) as pool:
        for d, r, st in pool.map(cboe_day, todo):
            if st == "ok":
                days[d] = r
                got += 1
            elif st == "missing":
                if d not in recent:
                    days[d] = None             # a holiday or a day before Cboe's files: asked once
                miss += 1
            else:
                err += 1
            if left() < 120:
                break
    jput(ROOT + "cboe-days.json.gz", days)
    run["cboe"] = {"asked": len(todo), "got": got, "missing": miss, "errors": err, "days_with_figures": sum(1 for v in days.values() if v)}
    # ---- Bitfinex: one point a day per key; the last 3 days again, then back from the newest gap
    bfx = jget(ROOT + "bitfinex.json.gz") or {}
    bstats = {}
    # 2026-12-28: the key with the fewest days goes first, so one key's back-fill no longer uses up the run (the shorts had none)
    for tv_id, (key, _) in sorted(M.BFX_IDS.items(), key=lambda kv: len(bfx.get(kv[1][0]) or {})):
        ser = bfx.setdefault(key, {})
        tried = set(state.get("bfx_tried", {}).get(key) or [])
        need = []
        d = today - timedelta(days=1)
        while d >= BFX_FIRST and len(need) < BFX_PER_RUN:
            iso = d.isoformat()
            if (today - d).days <= 3 or (iso not in ser and iso not in tried):
                need.append(d)
            d -= timedelta(days=1)
        n_ok = n_err = 0
        for x in need:
            if left() < 90:
                break
            iso, v, st = bfx_day(key, x)
            if v is not None:
                ser[iso] = v
                n_ok += 1
            elif st == "ok":
                tried.add(iso)                     # answered with no reading that day: not asked again
            else:
                n_err += 1
        state.setdefault("bfx_tried", {})[key] = sorted(tried)[-4000:]
        bstats[key] = {"asked": len(need), "got": n_ok, "errors": n_err, "days": len(ser)}
    jput(ROOT + "bitfinex.json.gz", bfx)
    run["bitfinex"] = bstats
    # ---- files for symdir's free lanes
    as_of = datetime.now(timezone.utc).isoformat(timespec="seconds")
    ids = {}
    for tv_id, (_, inv, name) in M.CBOE_IDS.items():
        rows = M.cboe_rows(days, tv_id)
        if len(rows) < 20:
            continue
        doc = M.file_doc(tv_id, "%s (Cboe's own daily figure%s)" % (name, ", inverted" if inv else ""), "ratio",
                         "Cboe daily options market statistics (cdn.cboe.com, free), banked by JustHodl",
                         ("calls over puts = 1 / Cboe's published put/call ratio" if inv else "Cboe's published ratio as it printed it (two decimals)"),
                         rows, as_of)
        jput(OUT_ROOT + tv_id.replace(":", "__") + ".json", doc, public=True)
        ids[tv_id] = {"last": rows[-1][0], "value": rows[-1][1], "rows": len(rows)}
    for tv_id, (key, name) in M.BFX_IDS.items():
        rows = sorted((d, v) for d, v in (bfx.get(key) or {}).items())
        if len(rows) < 20:
            continue
        doc = M.file_doc(tv_id, "%s: margin position size on Bitfinex, BTC (Bitfinex's own statistic)" % name, "BTC",
                         "Bitfinex public position statistics (api-pub.bitfinex.com/v2/stats1, free), banked by JustHodl",
                         "one point a day: the last reading of each UTC day", rows, as_of)
        jput(OUT_ROOT + tv_id.replace(":", "__") + ".json", doc, public=True)
        ids[tv_id] = {"last": rows[-1][0], "value": rows[-1][1], "rows": len(rows)}
    run["seconds"] = round(time.time() - _t0[0], 1)
    state["last_run"] = run
    jput(ROOT + "_state.json", state)
    jput(SUMMARY, {"as_of": as_of, "engine": M.VERSION, "ids": ids, "run": run,
                   "note": "Cboe's daily put/call ratios and Bitfinex BTC/USD margin longs and shorts, banked daily by JustHodl."}, public=True)
    return {"engine": ENGINE, "version": M.VERSION, "ids": len(ids), "cboe": run["cboe"], "bitfinex": bstats, "seconds": run["seconds"]}
