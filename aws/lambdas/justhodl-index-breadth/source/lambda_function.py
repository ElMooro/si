"""justhodl-index-breadth 1.1.0 - percent of an index's members above their own 5/20/50/100/150/200-day averages.

Khalid 2026-12-15 (watchlist gaps): "Im having a hard time to belive that the half missing isnt available in free or cheap
sources or we canf derived them ourselves".  About 130 of his blank watchlist ids are TradingView's breadth series
"<index> Stocks Above <N>-Day Average" (S&P 500 and its sectors, S&P 100 / 400 / 600, Nasdaq 100, Dow, Russell
1000 / 2000 / 3000, S&P 500 Value / Growth / ESG).  No free feed publishes them, but they are arithmetic on member
prices JustHodl already banks:

  members  today's lists from Khalid's FMP plan (S&P 500 with each member's sector, Nasdaq 100, Dow 30) and the
           holdings of the iShares / SPDR fund that tracks each other index (OEF, IJH, IJR, IVE, IVW, EFIV, IWB, IWM, IWV)
  prices   the Polygon end-of-day bank (data/warm/polygon-full/eod/<T>.json.gz, every US stock since 2021-08-26),
           with Polygon's recorded splits applied where the bank still carries them unadjusted

Outputs (read by symdir's free lanes, kind "indexbreadth"):
  data/warm/free-lanes/index-breadth/<ID>.json   one TradingView id: rows [date, v, v, v, v, members counted]
  data/warm/free-lanes/index-breadth.json        summary: as_of, member counts, ids, notes

Labelled everywhere as JustHodl's count from today's members (members that left are not counted on earlier dates),
so it tracks the vendor's figure but is not it.  Daily 04:25 UTC, after the Polygon bank's 03:10 fold.  No trading.
"""
from __future__ import annotations

import gzip
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import boto3
from botocore.config import Config

import breadth_model as M
import polygon_bankfirst    # aws/shared: the Polygon EOD bank's layout and its New York session date
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BANK = polygon_bankfirst.ROOT
SPLITS = "data/warm/polygon-bank/splits/"
OUT_ROOT = "data/warm/free-lanes/index-breadth/"
SUMMARY = "data/warm/free-lanes/index-breadth.json"
STABLE = "https://financialmodelingprep.com/stable"
FIRST = "2021-08-26"
s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48, retries={"max_attempts": 3, "mode": "standard"}))


def fmp_key():
    k = os.environ.get("FMP_KEY") or os.environ.get("FMP_API_KEY")
    if k:
        return k
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def fmp(path, **params):
    qs = urllib.parse.urlencode(dict(params, apikey=fmp_key()))
    req = urllib.request.Request("%s/%s?%s" % (STABLE, path, qs), headers={"User-Agent": "justhodl-index-breadth"})
    try:
        with urllib.request.urlopen(req, timeout=40) as h:
            return json.loads(h.read() or b"null")
    except urllib.error.HTTPError as e:            # never echo the URL (it carries the key)
        raise RuntimeError("FMP HTTP %s on %s" % (e.code, path)) from None
    except Exception as e:  # noqa: BLE001
        raise RuntimeError("FMP %s on %s" % (type(e).__name__, path)) from None


def members():
    """{list: [ticker]}, {list: source note}, errors.  Sector lists come from the S&P 500 rows' sector."""
    out, errs = {}, []
    for lst, path in (("sp500", "sp500-constituent"), ("ndx", "nasdaq-constituent"), ("dow", "dowjones-constituent")):
        try:
            rows = fmp(path) or []
            out[lst] = sorted({M.canon(r.get("symbol")) for r in rows if isinstance(r, dict) and M.is_ticker(r.get("symbol"))})
            if lst == "sp500":
                for sec, (_, fmp_sector) in M.SECTORS.items():
                    out[sec] = sorted({M.canon(r.get("symbol")) for r in rows if isinstance(r, dict)
                                       and M.is_ticker(r.get("symbol")) and str(r.get("sector") or "") == fmp_sector})
        except Exception as e:  # noqa: BLE001
            errs.append("%s: %s" % (lst, e))
    for lst, etf in M.ETF_LISTS.items():
        try:
            rows = fmp("etf/holdings", symbol=etf) or []
            out[lst] = sorted({M.canon(r.get("asset")) for r in rows if isinstance(r, dict) and M.is_ticker(r.get("asset"))})
        except Exception as e:  # noqa: BLE001
            errs.append("%s (%s): %s" % (lst, etf, e))
    return out, errs


def bank_key(t):
    return BANK + "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in t.upper())[:80] + ".json.gz"


def ny_date(t_ms):
    return polygon_bankfirst._row_date(t_ms).isoformat()


HLC = {}     # v1.1.0: ticker -> {date: (high, low, close)} as banked, kept for the lists in HLC_WANT only (memory)
HLC_WANT = set()


def read_closes(t):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=bank_key(t))["Body"].read()
        doc = json.loads(gzip.decompress(raw))
    except Exception:  # noqa: BLE001
        return t, []
    seen, hlc = {}, {}
    for r in (doc or {}).get("rows") or []:
        try:
            if isinstance(r, list) and len(r) >= 5 and r[0] is not None and r[4] is not None and float(r[4]) > 0:
                d = ny_date(r[0])
                seen[d] = float(r[4])
                if t in HLC_WANT:
                    hlc[d] = (float(r[2] or 0), float(r[3] or 0), float(r[4]))
        except (TypeError, ValueError):
            continue
    if hlc:
        HLC[t] = hlc
    return t, sorted(seen.items())


def months(first, last):
    y, m = int(first[:4]), int(first[5:7])
    out = []
    while (y, m) <= (int(last[:4]), int(last[5:7])):
        out.append("%04d-%02d" % (y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def recorded_splits(want, last):
    out = {}

    def one(month):
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=SPLITS + month + ".json.gz")["Body"].read()
            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except Exception:  # noqa: BLE001
            return []
        return doc if isinstance(doc, list) else (doc.get("results") or [] if isinstance(doc, dict) else [])
    with ThreadPoolExecutor(max_workers=8) as pool:
        for rows in pool.map(one, months(FIRST, last)):
            for r in rows or []:
                if not isinstance(r, dict):
                    continue
                t = M.canon(r.get("ticker"))
                if t in want and r.get("execution_date") and r.get("split_from") and r.get("split_to"):
                    out.setdefault(t, []).append({"date": str(r["execution_date"])[:10], "split_from": r["split_from"], "split_to": r["split_to"]})
    return out


def put(key, doc):
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(doc, separators=(",", ":")).encode(),
                  ContentType="application/json", CacheControl="public, max-age=3600")


MEMBERS_KEPT = "index-breadth-bank/v1/members.json.gz"   # last good member lists (private: not *.json), for days FMP refuses
KEPT_DAYS = 60                                             # a kept list older than this is not used


def kept_members(lists, errs, now=None):
    """Lists FMP gave are kept; a list FMP refused today is taken from the last good copy (at most KEPT_DAYS old).
    Returns (lists, {list: date of the kept copy used})."""
    now = now or datetime.now(timezone.utc)
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=MEMBERS_KEPT)["Body"].read()
        old = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        old = {}
    olds = old.get("lists") or {}
    used = {}
    for lst, mem in olds.items():
        at = (old.get("at") or {}).get(lst) or ""
        try:
            age = (now - datetime.fromisoformat(at)).days
        except ValueError:
            continue
        if not lists.get(lst) and mem and age <= KEPT_DAYS:
            lists[lst] = mem
            used[lst] = at[:10]
    fresh = {k: v for k, v in lists.items() if v and k not in used}
    if fresh:
        keep = {"lists": dict(olds, **fresh), "at": dict(old.get("at") or {}, **{k: now.isoformat(timespec="seconds") for k in fresh})}
        s3.put_object(Bucket=BUCKET, Key=MEMBERS_KEPT, Body=gzip.compress(json.dumps(keep, separators=(",", ":")).encode()),
                      ContentType="application/json", ContentEncoding="gzip", CacheControl="no-store")
    return lists, used


def lambda_handler(event=None, context=None):
    t0 = time.time()
    lists, errs = members()
    lists, kept_used = kept_members(lists, errs)
    if kept_used:
        print("FMP refused %d list(s); last good copies used: %s" % (len(errs), kept_used))
    if not lists.get("sp500"):
        raise RuntimeError("no S&P 500 member list: %s" % errs)
    want = sorted({t for v in lists.values() for t in v} | {"SPY"})
    HLC_WANT.clear()
    HLC_WANT.update({lst_t for lst, _ in M.HL_IDS.values() if lst == "dow" for lst_t in lists.get(lst) or []})
    with ThreadPoolExecutor(max_workers=40) as pool:
        closes = dict(pool.map(read_closes, want))
    calendar = [d for d, _ in closes.get("SPY") or []]
    if len(calendar) < 250:
        raise RuntimeError("the SPY bank file holds %d sessions; the calendar needs 250" % len(calendar))
    splits = recorded_splits(set(want), calendar[-1])
    adjusted = 0
    for t, ev in splits.items():
        series = closes.get(t)
        conf = M.confirm_splits(series, ev)
        if conf:
            closes[t] = M.apply_splits(series, conf)
            adjusted += 1
    as_of = datetime.now(timezone.utc).isoformat(timespec="seconds")
    written, summary_ids = 0, {}
    for tv_id, (lst, suf) in sorted(M.IDS.items()):
        mem = lists.get(lst) or []
        if not mem:
            continue
        banked = [t for t in mem if closes.get(t)]
        window = M.WINDOWS[suf]
        pts = M.percent_above(calendar, closes, banked, window)
        if len(pts) < 20 or len(banked) < 0.8 * len(mem):
            continue
        name = "%s stocks above their %d-day average (JustHodl count)" % (M.list_name(lst), window)
        src = M.LISTS[lst][1] if lst in M.LISTS else "FMP sp500-constituent, sector %s" % M.SECTORS[lst][1]
        if (lst if lst in M.LISTS or lst in M.ETF_LISTS else "sp500") in kept_used:
            src += " (last good list of %s)" % kept_used[lst if lst in M.LISTS or lst in M.ETF_LISTS else "sp500"]
        doc = {"tv_symbol": tv_id, "name": name, "unit": "percent", "as_of": as_of, "engine": M.VERSION,
               "members": len(mem), "members_banked": len(banked), "members_source": src,
               "source": "JustHodl count: %s members from %s; closes from the Polygon end-of-day bank" % (M.list_name(lst), src),
               "reason": "today's members applied back in time (members that left are not counted on earlier dates); tracks the vendor's figure but is not it",
               "ohlc": [[d, v, v, v, v, 0] for d, v in pts]}
        put(OUT_ROOT + tv_id.replace(":", "__") + ".json", doc)
        written += 1
        summary_ids[tv_id] = {"last": pts[-1][0], "value": pts[-1][1], "members": len(mem), "banked": len(banked), "rows": len(pts)}
    # v1.1.0: new year-to-date / 52-week closing highs and lows, and closes at the day's high / low
    cache = {}
    for tv_id, (lst, meas) in sorted(M.HL_IDS.items()):
        mem = lists.get(lst) or []
        banked = [t for t in mem if closes.get(t)]
        if not mem or len(banked) < 0.8 * len(mem):
            continue
        if meas in ("ATHI", "ATLO", "PCTHI", "PCTLO"):
            key = (lst, "ext")
            if key not in cache:
                cache[key] = M.at_extremes(calendar, HLC, banked)
            pts = [(d, M.hl_value(meas, None, v)) for d, v in sorted(cache[key].items())]
        else:
            key = (lst, "ytd" if meas.startswith("YTD") else "52w")
            if key not in cache:
                cache[key] = M.highs_lows(calendar, closes, banked, key[1])
            pts = [(d, M.hl_value(meas, v, None)) for d, v in sorted(cache[key].items())]
        if len(pts) < 20:
            continue
        pct = meas.startswith("PCT")
        src = M.LISTS[lst][1] if lst in M.LISTS else "FMP sp500-constituent, sector %s" % M.SECTORS[lst][1]
        if (lst if lst in M.LISTS or lst in M.ETF_LISTS else "sp500") in kept_used:
            src += " (last good list of %s)" % kept_used[lst if lst in M.LISTS or lst in M.ETF_LISTS else "sp500"]
        doc = {"tv_symbol": tv_id, "name": "%s %s (JustHodl count)" % (M.list_name(lst), M.HL_NAME[meas]),
               "unit": "percent" if pct else "stocks", "as_of": as_of, "engine": M.VERSION,
               "members": len(mem), "members_banked": len(banked), "members_source": src,
               "source": "JustHodl count: %s members from %s; prices from the Polygon end-of-day bank" % (M.list_name(lst), src),
               "reason": "today's members applied back in time; new highs and lows use closing prices (the vendor counts intraday "
                         "extremes); tracks the vendor's figure but is not it",
               "ohlc": [[d, v, v, v, v, 0] for d, v in pts]}
        put(OUT_ROOT + tv_id.replace(":", "__") + ".json", doc)
        written += 1
        summary_ids[tv_id] = {"last": pts[-1][0], "value": pts[-1][1], "members": len(mem), "banked": len(banked), "rows": len(pts)}
    summary = {"as_of": as_of, "engine": M.VERSION, "written": written, "ids": summary_ids,
               "lists": {k: len(v) for k, v in lists.items()}, "errors": errs, "splits_applied": adjusted,
               "calendar": [calendar[0], calendar[-1], len(calendar)], "seconds": round(time.time() - t0, 1),
               "note": "Percent of each index's members above their own N-day simple average, counted by JustHodl from today's members and the Polygon end-of-day bank."}
    put(SUMMARY, summary)
    return {"written": written, "errors": errs, "seconds": summary["seconds"], "calendar_last": calendar[-1]}
