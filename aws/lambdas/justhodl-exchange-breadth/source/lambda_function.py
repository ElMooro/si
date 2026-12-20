"""justhodl-exchange-breadth 1.1.0 - per-exchange advance/decline, volume and 52-week high/low counts, and the percent of
US stocks (and of Nasdaq Composite stocks) above their own 5/20/50/100/150/200-day averages.

Khalid 2026-12-15 (watchlist gaps): "Im having a hard time to belive that the half missing isnt available in free or
cheap sources or we canf derived them ourselves".  About 40 of his blank watchlist ids are TradingView market
statistics (USI:ADVN.NY, USI:YRHI.NQ, USI:VOLD, USI:TVOL, INDEX:MMTW, INDEX:NCTH ...).  No free feed publishes them,
but they are counts over the whole-market day files JustHodl already banks:

  prices    data/warm/polygon-full/grouped/<Y>/<D>.json.gz  (Polygon grouped daily, every US stock since 2021-08-26)
  listings  data/warm/us-eod/universe/latest.txt.gz         (Nasdaq Trader's symbol directory, kept daily by us-eod)
  splits    data/warm/polygon-bank/splits/<YYYY-MM>.json.gz (applied only where the bars still show the jump)

Outputs (read by symdir's free lanes, kind "indexbreadth"):
  data/warm/free-lanes/index-breadth/<ID>.json     one TradingView id: rows [date, v, v, v, v, 0]
  data/warm/free-lanes/exchange-breadth.json       summary: as_of, ids, notes

Labelled everywhere as JustHodl's count over today's listings (stocks that delisted are not counted on earlier dates),
so it tracks the exchange's figure but is not it.  Daily 04:40 UTC, after the Polygon bank's 03:10 fold.  No trading,
no provider is asked: this engine reads the bucket only.
"""
from __future__ import annotations

import gzip
import json
import math
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import boto3
from botocore.config import Config

import xbreadth_model as M

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
GROUPED = "data/warm/polygon-full/grouped/"
DIRECTORY = "data/warm/us-eod/universe/latest.txt.gz"
SPLITS = "data/warm/polygon-bank/splits/"
OUT_ROOT = "data/warm/free-lanes/index-breadth/"
SUMMARY = "data/warm/free-lanes/exchange-breadth.json"
FIRST_YEAR = 2021
MIN_ROWS = 5000                 # a day file with fewer US rows than this is a partial fetch and is left out
SPLIT_TOL = math.log(1.15)
SPLIT_MIN = math.log(1.25)
s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48, retries={"max_attempts": 3, "mode": "standard"}))


def raw(key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def day_keys():
    out = []
    for y in range(FIRST_YEAR, datetime.now(timezone.utc).year + 1):
        tok = None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": "%s%d/" % (GROUPED, y)}
            if tok:
                kw["ContinuationToken"] = tok
            r = s3.list_objects_v2(**kw)
            for o in r.get("Contents") or []:
                name = o["Key"].rsplit("/", 1)[-1]
                if len(name) >= 10 and name[:4].isdigit() and name.endswith(".json.gz"):
                    out.append((name[:10], o["Key"]))
            if not r.get("IsTruncated"):
                break
            tok = r.get("NextContinuationToken")
    return sorted(out)


def read_day(item):
    d, key = item
    try:
        res = json.loads(raw(key)).get("results") or []
    except Exception:  # noqa: BLE001
        return d, None
    rows = {}
    for r in res:
        try:
            t, c = r.get("T"), r.get("c")
            if t and c and float(c) > 0:
                rows[t] = (float(r.get("h") or c), float(r.get("l") or c), float(c), float(r.get("v") or 0))
        except (TypeError, ValueError, AttributeError):
            continue
    return d, rows


def recorded_splits(first, last):
    out = {}
    y, m = int(first[:4]), int(first[5:7])
    months = []
    while (y, m) <= (int(last[:4]), int(last[5:7])):
        months.append("%04d-%02d" % (y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)

    def one(month):
        try:
            doc = json.loads(raw(SPLITS + month + ".json.gz"))
        except Exception:  # noqa: BLE001
            return []
        return doc if isinstance(doc, list) else ((doc.get("results") or []) if isinstance(doc, dict) else [])
    with ThreadPoolExecutor(max_workers=8) as pool:
        for rows in pool.map(one, months):
            for r in rows or []:
                try:
                    f = float(r["split_from"]) / float(r["split_to"])
                    if f > 0 and abs(math.log(f)) >= SPLIT_MIN:
                        out.setdefault(str(r["ticker"]), []).append([str(r["execution_date"])[:10], f, 0, 0])
                except (KeyError, TypeError, ValueError, ZeroDivisionError):
                    continue
    return out


def put(key, doc):
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(doc, separators=(",", ":")).encode(),
                  ContentType="application/json", CacheControl="public, max-age=3600")


def lambda_handler(event=None, context=None):
    t0 = time.time()
    dtext = raw(DIRECTORY).decode("utf-8", "replace")
    directory = M.parse_directory(dtext)
    etfs = M.parse_etfs(dtext)
    if len(directory) < 8000:
        raise RuntimeError("the symbol directory lists %d US issues; expected 8,000+" % len(directory))
    days = day_keys()
    if len(days) < 300:
        raise RuntimeError("only %d whole-market day files" % len(days))
    splits = recorded_splits(days[0][0], days[-1][0])
    tr = M.Tracker(directory, etfs)
    used, skipped, applied = 0, [], 0
    with ThreadPoolExecutor(max_workers=24) as pool:
        for i in range(0, len(days), 48):
            for d, rows in pool.map(read_day, days[i:i + 48]):
                if not rows or len(rows) < MIN_ROWS:
                    if rows:            # a holiday file holds no rows at all; a short one is a partial fetch
                        skipped.append(d)
                    continue
                # a recorded split whose jump the bars still show: rescale the stock's history before today's row
                for t, evs in splits.items():
                    if t not in rows:
                        continue
                    for ev in evs:             # [execution date, price factor, settled, sessions tried]
                        if ev[2] or ev[0] > d:
                            continue
                        ev[3] += 1
                        ev[2] = 1 if ev[3] >= 3 else 0          # tested on the execution session and the next two only
                        last_ord, pc = tr.last_close(t)
                        if last_ord is None or last_ord != tr.ord or not pc:
                            continue
                        if abs(math.log(rows[t][2] / pc) - math.log(ev[1])) <= SPLIT_TOL:
                            tr.rescale(t, ev[1])
                            ev[2] = 1
                            applied += 1
                tr.day(d, rows)
                used += 1
    as_of = datetime.now(timezone.utc).isoformat(timespec="seconds")
    written, ids = 0, {}
    for tv_id, (g, m) in sorted(M.IDS.items()):
        pts = sorted((d, v) for d, v in ((tr.series.get(g) or {}).get(m) or {}).items() if v is not None)
        if len(pts) < 20:
            continue
        pct = m in M.WINDOWS or m in ("PCTHI", "PCTLO")
        rows_out = [[d, v, v, v, v, 0] if pct else [d, int(round(v)), int(round(v)), int(round(v)), int(round(v)), 0] for d, v in pts]
        doc = {"tv_symbol": tv_id, "name": M.name_of(tv_id), "unit": M.unit_of(tv_id), "as_of": as_of, "engine": M.VERSION,
               "source": "JustHodl count over %s, from the Polygon grouped-daily day files JustHodl banks; listings from Nasdaq Trader's symbol directory" % M.GROUP_NAME[g],
               "reason": "today's listings applied back in time (stocks that delisted are not counted on earlier dates); "
                         "new highs and lows use closing prices; 'at the day's high / low' is the close equal to that day's high / low; "
                         "tracks the exchange's figure but is not it",
               "ohlc": rows_out}
        put(OUT_ROOT + tv_id.replace(":", "__") + ".json", doc)
        written += 1
        ids[tv_id] = {"last": pts[-1][0], "value": rows_out[-1][4], "rows": len(pts)}
    summary = {"as_of": as_of, "engine": M.VERSION, "written": written, "ids": ids, "days_used": used, "etfs": len(etfs),
               "days_partial_skipped": skipped, "splits_applied": applied, "directory_issues": len(directory),
               "calendar": [days[0][0], days[-1][0], len(days)], "seconds": round(time.time() - t0, 1),
               "note": "Per-exchange advance/decline, volume and 52-week high/low counts and percent above N-day averages, "
                       "counted by JustHodl over today's listings from the whole-market day files."}
    put(SUMMARY, summary)
    return {"written": written, "days_used": used, "skipped": len(skipped), "splits_applied": applied, "seconds": summary["seconds"]}
