"""justhodl-exchange-bars - the daily bars Massive is asked for that the FMP price bank does not keep.

Nine coins and three currency crosses are asked of Massive (Polygon) as X:<coin> and C:<pair>.  Massive is about to close
the account (Khalid, 2026-11-29; 2026-12-01: "Crypto and currencies").  The FMP price bank keeps most pairs and every
index, but not these.  Once a day, after the UTC day has ended, this engine asks FMP - the subscription already paid
for - for each symbol the price bank lacks, and keeps its finished days in the price bank's own shape:

    data/warm/exchange-bars/<SYMBOL>.json.gz        [{"date", "open", "high", "low", "close", "volume"}, ...] newest first
    data/warm/exchange-bars/manifest.json           what is kept, through which day, what the last run did

A symbol the price bank itself keeps (fresh) is left to it.  The first run takes the history since 2015; every later
run asks only for the last days.  The day still running is never kept.  aws/shared/massive_standin.py reads this
folder when the price bank has no file, so a request for X:BTCUSD or C:AUDJPY is answered without Massive.

1.1.0 (Khalid, 2026-12-02: "the daily coin file ... Building their refreshers is next").  One engine asks Massive for
the WHOLE coin market of a day.  The run now also keeps every coin of Massive's own newest day files (a coin's first
fill is one request), and builds that day file from the histories kept:

    data/warm/massive-standin/_built/grouped-crypto/<Y>/<date>.json.gz   built every day, beside Massive's own (never read by an engine)
    data/warm/massive-standin/grouped-crypto/<Y>/<date>.json.gz          written ONLY once Massive's own file has been missing two days running:
                                                                         the stand-in then answers the day file from it

Events:  {}                       the daily run
         {"dry_run": true}        read, build and check; write nothing; return the summary ("limit": n = only the n largest coins of the market)
         {"symbols": [...]}       these symbols instead of the list (no day file)
"""
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import re
import time
import urllib.error
import urllib.request

import boto3
from managed_secret import managed_secret
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

import xb_build as B

ENGINE = "justhodl-exchange-bars"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/exchange-bars/"
MANIFEST = ROOT + "manifest.json"
PRICE_BANK = "data/warm/fmp/historical-price-eod-full/"
FMP = "https://financialmodelingprep.com/stable/historical-price-eod/full?symbol=%s&from=%s&to=%s&apikey=%s"
FRESH_DAYS = 4              # the price bank's own file counts as kept when its newest day is this recent
GAP_S = 0.15
BUDGET_S = 480
SHELF = "data/warm/massive-standin/"
DAY = SHELF + "grouped-crypto/%s/%s.json.gz"                  # the stand-in reads this one before the Polygon bank's
BUILT = SHELF + "_built/grouped-crypto/%s/%s.json.gz"         # a built copy kept beside Massive's own; no engine reads it
SCALE = SHELF + "_index/coin-volume-scale.json.gz"             # every coin's volume factor; the stand-in multiplies by it
MASSIVE_DAYS = "data/warm/polygon-bank/grouped-crypto/"       # Massive's own day files, as the Polygon bank keeps them
DAY_KEY_RE = re.compile(r"/(\d{4}-\d{2}-\d{2})\.json\.gz$")

s3 = boto3.client("s3")


def _get(key):
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                                # noqa: BLE001
        return None
    try:
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
    except Exception:                                # noqa: BLE001
        return None


def _put(key, doc, gz=True):
    raw = json.dumps(doc, separators=(",", ":") if gz else None, indent=None if gz else 1).encode()
    extra = {"ContentEncoding": "gzip"} if gz else {}
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=gzip.compress(raw, 6) if gz else raw, ContentType="application/json", CacheControl="no-store", **extra)


def _massive_days():
    """{day: key} of every whole-market coin file Massive left in the Polygon bank."""
    out, token = {}, None
    while True:
        kw = {"Bucket": S3_BUCKET, "Prefix": MASSIVE_DAYS, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        page = s3.list_objects_v2(**kw)
        for obj in page.get("Contents", []):
            m = DAY_KEY_RE.search(obj["Key"])
            if m:
                out[m.group(1)] = obj["Key"]
        token = page.get("NextContinuationToken")
        if not token:
            return out


def day_files(now, kept, coins, massive_days, dry, table=None):
    """Build the whole-market coin file of the last days from the histories kept; say what was written where."""
    days = [(now.date() - timedelta(days=i)).isoformat() for i in range(1, B.DAYS_BACK + 1)]
    run = B.missing_run(days, massive_days)
    holding = sum(1 for s in coins if kept.get(s))
    account = {"coins_with_a_history": holding, "massive_file_missing_days_running": run, "built_beside_massive": [], "written_in_massives_place": [], "not_the_market": {}}
    for d in (days[:run] if run >= B.FROZEN_AFTER else days[:2]):
        doc, n = B.day_file(d, kept, coins, table)
        if not B.enough(n, holding):
            account["not_the_market"][d] = n                   # FMP has not closed that day for most coins yet: the next run takes it
            continue
        if run >= B.FROZEN_AFTER:
            if not dry:
                _put(DAY % (d[:4], d), doc)
            account["written_in_massives_place"].append(d)
            continue
        if not dry:
            _put(BUILT % (d[:4], d), doc)
        account["built_beside_massive"].append(d)
        if d in massive_days and "beside_massive" not in account:
            account["beside_massive"] = dict(B.beside(doc, _get(massive_days[d])), day=d)
    if 0 < run < B.FROZEN_AFTER:
        account["waiting"] = "Massive's own file of %s is not there; the built one takes its place after %d days running" % (days[0], B.FROZEN_AFTER)
    return account


def ask(symbol, lo, hi, key):
    """(payload, None) or (None, why).  The address carries the key and is never printed, logged or returned."""
    req = urllib.request.Request(FMP % (symbol, lo, hi, key), headers={"User-Agent": "JustHodl-exchange-bars/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return json.loads(resp.read()), None
    except urllib.error.HTTPError as exc:
        return None, "HTTP %s" % exc.code
    except Exception as exc:                         # noqa: BLE001
        return None, type(exc).__name__


def lambda_handler(event, context):
    event = event if isinstance(event, dict) else {}
    dry = bool(event.get("dry_run"))
    started = time.time()
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    asked = event.get("symbols")
    whole = not (isinstance(asked, list) and asked)
    symbols = list(B.SYMBOLS) if whole else [str(s).upper() for s in asked][:40]
    coins, massive_days, before, massive_files = [], {}, {}, {}
    if whole:
        massive_days = _massive_days()
        massive_files = {d: _get(massive_days[d]) for d in sorted(massive_days)[-B.SCALE_FILES:]}
        market = B.universe([massive_files[d] for d in sorted(massive_files)[-B.UNIVERSE_FILES:]])
        if dry and event.get("limit"):
            market = market[:int(event["limit"])]
        coins = list(B.COINS) + [c for c in market if c not in B.SYMBOLS][:B.UNIVERSE_MAX]
        symbols = symbols + coins[len(B.COINS):]
        before = (_get(MANIFEST) or {}).get("symbols") or {}
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    since = (now - timedelta(days=B.DAYS_BACK + 1)).date().isoformat()
    since_scale = (now - timedelta(days=B.SCALE_LOOKBACK_DAYS)).date().isoformat()
    out, calls, recent, measured = {}, 0, {}, {}
    for symbol in symbols:
        rec = {}
        out[symbol] = rec
        if time.time() - started > BUDGET_S:
            rec["waiting"] = "the run's time was up"
            continue
        theirs = _get(PRICE_BANK + symbol + ".json.gz")
        newest_theirs = max((str(r.get("date"))[:10] for r in theirs if isinstance(r, dict) and r.get("date")), default=None) if isinstance(theirs, list) else None
        if newest_theirs and newest_theirs >= (now - timedelta(days=FRESH_DAYS)).date().isoformat():
            rec["left_to_the_price_bank"] = newest_theirs
            recent[symbol] = B.recent(theirs, since)
            measured[symbol] = B.recent(theirs, since_scale)
            continue
        kept = _get(ROOT + symbol + ".json.gz")
        kept = kept if isinstance(kept, list) else None
        newest = max((r["date"] for r in kept), default=None) if kept else None
        none_since = (before.get(symbol) or {}).get("no_history_since") if not kept and symbol not in B.SYMBOLS else None
        if none_since and (now.date() - datetime.strptime(none_since, "%Y-%m-%d").date()).days % B.RETRY_DAYS:
            rec["no_history_since"] = none_since               # FMP had none: asked again every RETRY_DAYS
            continue
        fresh, why = {}, None
        for lo, hi in B.windows(newest, today, B.first_day(symbol, today)):
            payload, why = ask(symbol, lo, hi, key)
            calls += 1
            time.sleep(GAP_S)
            if payload is None:
                break
            got = B.rows_of(payload, symbol)
            fresh.update(got)
            if not got:
                break                                # nothing older: the history starts here
        if why and not fresh:
            rec["not_read"] = why
            continue
        doc, added, changed = B.merge(kept, fresh, today)
        if not kept and symbol not in B.SYMBOLS:
            doc, cut = B.clean_tail(doc)                       # a small coin's first fill: the days since its last unit slip
            if cut:
                rec["starts_after_a_unit_slip"] = cut
            if len(doc) < B.MIN_ROWS:
                rec["no_history_since"] = none_since or today
                continue
        refused = B.check(doc, kept)
        rec.update({"days": len(doc), "first": doc[-1]["date"] if doc else None, "newest": doc[0]["date"] if doc else None, "added": added, "changed": changed})
        if refused:
            rec["refused"] = refused
            if kept:
                recent[symbol] = B.recent(kept, since)
            continue
        recent[symbol] = B.recent(doc, since)
        measured[symbol] = B.recent(doc, since_scale)
        if not dry and (added or changed):
            _put(ROOT + symbol + ".json.gz", doc)
            rec["written"] = True
    table, scale_account = None, None
    if whole:
        was = _get(SCALE) or {}
        table = was if was.get("coins") else None
        newest_massive = max(massive_files, default=None)
        if newest_massive and newest_massive >= (now - timedelta(days=B.SCALE_FRESH_DAYS + 1)).date().isoformat():
            wanted = {s: rows for s, rows in measured.items() if B.COIN_RE.fullmatch(s)}
            factors = B.volume_scale(wanted, B.massive_volumes(massive_files), was.get("coins"))
            if len(factors) >= B.DAY_MIN:
                fresh_table = B.scale_table(factors, was, now.isoformat(timespec="seconds"))
                scale_account = {"coins": len(factors), "measured_through_the_newest_file": sum(1 for s in wanted if (factors.get(s) or {}).get("through") == newest_massive),
                                 "market": fresh_table["market"], "massive_files": [min(massive_files), newest_massive]}
                if not dry and fresh_table["coins"] != (was.get("coins") or {}):
                    _put(SCALE, fresh_table)
                    scale_account["written"] = True
                table = fresh_table
            else:
                scale_account = {"not_measured": "%d coins have enough common days: fewer than %d" % (len(factors), B.DAY_MIN)}
        else:
            scale_account = {"standing": "Massive's newest coin file is %s: nothing is measured, the factors kept stand (%d coins)" % (newest_massive, len((was.get("coins") or {})))}
    day_account = day_files(now, recent, coins, massive_days, dry, table) if whole else None
    summary = {"engine": ENGINE, "version": B.VERSION, "generated_at": now.isoformat(timespec="seconds"), "dry_run": dry, "symbols": out,
               "fmp_requests": calls, "seconds": round(time.time() - started, 1)}
    if whole:
        summary["coin_market"] = {"coins": len(coins), "read_from": sorted(massive_days)[-B.UNIVERSE_FILES:], "day_file": day_account, "volume_scale": scale_account}
    if not dry:
        if not whole:                                          # a run of a few named symbols keeps what the manifest says of the rest
            was = _get(MANIFEST) or {}
            out = dict(was.get("symbols") or {}, **out)
            summary["coin_market"] = was.get("coin_market")
        _put(MANIFEST, {"schema": "exchange-bars-manifest.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": summary["generated_at"],
                        "what": "Finished daily bars of the coins and currency crosses Massive is asked for and the FMP price bank does not keep, from FMP, in the price bank's own shape; and the whole-market coin file of a day built from them.",
                        "source": "fmp:historical-price-eod/full", "symbols": out, "coin_market": summary.get("coin_market"),
                        "last_run": {"fmp_requests": calls, "seconds": summary["seconds"]}}, gz=False)
    tally = lambda name: sum(1 for v in summary["symbols"].values() if v.get(name))                      # noqa: E731
    print("[exchange-bars] %s" % json.dumps({"version": B.VERSION, "dry_run": dry, "fmp_requests": calls, "seconds": summary["seconds"], "symbols": len(summary["symbols"]),
                                             "written": tally("written"), "left_to_the_price_bank": tally("left_to_the_price_bank"), "no_history": tally("no_history_since"),
                                             "waiting": tally("waiting"), "not": sorted(s for s, v in summary["symbols"].items() if v.get("not_read") or v.get("refused"))[:40],
                                             "day_file": day_account}))
    return summary
