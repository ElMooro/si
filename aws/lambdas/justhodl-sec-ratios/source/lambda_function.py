"""justhodl-sec-ratios - the stock ratios (P/E, P/S, P/B, ROE, margins, EV/EBITDA ...) worked out for free from
companies' own filings with the SEC, kept beside FMP's until they can take FMP's place.

Khalid, 2026-12-02: "there has to be either free sources and cheap sources to get ... all the stock ratios such as p/e
from" and, the same day, "Yes build the free ratios bank from SEC filings so FMP's ratios can come off the bill ...
for US companies, running beside FMP for a few weeks before anything is switched."  Forty-four engines ask FMP for
ratios today.  Once a day this engine:

  1. reads each filer's facts as the SEC published them (data/xbrl-raw/, kept by justhodl-xbrl-fundamentals) - only a
     file written since it last looked - and works out the last twelve months and the newest balance sheet (sr_build)
  2. takes the newest close of every ticker from the warehouse's whole-market daily file, and its shares outstanding
     from the stand-in's shelf (justhodl-reference-shelf), else from the filing's own cover page
  3. works out the ratios under FMP's own field names:
         data/warm/sec-ratios/latest.json.gz           {"price_day", "tickers": {T: {field: value, "basis": {...}}}}
         data/warm/sec-ratios/daily/<price day>.json.gz   the same, kept by day
         data/warm/sec-ratios/fundamentals.json.gz     each ticker's twelve months and balance sheet, with the tags used
  4. lays a share of them beside FMP's own ratios-ttm and key-metrics-ttm (the 30 largest and a turning slice of the
     rest, two light requests a ticker) and keeps the score:
         data/warm/sec-ratios/_state.json.gz           what was read, and each ticker's last comparison
         data/warm/sec-ratios/manifest.json            what is kept, and how it sits beside FMP's field by field

No engine reads these yet: nothing is switched.  The folder is closed to outsiders.  No identifier is kept.
A run that finds no fresh prices, or far fewer tickers than the run before, writes nothing in their place.

Events:  {}                                  the daily run
         {"dry_run": true}                   read and build; write nothing; return the summary
                                             ("tickers": [...] = only these, read anew, their figures returned; "beside": n = lay n beside FMP)
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import re
import time
import urllib.error
import urllib.request

import boto3
from botocore.config import Config
from managed_secret import managed_secret

import sr_build as B

ENGINE = "justhodl-sec-ratios"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/sec-ratios/"
LATEST = ROOT + "latest.json.gz"
DAILY = ROOT + "daily/%s.json.gz"
FUND = ROOT + "fundamentals.json.gz"
STATE = ROOT + "_state.json.gz"
MANIFEST = ROOT + "manifest.json"
INDEX = "data/xbrl-fundamentals-index.json"                     # {ticker: {"cik": ...}}: who files, kept by justhodl-xbrl-fundamentals
RAW_PREFIX = "data/xbrl-raw/"                                   # the SEC's company-facts documents, one a filer
RAW = RAW_PREFIX + "CIK%010d.json"
PRICES = "data/warm/polygon-full/grouped/"                      # the whole-market daily files (Massive's, or justhodl-us-eod's in their place)
SHELF_STATE = "data/warm/massive-standin/_index/reference-state.json.gz"    # {"shares": {ticker: {"w": weighted shares outstanding, ...}}}
FMP = "https://financialmodelingprep.com/stable/%s?symbol=%s&apikey=%s"
BESIDE = 150                    # tickers a day laid beside FMP's own ratios (0 = none)
BESIDE_TOP = 30                 # ... of which the largest, every day
BESIDE_KEEP = 30                # days a ticker's comparison counts in the score
GAP_S = 0.15
RAW_BUDGET_S = 560              # filings are read until this many seconds into the run; the rest wait for the next run
READERS, CHUNK = 4, 24
MIN_SHARE = 0.8                 # fewer tickers than this share of the run before: nothing is written
PRICE_MAX_AGE = 6               # days
DAY_RE = re.compile(r"/(\d{4}-\d{2}-\d{2})\.json\.gz$")

s3 = boto3.client("s3", config=Config(max_pool_connections=16, retries={"max_attempts": 4, "mode": "standard"}))


def _get(key):
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
    except Exception:                                # noqa: BLE001
        return None


def _put(key, doc, gz=True):
    raw = json.dumps(doc, separators=(",", ":") if gz else None, indent=None if gz else 1).encode()
    extra = {"ContentEncoding": "gzip"} if gz else {}
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=gzip.compress(raw, 6) if gz else raw, ContentType="application/json", CacheControl="no-store", **extra)


def _written(prefix):
    """{key: when it was written} of every object under a folder."""
    out, token = {}, None
    while True:
        kw = {"Bucket": S3_BUCKET, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        page = s3.list_objects_v2(**kw)
        for obj in page.get("Contents", []):
            out[obj["Key"]] = obj["LastModified"]
        token = page.get("NextContinuationToken")
        if not token:
            return out


def _prices(now):
    """(the newest session the warehouse holds, {ticker: close}) or (None, {})."""
    days = {}
    for year in (now.year, now.year - 1):
        for key in _written("%s%d/" % (PRICES, year)):
            m = DAY_RE.search(key)
            if m and m.group(1) <= now.date().isoformat():
                days[m.group(1)] = key
        if days:
            break
    for day in sorted(days, reverse=True)[:3]:
        doc = _get(days[day])
        rows = doc.get("results") if isinstance(doc, dict) else None
        closes = {str(r.get("T")): float(r["c"]) for r in rows or [] if isinstance(r, dict) and r.get("T") and isinstance(r.get("c"), (int, float)) and r["c"] > 0}
        if len(closes) > 3000:
            return day, closes
    return None, {}


def ask(path, ticker, key):
    """FMP's own figures of one ticker, or {}.  The address carries the key and is never printed, logged or returned."""
    req = urllib.request.Request(FMP % (path, ticker, key), headers={"User-Agent": "JustHodl-sec-ratios/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            got = json.loads(resp.read())
        return got[0] if isinstance(got, list) and got and isinstance(got[0], dict) else {}
    except urllib.error.HTTPError as exc:
        return {"_error": "HTTP %s" % exc.code}
    except Exception as exc:                         # noqa: BLE001
        return {"_error": type(exc).__name__}


def spell(ticker):
    """The filings index writes a share class with a dash (BRK-B); the price file and the shelf write a dot (BRK.B)."""
    return ticker.replace("-", ".")


def lambda_handler(event, context):
    event = event if isinstance(event, dict) else {}
    dry, started = bool(event.get("dry_run")), time.time()
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    only = {str(t).upper() for t in event.get("tickers") or []} if dry else set()
    state = _get(STATE) or {}
    fund = ((_get(FUND) or {}).get("tickers") or {}) if not only else {}
    index = (_get(INDEX) or {}).get("tickers") or {}
    cik_of = {}
    for t, v in index.items() if isinstance(index, dict) else []:
        try:
            cik_of[str(t).upper()] = int(v.get("cik"))
        except (AttributeError, TypeError, ValueError):
            continue
    day, closes = _prices(now)
    shelf = (_get(SHELF_STATE) or {}).get("shares") or {}
    summary = {"engine": ENGINE, "version": B.VERSION, "generated_at": now.isoformat(timespec="seconds"), "dry_run": dry, "filers": len(cik_of), "price_day": day,
               "prices": len(closes), "shelf_share_counts": len(shelf), "not_written": []}

    # ---- 1. the filings: only a file written since it was last looked at
    written = _written(RAW_PREFIX)
    by_file = {}
    for t, cik in cik_of.items():
        if RAW % cik in written and (not only or t in only):
            by_file.setdefault(RAW % cik, []).append(t)
    seen = dict(state.get("seen") or {})
    stamp = lambda key: written[key].isoformat(timespec="seconds")                       # noqa: E731
    name = lambda key: min(by_file[key])                                               # noqa: E731  (a file is remembered by a ticker of its filer, never by its number)
    size = lambda key: max(closes.get(spell(t), 0.0) * ((shelf.get(spell(t)) or {}).get("w") or 0.0) for t in by_file[key])    # noqa: E731
    todo = sorted((k for k in by_file if only or seen.get(name(k)) != stamp(k)), key=size, reverse=True)       # the largest companies first
    account = {"files": len(by_file), "changed_since_last_looked": len(todo), "read": 0, "unreadable": 0, "nothing_usable": 0, "left_for_the_next_run": 0}

    def one(key):
        facts = _get(key)
        return key, (None if facts is None else (B.fundamentals(facts) or False))
    for i in range(0, len(todo), CHUNK):
        if time.time() - started > RAW_BUDGET_S:
            account["left_for_the_next_run"] = len(todo) - i
            break
        with ThreadPoolExecutor(READERS) as pool:
            for key, got in pool.map(one, todo[i:i + CHUNK]):
                if got is None:
                    account["unreadable"] += 1
                    continue
                seen[name(key)] = stamp(key)
                account["read"] += 1
                account["nothing_usable"] += 0 if got else 1
                for t in by_file[key]:
                    if got:
                        fund[t] = got
                    else:
                        fund.pop(t, None)
    summary["filings"] = account

    # ---- 2. the ratios of every ticker with figures
    out, old = {}, 0
    for t in sorted(fund):
        if t not in cik_of:
            continue
        f = fund[t]
        price = closes.get(spell(t))
        kept = (shelf.get(spell(t)) or {}).get("w")
        cover = (f.get("cover_shares") or [None])[0]
        shares = kept or cover
        row = B.ratios(f, price, shares if price else None)
        is_old = B.old(f, today)
        old += is_old
        row["basis"] = {"twelve_months_to": f["through"], "filed": f["filed"], "form": f.get("form"), "balance_sheet_of": f.get("balance_day"), "price": price,
                        "shares": shares, "shares_from": ("the shelf" if kept else "the filing's cover page" if cover else None), "old": is_old}
        out[t] = row
    priced = sum(1 for r in out.values() if r.get("marketCap"))
    summary["ratios"] = {"tickers": len(out), "with_a_market_value": priced, "figures_marked_old": old}

    # ---- 3. beside FMP's own
    n = int(event.get("beside", 0)) if dry else BESIDE
    comparisons = dict(state.get("beside") or {})
    if n and out:
        key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        ranked = sorted((t for t in out if out[t].get("marketCap")), key=lambda t: -out[t]["marketCap"])
        rest = ranked[BESIDE_TOP:]
        turn = (now.toordinal() * max(1, n - BESIDE_TOP)) % max(1, len(rest))
        pick = (ranked if only else ranked[:BESIDE_TOP] + (rest + rest)[turn:turn + max(0, n - BESIDE_TOP)])[:n]
        asked = errors = 0
        for t in pick:
            if time.time() - started > 840:
                break
            a, b = ask("ratios-ttm", t, key), (time.sleep(GAP_S), ask("key-metrics-ttm", t, key))[1]
            time.sleep(GAP_S)
            asked += 2
            if a.get("_error") or b.get("_error"):
                errors += 1
                continue
            pairs = B.beside(out[t], dict(b, **a))
            if pairs:
                comparisons[t] = {"day": today, "fields": pairs}
        del key
        summary["beside_fmp"] = {"tickers_asked": len(pick), "fmp_requests": asked, "not_answered": errors}
    floor = (now - timedelta(days=BESIDE_KEEP)).date().isoformat()
    comparisons = {t: c for t, c in comparisons.items() if c.get("day", "") >= floor}
    score = B.score([c["fields"] for c in comparisons.values()])
    summary.setdefault("beside_fmp", {}).update({"tickers_in_the_score": len(comparisons), "score": score})

    # ---- 4. keep it
    before = _get(MANIFEST) or {}
    was = ((before.get("ratios") or {}).get("tickers")) or 0
    why = []
    if not day or (now.date() - datetime.strptime(day, "%Y-%m-%d").date()).days > PRICE_MAX_AGE:
        why.append("the newest whole-market price file is of %s" % day)
    if not only and was and len(out) < MIN_SHARE * was:
        why.append("ratios for %d tickers, %d the run before" % (len(out), was))
    if not cik_of:
        why.append("the filings index could not be read")
    if why:
        summary["refused"] = why
        summary["not_written"] = ["everything"]
    summary["seconds"] = round(time.time() - started, 1)
    if dry:
        if only:
            summary["shown"] = {t: {"ratios": out.get(t), "figures": fund.get(t), "beside": (comparisons.get(t) or {}).get("fields")} for t in sorted(only)}
        return summary
    if not why:
        doc = {"schema": "sec-ratios.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": summary["generated_at"], "price_day": day,
               "what": "Ratios worked out from companies' own SEC filings (the last twelve months, the newest balance sheet), the newest close and the shares outstanding; FMP's field names.",
               "tickers": out}
        _put(LATEST, doc)
        _put(DAILY % day, doc)
        _put(FUND, {"schema": "sec-fundamentals.v1", "generated_at": summary["generated_at"], "tickers": fund})
        _put(STATE, {"version": B.VERSION, "seen": seen, "beside": comparisons})
    _put(MANIFEST, {"schema": "sec-ratios-manifest.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": summary["generated_at"], "price_day": day,
                    "reads": "data/xbrl-raw (SEC company facts), data/warm/polygon-full/grouped (closes), data/warm/massive-standin/_index/reference-state (shares outstanding); FMP only to compare",
                    "filings": account, "ratios": summary["ratios"] if not why else before.get("ratios"), "beside_fmp": summary["beside_fmp"], "refused": why or None,
                    "seconds": summary["seconds"]}, gz=False)
    print("[sec-ratios] %s" % json.dumps({"version": B.VERSION, "seconds": summary["seconds"], "price_day": day, "filings": account, "ratios": summary["ratios"],
                                          "beside_fmp": {k: v for k, v in summary["beside_fmp"].items() if k != "score"}, "refused": why or None}))
    return summary
