"""justhodl-sec-ratios - the stock ratios (P/E, P/S, P/B, ROE, margins, EV/EBITDA ...) worked out for free from
companies' own filings with the SEC, kept beside FMP's until they can take FMP's place.

Khalid, 2026-12-02: "there has to be either free sources and cheap sources to get ... all the stock ratios such as p/e
from" and, the same day, "Yes build the free ratios bank from SEC filings so FMP's ratios can come off the bill ...
for US companies, running beside FMP for a few weeks before anything is switched."  Forty-four engines ask FMP for
ratios today.  Once a day this engine:

  0. asks the SEC which companies filed a 10-K or a 10-Q since it last looked (the daily index: one small file a
     day) and fetches those companies' facts (data.sec.gov, no key; the copy in data/xbrl-raw/ is refreshed with it)
  1. reads each filer's facts as the SEC published them (data/xbrl-raw/, also kept by justhodl-xbrl-fundamentals once a
     week) - only a file written since it last looked - and works out the last twelve months and the newest balance
     sheet (sr_build)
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
                                             ("tickers": [...] = only these, read anew, their figures returned; "beside": n = lay n beside FMP;
                                              "intake": n = read the SEC's index and fetch at most n filers' facts, keeping nothing;
                                              "max_copies": n = read at most n of the copies kept)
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
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

import edgar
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
SEC_INDEX = "https://www.sec.gov/Archives/edgar/daily-index/%d/QTR%d/master.%s.idx"      # every filing of one day, one small file
SEC_FACTS = "https://data.sec.gov/api/xbrl/companyfacts/CIK%010d.json"                 # one filer's facts; no key; fair access 10 requests a second
INDEX_DAYS = 50                 # days of the index read on a first run (a whole reporting season); after that, the days since the last one read
INTAKE_BUDGET_S = 480           # filers' facts are fetched until this many seconds into the run; the rest wait for the next run
#                                 (ops 7168: 4,236 filers filed in the last fifty days - a first reporting season takes a few nights, the largest first)
INTAKE_THREADS = 3
SEC_GAP_S = 0.34                # a pause after each request of each thread: under half the SEC's fair-access rate
BESIDE = 150                    # tickers a day laid beside FMP's own ratios (0 = none)
BESIDE_TOP = 30                 # ... of which the largest, every day
BESIDE_KEEP = 30                # days a ticker's comparison counts in the score
GAP_S = 0.15
RAW_BUDGET_S = 700              # the copies kept are read until this many seconds into the run; the rest wait for the next run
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


def sec(url, etag=None, timeout=60):
    """(status, body, the SEC's ETag).  The client name sent is the shared SEC client's declared one; it is never printed."""
    headers = {"User-Agent": edgar.USER_AGENT, "Accept-Encoding": "gzip"}
    if etag:
        headers["If-None-Match"] = etag
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout) as resp:
            raw = resp.read()
            if resp.headers.get("Content-Encoding") == "gzip":
                raw = gzip.decompress(raw)
            return 200, raw, resp.headers.get("ETag")
    except urllib.error.HTTPError as exc:
        return exc.code, None, None
    except Exception:                                # noqa: BLE001
        return 0, None, None


def intake(took, cik_of, files, size, started, today, dry, limit):
    """Step 0.  Who filed since the last look, and their facts fresh from the SEC.
    -> (what to remember, an account, [(file key, figures or False, when the copy was written or None)])."""
    due, through = dict(took.get("due") or {}), took.get("through")
    number_of = {cik_of[min(ts)]: min(ts) for ts in files.values()}            # filer number -> the ticker it is remembered by
    days, read = B.index_days(through, today, INDEX_DAYS), []
    for d in days:
        for attempt in range(3):                     # a day is asked three times before it counts as failed (the SEC answers 503 when busy)
            status, body, _ = sec(SEC_INDEX % (int(d[:4]), B.quarter(d), d.replace("-", "")), timeout=40)
            time.sleep(SEC_GAP_S if status == 200 else 2.0)
            if status == 200:
                break
        read.append((d, status))
        if status == 200:                            # whoever filed is fetched now, whether or not an earlier day has to be asked again
            for number, filed in B.filers(body.decode("latin-1"), number_of).items():
                due[number_of[number]] = max(due.get(number_of[number], ""), filed)
    through, failed = B.read_through(through, read, took.get("failed"))
    floor = (datetime.strptime(today, "%Y-%m-%d") - timedelta(days=B.GIVE_UP_DAYS)).date().isoformat()
    due = {t: d for t, d in due.items() if d >= floor and t in cik_of and RAW % cik_of[t] in files}
    queue = sorted(due, key=lambda t: -size(RAW % cik_of[t]))
    account = {"index_days_asked": len(read), "with_a_file": sum(1 for _, st in read if st == 200), "days_that_failed": {d: st for d, st in read if st != 200},
               "read_through": through, "filers_due": len(queue), "new_facts": 0, "unchanged": 0, "not_fetched": 0, "left_for_the_next_run": 0}

    def fetch(t):
        key, etag = RAW % cik_of[t], None
        try:
            etag = (s3.head_object(Bucket=S3_BUCKET, Key=key).get("Metadata") or {}).get("sec-etag")
        except Exception:                            # noqa: BLE001
            pass
        status, body, new = sec(SEC_FACTS % cik_of[t], etag)
        time.sleep(SEC_GAP_S)
        if status == 304:
            return t, "unchanged", None, None
        if status != 200 or not body:
            return t, "not_fetched", None, None
        try:
            facts = json.loads(body.decode("utf-8", "ignore"))
        except ValueError:
            return t, "not_fetched", None, None
        when = None
        if not dry:                                  # the copy justhodl-xbrl-fundamentals keeps, as it keeps it: the SEC's bytes and the SEC's ETag
            s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", Metadata={"sec-etag": new} if new else {})
            when = s3.head_object(Bucket=S3_BUCKET, Key=key)["LastModified"]
        return t, "new_facts", (B.fundamentals(facts) or False), when
    fresh = []
    queue = queue[:limit] if limit is not None else queue
    for i in range(0, len(queue), INTAKE_THREADS * 4):
        if time.time() - started > INTAKE_BUDGET_S:
            account["left_for_the_next_run"] = len(queue) - i
            break
        with ThreadPoolExecutor(INTAKE_THREADS) as pool:
            for t, what, got, when in pool.map(fetch, queue[i:i + INTAKE_THREADS * 4]):
                account[what] += 1
                if what != "not_fetched":
                    due.pop(t, None)
                if what == "new_facts":
                    fresh.append((RAW % cik_of[t], got, when))
    return {"through": through, "due": due, "failed": failed}, account, fresh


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
    # ---- 0. who filed since the last look: their facts fresh from the SEC
    took = state.get("intake") or {}
    if not dry or event.get("intake"):
        took, summary["intake"], fresh = intake(took, cik_of, by_file, size, started, today, dry, int(event["intake"]) if dry else None)
        for key, got, when in fresh:
            for t in by_file[key]:
                if got:
                    fund[t] = got
                else:
                    fund.pop(t, None)
            if when is not None:
                written[key] = when
                seen[name(key)] = stamp(key)
        if dry:
            summary["intake"]["shown"] = {min(by_file[key]): (got or None) for key, got, _ in fresh[:12]}
    todo = sorted((k for k in by_file if only or seen.get(name(k)) != stamp(k)), key=size, reverse=True)       # the largest companies first
    if dry and event.get("max_copies") is not None:
        todo = todo[:int(event["max_copies"])]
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
    out, old, left_out = {}, 0, {}
    for t in sorted(fund):
        if t not in cik_of:
            continue
        f = fund[t]
        ok, why_not = B.usable(f, today)
        if not ok:
            left_out[why_not] = left_out.get(why_not, 0) + 1
            continue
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
    summary["ratios"] = {"tickers": len(out), "with_a_market_value": priced, "figures_marked_old": old, "left_out": left_out}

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
        _put(STATE, {"version": B.VERSION, "seen": seen, "beside": comparisons, "intake": took})
    _put(MANIFEST, {"schema": "sec-ratios-manifest.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": summary["generated_at"], "price_day": day,
                    "reads": "the SEC's daily index and company facts (no key), data/xbrl-raw (the copies kept), data/warm/polygon-full/grouped (closes), data/warm/massive-standin/_index/reference-state (shares outstanding); FMP only to compare",
                    "intake": summary.get("intake"), "filings": account, "ratios": summary["ratios"] if not why else before.get("ratios"), "beside_fmp": summary["beside_fmp"],
                    "refused": why or None,
                    "seconds": summary["seconds"]}, gz=False)
    print("[sec-ratios] %s" % json.dumps({"version": B.VERSION, "seconds": summary["seconds"], "price_day": day, "intake": summary.get("intake"), "filings": account, "ratios": summary["ratios"],
                                          "beside_fmp": {k: v for k, v in summary["beside_fmp"].items() if k != "score"}, "refused": why or None}))
    return summary
