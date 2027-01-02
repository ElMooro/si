"""justhodl-filing-words - word trends across SEC filings, the way AlphaSense and Bloomberg's document search show how often companies
bring up a subject: 22 words and phrases (recession, layoffs, tariffs, supply chain, material weakness, artificial intelligence ...)
counted month by month since 2001 in every 10-K, 10-Q and 8-K filed with the SEC, against the filings carrying the usual forward-looking
line, with the industries and companies using each word most in the latest month and a test of whether a rising word came before
S&P 500 falls.

Khalid, 2027-01-01 17:00 and 17:03 UTC: "add any features that would enhance my system" and "Also all the important and popular
fetaures from these platforms to my system" (AlphaSense among them). Source: SEC EDGAR full-text search (public domain US government
data; polite use well under ten requests a second with a declared user agent); the S&P 500 from Shiller's monthly data set (PDDL) and the
index bank the Global markets desk keeps (percentage moves only). Daily; the last two months are asked again each day, the rest once,
a first fill over two or three runs. Writes only on change.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import csv
import gzip
import hashlib
import io
import json
import os
import threading
import time
import urllib.parse
import urllib.request

import fw_build as B
import fw_calls as C
from edgar import USER_AGENT

try:  # every request to FMP through the one guarded door: a refusal holds the fleet, use is counted by endpoint
    import fmp_guard
    fmp_guard.install()
except Exception:  # noqa: BLE001 - the guard never blocks the engine
    fmp_guard = None

ENGINE = "justhodl-filing-words"
VERSION = "1.2.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/filing-words.json"
STATE = "data/filing-words/_state.json"
BANK = "filing-words-bank/v1/counts.json.gz"
SPX = "data/warm/fmp/historical-price-eod-full/^GSPC.json.gz"
SHILLER = "https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv"
FTS = "https://efts.sec.gov/LATEST/search-index"
FORMS = "10-K,10-Q,8-K"
WORKERS = 6
BUDGET = 780
GAP = 0.13                 # at most about 7.5 requests a second to the SEC, under its fair-access limit of ten
CALLS = "filing-words-bank/v1/calls.json.gz"
SP500 = "data/sp500.json"
FMP = "https://financialmodelingprep.com/stable/"
CALL_WORKERS = 3
CALLS_CAP = 1_500_000_000      # bytes in all: the first fill (0.51 GB) and one reading again for the short "AI" (about 0.5 GB); past this the engine stops asking and says so
RUN_CAP = 700_000_000          # bytes in one run
DATES_EVERY = 7                # a company's list of calls is read again once a week
CREDIT = ("Source: U.S. Securities and Exchange Commission, EDGAR full-text search (forms 10-K, 10-Q and 8-K with their exhibits). "
          "S&P 500: Robert Shiller's monthly data (datasets/s-and-p-500, PDDL) and month-end closes. Counted and tested by JustHodl.")
SOURCE = [{"name": "SEC EDGAR full-text search", "url": "https://efts.sec.gov/LATEST/search-index"}]


def s3():
    import boto3
    return boto3.client("s3")


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=True, max_age=3600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


_gate = threading.Lock()
_next = [0.0]


def _wait_turn():
    with _gate:
        now = time.time()
        t = max(now, _next[0])
        _next[0] = t + GAP
    if t > now:
        time.sleep(t - now)


def ask(query, m, tries=4):
    """(count, sic buckets, company buckets) for one query in one month"""
    # enddt is inclusive, so the month stops on its own last day
    p = urllib.parse.urlencode({"q": query, "forms": FORMS, "dateRange": "custom", "startdt": m + "-01", "enddt": last_day(m)})
    last = None
    for k in range(tries):
        try:
            _wait_turn()
            with urllib.request.urlopen(urllib.request.Request("%s?%s" % (FTS, p), headers={"User-Agent": USER_AGENT, "Accept": "application/json"}), timeout=60) as r:
                d = json.loads(r.read())
            tot = (d.get("hits") or {}).get("total") or {}
            ag = d.get("aggregations") or {}
            sic = [[b.get("key"), b.get("doc_count")] for b in ((ag.get("sic_filter") or {}).get("buckets") or [])]
            ent = [[b.get("key"), b.get("doc_count")] for b in ((ag.get("entity_filter") or {}).get("buckets") or [])]
            return int(tot.get("value") or 0), sic, ent
        except Exception as e:  # noqa: BLE001 - the search answers 500 now and then; it answers on the next try
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def last_day(m):
    import calendar
    return "%s-%02d" % (m, calendar.monthrange(int(m[:4]), int(m[5:7]))[1])


def shiller():
    try:
        with urllib.request.urlopen(urllib.request.Request(SHILLER, headers={"User-Agent": "JustHodl research (personal use)"}), timeout=60) as r:
            text = r.read().decode("utf-8", "replace")
    except Exception:  # noqa: BLE001
        return {}
    out = {}
    for row in csv.DictReader(io.StringIO(text)):
        d, v = row.get("Date") or "", row.get("SP500")
        try:
            if len(d) >= 7 and float(v) > 0:
                out[d[:7]] = float(v)
        except (TypeError, ValueError):
            continue
    return out


def month_closes(rows):
    out = {}
    for r in rows if isinstance(rows, list) else []:
        d, c = str(r.get("date") or ""), r.get("adjClose") or r.get("close")
        if len(d) >= 10 and isinstance(c, (int, float)) and c > 0:
            if d[:7] not in out or d > out[d[:7]][0]:
                out[d[:7]] = (d, float(c))
    return {k: v[1] for k, v in sorted(out.items())}


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def fmp(path, key, **q):
    """(answer, bytes read); raises on a refusal"""
    url = FMP + path + "?" + urllib.parse.urlencode(dict(q, apikey=key))
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl research (personal use)"}), timeout=20) as r:
        raw = r.read()
    return json.loads(raw or b"null"), len(raw)


def members(client):
    sp = get_json(client, SP500) or {}
    mem = sp.get("members") or []
    out = set()
    for m in (mem.keys() if isinstance(mem, dict) else mem):
        t = (m.get("ticker") or m.get("symbol")) if isinstance(m, dict) else (m[0] if isinstance(m, list) and m else m)
        if t:
            out.add(str(t).upper().replace(".", "-"))
    return sorted(out)


def calls_part(client, t0, budget, event, log):
    """The S&P 500's earnings calls since 2022: the list of each company's calls once a week, every new call once; only the counts of
    the 22 words are kept. Stops at the first refusal, or when the fill uses far more than expected."""
    bank = get_json(client, CALLS) or {}
    seen, dates, tried = bank.get("seen") or {}, bank.get("dates") or {}, bank.get("tried") or {}
    used, days = int(bank.get("bytes") or 0), bank.get("days") or {}
    mem = members(client)
    today = datetime.now(timezone.utc).date()
    day = today.isoformat()
    stop, run_bytes, asked = None, 0, 0
    if len(mem) < 400:
        return {"stop": "S&P 500 list not readable (%d names)" % len(mem)}, None
    try:
        key = fmp_key()
    except Exception as e:  # noqa: BLE001
        return {"stop": "no FMP key (%s)" % type(e).__name__}, None
    pats = C.patterns(B.TERMS)
    lock = threading.Lock()
    saved = [0]

    def keep(final=False):
        """the bank so far: a run that is cut short loses at most the last few hundred calls"""
        if event.get("dry"):
            return
        put_json(client, CALLS, {"seen": seen, "dates": dates, "tried": tried, "bytes": used + run_bytes, "days": dict(days, **{day: int(days.get(day, 0)) + run_bytes}),
                                 "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}, max_age=60)

    def over():
        return time.time() - t0 > budget or stop is not None

    def ask_dates(sym):
        nonlocal run_bytes, asked, stop
        if over():
            return
        try:
            d, nb = fmp("earning-call-transcript-dates", key, symbol=sym)
        except Exception as e:  # noqa: BLE001
            if "429" in str(e) or "402" in str(e) or "403" in str(e):
                stop = "FMP refused (%s)" % str(e)[:60]
            return
        with lock:
            run_bytes += nb
            asked += 1
            lst = [[int(x["fiscalYear"]), int(x["quarter"]), str(x.get("date") or "")[:10]] for x in (d or []) if isinstance(x, dict) and x.get("fiscalYear") and x.get("quarter")]
            dates[sym] = {"at": day, "l": [x for x in lst if x[2] >= C.FIRST_DAY]}

    def ask_call(job):
        nonlocal run_bytes, asked, stop
        sym, y, q, dd = job
        if over() or used + run_bytes > CALLS_CAP or run_bytes > RUN_CAP:
            return
        k = "%dQ%d" % (y, q)
        try:
            d, nb = fmp("earning-call-transcript", key, symbol=sym, year=y, quarter=q)
        except Exception as e:  # noqa: BLE001
            if "429" in str(e) or "402" in str(e) or "403" in str(e):
                stop = "FMP refused (%s)" % str(e)[:60]
            else:
                with lock:
                    tried[sym + "|" + k] = day
            return
        text = (d[0].get("content") if isinstance(d, list) and d and isinstance(d[0], dict) else None) or ""
        h = C.count(text, pats) if len(text) > 2000 else None
        with lock:
            run_bytes += nb
            asked += 1
            if len(text) > 2000:
                seen.setdefault(sym, {})[k] = {"d": str((d[0].get("date") or dd))[:10], "h": h, "v": C.COUNT_V}
                tried.pop(sym + "|" + k, None)
            else:
                tried[sym + "|" + k] = day          # not out yet: tried again after three days
            due = asked - saved[0] >= 1500
            if due:
                saved[0] = asked
        if due:
            with lock:
                keep()

    stale = [s for s in mem if (dates.get(s) or {}).get("at", "") < (today.fromordinal(today.toordinal() - DATES_EVERY)).isoformat()]
    with ThreadPoolExecutor(CALL_WORKERS) as ex:
        list(ex.map(ask_dates, stale))
    back3 = today.fromordinal(today.toordinal() - 3).isoformat()
    jobs = []
    for s in mem:
        for y, q, dd in (dates.get(s) or {}).get("l") or []:
            k = "%dQ%d" % (y, q)
            old = (seen.get(s) or {}).get(k)
            if (old and int(old.get("v") or 1) >= C.COUNT_V) or dd > day or tried.get(s + "|" + k, "") > back3:
                continue
            jobs.append((s, y, q, dd))
    jobs.sort(key=lambda j: j[3], reverse=True)                 # newest calls first
    limit = int(event.get("calls_limit") or 0)
    if limit:
        jobs = jobs[:limit]
    with ThreadPoolExecutor(CALL_WORKERS) as ex:
        list(ex.map(ask_call, jobs))
    used += run_bytes
    days[day] = int(days.get(day, 0)) + run_bytes
    days = dict(sorted(days.items())[-60:])
    left = sum(1 for s in mem for y, q, dd in (dates.get(s) or {}).get("l") or []
               if int(((seen.get(s) or {}).get("%dQ%d" % (y, q)) or {}).get("v") or 0) < C.COUNT_V and dd <= day)
    if used > CALLS_CAP and left:
        stop = stop or "stopped: the fill used %.2f GB, well over the 0.6 GB expected" % (used / 1e9)
    info = {"asked": asked, "run_mb": round(run_bytes / 1e6, 1), "used_gb": round(used / 1e9, 3), "left": left, "calls": sum(len(v) for v in seen.values()),
            "companies": len(seen), "stop": stop}
    log("calls: %s" % json.dumps(info))
    if not event.get("dry"):
        put_json(client, CALLS, {"seen": seen, "dates": dates, "tried": tried, "bytes": used, "days": days, "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}, max_age=60)
    doc = C.build(seen, mem, B.TERMS, today)
    doc.update({"read_calls": info["calls"], "left": left, "stop": stop, "used_gb": info["used_gb"]})
    return info, doc


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    this = now.strftime("%Y-%m")
    bank = get_json(client, BANK) or {}
    counts = bank.get("c") or {}
    extra = bank.get("x") or {}
    fresh = {B.madd(this, -1), this}
    qs = [B.BASE[:3]] + [t[:3] for t in B.TERMS]
    todo = []
    for tid, name, query in qs:
        have = counts.get(tid) or {}
        for m in B.months(B.FIRST, this):
            if m not in have or m in fresh or event.get("full"):
                todo.append((tid, query, m))
    # the newest months first, then the history from 2001 on, the base line before the words of each month
    todo = [x for x in todo if x[2] in fresh] + sorted((x for x in todo if x[2] not in fresh), key=lambda x: (x[2], x[0] != "base"))
    limit = int(event.get("limit") or 0)
    if limit:
        todo = todo[:limit]
    errors, asked = [], 0
    who = B.madd(this, -1)

    def one(job):
        if time.time() - t0 > BUDGET:
            return job, None, "time"
        try:
            return job, ask(job[1], job[2]), None
        except Exception as e:  # noqa: BLE001
            return job, None, str(e)[:60]

    with ThreadPoolExecutor(WORKERS) as ex:
        for (tid, query, m), got, err in ex.map(one, todo):
            if err:
                if err != "time":
                    errors.append("%s %s %s" % (tid, m, err))
                continue
            asked += 1
            n, sic, ent = got
            counts.setdefault(tid, {})[m] = n
            if m == who and tid != "base":
                extra[tid] = {"m": m, "sic": sic, "ent": ent}
    left = sum(1 for tid, name, query in qs for m in B.months(B.FIRST, B.madd(this, -1)) if m not in (counts.get(tid) or {}))
    log("asked %d of %d, %d months still to fill, errors %d %s, %.0f s" % (asked, len(todo), left, len(errors), errors[:3], time.time() - t0))
    if not event.get("dry"):
        put_json(client, BANK, {"c": counts, "x": extra, "at": now.isoformat(timespec="seconds")}, max_age=60)
    base = counts.get("base") or {}
    if sum(1 for m in base if base[m]) < 24:
        return {"ok": True, "filling": True, "asked": asked, "left": left, "errors": errors[:5]}
    doc = B.build(counts, extra, shiller(), month_closes(get_json(client, SPX)), now.date())
    doc["filling"] = left
    calls_info = None
    if not event.get("no_calls"):
        try:
            calls_info, calls_doc = calls_part(client, t0, 720, event, log)
            if calls_doc:
                doc["calls"] = calls_doc
        except Exception as e:  # noqa: BLE001 - the filings half is published whatever happens to the calls half
            calls_info = {"stop": "calls part failed: %s" % str(e)[:120]}
            log(calls_info["stop"])
        if calls_info and not doc.get("calls"):
            old_doc = get_json(client, DOC) or {}
            if old_doc.get("calls"):
                doc["calls"] = old_doc["calls"]
    stamp = hashlib.sha256(json.dumps([doc["through"], doc["series"], [r["companies"] for r in doc["rows"]], left, doc.get("calls"), VERSION]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "left": left, "calls": calls_info, "rows": [{k: r[k] for k in ("id", "now", "yoy", "rank", "test")} for r in doc["rows"]]}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True, "left": left, "calls": calls_info}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "credit": CREDIT, "errors": errors[:10],
                "note": "Counts are filings (a 10-K, 10-Q or 8-K with its exhibits) that hold the word or phrase at least once, from SEC EDGAR full-text search by filing date; the share is per 1,000 filings that month carrying the usual forward-looking line. The running month is left out until it ends."})
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "through": doc["through"], "left": left,
             "asked": asked, "calls": calls_info, "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
