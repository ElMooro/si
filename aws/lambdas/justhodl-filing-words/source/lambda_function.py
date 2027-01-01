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
from edgar import USER_AGENT

ENGINE = "justhodl-filing-words"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/filing-words.json"
STATE = "data/filing-words/_state.json"
BANK = "filing-words-bank/v1/counts.json.gz"
SPX = "data/warm/fmp/historical-price-eod-full/^GSPC.json.gz"
SHILLER = "https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv"
FTS = "https://efts.sec.gov/LATEST/search-index"
FORMS = "10-K,10-Q,8-K"
WORKERS = 6
BUDGET = 800
GAP = 0.13                 # at most about 7.5 requests a second to the SEC, under its fair-access limit of ten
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
    stamp = hashlib.sha256(json.dumps([doc["through"], doc["series"], [r["companies"] for r in doc["rows"]], left, VERSION]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "left": left, "rows": [{k: r[k] for k in ("id", "now", "yoy", "rank", "test")} for r in doc["rows"]]}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True, "left": left}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "credit": CREDIT, "errors": errors[:10],
                "note": "Counts are filings (a 10-K, 10-Q or 8-K with its exhibits) that hold the word or phrase at least once, from SEC EDGAR full-text search by filing date; the share is per 1,000 filings that month carrying the usual forward-looking line. The running month is left out until it ends."})
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "through": doc["through"], "left": left,
             "asked": asked, "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
