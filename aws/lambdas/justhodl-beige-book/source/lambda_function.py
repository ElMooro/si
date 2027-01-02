"""justhodl-beige-book - the Fed's Beige Book scored for tone, by district and topic, every report since May 1970 (Bloomberg's BEIGE
function for JustHodl).

Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg". Source: the Federal Reserve
Bank of Minneapolis Beige Book archive (every report and district since 1970; its site allows research and informational use, so the
text stays in the private bank and only JustHodl's own scores are published). Tone comes from JustHodl's own word lists: growth words
against weakness words, overall and in sentences about jobs, prices, consumers, factories, real estate, loans and energy and farms.
The national reading is tested against recessions (FRED USREC) and the S&P 500 (his FMP plan) with the rule fixed on 1970-2005.
Writes data/beige-book.json.
"""
from __future__ import annotations

try:  # the site's sign-in door (aws/shared/jh_pass)
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import bb_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-beige-book"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/beige-book.json"
BANK = "beige-book-bank/v1/"
INDEX = BANK + "index.json"
REPORT = BANK + "r/%s.json.gz"
PAGE = "https://www.minneapolisfed.org/beige-book-reports/%d/%d-%02d-%s"
FRED = "https://api.stlouisfed.org/fred/series/observations?"
FMP = "https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%5EGSPC&from={0}&to={1}&apikey={2}"
SPANS = [("1969-06-01", "1984-12-31"), ("1985-01-01", "1999-12-31"), ("2000-01-01", "2014-12-31"), ("2015-01-01", "2099-12-31")]
FIRST_YEAR = 1970
UA = "Mozilla/5.0 (JustHodl research)"
WORKERS = 4
SOURCE = [{"name": "Federal Reserve Bank of Minneapolis, Beige Book archive (every report since 1970; research and informational use, text not republished)", "url": "https://www.minneapolisfed.org/region-and-community/regional-economic-indicators/beige-book-archive"},
          {"name": "Board of Governors of the Federal Reserve System, Beige Book", "url": "https://www.federalreserve.gov/monetarypolicy/publications/beige-book-default.htm"},
          {"name": "FRED: NBER recession months (USREC)", "url": "https://fred.stlouisfed.org/series/USREC"},
          {"name": "Financial Modeling Prep: S&P 500 closes (his paid plan, personal use)", "url": "https://site.financialmodelingprep.com/"}]
MONTHS = ["", "January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    return boto3.client("s3")


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=True, max_age=3600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def fetch(url, timeout=40, tries=3):
    """(status, bytes); a 404 is an answer, not an error"""
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return 404, b""
            last = e
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(2 * (k + 1))
    raise last


def label(m):
    return "%s %s" % (MONTHS[int(m[5:7])], m[:4])


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    budget = 780.0
    if context is not None and hasattr(context, "get_remaining_time_in_millis"):
        budget = min(budget, context.get_remaining_time_in_millis() / 1000.0 - 90)
    client = s3()
    now = datetime.now(timezone.utc)
    idx = get_json(client, INDEX) or {}
    found = set(idx.get("months") or [])
    done_years = set(idx.get("years_done") or [])
    banked = set(idx.get("banked") or [])

    # 1. which reports exist (a summary page answers): a past year is scanned once, this year and last year each run
    jobs = []
    for y in range(FIRST_YEAR, now.year + 1):
        if y in done_years and y < now.year - 1:
            continue
        for m in range(1, 13):
            mm = "%04d-%02d" % (y, m)
            if mm in found or (y == now.year and m > now.month):
                continue
            jobs.append((y, m))
    with ThreadPoolExecutor(WORKERS) as ex:
        for (y, m), (st, _) in zip(jobs, ex.map(lambda ym: fetch(PAGE % (ym[0], ym[0], ym[1], "su")), jobs)):
            if st == 200:
                found.add("%04d-%02d" % (y, m))
    for y in range(FIRST_YEAR, now.year - 1):
        done_years.add(y)
    log("reports known: %d (%s to %s); %d months asked" % (len(found), min(found) if found else None, max(found) if found else None, len(jobs)))

    # 2. bank every report not banked yet (twelve districts and the summary), newest first so the page is current early
    todo = sorted(found - banked, reverse=True)
    read_now, shown_empty = [], []
    for m in todo:
        if time.time() - t0 > budget:
            break
        y, mo = int(m[:4]), int(m[5:7])
        codes = B.CODES + ["su"]
        with ThreadPoolExecutor(WORKERS) as ex:
            res = list(ex.map(lambda c: (c, fetch(PAGE % (y, y, mo, c))), codes))
        texts = {c: B.page_text(b) for c, (st, b) in res if st == 200}
        empty = [(c, b) for c, (st, b) in res if st == 200 and not texts.get(c)]
        if empty and not shown_empty:
            c, b = empty[0]
            t = b.decode("utf-8", "replace")
            log("%s %s: page of %d bytes gave no text (<p> %d, <pre> %d, rich-text area %s)" % (m, c, len(b), t.count("<p"), t.count("<pre"), "i9-c-rich-text-area" in t))
            shown_empty.append(m)
        texts = {c: t for c, t in texts.items() if t}
        if len([c for c in texts if c != "su"]) < 8:
            log("%s: only %d districts readable, kept for the next run" % (m, len(texts)))
            continue
        put_json(client, REPORT % m, {"m": m, "texts": texts}, max_age=0)
        banked.add(m)
        read_now.append(m)
    idx.update({"months": sorted(found), "years_done": sorted(done_years), "banked": sorted(banked), "updated_at": now.isoformat(timespec="seconds")})
    put_json(client, INDEX, idx, gz=False, max_age=0)
    log("banked now %d, in all %d of %d" % (len(read_now), len(banked), len(found)))

    # 3. score every banked report (the scores are cheap; the text never leaves the private bank)
    reports = []
    for m in sorted(banked):
        d = get_json(client, REPORT % m)
        if not d:
            continue
        r = B.national(m, d.get("texts") or {})
        if r:
            reports.append(r)
    if len(reports) < 12:
        raise RuntimeError("too few reports scored: %d" % len(reports))
    reports = B.with_ranks(reports)

    # 4. the test: recessions (FRED) and the S&P 500 (FMP) after the weakest fifth of readings, rule fixed on 1970-2005
    rec, closes = {}, {}
    try:
        key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
        st, b = fetch(FRED + urllib.parse.urlencode({"series_id": "USREC", "api_key": key, "file_type": "json", "observation_start": "1969-01-01"}), 60)
        for o in json.loads(b).get("observations") or []:
            try:
                rec[o["date"][:7]] = int(float(o["value"]))
            except (TypeError, ValueError):
                pass
    except Exception as e:  # noqa: BLE001
        log("recession months not read (%s)" % type(e).__name__)
    try:
        key = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        rows = []
        for a, b2 in SPANS:     # the light history answers about 20 years at a time, so it is asked in pieces
            st, b = fetch(FMP.format(a, b2, urllib.parse.quote(key)), 90)
            rows.extend(json.loads(b) or [])
        for x in sorted(rows, key=lambda x: x.get("date", "")):
            if x.get("price") or x.get("close"):
                closes[x["date"][:7]] = float(x.get("price") or x.get("close"))
    except Exception as e:  # noqa: BLE001
        log("S&P 500 closes not read (%s)" % type(e).__name__)
    log("recession months %d, S&P 500 months %d (from %s)" % (len(rec), len(closes), min(closes) if closes else None))
    test = B.test(reports, closes, rec)

    last = dict(reports[-1])
    last["label"] = label(last["m"])
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
        "latest": {k: last.get(k) for k in ("m", "label", "tone", "pct", "chg_1y", "topics", "recession", "uncertain", "summary", "n")},
        "previous": {k: reports[-2].get(k) for k in ("m", "tone", "topics")} if len(reports) > 1 else None,
        "series": [[r["m"], r["tone"], r.get("pct"), r.get("chg_1y"), r["recession"], r["uncertain"]] + [r["topics"].get(k) for k, _, _ in B.TOPICS] for r in reports],
        "series_cols": ["month", "tone", "pct_so_far", "chg_1y", "recession_words", "uncertain_words"] + [k for k, _, _ in B.TOPICS],
        "topics": [[k, n] for k, n, _ in B.TOPICS],
        "districts": B.district_table(reports), "district_cols": B.DISTRICT_COLS,
        "district_series": {c: [[r["m"], r["d"].get(c)] for r in reports] for c in B.CODES},
        "district_names": dict(B.DISTRICTS),
        "recessions": sorted(m for m, v in rec.items() if v == 1),
        "test": test,
        "coverage": {"reports_known": len(found), "reports_scored": len(reports), "first": reports[0]["m"], "last": reports[-1]["m"], "read_now": len(read_now),
                     "left_to_read": len(found - banked)},
        "source": SOURCE,
        "method": ["Every Beige Book since May 1970: the twelve district reports and the national summary, read from the Minneapolis Fed's archive.",
                   "Tone = (growth words - weakness words) / (both) x 100 for each district, -100 to +100; the national reading is the average of the twelve districts.",
                   "The word lists are JustHodl's own: growth words such as increased, grew, strong, improved, rebound; weakness words such as declined, weak, slowed, soft, layoffs, uncertain.",
                   "Topic tone counts the same words only in sentences about that topic (jobs and wages, prices, consumers, factories, real estate, loans, energy and farms). For prices a positive reading means rising prices.",
                   "Each report is ranked only against the reports before it, so the past readings show what was known then.",
                   "The test: reports in the weakest fifth so far, against all others, for a recession starting within 12 months (NBER months through FRED) and the S&P 500 six months later; the rule was fixed on 1970-2005 and is shown for 2006 on separately."],
        "limitations": ["Word counts miss negation and context (\"less weak\" counts as weak); a change in the Fed's writing style over the decades can move the level, so the rank against recent years matters more than the raw number.",
                        "The archive's text is not republished here; only JustHodl's scores are."],
    }
    doc["read"] = B.read_line(doc)
    size = put_json(client, DOC, doc)
    log("wrote %d bytes in %.1f s" % (size, time.time() - t0))
    return {"engine": ENGINE, "version": VERSION, "ok": True, "known": len(found), "scored": len(reports), "read_now": len(read_now),
            "left": len(found - banked), "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}


def lambda_handler(event, context):
    return run(event, context)
