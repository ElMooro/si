"""justhodl-new-issues - new corporate bond deals of S&P 500 companies from their own SEC filings (Bloomberg NIM / NI for JustHodl).

Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop until you
add all of them one by one". Free, official sources only:
  SEC EDGAR full index (banked nightly by justhodl-edgar-full-index under data/warm/edgar-filings/): every pricing term sheet
    (form FWP) and debt prospectus supplement (424B2) since 2006, counted by week for each company.
  The term sheets themselves (sec.gov/Archives, polite: under 5 requests a second, a declared User-Agent): amount, coupons,
    maturities, spread over Treasuries, ratings, for the last 45 days. Each sheet is read once and kept privately.
  FMP sp500-constituent (his paid plan, one call): today's members with their SEC number and sector.
Banks, brokers and other financial companies are left out: they file thousands of structured notes under the same forms.
Writes data/new-issues.json. Private: new-issues-bank/v1/ (quarter counts, read term sheets).
"""
from __future__ import annotations

try:  # the site's sign-in door (aws/shared/jh_pass)
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import ni_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-new-issues"
VERSION = "1.0.2"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/new-issues.json"
STATE = "new-issues-bank/v1/_state.json"
PART = "new-issues-bank/v1/q/%s.json.gz"
SHEET = "new-issues-bank/v1/sheet/%s.json"
DAY = "new-issues-bank/v1/day/%s.json.gz"
PART_V = 2                     # raise when quarter_part() keeps more, so banked quarters are read again
PARSER = 3                     # raise when term_sheet() reads differently, so kept sheets are read again
IDX_PREFIX = "data/warm/edgar-filings/full-index/"
JSON_PREFIX = "data/warm/edgar-filings/"
FIRST_YEAR = 2006
RECENT_DAYS = 45
MAX_SHEETS = 220
SEC_UA = "JustHodl Research raafouis@gmail.com"
FMP = "https://financialmodelingprep.com/stable/sp500-constituent?apikey=%s"
SOURCE = [{"name": "SEC EDGAR full index and the companies' own pricing term sheets (form FWP) and prospectus supplements (424B2)", "url": "https://www.sec.gov/Archives/edgar/full-index/"},
          {"name": "Financial Modeling Prep: today's S&P 500 members with their SEC numbers and sectors (his paid plan, personal use)", "url": "https://site.financialmodelingprep.com/"}]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    return boto3.client("s3")


def get_raw(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw


def get_json(client, key):
    raw = get_raw(client, key)
    try:
        return json.loads(raw) if raw else None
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


def list_keys(client, prefix):
    out, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix}
        if tok:
            kw["ContinuationToken"] = tok
        r = client.list_objects_v2(**kw)
        out.extend(r.get("Contents") or [])
        if not r.get("IsTruncated"):
            return out
        tok = r.get("NextContinuationToken")


def sources(client):
    """quarter 'YYYY-QN' -> newest banked index object (the full-index file, or the nightly JSON for the running quarter)"""
    best = {}
    for o in list_keys(client, IDX_PREFIX):
        name = o["Key"][len(IDX_PREFIX):]
        if name.endswith(".master.idx.gz"):
            q = name.replace(".master.idx.gz", "").replace("QTR", "Q")
            best[q] = {"key": o["Key"], "kind": "idx", "etag": o.get("ETag", "").strip('"'), "modified": o["LastModified"].isoformat()}
    for o in list_keys(client, JSON_PREFIX):
        p = o["Key"][len(JSON_PREFIX):].split("/")
        if len(p) == 2 and p[0].isdigit() and p[1].startswith("QTR") and p[1].endswith(".json.gz"):
            q = "%s-Q%s" % (p[0], p[1][3])
            rec = {"key": o["Key"], "kind": "json", "etag": o.get("ETag", "").strip('"'), "modified": o["LastModified"].isoformat()}
            if q not in best or rec["modified"] > best[q]["modified"]:
                best[q] = rec
    return {q: v for q, v in best.items() if q[:4].isdigit() and int(q[:4]) >= FIRST_YEAR}


def sec_text(path, timeout=30):
    url = "https://www.sec.gov/Archives/" + path.lstrip("/")
    req = urllib.request.Request(url, headers={"User-Agent": SEC_UA, "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read(3_000_000)
        if r.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
    return raw.decode("latin-1", "replace")


def members(key):
    req = urllib.request.Request(FMP % urllib.parse.quote(key), headers={"User-Agent": "JustHodl-NewIssues/1.0"})
    with urllib.request.urlopen(req, timeout=40) as r:
        cons = json.loads(r.read().decode("utf-8", "replace"))
    info, skipped = {}, 0
    for c in cons if isinstance(cons, list) else []:
        cik = B.norm_cik(c.get("cik"))
        t = str(c.get("symbol") or "").upper().replace(".", "-")
        if not cik or not t:
            continue
        if not B.is_bond_issuer(c.get("name"), c.get("sector")):
            skipped += 1
            continue
        info[cik] = (t, c.get("name"), c.get("sector"))
    return info, skipped, len(cons) if isinstance(cons, list) else 0


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    budget = 780.0
    if context is not None and hasattr(context, "get_remaining_time_in_millis"):
        budget = min(budget, context.get_remaining_time_in_millis() / 1000.0 - 60)
    client = s3()
    now = datetime.now(timezone.utc)
    today = now.date()
    key = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    if not key:
        raise RuntimeError("missing FMP key")
    info, skipped, n_cons = members(key)
    if n_cons < 480:
        raise RuntimeError("S&P 500 list too short: %d" % n_cons)
    log("members: %d bond issuers kept, %d financial companies left out" % (len(info), skipped))

    state = get_json(client, STATE) or {}
    seen = state.get("quarters") or {}
    src = sources(client)
    keep_from = (today - timedelta(days=RECENT_DAYS)).isoformat()
    recent_q = {"%d-Q%d" % (d.year, (d.month - 1) // 3 + 1) for d in (today, today - timedelta(days=RECENT_DAYS))}
    read_now, failed = [], []
    for q in sorted(src, reverse=True):
        rec = src[q]
        old = seen.get(q) or {}
        same = old.get("etag") == rec["etag"] and old.get("v") == PART_V
        if same and (q not in recent_q or old.get("keep_from") == keep_from):
            continue
        if time.time() - t0 > budget * 0.5:
            break
        try:
            raw = get_raw(client, rec["key"])
            rows = B.idx_rows(raw.decode("latin-1")) if rec["kind"] == "idx" else B.json_rows(json.loads(raw))
            part = B.quarter_part(rows, keep_from=keep_from if q in recent_q else None)
            del raw
            put_json(client, PART % q, part)
            seen[q] = {"etag": rec["etag"], "v": PART_V, "kind": rec["kind"], "filers": len(part["w"]), "keep_from": keep_from if q in recent_q else None,
                       "read_at": now.isoformat(timespec="seconds")}
            read_now.append(q)
        except Exception as e:  # noqa: BLE001
            failed.append([q, str(e)[:160]])
    state.update({"engine": ENGINE, "version": VERSION, "quarters": seen})
    put_json(client, STATE, state, gz=False, max_age=0)
    log("quarters: %d listed, %d read now, %d failed" % (len(src), len(read_now), len(failed)))

    parts = [p for p in (get_json(client, PART % q) for q in sorted(seen) if q in src) if p]
    # SEC's daily index fills the days after the newest banked filing (the bank can run behind)
    last = max([p.get("last") or "" for p in parts] or [""])
    day_parts = []
    for d in B.days_after(last, today):
        cached = get_json(client, DAY % d)
        if cached is None or (not cached.get("final") and d >= (today - timedelta(days=3)).isoformat()):
            try:
                q = (int(d[5:7]) - 1) // 3 + 1
                txt = sec_text("edgar/daily-index/%s/QTR%d/master.%s.idx" % (d[:4], q, d.replace("-", "")))
                cached = B.quarter_part(B.idx_rows(txt), keep_from=keep_from)
                cached["final"] = d < (today - timedelta(days=1)).isoformat()
                put_json(client, DAY % d, cached)
                time.sleep(0.25)
            except urllib.error.HTTPError as e:
                if e.code not in (403, 404):
                    log("daily index %s: %s" % (d, e))
                cached = None
            except Exception as e:  # noqa: BLE001
                log("daily index %s: %s" % (d, str(e)[:120]))
                cached = None
        if cached:
            day_parts.append(cached)
    log("daily index: banked filings end %s, %d later days read" % (last or "?", len(day_parts)))
    parts += day_parts
    recent = [r for p in parts for r in (p.get("recent") or []) if r["date"] >= keep_from and r["cik"] in info]
    recent.sort(key=lambda r: r["date"], reverse=True)
    parsed, fetched, sheet_fail = {}, 0, 0
    for r in recent:
        acc = r["path"].rsplit("/", 1)[-1].replace(".txt", "")
        cached = get_json(client, SHEET % acc)
        if cached is not None and cached.get("parser") == PARSER:
            parsed[r["path"]] = cached.get("sheet")
            continue
        if fetched >= MAX_SHEETS or time.time() - t0 > budget * 0.85:
            continue
        try:
            sheet = B.term_sheet(sec_text(r["path"]))
            put_json(client, SHEET % acc, {"path": r["path"], "sheet": sheet, "parser": PARSER, "read_at": now.isoformat(timespec="seconds")}, gz=False, max_age=0)
            parsed[r["path"]] = sheet
        except Exception as e:  # noqa: BLE001
            sheet_fail += 1
            log("sheet %s: %s" % (acc, str(e)[:120]))
        fetched += 1
        time.sleep(0.25)
    log("term sheets: %d recent FWPs, %d read now, %d failed" % (len(recent), fetched, sheet_fail))

    weeks = B.merged_weeks(parts, set(info))
    deals = B.deal_rows(recent, parsed, info)
    sec_w, sec_weeks = B.sector_weeks(parts, info, 26, today)
    sectors = sorted(([s, v, sum(v)] for s, v in sec_w.items()), key=lambda r: -r[2])
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
        "summary": B.summary(deals, weeks, today),
        "weekly": {"cols": ["week", "filings", "companies"], "rows": weeks},
        "yearly": {"cols": ["year", "filings", "change_pct", "partial"], "rows": B.yearly(weeks, today)},
        "deals": deals,
        "sectors": {"weeks": sec_weeks, "rows": sectors},
        "issuers": {"cols": ["t", "name", "sector", "filings_365d"], "rows": B.top_issuers(parts, info, today)[:60]},
        "coverage": {"members_kept": len(info), "financials_left_out": skipped, "quarters_listed": len(src), "quarters_read": len([q for q in seen if q in src]),
                     "read_now": read_now, "failed": failed, "recent_fwps": len(recent), "banked_through": last or None, "daily_days": len(day_parts), "sheets_read": len([p for p in parsed.values() if p]),
                     "sheets_waiting": max(0, len(recent) - len(parsed))},
        "source": SOURCE,
        "method": ["A filing is a free writing prospectus (FWP), most often the pricing term sheet of a bond deal, or a 424B2 prospectus supplement; each counts once in the week it was filed.",
                   "Counts use today's S&P 500 members outside financial companies; companies that left the index are not counted in the past.",
                   "Deal terms are read from each term sheet's own words; a figure the sheet doesn't print stays blank.",
                   "The running year is compared with the same weeks of the year before."],
        "limitations": ["Counts are filings, not dollars: one deal can file a term sheet and a supplement, and amendments count again.",
                        "Some FWPs are not bond deals (share sales, marketing); a sheet without notes or an amount is left out of the deal list.",
                        "Form FWP started in December 2005, so the weekly count starts in 2006."],
    }
    size = put_json(client, DOC, doc, max_age=1800)
    log("wrote %d bytes in %.1f s" % (size, time.time() - t0))
    return {"engine": ENGINE, "version": VERSION, "ok": True, "weeks": len(weeks), "deals": len(deals), "sheets_read_now": fetched,
            "read_now": read_now, "failed": failed, "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}


def lambda_handler(event, context):
    return run(event, context)
