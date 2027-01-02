"""justhodl-company-book - sales by product line and by country, management and pay, coming listings (Bloomberg FA SEG / PGEO /
MGMT / IPO for JustHodl).

Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop until you
add all of them one by one". Reads his paid FMP plan (personal use; the site is behind his sign-in lock):
  stable/sp500-constituent                    today's S&P 500 members (names, sectors)
  stable/revenue-product-segmentation         sales by product line, yearly and quarterly, as the company reports them
  stable/revenue-geographic-segmentation      sales by country or region, yearly
  stable/key-executives                       the management list
  stable/governance-executive-compensation    pay from the proxy statements (SEC links kept)
  stable/ipos-calendar, stable/ipos-prospectus coming and recent listings, prospectus terms
Each day it refreshes about a seventh of the members (they report quarterly), banks FMP's answers privately under
company-book-bank/v1/, and rebuilds every document from the bank. About 300 FMP calls a day, 1 to 2 minutes of run.
Writes data/company-book.json (index, S&P 500 sales by region, chief executives' pay, listings) and data/company-book/t/<T>.json.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import cb_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-company-book"
VERSION = "1.0.3"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/company-book.json"
SYM = "data/company-book/t/%s.json"
STATE = "data/company-book/_state.json"
BANK = "company-book-bank/v1/%s.json.gz"
MEMBERS_KEPT = "company-book-bank/v1/_members.json.gz"   # last good S&P 500 list, for days FMP refuses
KEPT_DAYS = 60
API = "https://financialmodelingprep.com/stable/"
UA = "JustHodl-CompanyBook/1.0"
REFRESH_DAYS = 7
SOURCE = [{"name": "Financial Modeling Prep: segment sales, executives and proxy pay, listings (his paid plan, personal use)", "url": "https://site.financialmodelingprep.com/"},
          {"name": "SEC EDGAR: each pay figure links to the proxy filing it came from", "url": "https://www.sec.gov/edgar/search/"}]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=32))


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


def http_json(url, timeout=40, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def fmp(path, key, **q):
    q["apikey"] = key
    d = http_json(API + path + "?" + urllib.parse.urlencode(q))
    if isinstance(d, dict) and (d.get("Error Message") or d.get("error")):
        raise RuntimeError("FMP refused %s" % path)
    return d if isinstance(d, list) else []


def fetch_company(t, key):
    out, errs = {"t": t, "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}, []
    for name, path, q in (("product", "revenue-product-segmentation", {"structure": "flat"}),
                          ("product_q", "revenue-product-segmentation", {"structure": "flat", "period": "quarter"}),
                          ("geo", "revenue-geographic-segmentation", {"structure": "flat"}),
                          ("execs", "key-executives", {}),
                          ("pay", "governance-executive-compensation", {})):
        try:
            out[name] = fmp(path, key, symbol=t, **q)
        except Exception as e:  # noqa: BLE001
            errs.append("%s %s" % (name, type(e).__name__))
    out["errors"] = errs
    return out


def due(bank_rows, members, today, max_n):
    """members whose bank copy is missing or oldest first, up to max_n (each is refreshed about once a week)"""
    def age(t):
        b = bank_rows.get(t)
        return (b or {}).get("at") or ""
    order = sorted(members, key=lambda t: (age(t), t))
    cutoff = (today - timedelta(days=REFRESH_DAYS - 1)).isoformat()
    return [t for t in order if age(t)[:10] < cutoff][:max_n]


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    key = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    if not key:
        raise RuntimeError("missing FMP key")
    today = datetime.now(timezone.utc).date()
    kept = None
    try:
        cons = fmp("sp500-constituent", key)
    except Exception as e:  # noqa: BLE001  FMP refused (e.g. its 30-day allowance): use the last good list, ask FMP nothing more
        kept = get_json(client, MEMBERS_KEPT) or {}
        try:
            age = (today - datetime.fromisoformat(kept.get("at") or "").date()).days
        except ValueError:
            age = 10 ** 6
        if age > KEPT_DAYS or len(kept.get("rows") or []) < 480:
            raise
        cons = kept["rows"]
        log("FMP refused the S&P 500 list (%s); last good list of %s used, no company refreshed today" % (type(e).__name__, kept["at"][:10]))
    members = sorted({str(c.get("symbol") or "").upper().replace(".", "-") for c in cons if c.get("symbol")})
    if len(members) < 480:
        raise RuntimeError("S&P 500 list too short: %d" % len(members))
    if kept is None:
        put_json(client, MEMBERS_KEPT, {"at": today.isoformat(), "rows": [{"symbol": c.get("symbol"), "name": c.get("name"), "sector": c.get("sector")} for c in cons]})
    info = {str(c.get("symbol") or "").upper().replace(".", "-"): (c.get("name"), c.get("sector")) for c in cons}
    with ThreadPoolExecutor(24) as ex:
        bank = dict(zip(members, ex.map(lambda t: get_json(client, BANK % t), members)))
    max_n = int(event.get("max") or (len(members) // REFRESH_DAYS + 8))
    todo = [] if kept is not None else list(event.get("only") or due(bank, members, today, max_n))
    fetched = errors = 0
    if todo:
        fmp_sym = lambda t: t.replace("-", ".") if t in ("BRK-B", "BF-B") else t
        with ThreadPoolExecutor(6) as ex:
            for t, row in zip(todo, ex.map(lambda t: fetch_company(fmp_sym(t), key), todo)):
                row["t"] = t
                if len(row["errors"]) >= 5:
                    errors += 1
                    continue
                if not event.get("dry"):
                    put_json(client, BANK % t, row, max_age=60)
                bank[t] = row
                fetched += 1
    log("refreshed %d of %d due (%d failed)" % (fetched, len(todo), errors))
    companies = []
    for t in members:
        b = bank.get(t)
        if not b:
            continue
        nm, sec = info.get(t, (None, None))
        product = (b.get("product") or []) + (b.get("product_q") or [])
        c = B.company(t, nm, sec, product, b.get("geo"), b.get("execs"), b.get("pay"))
        c["checked"] = (b.get("at") or "")[:10]
        companies.append(c)
    try:
        cal, pro = [], []
        for a, b in ((-60, 0), (1, 90)):        # FMP answers at most about three months a call
            cal += fmp("ipos-calendar", key, **{"from": (today + timedelta(days=a)).isoformat(), "to": (today + timedelta(days=b)).isoformat()})
        for a, b in ((-120, -61), (-60, 0)):
            pro += fmp("ipos-prospectus", key, **{"from": (today + timedelta(days=a)).isoformat(), "to": (today + timedelta(days=b)).isoformat()})
        log("listings: %d on the calendar, %d prospectuses" % (len(cal), len(pro)))
        ipos = B.ipo_rows(cal, pro, today.isoformat())
    except Exception as e:  # noqa: BLE001
        log("listings not read (%s)" % type(e).__name__)
        ipos = (get_json(client, DOC) or {}).get("ipos") or {"ahead": [], "past": []}
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    index = []
    for c in companies:
        p, g = c["product"], c["geo"]
        pay = c["pay"]
        ceo = next((x for x in pay["people"] if x.get("ceo")), None)
        index.append({"t": c["t"], "n": c["name"], "s": c["sector"], "py": len(p["years"]), "gy": len(g["years"]),
                      "top_line": (p["now"][0][0] if p["now"] else None), "top_share": p["top_share"],
                      "top_place": (g["now"][0][0] if g["now"] else None), "place_share": g["top_share"],
                      "ceo_pay": ceo["total"] if ceo else None, "pay_year": pay["year"], "checked": c["checked"]})
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": today.isoformat(), "source": SOURCE,
           "counts": {"members": len(members), "in_bank": len(companies), "with_lines": sum(1 for c in companies if c["product"]["years"]),
                      "with_places": sum(1 for c in companies if c["geo"]["years"]), "with_pay": sum(1 for c in companies if c["pay"]["people"]),
                      "refreshed_today": fetched, "listings_ahead": len(ipos["ahead"])},
           "regions": B.index_regions(companies), "region_labels": B.region_labels(), "ceo_pay": B.ceo_pay_board(companies),
           "ipos": ipos, "index": index,
           "note": "Sales by line and by place are as each company reports them; some report overlapping lines, so shares are of what it gives. The S&P 500 by region adds today's members that report in dollars and split their sales by place."}
    if len(companies) < 50:
        raise RuntimeError("too few companies banked: %d" % len(companies))
    if event.get("dry"):
        return {"dry": True, "counts": doc["counts"], "regions_last": doc["regions"][-1:] if doc["regions"] else None}
    size = put_json(client, DOC, doc, max_age=1800)
    with ThreadPoolExecutor(24) as ex:
        wrote = sum(1 for _ in ex.map(lambda c: put_json(client, SYM % urllib.parse.quote(c["t"], safe=""), dict(c, as_of=today.isoformat(), generated_at=generated), max_age=21600), companies))
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "counts": doc["counts"], "doc_bytes": size, "sym_written": wrote,
             "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes, %d company files in %.1f s" % (size, wrote, time.time() - t0))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
