"""justhodl-dividend-book - dividend forecasts, ex-date calendar and a dividend discount model for the S&P 500 (Bloomberg BDVD /
DDM for JustHodl).

Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop until you
add all of them one by one". Reads what the system already keeps, plus a few calls on his FMP plan:
  FMP walker bank (fmp_bank.walker "dividends")   each company's per-payment history (live FMP /stable/dividends when not banked)
  factor book (bank_enrich.quote)                  price and beta at the bank close
  data/equity-risk-premium.json                    Damodaran's implied premium and the 10-year Treasury yield
  FMP stable/sp500-constituent, dividends-calendar today's members and the coming ex-dates
Writes data/dividend-book.json (S&P 500 fund first, every member, the ex-date calendar, raise-and-cut breadth since 1996) and
data/dividend-book/t/<T>.json. Daily, about 1 to 2 minutes.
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

import dv_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

try:
    import fmp_bank as _bank
except Exception:  # noqa: BLE001
    _bank = None
try:
    import bank_enrich as _book
except Exception:  # noqa: BLE001
    _book = None

ENGINE = "justhodl-dividend-book"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/dividend-book.json"
SYM = "data/dividend-book/t/%s.json"
STATE = "data/dividend-book/_state.json"
ERP = "data/equity-risk-premium.json"
API = "https://financialmodelingprep.com/stable/"
UA = "JustHodl-DividendBook/1.0"
BENCH = "SPY"
SOURCE = [{"name": "Financial Modeling Prep: dividend histories (banked by the FMP walker), S&P 500 members, dividends calendar (his plan, personal use)", "url": "https://site.financialmodelingprep.com/"},
          {"name": "Aswath Damodaran: implied equity risk premium and the 10-year Treasury yield (cost of capital desk)", "url": "https://pages.stern.nyu.edu/~adamodar/"}]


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


def fmp(path, key, **q):
    q["apikey"] = key
    last = None
    for k in range(3):
        try:
            req = urllib.request.Request(API + path + "?" + urllib.parse.urlencode(q), headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=40) as r:
                d = json.loads(r.read().decode("utf-8", "replace"))
            return d if isinstance(d, list) else []
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def history(t, key):
    """(rows, source): the walker bank first, live FMP for a name it lacks"""
    sym = t.replace("-", ".") if t in ("BRK-B", "BF-B") else t
    if _bank is not None:
        try:
            rows = _bank.walker("dividends", sym)
            if isinstance(rows, dict):
                rows = rows.get("historical") or rows.get("rows") or rows.get("data")
            if rows:
                return rows, "bank"
        except Exception:  # noqa: BLE001
            pass
    try:
        return fmp("dividends", key, symbol=sym), "live"
    except Exception:  # noqa: BLE001
        return [], "none"


def quote(t):
    if _book is None:
        return None
    try:
        return _book.quote(t.replace("-", ".") if t in ("BRK-B", "BF-B") else t) or _book.quote(t)
    except Exception:  # noqa: BLE001
        return None


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    key = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    if not key:
        raise RuntimeError("missing FMP key")
    today = datetime.now(timezone.utc).date()
    cons = fmp("sp500-constituent", key)
    info = {str(c.get("symbol") or "").upper().replace(".", "-"): c for c in cons if c.get("symbol")}
    members = sorted(info)
    if len(members) < 480:
        raise RuntimeError("S&P 500 list too short: %d" % len(members))
    erp = (get_json(client, ERP) or {}).get("us") or {}
    rf, prem = B.num(erp.get("tbond_pct")), B.num(erp.get("premium_pct"))
    log("10-year %s, premium %s" % (rf, prem))
    names = [BENCH] + members
    with ThreadPoolExecutor(16) as ex:
        hist = dict(zip(names, ex.map(lambda t: history(t, key), names)))
        quotes = dict(zip(names, ex.map(quote, names)))
    src = {}
    for t, (_, s) in hist.items():
        src[s] = src.get(s, 0) + 1
    log("histories: %s" % src)
    companies = []
    for t in names:
        q = dict(quotes.get(t) or {})
        if t in info:
            q.setdefault("name", info[t].get("name"))
            if not q.get("name"):
                q["name"] = info[t].get("name")
            q["sector"] = q.get("sector") or info[t].get("sector")
        if t == BENCH:
            q["name"] = "S&P 500 (SPDR S&P 500 ETF)"
            q["sector"] = "Index fund"
            q["beta"] = 1.0
        c = B.company(t, hist[t][0], q, rf, prem, today)
        if c:
            c["bench"] = t == BENCH
            companies.append(c)
    payers = [c for c in companies if not c.get("bench") and c.get("ttm")]
    cal = []
    try:
        cal = B.calendar(fmp("dividends-calendar", key, **{"from": today.isoformat(), "to": (today + timedelta(days=45)).isoformat()}), set(members), today)
    except Exception as e:  # noqa: BLE001
        log("calendar not read (%s)" % type(e).__name__)
    rows = []
    for c in companies:
        rows.append({k: c.get(k) for k in ("t", "name", "sector", "price", "freq", "ttm", "fwd", "yield", "fwd_yield", "g5", "g10", "streak", "raise_pct", "raise_month",
                                            "r", "ddm", "ddm_vs_price", "implied_g", "bench")} | {"next": (c.get("next") or [None])[0], "cuts": len(c.get("cuts") or []),
                                                                                                   "last_cut": (c.get("cuts") or [None])[-1]})
    bench = [r for r in rows if r.get("bench")]
    rest = sorted((r for r in rows if not r.get("bench")), key=lambda r: -(r.get("fwd_yield") or r.get("yield") or 0))
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": today.isoformat(), "source": SOURCE,
           "rates": {"rf": rf, "erp": prem, "erp_as_of": erp.get("as_of"), "long_run_g": 100 * B.LONG_RUN_G, "stage_years": B.STAGE_YEARS},
           "counts": {"members": len(members), "payers": len(payers), "histories": src, "calendar": len(cal)},
           "breadth": B.breadth(payers), "calendar": cal, "rows": bench + rest,
           "note": "Forecast payments repeat each company's own rhythm and raise; they are estimates, not declared dividends, until the company declares them. The value model is a lens: the growth the price assumes is shown beside it."}
    if len(payers) < 300:
        raise RuntimeError("too few payers: %d" % len(payers))
    if event.get("dry"):
        return {"dry": True, "counts": doc["counts"], "first": doc["rows"][:2]}
    size = put_json(client, DOC, doc, max_age=1800)
    with ThreadPoolExecutor(24) as ex:
        wrote = sum(1 for _ in ex.map(lambda c: put_json(client, SYM % urllib.parse.quote(c["t"], safe=""), dict(c, as_of=today.isoformat(), rates=doc["rates"]), max_age=21600), companies))
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "counts": doc["counts"], "doc_bytes": size, "sym_written": wrote, "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes, %d files in %.1f s" % (size, wrote, time.time() - t0))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
