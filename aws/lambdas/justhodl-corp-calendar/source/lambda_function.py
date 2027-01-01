"""justhodl-corp-calendar -- corporate events calendar: dividends going ex, stock splits, IPOs and earnings, day by day
(what TradingView's dividend and IPO calendars and Bloomberg's EVTS / CACS screens show).

From three days back to five weeks ahead (earnings three weeks ahead). Every company is matched to the site's
list of US listings (the strength desk's table), so each row carries its name, sector, size and whether it is in the
S&P 500; S&P 500 members come first on each day, then the largest companies. A dividend's yield is the payment over
the last close, times the payments in a year.

Source: Financial Modeling Prep calendars (dividends-calendar, splits-calendar, ipos-calendar, earnings-calendar),
asked in 7-day windows because a range is capped. Writes data/corp-calendar.json. No signal is logged.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import cc_core as C
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

try:  # the factor book (aws/shared/bank_enrich): trailing-year dividend yields, to tell a special from a regular payment
    import bank_enrich as _book
except Exception:  # noqa: BLE001
    _book = None

ENGINE = "justhodl-corp-calendar"
VERSION = "1.1.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/corp-calendar.json"
STATE = "data/corp-calendar/_state.json"
PAYOUTS = "data/corp-calendar/payouts.json"
WIDE = "data/strength-wide.json"
UA = "JustHodl-CorpCalendar/1.0"
BACK, AHEAD, EARN_AHEAD = 3, 35, 21
SOURCES = [{"name": "Financial Modeling Prep calendars", "url": "https://site.financialmodelingprep.com/",
            "note": "dividends, splits, IPOs and earnings dates as the companies and exchanges announce them"},
           {"name": "JustHodl strength desk", "url": "/strong.html", "note": "names, sectors, sizes, S&P 500 membership, last close"}]


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def s3():
    import boto3
    return boto3.client("s3")


def http_json(url, timeout=45, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def put_json(client, key, obj, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl="max-age=%d" % max_age)


def calendar(key, name, a, b):
    url = "https://financialmodelingprep.com/stable/%s?from=%s&to=%s&apikey=%s" % (name, a.isoformat(), b.isoformat(), urllib.parse.quote(key))
    data = http_json(url)
    return [x for x in data if isinstance(x, dict)] if isinstance(data, list) else []


def fetch(key, name, start, end):
    rows, errs = [], []
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = [ex.submit(calendar, key, name, a, b) for a, b in C.windows(start, end)]
        for f in futs:
            try:
                rows += f.result()
            except Exception as e:  # noqa: BLE001
                errs.append(type(e).__name__)
    return rows, errs


def trailing_yields():
    """{symbol: trailing-year dividend yield in percent} from the factor book; {} when the book is not there."""
    if _book is None:
        return {}
    try:
        idx = _book.index() or {}
        col = _book.column("dividend_yield") or []
        syms = idx.get("symbols") or []
        return {s: round(v * 100.0, 3) for s, v in zip(syms, col) if isinstance(v, (int, float)) and v > 0}
    except Exception:  # noqa: BLE001
        return {}


def payouts(kept, raw, today, days=45):
    """Every listed payout [symbol, ex-date, amount] of the last 45 days, small funds included: the alarm boards add them back so
    that a fund paying its year-end distribution is not read as a fall (JOF, PIZ on Dec 21 2026). Pure."""
    first, out = (today - timedelta(days=days)).isoformat(), {}
    for t, ex, amt in list(kept or []) + [(x.get("symbol"), str(x.get("date") or "")[:10], x.get("adjDividend") or x.get("dividend")) for x in raw or []]:
        if t and "." not in t and isinstance(amt, (int, float)) and amt > 0 and first <= ex <= (today + timedelta(days=1)).isoformat():
            out[(t, ex)] = amt
    return [[t, ex, amt] for (t, ex), amt in sorted(out.items())]


def lambda_handler(event=None, context=None):
    t0 = time.time()
    now = datetime.now(timezone.utc)
    today = now.date()
    client = s3()
    key = fmp_key()
    wide = get_json(client, WIDE) or {}
    cols = wide.get("cols") or []
    meta = {r[0]: dict(zip(cols, r)) for r in wide.get("rows", [])}
    if wide.get("benchmark"):
        meta.setdefault("SPY", {"t": "SPY", "name": "SPDR S&P 500 ETF", "kind": "etf", "c": wide["benchmark"].get("c")})
    start, end, earn_end = today - timedelta(days=BACK), today + timedelta(days=AHEAD), today + timedelta(days=EARN_AHEAD)
    divs, e1 = fetch(key, "dividends-calendar", start, end)
    splits, e2 = fetch(key, "splits-calendar", start, end)
    ipos, e3 = fetch(key, "ipos-calendar", start, end)
    earns, e4 = fetch(key, "earnings-calendar", start, earn_end)
    errors = {k: v for k, v in (("dividends", e1), ("splits", e2), ("ipos", e3), ("earnings", e4)) if v}

    ttm = trailing_yields()
    d_rows = [C.dividend_row(x, meta[x["symbol"]], ttm.get(x["symbol"])) for x in divs if x.get("symbol") in meta and (x.get("adjDividend") or x.get("dividend"))]
    d_rows = C.dedupe(d_rows, lambda r: (r["t"], r["ex"]))
    s_rows = [C.split_row(x, meta.get(x.get("symbol"), {})) for x in splits
              if x.get("symbol") and (x["symbol"] in meta or ("." not in x["symbol"] and len(x["symbol"]) <= 5))]
    s_rows = C.dedupe_splits(C.dedupe(s_rows, lambda r: (r["t"], r["date"])))
    e_rows = [C.earnings_row(x, meta[x["symbol"]]) for x in earns if x.get("symbol") in meta]
    e_rows = C.dedupe(e_rows, lambda r: (r["t"], r["date"]))
    i_rows = C.dedupe([C.ipo_row(x) for x in ipos], lambda r: (r["name"], r["date"]))
    for lst in (d_rows, s_rows, e_rows):
        lst.sort(key=lambda r: C.leader_key(r))
    i_rows.sort(key=lambda r: (r["date"] or "", -(r["size"] or 0) if isinstance(r["size"], (int, float)) else 0))

    week_end = (today + timedelta(days=7)).isoformat()
    t_iso = today.isoformat()
    this_week = [r for r in d_rows if t_iso <= (r["ex"] or "") <= week_end]
    sp_week = [r for r in this_week if r["sp"]]
    specials = sorted([r for r in d_rows if r["special"] and (r["ex"] or "") >= t_iso], key=lambda r: -(r["pay_pct"] or 0))[:15]
    top_yield = sorted([r for r in d_rows if r["yield"] and r["kind"] == "stock" and (r["mcap"] or 0) >= 2e9 and (r["ex"] or "") >= t_iso],
                       key=lambda r: -r["yield"])[:15]
    doc = {"engine": ENGINE, "version": VERSION, "generated": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "today": t_iso,
           "window": {"from": start.isoformat(), "to": end.isoformat(), "earnings_to": earn_end.isoformat()},
           "prices_as_of": wide.get("as_of"), "sources": SOURCES,
           "counts": {"specials": sum(1 for r in d_rows if r["special"]), "trailing_yields": len(ttm), "dividends": len(d_rows), "splits": len(s_rows), "ipos": len(i_rows), "earnings": len(e_rows),
                      "sp_dividends_this_week": len(sp_week), "sp_earnings": sum(1 for r in e_rows if r["sp"])},
           "dividends": C.by_day(d_rows, "ex"), "splits": C.by_day(s_rows, "date"), "ipos": C.by_day(i_rows, "date"),
           "earnings": C.by_day(e_rows, "date"),
           "highlights": {"sp_ex_this_week": [[r["t"], r["ex"], r["amt"], r["yield"]] for r in sp_week[:40]],
                          "top_yield": [[r["t"], r["ex"], r["amt"], r["yield"]] for r in top_yield],
                          "specials": [[r["t"], r["ex"], r["amt"], r["pay_pct"], r["ttm_yield"]] for r in specials],
                          "reverse_splits": [[r["t"], r["date"], r["ratio"]] for r in s_rows if r["reverse"]]},
           "notes": ["Only companies listed in the US that trade at least $250k a day are kept for dividends and earnings (the strength desk's list).",
                     "Yield = this payment over the last close, times the payments a year; irregular payments get none. A payment whose yearly rate is more than twice the stock's trailing-year yield (and 3 points above it) is marked as a likely special and shown as a share of the price instead.",
                     "On each day S&P 500 members come first, then the largest companies."],
           "errors": errors}
    put_json(client, DOC, doc)
    before = (get_json(client, PAYOUTS) or {}).get("rows")
    older = [] if before else fetch(key, "dividends-calendar", start - timedelta(days=21), start)[0]      # the first run reaches further back
    put_json(client, PAYOUTS, {"engine": ENGINE, "generated": doc["generated"], "columns": ["symbol", "ex_date", "amount"], "rows": payouts(before, older + divs, today)})
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "at": doc["generated"], "seconds": round(time.time() - t0, 1),
                             "raw": {"dividends": len(divs), "splits": len(splits), "ipos": len(ipos), "earnings": len(earns)},
                             "counts": doc["counts"], "errors": errors})
    return {"ok": not errors, "counts": doc["counts"], "errors": errors}
