"""sharadar_bank - Khalid's Sharadar subscription (Nasdaq Data Link, from 2026-12-15) banked into the warehouse.

Khalid, 2026-12-15: "Ok i signed up for sharadar" - the one paid add-on chosen for survivorship-free backtests.
The key lives only in Parameter Store /justhodl/nasdaq-datalink/api-key (never printed, never in a doc).

Sharadar's data is licensed to Khalid for personal use, so the bank is PRIVATE: everything sits under sharadar-bank/
(outside the public data/ folder) and only counts and freshness go to the public data/sharadar.json.

What it keeps (all under the site's bucket, private prefix):
  sharadar-bank/_state.json                   access (paid | sample | none), what was banked as of when, backfill progress
  sharadar-bank/tickers.json.gz               every Sharadar ticker, listed AND delisted, per table (SEP stocks, SFP funds,
                                              SF1 filers): name, exchange, category, sector, industry, size, first/last price
                                              day, delisted flag
  sharadar-bank/sp500.json                    S&P 500 membership history: every add/remove since 1957 by day, the current
                                              members, and members_on(day) answers through sharadar_pit
  sharadar-bank/actions.json.gz               corporate actions: delistings, acquisitions, bankruptcies, ticker changes,
                                              splits, spin-offs (day, action, ticker, name, value, other side)
  sharadar-bank/sep/d/<YYYY>/<day>.json.gz   one trading day, every US stock incl. ones later delisted:
                                              {ticker: [open, high, low, close, volume, closeadj, closeunadj]}
  sharadar-bank/sfp/d/<YYYY>/<day>.json.gz   the same for funds (ETFs, closed-end funds)
  sharadar-bank/daily/d/<YYYY>/<day>.json.gz one trading day's valuations: {ticker: [marketcap, ev, pe, pb, ps,
                                              evebit, evebitda]} (millions of dollars for marketcap and ev)
  sharadar-bank/dead/<TICKER>.json.gz    a delisted stock's whole life of daily bars [[day, o, h, l, c, v, closeadj]]
  sharadar-bank/sf1/t/<TICKER>.json.gz   a filer's financials AS FIRST REPORTED (Sharadar's ARQ/ARY dimensions,
                                              never restated): {quarters: {calendardate: {field: value}}, years: {...},
                                              datekey = the day the figures became public}

The first fill (about 25 years) runs from ops (aws/ops) one year per export; the engine justhodl-sharadar-bank keeps
it current once a day (the last week of days, the reference tables, new filings, newly delisted names).
"""
from __future__ import annotations

import csv
import gzip
import io
import json
import os
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import datetime, timezone

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
API = "https://data.nasdaq.com/api/v3/datatables/SHARADAR/"
PARAM = "/justhodl/nasdaq-datalink/api-key"
STATE = "sharadar-bank/_state.json"
SUMMARY = "data/sharadar.json"           # public: counts and freshness only, no licensed figures
UA = {"User-Agent": "justhodl-sharadar-bank/1.0 (personal research)"}
SEP_COLS = ("open", "high", "low", "close", "volume", "closeadj", "closeunadj")
DAILY_COLS = ("marketcap", "ev", "pe", "pb", "ps", "evebit", "evebitda")
TICKER_COLS = ("table", "permaticker", "ticker", "name", "exchange", "isdelisted", "category", "sicsector", "sicindustry",
               "famasector", "famaindustry", "sector", "industry", "scalemarketcap", "scalerevenue", "currency",
               "location", "firstadded", "firstpricedate", "lastpricedate", "firstquarter", "lastquarter")
SF1_KEEP = ("datekey", "reportperiod", "fiscalperiod", "revenue", "cor", "gp", "opex", "opinc", "ebit", "ebitda",
            "netinc", "netinccmn", "eps", "epsdil", "shareswa", "shareswadil", "dps", "ncfo", "capex", "fcf", "assets",
            "assetsc", "liabilities", "liabilitiesc", "equity", "debt", "cashneq", "intangibles", "inventory",
            "receivables", "payables", "retearn", "sharesbas", "sbcomp", "rnd", "sgna", "intexp", "taxexp", "ncfdiv",
            "ncfcommon", "grossmargin", "netmargin", "roe", "roa", "roic", "currentratio", "de", "bvps", "sps", "fcfps")
_KEY = {}


def key():
    """Parameter Store only (an environment copy can go stale when Khalid replaces the key)."""
    if "v" not in _KEY:
        try:
            import boto3
            _KEY["v"] = boto3.client("ssm", region_name="us-east-1").get_parameter(
                Name=PARAM, WithDecryption=True)["Parameter"]["Value"].strip()
        except Exception:  # noqa: BLE001
            _KEY["v"] = ""
    return _KEY["v"]


CALLER = {"v": "sharadar"}   # rtat_bank sets "rtat"; the name picks the caller's daily cap in ndl_limit


def _get(url, timeout=60, tries=4):
    """One Nasdaq Data Link request through ndl_limit (spacing, daily cap, one engine at a time). A 429 is never
    retried: it records a stop for every caller (Nasdaq locked the account on Dec 15-16 2026 after a burst)."""
    import ndl_limit as NL
    last = None
    for i in range(tries):
        NL.acquire(CALLER["v"])
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=timeout) as h:
                return h.status, h.read()
        except urllib.error.HTTPError as e:
            body = e.read()
            if e.code == 429:
                NL.stop429(CALLER["v"], body[:160].decode("utf-8", "replace"))
                return e.code, body
            if e.code in (500, 502, 503, 504) and i < tries - 1:
                time.sleep(10 * (i + 1))
                last = (e.code, body)
                continue
            return e.code, body
        except Exception as e:  # noqa: BLE001
            last = (type(e).__name__, b"")
            time.sleep(5 * (i + 1))
    return last


def release():
    """End of this run's Nasdaq work: hand the one-at-a-time lease back."""
    import ndl_limit as NL
    try:
        NL.release(CALLER["v"])
    except Exception:  # noqa: BLE001
        pass


def query(table, params, per_page=10000, max_pages=200):
    """Paged JSON read: yields dict rows. Raises PermissionError when the table is not in the subscription."""
    q = dict(params or {})
    q.update({"qopts.per_page": per_page, "api_key": key()})
    cursor = None
    for _ in range(max_pages):
        if cursor:
            q["qopts.cursor_id"] = cursor
        st, raw = _get(API + table + ".json?" + urllib.parse.urlencode(q))
        if st == 403:
            raise PermissionError(table)
        if st != 200:
            raise RuntimeError("%s HTTP %s %s" % (table, st, raw[:160]))
        d = json.loads(raw)
        dt = d.get("datatable") or {}
        cols = [c["name"] for c in dt.get("columns") or []]
        for row in dt.get("data") or []:
            yield dict(zip(cols, row))
        cursor = (d.get("meta") or {}).get("next_cursor_id")
        if not cursor:
            return
    raise RuntimeError("%s: more than %d pages" % (table, max_pages))


def access():
    """'paid' when this month's stock prices come back, 'sample' when only the free preview does, 'none' otherwise."""
    if not key():
        return "none"
    try:
        day = datetime.now(timezone.utc).date()
        for back in range(1, 8):
            d = day.fromordinal(day.toordinal() - back)
            if d.weekday() >= 5:
                continue
            if next(query("SEP", {"date": d.isoformat()}, per_page=1, max_pages=1), None):
                return "paid"
        return "sample" if next(query("TICKERS", {}, per_page=1, max_pages=1), None) else "none"
    except PermissionError:
        return "none"
    except Exception:  # noqa: BLE001
        return "none"


def export_rows(table, params, wait_s=900):
    """Bulk export (one zipped CSV) for a filtered table: yields dict rows. Streams through a temp file."""
    q = dict(params or {})
    q.update({"qopts.export": "true", "api_key": key()})
    url = API + table + ".json?" + urllib.parse.urlencode(q)
    link, t0 = None, time.time()
    while time.time() - t0 < wait_s:
        st, raw = _get(url)
        if st == 403:
            raise PermissionError(table)
        if st != 200:
            raise RuntimeError("%s export HTTP %s %s" % (table, st, raw[:160]))
        f = (json.loads(raw).get("datatable_bulk_download") or {}).get("file") or {}
        if f.get("link") and f.get("status") in ("fresh", "regenerating"):
            link = f["link"]
            break
        time.sleep(15)
    if not link:
        raise RuntimeError("%s export not ready after %ds" % (table, wait_s))
    with tempfile.TemporaryFile() as tmp:
        req = urllib.request.Request(link, headers=UA)
        with urllib.request.urlopen(req, timeout=600) as h:
            while True:
                chunk = h.read(1 << 22)
                if not chunk:
                    break
                tmp.write(chunk)
        tmp.seek(0)
        with zipfile.ZipFile(tmp) as z:
            for name in z.namelist():
                if not name.lower().endswith(".csv"):
                    continue
                with z.open(name) as fh:
                    for row in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8", newline="")):
                        yield row


# ---------------------------------------------------------------- storage
def s3c():
    import boto3
    return boto3.client("s3", region_name="us-east-1")


def get_json(s3, k, default=None):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
        return json.loads(gzip.decompress(raw) if k.endswith(".gz") else raw)
    except Exception:  # noqa: BLE001
        return default


def put_json(s3, k, doc, public=False):
    assert public or k.startswith("sharadar-bank/"), k                 # licensed figures never land in data/
    raw = json.dumps(doc, separators=(",", ":"), default=str).encode()
    if k.endswith(".gz"):
        raw = gzip.compress(raw, 6)
    s3.put_object(Bucket=BUCKET, Key=k, Body=raw, ContentType="application/json",
                  CacheControl="max-age=300" if public else "no-store")


def num(x):
    if x in (None, ""):
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return int(v) if v.is_integer() and abs(v) < 1e15 else round(v, 6)


def day_key(kind, day):
    return "sharadar-bank/%s/d/%s/%s.json.gz" % (kind, day[:4], day)


# ---------------------------------------------------------------- builders
def bank_days(s3, table, rows, cols, merge=True):
    """Group rows by day and write one file a day. Returns {day: n_tickers}."""
    kind = {"SEP": "sep", "SFP": "sfp", "DAILY": "daily"}[table]
    days = {}
    for r in rows:
        d = (r.get("date") or "")[:10]
        t = r.get("ticker")
        if not d or not t:
            continue
        days.setdefault(d, {})[t] = [num(r.get(c)) for c in cols]
    out = {}
    for d, m in sorted(days.items()):
        k = day_key(kind, d)
        if merge:
            old = get_json(s3, k, {}) or {}
            old.update(m)
            m = old
        put_json(s3, k, m)
        out[d] = len(m)
    return out


def bank_tickers(s3, rows=None):
    rows = list(rows if rows is not None else query("TICKERS", {}, max_pages=100))
    doc = {"as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"), "columns": list(TICKER_COLS),
           "source": "Sharadar (Nasdaq Data Link), Khalid's subscription", "rows": []}
    for r in rows:
        doc["rows"].append([r.get(c) or None for c in TICKER_COLS])
    put_json(s3, "sharadar-bank/tickers.json.gz", doc)
    n = {}
    for r in rows:
        n[r.get("table")] = n.get(r.get("table"), 0) + 1
    dead = sum(1 for r in rows if r.get("table") == "SEP" and str(r.get("isdelisted")).upper() == "Y")
    return {"rows": len(rows), "by_table": n, "delisted_stocks": dead}


def bank_sp500(s3, rows=None):
    rows = list(rows if rows is not None else query("SP500", {}, max_pages=20))
    changes = sorted(([r.get("date"), r.get("action"), r.get("ticker"), r.get("name"), r.get("contraticker"),
                       r.get("note")] for r in rows if r.get("action") in ("added", "removed")), key=lambda x: (x[0], x[1]))
    cur_rows = [r for r in rows if r.get("action") == "current"]
    current = sorted({r.get("ticker") for r in cur_rows})
    doc = {"as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "source": "Sharadar SP500 (Nasdaq Data Link), Khalid's subscription",
           "current": current, "current_day": max((r.get("date") for r in cur_rows), default=None),
           "changes_columns": ["date", "action", "ticker", "name", "other_ticker", "note"], "changes": changes,
           "how_to_read": "members on a day = current, then undo every change after that day (an add after it means "
                          "not yet a member, a removal after it means still a member); sharadar_pit.members_on does this"}
    put_json(s3, "sharadar-bank/sp500.json", doc)
    return {"current": len(current), "changes": len(changes), "first_change": changes[0][0] if changes else None}


def bank_actions(s3, rows=None, merge=False):
    """Corporate actions; merge=True adds rows (a recent window) to the banked list instead of replacing it."""
    rows = list(rows if rows is not None else query("ACTIONS", {}, max_pages=200))
    cols = ["date", "action", "ticker", "name", "value", "contraticker", "contraname"]
    new = [[r.get(c) or None for c in cols] for r in rows]
    if merge:
        old = (get_json(s3, "sharadar-bank/actions.json.gz", {}) or {}).get("rows") or []
        seen = {tuple(x[:3]): x for x in old}
        for x in new:
            seen[tuple(x[:3])] = x
        new = list(seen.values())
    doc = {"as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"), "columns": cols,
           "source": "Sharadar ACTIONS (Nasdaq Data Link), Khalid's subscription",
           "rows": sorted(new, key=lambda x: (x[0] or "", x[2] or ""))}
    put_json(s3, "sharadar-bank/actions.json.gz", doc)
    kinds = {}
    for x in doc["rows"]:
        kinds[x[1]] = kinds.get(x[1], 0) + 1
    return {"rows": len(doc["rows"]), "added": len(rows), "kinds": dict(sorted(kinds.items(), key=lambda kv: -kv[1])[:20])}


def dead_tickers(s3):
    doc = get_json(s3, "sharadar-bank/tickers.json.gz", {}) or {}
    cols = doc.get("columns") or []
    if not cols:
        return {}
    ix = {c: i for i, c in enumerate(cols)}
    return {r[ix["ticker"]]: r[ix["lastpricedate"]] for r in doc.get("rows") or []
            if r[ix["table"]] == "SEP" and str(r[ix["isdelisted"]]).upper() == "Y" and r[ix["ticker"]]}


def append_dead(s3, by_ticker):
    """by_ticker {ticker: [[day, o, h, l, c, v, closeadj], ...]} merged into sharadar-bank/dead/<T>.json.gz."""
    n = 0
    for t, rows in by_ticker.items():
        k = "sharadar-bank/dead/%s.json.gz" % t.replace("/", "_")
        old = get_json(s3, k, {}) or {}
        m = {r[0]: r for r in old.get("bars") or []}
        for r in rows:
            m[r[0]] = r
        put_json(s3, k, {"ticker": t, "columns": ["day", "open", "high", "low", "close", "volume", "closeadj"],
                         "bars": [m[d] for d in sorted(m)], "source": "Sharadar SEP (Nasdaq Data Link)"})
        n += 1
    return n


def bank_sf1(s3, rows):
    """As-first-reported financials (ARQ quarters, ARY years) merged per ticker."""
    by = {}
    for r in rows:
        dim = r.get("dimension")
        if dim not in ("ARQ", "ARY"):
            continue
        t, cd = r.get("ticker"), (r.get("calendardate") or "")[:10]
        if not t or not cd:
            continue
        rec = {c: (r.get(c) if c in ("datekey", "reportperiod", "fiscalperiod") else num(r.get(c))) for c in SF1_KEEP}
        by.setdefault(t, {"quarters": {}, "years": {}})["quarters" if dim == "ARQ" else "years"][cd] = rec
    for t, add in by.items():
        k = "sharadar-bank/sf1/t/%s.json.gz" % t.replace("/", "_")
        old = get_json(s3, k, {}) or {}
        for part in ("quarters", "years"):
            old.setdefault(part, {}).update(add[part])
        old.update(ticker=t, basis="as first reported (Sharadar ARQ / ARY: never restated); datekey = the day the "
                                   "figures became public, so a backtest may use a figure only from its datekey on",
                   source="Sharadar SF1 (Nasdaq Data Link), Khalid's subscription")
        put_json(s3, k, old)
    return len(by)


def state(s3):
    return get_json(s3, STATE, {}) or {}


def save_state(s3, st):
    st["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    put_json(s3, STATE, st, public=False)
