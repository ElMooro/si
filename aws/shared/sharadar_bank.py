"""sharadar_bank - Khalid's Sharadar bundle (bought at sharadar.com on 2026-12-15, full history) banked into the warehouse.

Khalid, 2026-12-15: "Ok i signed up for sharadar" - the one paid add-on chosen for survivorship-free backtests.
The data comes from Sharadar's own service (sharadar_api; key in Parameter Store /justhodl/sharadar/api-key).  Until
Dec 24 2026 this bank asked Nasdaq Data Link, where that key means nothing, so it stayed empty.

Sharadar's data is licensed to Khalid for personal use, so the bank is PRIVATE: everything sits under sharadar-bank/
(outside the public data/ folder) and only counts and freshness go to the public data/sharadar.json.

What it keeps (all under the site's bucket, private prefix):
  sharadar-bank/_state.json                   access (paid | sample | none), what was banked as of when, the history load
  sharadar-bank/tickers.json.gz               every Sharadar ticker, listed AND delisted, per table (SEP stocks, SFP funds,
                                              SF1 filers): name, exchange, category, sector, industry, size, first/last price
                                              day, delisted flag
  sharadar-bank/sp500.json                    S&P 500 membership history: every add/remove by day, the current members,
                                              and members_on(day) answers through sharadar_pit
  sharadar-bank/actions.json.gz               corporate actions: delistings, acquisitions, bankruptcies, ticker changes,
                                              splits, spin-offs (day, action, ticker, name, value, other side)
  sharadar-bank/events.json.gz                8-K event codes by company and day
  sharadar-bank/sep/d/<YYYY>/<day>.json.gz   one trading day, every US stock incl. ones later delisted:
                                              {ticker: [open, high, low, close, volume, closeadj, closeunadj]}
  sharadar-bank/sfp/d/<YYYY>/<day>.json.gz   the same for funds (ETFs, closed-end funds)
  sharadar-bank/daily/d/<YYYY>/<day>.json.gz one trading day's valuations: {ticker: [marketcap, ev, pe, pb, ps,
                                              evebit, evebitda]} (millions of dollars for marketcap and ev)
  sharadar-bank/dead/<TICKER>.json.gz    a delisted stock's whole life of daily bars [[day, o, h, l, c, v, closeadj]]
  sharadar-bank/sf1/t/<TICKER>.json.gz   a filer's financials AS FIRST REPORTED (Sharadar's ARQ/ARY dimensions,
                                              never restated): {quarters: {calendardate: {field: value}}, years: {...},
                                              datekey = the day the figures became public}
  sharadar-bank/sf2/m/<YYYY-MM>.json.gz  insider trades (Forms 3, 4, 5) by the month they were filed, since 2008
  sharadar-bank/sf3a/<quarter end>.json.gz    13F holders, units and values per ticker, one quarter a file, since 2013
  sharadar-bank/sf3b/<quarter end>.json.gz    the same per investor
  sharadar-bank/sf3/<quarter end>.csv.gz      every investor's every position that quarter
  sharadar-bank/holders/<quarter end>.json.gz per ticker, funds that filed in both quarters: started, sold out, added,
                                              trimmed; and how many of last year's filers held it then and now
  sharadar-bank/m/{sep,sfp,mcap}.json.gz      month-end total-return prices (stocks, funds) and market values, for tests

The whole history is loaded from Sharadar's bulk files on a GitHub runner (scripts/sharadar_history.py, again each
month so split and dividend adjustments stay right); the engine justhodl-sharadar-bank keeps it current every day.
"""
from __future__ import annotations

import gzip
import json
import os
from datetime import date, datetime, timedelta, timezone

import sharadar_api as SA

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
STATE = "sharadar-bank/_state.json"
SUMMARY = "data/sharadar.json"           # public: counts and freshness only, no licensed figures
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


# ---------------------------------------------------------------- Sharadar's own service (sharadar_api)
key, access, release = SA.key, SA.access, SA.release


def query(table, params, per_page=10000, max_pages=200):
    """Paged rows of a table under its usual code (SEP, SF1, SF2, SF3A ...), with the column names this bank uses.
    The service promises no fixed order, so a question answered over several pages can repeat rows and miss others:
    ask day by day (query_days) or take the bulk file for anything that could pass per_page rows."""
    return SA.rows(table, params, per_page=per_page, max_pages=max_pages)


def query_days(table, first, last, **params):
    """One question a day, each small enough for one page."""
    d, end = date.fromisoformat(first), date.fromisoformat(last)
    while d <= end:
        if table not in ("SEP", "SFP", "DAILY") or d.weekday() < 5:
            yield from query(table, dict(params, **{"date.gte": d.isoformat(), "date.lte": d.isoformat()}))
        d += timedelta(days=1)


def bulk(table, years="full"):
    """Every row of a table from its zipped bulk file."""
    return SA.bulk_rows(table, years)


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
    rows = list(rows if rows is not None else bulk("TICKERS"))
    doc = {"as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"), "columns": list(TICKER_COLS),
           "source": "Sharadar (sharadar.com), Khalid's subscription", "rows": []}
    for r in rows:
        doc["rows"].append([r.get(c) or None for c in TICKER_COLS])
    put_json(s3, "sharadar-bank/tickers.json.gz", doc)
    n = {}
    for r in rows:
        n[r.get("table")] = n.get(r.get("table"), 0) + 1
    dead = sum(1 for r in rows if r.get("table") == "SEP" and str(r.get("isdelisted")).upper() == "Y")
    return {"rows": len(rows), "by_table": n, "delisted_stocks": dead}


def bank_sp500(s3, rows, merge=False):
    """merge=True adds a recent window's changes to the banked list instead of replacing it."""
    rows = list(rows)
    changes = sorted(([r.get("date"), r.get("action"), r.get("ticker"), r.get("name"), r.get("contraticker"),
                       r.get("note")] for r in rows if r.get("action") in ("added", "removed")), key=lambda x: (x[0], x[1]))
    cur_rows = [r for r in rows if r.get("action") == "current"]
    if merge:
        old = get_json(s3, "sharadar-bank/sp500.json", {}) or {}
        have = {tuple(str(v) for v in x[:3]) for x in changes}
        changes = sorted([x for x in old.get("changes") or [] if tuple(str(v) for v in x[:3]) not in have] + changes, key=lambda x: (x[0], x[1]))
        day = max((r.get("date") or "" for r in cur_rows), default="")
        cur_rows = [r for r in cur_rows if r.get("date") == day]
        if len(cur_rows) < 480:
            raise RuntimeError("only %d current S&P 500 members came; the banked list stays" % len(cur_rows))
    current = sorted({r.get("ticker") for r in cur_rows})
    doc = {"as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "source": "Sharadar SP500 (sharadar.com), Khalid's subscription",
           "current": current, "current_day": max((r.get("date") for r in cur_rows), default=None),
           "changes_columns": ["date", "action", "ticker", "name", "other_ticker", "note"], "changes": changes,
           "how_to_read": "members on a day = current, then undo every change after that day (an add after it means "
                          "not yet a member, a removal after it means still a member); sharadar_pit.members_on does this"}
    put_json(s3, "sharadar-bank/sp500.json", doc)
    return {"current": len(current), "changes": len(changes), "first_change": changes[0][0] if changes else None}


def bank_actions(s3, rows=None, merge=False):
    """Corporate actions; merge=True adds rows (a recent window) to the banked list instead of replacing it."""
    rows = list(rows if rows is not None else bulk("ACTIONS"))
    cols = ["date", "action", "ticker", "name", "value", "contraticker", "contraname"]
    new = [[num(r.get(c)) if c == "value" else r.get(c) or None for c in cols] for r in rows]
    if merge:
        old = (get_json(s3, "sharadar-bank/actions.json.gz", {}) or {}).get("rows") or []
        full = lambda x: tuple(str(v) for v in x)  # noqa: E731  - one day can hold several rows of one kind for one company
        seen = {full(x): x for x in old}
        for x in new:
            seen[full(x)] = x
        new = list(seen.values())
    doc = {"as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"), "columns": cols,
           "source": "Sharadar ACTIONS (sharadar.com), Khalid's subscription",
           "rows": sorted(new, key=lambda x: (x[0] or "", x[2] or ""))}
    put_json(s3, "sharadar-bank/actions.json.gz", doc)
    kinds = {}
    for x in doc["rows"]:
        kinds[x[1]] = kinds.get(x[1], 0) + 1
    return {"rows": len(doc["rows"]), "added": len(rows), "kinds": dict(sorted(kinds.items(), key=lambda kv: -kv[1])[:20])}


def bank_events(s3, rows, merge=False):
    """8-K event codes by company and day."""
    k = "sharadar-bank/events.json.gz"
    seen = {(x[0], x[1]): x for x in (get_json(s3, k, {}) or {}).get("rows") or []} if merge else {}
    n = 0
    for r in rows:
        x = [(r.get("date") or "")[:10], r.get("ticker"), r.get("eventcodes")]
        seen[(x[0], x[1])] = x
        n += 1
    put_json(s3, k, {"columns": ["date", "ticker", "eventcodes"], "rows": sorted(seen.values(), key=lambda x: (x[0], x[1] or "")),
                     "source": "Sharadar EVENTS (sharadar.com)"})
    return {"rows": len(seen), "added": n}


SF2_COLS = ("ticker", "filingdate", "formtype", "ownername", "officertitle", "isdirector", "isofficer",
            "istenpercentowner", "transactiondate", "securityadcode", "transactioncode", "transactionshares",
            "transactionpricepershare", "transactionvalue", "sharesownedfollowingtransaction", "rownum")
SF2_NUM = {"transactionshares", "transactionpricepershare", "transactionvalue", "sharesownedfollowingtransaction"}
_KINDS = ("shr", "cll", "put", "wnt", "dbt", "prf", "fnd", "und")
SF3A_COLS = ("ticker", "name") + tuple(k + "holders" for k in _KINDS) + tuple(k + "units" for k in _KINDS) + \
            tuple(k + "value" for k in _KINDS) + ("totalvalue", "percentoftotal")
SF3B_COLS = ("investorid", "investorname") + tuple(k + "holdings" for k in _KINDS) + \
            tuple(k + "value" for k in _KINDS) + ("totalvalue", "percentoftotal")


def pack(cols, r, text=()):
    return [(r.get(c) if r.get(c) not in ("", None) else None) if c in text else num(r.get(c)) for c in cols]


def bank_insiders(s3, rows, merge=True):
    """Insider rows by the month they were filed; a re-filed row (same filing day, owner, row) replaces its old copy."""
    text = [c for c in SF2_COLS if c not in SF2_NUM]
    by = {}
    for r in rows:
        d = (r.get("filingdate") or "")[:10]
        if d and r.get("ticker"):
            by.setdefault(d[:7], []).append(pack(SF2_COLS, r, text))
    ident = [SF2_COLS.index(c) for c in ("ticker", "filingdate", "formtype", "ownername", "rownum")]
    out = {}
    for m, new in sorted(by.items()):
        k = "sharadar-bank/sf2/m/%s.json.gz" % m
        seen = {}
        for x in ((get_json(s3, k, {}) or {}).get("rows") or [] if merge else []) + new:
            seen[tuple(str(x[i]) for i in ident)] = x
        put_json(s3, k, {"columns": list(SF2_COLS), "rows": list(seen.values()), "source": "Sharadar SF2 (sharadar.com)"})
        out[m] = len(seen)
    return out


def bank_13f(s3, table, rows):
    """One file per quarter end of 13F totals per ticker (SF3A) or per investor (SF3B); a quarter is replaced whole."""
    cols, text = (SF3A_COLS, ("ticker", "name")) if table == "SF3A" else (SF3B_COLS, ("investorid", "investorname"))
    by = {}
    for r in rows:
        d = (r.get("calendardate") or "")[:10]
        if d:
            by.setdefault(d, []).append(pack(cols, r, text))
    for d, x in by.items():
        put_json(s3, "sharadar-bank/%s/%s.json.gz" % (table.lower(), d),
                 {"quarter": d, "columns": list(cols), "rows": x, "units": "shares in thousands, values in millions of dollars",
                  "source": "Sharadar %s (sharadar.com)" % table})
    return {d: len(x) for d, x in sorted(by.items())}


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
                         "bars": [m[d] for d in sorted(m)], "source": "Sharadar SEP (sharadar.com)"})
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
                   source="Sharadar SF1 (sharadar.com), Khalid's subscription")
        put_json(s3, k, old)
    return len(by)


def state(s3):
    return get_json(s3, STATE, {}) or {}


def save_state(s3, st):
    st["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    put_json(s3, STATE, st, public=False)
