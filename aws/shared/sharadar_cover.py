"""sharadar_cover - what the private Sharadar bank holds, told in counts: per table what it is, first and last day, rows, names a
year, last update and any day, month or quarter that is missing.  Khalid, 2026-12-24 01:57 UTC: "Make sure you put an icon for
sharadar under go so i can review its data".

heavy() reads the whole bank once after a history load (scripts/sharadar_history.py, table COVER) and keeps private counts;
light() lists the files, checks them against the exchange calendar and writes the public data/sharadar-coverage.json each day.
Counts, days and Sharadar's own table names only: never a price, a figure, a company row or a person."""
from __future__ import annotations

import gzip
import io
import json
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone

import flow_calendar as FC
import sharadar_bank as B

VERSION = "1.0.0"
DOC = "data/sharadar-coverage.json"
COUNTS = "sharadar-bank/desk/counts.json.gz"
# code, title, what it holds, how it is kept, how it comes in
TABLES = (
    ("SEP", "Stock prices", "Open, high, low, close and volume for every US stock each trading day, those that no longer exist included", "day"),
    ("SFP", "Fund prices", "The same for ETFs, closed-end funds and other listed funds", "day"),
    ("DAILY", "Daily valuation", "Market value, enterprise value, P/E, P/S, P/B, EV/EBIT and EV/EBITDA for every company each day", "day"),
    ("SF1", "Financial statements", "Income, balance sheet, cash flow and ratios, as first reported and as later restated, by quarter and year", "company"),
    ("SF2", "Insider trades", "Every trade officers, directors and 10% owners reported to the SEC (Forms 3, 4 and 5)", "month"),
    ("SF3", "Fund holdings", "Every position every big fund reported (13F), by fund and security", "quarter"),
    ("SF3A", "Fund holdings by company", "How many big funds hold each company, and how much, options included", "quarter"),
    ("SF3B", "Fund holdings by fund", "What each big fund holds in total", "quarter"),
    ("ACTIONS", "Company actions", "Splits, dividends, mergers, bankruptcies, delistings, spin-offs and ticker changes", "file"),
    ("EVENTS", "Company events", "The kinds of news each company filed with the SEC (Form 8-K), by day", "file"),
    ("SP500", "S&P 500 members", "Every company added to or removed from the index, by day", "file"),
    ("TICKERS", "Company list", "Every stock, fund and filer: name, exchange, sector, first and last day", "file"),
    ("METRICS", "Price measures", "Returns, averages, 52-week range, beta and dividend yield", "live"),
    ("INDICATORS", "Column guide", "What each column in every table means", "live"),
)
KIND = {"SEP": "sep", "SFP": "sfp", "DAILY": "daily"}
Q_END = ("03-31", "06-30", "09-30", "12-31")


# ---------------------------------------------------------------- pure
def day_gaps(have, first=None, last=None):
    """Exchange sessions between the first and last day held that have no file."""
    have = sorted(have)
    if not have:
        return []
    a, b, got, out = date.fromisoformat(first or have[0]), date.fromisoformat(last or have[-1]), set(have), []
    d = a
    while d <= b:
        if FC.is_open(d) and d.isoformat() not in got:
            out.append(d.isoformat())
        d += FC.ONE
    return out


def month_gaps(have):
    have = sorted(have)
    if not have:
        return []
    (y, m), end, got, out = (int(x) for x in have[0].split("-")), have[-1], set(have), []
    while "%04d-%02d" % (y, m) <= end:
        if "%04d-%02d" % (y, m) not in got:
            out.append("%04d-%02d" % (y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def quarter_gaps(have):
    have = sorted(have)
    if not have:
        return []
    got, out = set(have), []
    for y in range(int(have[0][:4]), int(have[-1][:4]) + 1):
        for q in Q_END:
            d = "%d-%s" % (y, q)
            if have[0] <= d <= have[-1] and d not in got:
                out.append(d)
    return out


def names_by_month(months):
    """{ticker: {month: ...}} -> {month: how many names}"""
    n = {}
    for m in months.values():
        for k in m:
            n[k] = n.get(k, 0) + 1
    return dict(sorted(n.items()))


def year_end(series):
    """{period: n} -> {year: the last n of that year}"""
    out = {}
    for k in sorted(series):
        out[k[:4]] = series[k]
    return out


def by_year(days):
    n = {}
    for d in days:
        if d:
            n[str(d)[:4]] = n.get(str(d)[:4], 0) + 1
    return dict(sorted(n.items()))


def late(last, today):
    """Sessions that closed after the last day held (today's own is not counted until the next day)."""
    if not last:
        return None
    return max(0, FC.sessions(date.fromisoformat(last), today - FC.ONE))


# ---------------------------------------------------------------- bank
def _list(s3, prefix):
    out, tok = [], None
    while True:
        r = s3.list_objects_v2(**dict({"Bucket": B.BUCKET, "Prefix": prefix, "MaxKeys": 1000}, **({"ContinuationToken": tok} if tok else {})))
        out += [(o["Key"], o["Size"]) for o in r.get("Contents") or []]
        tok = r.get("NextContinuationToken")
        if not tok:
            return out


def _parts(s3, prefix, pat):
    rx = re.compile(pat)
    return sorted(m.group(1) for m in (rx.search(k) for k, _ in _list(s3, prefix)) if m)


def heavy(s3, log=print, workers=24):
    """Counts over the whole bank (one read of every file but the day files). Kept privately, reused by light()."""
    c = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "version": VERSION}
    for t, f in (("SEP", "sep"), ("SFP", "sfp"), ("DAILY", "mcap")):
        c[t] = names_by_month((B.get_json(s3, "sharadar-bank/m/%s.json.gz" % f, {}) or {}).get("t") or {})
        log("%s: %d months" % (t, len(c[t])))
    raw = lambda k: s3.get_object(Bucket=B.BUCKET, Key=k)["Body"].read()  # noqa: E731

    def rows(k):
        return len((B.get_json(s3, k, {}) or {}).get("rows") or [])

    def lines(k):
        n = 0
        with gzip.open(io.BytesIO(raw(k))) as h:
            while True:
                b = h.read(1 << 22)
                if not b:
                    return max(0, n - 1)
                n += b.count(b"\n")

    def filer(k):
        d = B.get_json(s3, k, {}) or {}
        return [r.get("datekey") for part in ("quarters", "years") for r in (d.get(part) or {}).values()]

    with ThreadPoolExecutor(workers) as ex:
        ms = _parts(s3, "sharadar-bank/sf2/m/", r"/(\d{4}-\d{2})\.json\.gz$")
        c["SF2"] = dict(zip(ms, ex.map(lambda m: rows("sharadar-bank/sf2/m/%s.json.gz" % m), ms)))
        log("SF2: %d months" % len(ms))
        for t in ("SF3A", "SF3B"):
            qs = _parts(s3, "sharadar-bank/%s/" % t.lower(), r"/(\d{4}-\d{2}-\d{2})\.json\.gz$")
            c[t] = dict(zip(qs, ex.map(lambda q: rows("sharadar-bank/%s/%s.json.gz" % (t.lower(), q)), qs)))
        qs = _parts(s3, "sharadar-bank/sf3/", r"/(\d{4}-\d{2}-\d{2})\.csv\.gz$")
    with ThreadPoolExecutor(4) as ex:
        c["SF3"] = dict(zip(qs, ex.map(lambda q: lines("sharadar-bank/sf3/%s.csv.gz" % q), qs)))
        log("SF3: %d quarters" % len(qs))
    keys = [k for k, _ in _list(s3, "sharadar-bank/sf1/t/")]
    days = []
    with ThreadPoolExecutor(max(workers, 48)) as ex:
        for x in ex.map(filer, keys):
            days += [d for d in x if d]
    c["SF1"], c["SF1_first"], c["SF1_companies"] = by_year(days), min(days, default=None), len(keys)
    log("SF1: %d companies" % len(keys))
    for t, k, i in (("ACTIONS", "actions", 0), ("EVENTS", "events", 0)):
        got = (B.get_json(s3, "sharadar-bank/%s.json.gz" % k, {}) or {}).get("rows") or []
        c[t], c[t + "_first"] = by_year(x[i] for x in got), min((x[i] for x in got if x[i]), default=None)
    ch = (B.get_json(s3, "sharadar-bank/sp500.json", {}) or {}).get("changes") or []
    c["SP500"], c["SP500_first"] = by_year(x[0] for x in ch), ch[0][0] if ch else None
    B.put_json(s3, COUNTS, c)
    return c


def light(s3, st, now=None, steps=None):
    """The public coverage document. Lists files, never opens a day of prices."""
    now = now or datetime.now(timezone.utc)
    c = B.get_json(s3, COUNTS, {}) or {}
    hist, steps, out = st.get("history") or {}, steps or {}, []
    ran = st.get("last_run")
    for code, title, holds, kept in TABLES:
        h = hist.get(code.lower()) or {}
        x = {"code": code, "title": title, "holds": holds, "kept": kept, "rows": h.get("rows"), "loaded": h.get("at"),
             "updated": max(filter(None, (h.get("at"), ran)), default=None) if kept != "live" else None, "gaps": [], "gap_unit": None}
        err = (steps.get(code.lower()) or {}).get("error")
        if err:
            x["error"] = "the last update did not finish"
            x["updated"] = h.get("at")
        if kept == "day":
            days = _parts(s3, "sharadar-bank/%s/d/" % KIND[code], r"/(\d{4}-\d{2}-\d{2})\.json\.gz$")
            x.update(first=days[0] if days else None, last=days[-1] if days else None, periods=len(days), gaps=day_gaps(days),
                     gap_unit="trading days", late=late(days[-1] if days else None, now.date()), years=year_end(c.get(code) or {}),
                     years_are="names with a price at the year's end")
            x["rows_note"] = "one a name a day"
        elif code == "SF1":
            y = c.get("SF1") or {}
            x.update(first=c.get("SF1_first"), last=(st.get("last_run") or "")[:10] or None, periods=c.get("SF1_companies"),
                     years=y, years_are="reports that came out in the year")
        elif kept == "month":
            ms = _parts(s3, "sharadar-bank/sf2/m/", r"/(\d{4}-\d{2})\.json\.gz$")
            y = {}
            for m, n in (c.get("SF2") or {}).items():
                y[m[:4]] = y.get(m[:4], 0) + n
            x.update(first=ms[0] if ms else None, last=ms[-1] if ms else None, periods=len(ms), gaps=month_gaps(ms), gap_unit="months",
                     years=y, years_are="reported trades and holdings filed in the year")
        elif kept == "quarter":
            ext = "csv" if code == "SF3" else "json"
            qs = _parts(s3, "sharadar-bank/%s/" % code.lower(), r"/(\d{4}-\d{2}-\d{2})\.%s\.gz$" % ext)
            x.update(first=qs[0] if qs else None, last=qs[-1] if qs else None, periods=len(qs), gaps=quarter_gaps(qs), gap_unit="quarters",
                     years=year_end(c.get(code) or {}), rows=x["rows"] or sum((c.get(code) or {}).values()) or None,
                     years_are={"SF3": "positions", "SF3A": "companies and funds held", "SF3B": "big funds"}[code] + " in the year's last quarter")
        elif kept == "file" and code != "TICKERS":
            y = c.get(code) or {}
            x.update(first=c.get(code + "_first"), last=(st.get("last_run") or "")[:10] or None, years=y, rows=x["rows"] or h.get("changes") or sum(y.values()) or None,
                     years_are={"ACTIONS": "actions in the year", "EVENTS": "filings in the year", "SP500": "additions and removals in the year"}[code])
        elif code == "TICKERS":
            x["dead"] = h.get("delisted_stocks")
        out.append(x)
    months = sorted(set(c.get("SEP") or {}) | set(c.get("SFP") or {}))
    doc = {"engine": "justhodl-sharadar-bank", "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "ok": bool(months),
           "note": "Counts and dates only. The figures themselves are licensed to one person and open only after sign-in.",
           "last_day": st.get("sep_last_day"), "sp500": (hist.get("sp500") or {}).get("current"), "tables": out,
           "names": [[m, (c.get("SEP") or {}).get(m), (c.get("SFP") or {}).get(m)] for m in months], "counted_at": c.get("at")}
    B.put_json(s3, DOC, doc, public=True)
    return doc
