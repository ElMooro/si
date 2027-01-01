"""justhodl-commodity-monitor -- every commodity future on one screen (the commodity monitors of Bloomberg, Barchart and
Koyfin): price, moves from a day to ten years, place in its 52-week range, distance from its high since 1996, the change
from a year before and how unusual it is, calendar-year returns since 1996 ranked, the usual pattern of each month,
how it has moved with stocks and the dollar over the last year, and how the big speculators are positioned.

The S&P 500 future comes first and the dollar index second, as the yardsticks; then energy, metals, grains, softs and
livestock, each group with its largest markets (by the dollar value of open interest in the CFTC report) first.

Sources: Financial Modeling Prep daily closes of the front futures (kept in a bank under data/warm/commodity-monitor/,
asked whole once, then only the last two weeks each day); positioning from the site's COT desk (data/cot-desk.json,
CFTC Commitments of Traders). Writes data/commodity-monitor.json, data/commodity-monitor/history.json (gzipped weekly
closes and monthly year-on-year change since 1996) and data/commodity-monitor/_state.json. Runs once a day.
No signal: a descriptive screen.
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

import cm_core as C
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-commodity-monitor"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/commodity-monitor.json"
HIST = "data/commodity-monitor/history.json"
STATE = "data/commodity-monitor/_state.json"
BANK = "data/warm/commodity-monitor/"
COT = "data/cot-desk.json"
UA = "JustHodl.AI commodity-monitor/1.0"
WINDOWS = [("1990-01-01", "2001-12-31"), ("2002-01-01", "2013-12-31"), ("2014-01-01", None)]
SOURCES = [
    {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/", "note": "daily closes of the front futures contracts"},
    {"name": "CFTC Commitments of Traders, via the JustHodl COT desk", "url": "/cot-extremes.html", "note": "weekly positions of managed money (large speculators where the report has no managed-money group)"},
]


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def s3():
    import boto3
    return boto3.client("s3")


def http_json(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=False, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "public, max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 9)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def fmp_rows(key, sym, since, to=None):
    url = "https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=%s%s&apikey=%s" % (
        urllib.parse.quote(sym), since, ("&to=" + to) if to else "", urllib.parse.quote(key))
    data = http_json(url)
    if not isinstance(data, list):
        return []
    return C.clean([(x.get("date"), x.get("price", x.get("close"))) for x in data if isinstance(x, dict)])


def refresh(client, key, sym, today):
    bk = BANK + sym + ".json.gz"
    held = get_json(client, bk)
    rows = C.clean(held.get("rows")) if isinstance(held, dict) else []
    try:
        if rows:
            new = fmp_rows(key, sym, (date.fromisoformat(rows[-1][0]) - timedelta(days=14)).isoformat())
            merged = dict(rows)
            merged.update(dict(new))
            series = sorted(merged.items())
            if new:
                put_json(client, bk, {"sym": sym, "rows": series, "at": today}, gz=True)
            return sym, series, "fmp"
        series = []
        for a, b in WINDOWS:
            series += fmp_rows(key, sym, a, b)
        series = C.clean(series)
    except Exception as e:  # noqa: BLE001
        return sym, rows, "kept the bank (%s)" % type(e).__name__
    if not series:
        return sym, rows, "not served"
    put_json(client, bk, {"sym": sym, "rows": series, "at": today}, gz=True)
    return sym, series, "fmp (first fill)"


def lambda_handler(event=None, context=None):
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    key = fmp_key()
    universe = C.REFS + C.UNIVERSE
    with ThreadPoolExecutor(max_workers=8) as ex:
        got = list(ex.map(lambda u: refresh(client, key, u[0], today), universe))
    series = {sym: s for sym, s, _ in got}
    notes = {sym: n for sym, _, n in got}

    cot = get_json(client, COT) or {}
    cot_by_t = {}
    for m in cot.get("markets") or []:
        if isinstance(m, dict) and m.get("t") and m.get("t") not in cot_by_t:
            cot_by_t[m["t"]] = m

    es, dx = series.get("ESUSD") or [], series.get("DXUSD") or []
    rows, years, seas, wk, yc = [], {}, {}, {}, {}
    cur_month = today[:7]
    for sym, name, group, unit, t in universe:
        s = series.get(sym) or []
        if len(s) < 60:
            continue
        row = C.row(sym, name, group, unit, s, today)
        row["corr_stocks"] = C.r(C.weekly_corr(s, es), 2) if sym != "ESUSD" and es else None
        row["corr_dollar"] = C.r(C.weekly_corr(s, dx), 2) if sym != "DXUSD" and dx else None
        row["cot"] = C.cot_fields(cot_by_t.get(t)) if t else None
        row["note"] = notes.get(sym)
        rows.append(row)
        years[sym] = {str(y): C.r(v, 1) for y, v in C.calendar_years(s).items()}
        m = C.monthly(s)
        seas[sym] = C.seasonality(m, current=cur_month)
        wk[sym] = [[d, C.r(v, 4)] for d, v in C.weekly(s) if d >= "%d-01-01" % C.FIRST_YEAR]
        yc[sym] = [[k, C.r(v, 1)] for k, v in C.year_change(m) if k >= "%d-01" % C.FIRST_YEAR]

    def size(x):
        return -(((x.get("cot") or {}).get("oi_usd")) or 0)
    order = {g: i for i, g in enumerate(C.GROUPS)}
    ref_order = {u[0]: i for i, u in enumerate(C.REFS)}
    rows.sort(key=lambda x: (order.get(x["group"], 9), ref_order.get(x["sym"], 0), size(x), x["name"]))

    fresh = [x["date"] for x in rows if not x["stale"]]
    doc = {
        "engine": ENGINE, "version": VERSION, "generated": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "as_of": max(fresh) if fresh else None, "cot_report": cot.get("report_date"),
        "groups": C.GROUPS, "periods": [k for k, _ in C.PERIODS[:6]] + ["ytd"] + [k for k, _ in C.PERIODS[6:]],
        "rows": rows,
        "leaders": {k: C.heat_rank(rows, k)[:5] for k in ("1m", "ytd", "1y")},
        "laggards": {k: C.heat_rank(rows, k)[-5:][::-1] for k in ("1m", "ytd", "1y")},
        "years": years, "seasonality": seas, "month_now": int(today[5:7]),
        "notes": [
            "Prices are the front futures contract, rolled by the data provider; a roll can make a small jump that is not a price move.",
            "Distance from high is from the highest close since 1996 (or since the series starts). The 52-week range is 0 at the low and 100 at the high.",
            "Year change is the month's close against the same month a year before; its rank compares it with every month since 1996.",
            "Correlations use weekly changes over the last 52 weeks. Positioning is the net long share of open interest held by managed money "
            "(large speculators where the report has no managed-money group) and its rank among the last three years of weekly reports.",
        ],
        "sources": SOURCES,
    }
    put_json(client, DOC, doc)
    put_json(client, HIST, {"engine": ENGINE, "generated": doc["generated"], "as_of": doc["as_of"], "weekly": wk, "year_change": yc}, gz=True)
    put_json(client, STATE, {"at": doc["generated"], "rows": len(rows), "notes": notes, "elapsed": round(time.time() - t0, 1)})
    return {"ok": True, "rows": len(rows), "as_of": doc["as_of"], "elapsed": round(time.time() - t0, 1)}
