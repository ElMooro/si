"""justhodl-market-scatter -- every stock on any two measures (the scatter screens of Koyfin, YCharts and Bloomberg RV).

One table, built once a day from the site's own stores, that the page plots on any two axes: returns over a week to a
year, return against the S&P 500, the strength rank, distance from the 52-week high, daily range, beta, the valuation
multiples, yields, margins and returns on capital, growth, earnings beats, analyst target upside and short interest.
Each dot is a company worth $500 million or more, sized by market value and coloured by sector; the S&P 500 members'
median is drawn as the S&P 500 point, with each sector's median beside it.

Sources, all read from S3 (no outside call): the strength desk's last session (data/strength-wide.json, Polygon daily
bars) for returns, strength, range and market value; the factor book (justhodl-bank-factors: FMP trailing ratios,
key metrics, growth, surprises, targets, Polygon short interest) for the rest; the Leaders desk's order
(data/stock-order.json) for which names are industry leaders. Writes data/market-scatter.json and a small
history of the S&P 500 medians (data/market-scatter/history.json, one line a day from the first run, so the medians
can be compared with a year before once a year has passed). No signal is logged: a descriptive screen.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import json
import os
import time

import ms_core as C

ENGINE = "justhodl-market-scatter"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/market-scatter.json"
HIST = "data/market-scatter/history.json"
STATE = "data/market-scatter/_state.json"
WIDE = "data/strength-wide.json"
ORDER = "data/stock-order.json"
MIN_MCAP = 5e8
KEEP = 4000
BOOK_FIELDS = sorted({f[5] for f in C.FIELDS if f[4] == "book"})
SOURCES = [
    {"name": "JustHodl strength desk", "url": "/strong.html", "note": "returns, strength rank, daily range, market value (Polygon daily bars)"},
    {"name": "JustHodl factor book", "url": "/data.html", "note": "Financial Modeling Prep trailing ratios, key metrics, growth, earnings surprises and targets; Polygon short interest"},
    {"name": "JustHodl Leaders desk", "url": "/leaders.html", "note": "which companies lead their industry"},
]


def s3():
    import boto3
    return boto3.client("s3")


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if key.endswith(".gz"):
            raw = gzip.decompress(raw)
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl="max-age=%d" % max_age)


def book_rows(symbols):
    """{symbol: {field: value}} from the factor book for the wanted fields; {} when the book is not there."""
    try:
        import bank_enrich as B
    except Exception:  # noqa: BLE001
        return {}, {}
    out = {}
    try:
        got = B.rows(fields=BOOK_FIELDS)
    except Exception:  # noqa: BLE001
        got = None
    want = set(symbols)
    for r in got or []:
        s = str(r.get("symbol") or "").upper()
        if s in want:
            out[s] = r
    try:
        asof = B.as_of()
    except Exception:  # noqa: BLE001
        asof = {}
    return out, asof


def build(wide, book, leaders, book_asof, today):
    cols = wide["cols"]
    ix = {c: i for i, c in enumerate(cols)}
    spy = (wide.get("benchmark") or {}).get("h_ret") or {}
    stocks = [dict(zip(cols, r)) for r in wide["rows"] if r[ix["kind"]] == "stock" and (r[ix["mcap"]] or 0) >= MIN_MCAP]
    lead = set(leaders)
    head = ["t", "name", "sector", "industry", "sp", "lead"] + [f[0] for f in C.FIELDS]
    rows = []
    for w in stocks:
        t = w["t"]
        b = book.get(t) or book.get(t.replace(".", "-")) or {}
        vals = [C.value(f, w, b, spy) for f in C.FIELDS]
        rows.append([t, w.get("name"), w.get("sector") or "Other", w.get("industry"), 1 if w.get("sp") else 0, 1 if t in lead else 0] + vals)
    rows = C.order_rows(rows, leaders, head.index("mcap"), 0)[:KEEP]
    fids = [f[0] for f in C.FIELDS]
    off = 6
    sp_rows = [r for r in rows if r[4]]
    spx = {fid: C.median([r[off + i] for r in sp_rows]) for i, fid in enumerate(fids)}
    # the index's own returns where the benchmark carries them (plain SPY, not a median of members)
    for fid, k in (("ret_1w", "w"), ("ret_1m", "m"), ("ret_3m", "q"), ("ret_6m", "h"), ("ret_1y", "y")):
        if C.num(spy.get(k)) is not None:
            spx[fid] = C.sig(C.num(spy.get(k)))
    spx["vs_spx_3m"] = spx["vs_spx_6m"] = 0
    sectors = sorted({r[2] for r in rows})
    by_sector = {}
    for s in sectors:
        rs = [r for r in sp_rows if r[2] == s]
        if len(rs) >= 3:
            by_sector[s] = {"n": len(rs), "med": {fid: C.median([r[off + i] for r in rs]) for i, fid in enumerate(fids)}}
    coverage = {fid: sum(1 for r in rows if r[off + i] is not None) for i, fid in enumerate(fids)}
    fields = [{"id": f[0], "label": f[1], "unit": f[2], "group": f[3], "n": coverage[f[0]]} for f in C.FIELDS]
    doc = {"engine": ENGINE, "version": VERSION, "generated": today,
           "as_of": {"prices": wide.get("as_of"), "book": book_asof.get("fmp-bank") or book_asof.get("fmp-walker"), "book_sources": book_asof},
           "universe": {"rule": "US common stocks worth $500 million or more that the strength desk ranks", "n": len(rows), "sp500": len(sp_rows),
                        "leaders": sum(1 for r in rows if r[5])},
           "fields": fields, "groups": ["Price", "Valuation", "Quality", "Growth", "Street", "Size"], "presets": C.PRESETS,
           "sectors": sectors, "cols": head, "rows": rows,
           "spx": {"name": "S&P 500", "values": spx,
                   "note": "Returns are the index's own (SPY); every other measure is the median of the S&P 500 members."},
           "sector_medians": by_sector,
           "notes": ["Returns over a week to six months are each stock's own price change over the same sessions as the strength desk; a year is the factor book's 252 sessions.",
                     "Multiples are trailing twelve months. A negative or extreme multiple is left off its axis, since it has no place on a scale of cheap to dear.",
                     "Margins, returns on capital and yields are the latest trailing twelve months; growth is the last fiscal year against the one before."],
           "sources": SOURCES}
    return doc


def lambda_handler(event=None, context=None):
    t0 = time.time()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    client = s3()
    wide = get_json(client, WIDE)
    if not wide or not wide.get("rows"):
        raise RuntimeError("strength-wide.json is missing or empty")
    order = get_json(client, ORDER) or {}
    leaders = [str(t).upper() for t in (order.get("leaders") or [])]
    syms = [r[0] for r in wide["rows"]]
    book, asof = book_rows(syms)
    doc = build(wide, book, leaders, asof or {}, today)
    put_json(client, DOC, doc)
    hist = get_json(client, HIST) or {"engine": ENGINE, "note": "S&P 500 medians, one line a day from the first run", "rows": []}
    day = doc["as_of"]["prices"] or today[:10]
    line = {"d": day, "v": doc["spx"]["values"], "sectors": {s: v["med"] for s, v in doc["sector_medians"].items()}}
    hist["rows"] = [x for x in hist.get("rows", []) if x.get("d") != day] + [line]
    hist["rows"] = hist["rows"][-3000:]
    put_json(client, HIST, hist, max_age=3600)
    state = {"engine": ENGINE, "version": VERSION, "at": today, "seconds": round(time.time() - t0, 1), "rows": doc["universe"]["n"],
             "book_rows": len(book), "coverage": {f["id"]: f["n"] for f in doc["fields"]}, "as_of": doc["as_of"]}
    put_json(client, STATE, state)
    return {"ok": True, "rows": doc["universe"]["n"], "book_rows": len(book), "seconds": state["seconds"]}
