"""justhodl-value-bands - each S&P 500 company's price to earnings, sales and free cash flow against its own last ten years
(Bloomberg's GF / FA history with bands), the index as a whole, and a tested rule.

Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my system don't have".

Reads (all already in the bucket, plus two FMP list calls)
  data/warm/fundamentals-history/t/<T>.json.gz   quarters from each company's own SEC filings, as first filed and as now
  asset-picker-bank/mc/<T>.json.gz, pm/<T>.json.gz  month-end market values and closes (read only)
  data/market-map.json, data/portfolio-engine.json  today's market values, his holdings
  FMP sp500-constituent + historical-sp500-constituent: members today and as of each month
Writes
  data/value-bands.json              today's board (S&P 500 as a whole first, cheapest against its own past next), the record
  data/value-bands/sp500.json        the index's multiples month by month since 2010 with its ten-year bands
  data/value-bands/s/<T>.json        one company's multiples month by month (for its band chart)
Starts nothing and logs no signal."""
from __future__ import annotations
try:  # the site's sign-in door (aws/shared/jh_pass)
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import vb_build as B
import strict_test as S
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-value-bands"
VERSION = "1.1.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/value-bands.json"
IDX = "data/value-bands/sp500.json"
ONE = "data/value-bands/s/%s.json"
FH = "data/warm/fundamentals-history/t/%s.json.gz"
AP = "asset-picker-bank/%s/%s.json.gz"
SECTORS = "earnings-season-bank/sectors.json.gz"
MARKET_MAP = "data/market-map.json"
PORTFOLIO = "data/portfolio-engine.json"
FMP = "https://financialmodelingprep.com/stable/"
START = "2010-01-31"
SOURCE = [
    {"name": "Companies' own 10-K and 10-Q filings (SEC company facts)", "url": "https://www.sec.gov/edgar/search/",
     "note": "Revenue, net income, operating cash flow and capital spending by quarter, as first filed and from the day filed."},
    {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/",
     "note": "S&P 500 members and changes; month-end market values and closes kept by the asset picker."},
]


def s3():
    import boto3
    return boto3.client("s3")


def load(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    try:
        raw = gzip.decompress(raw)
    except OSError:
        pass
    return json.loads(raw)


def put(client, key, obj):
    client.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(obj, separators=(",", ":"), allow_nan=False).encode(),
                      ContentType="application/json", CacheControl="no-cache")


def http_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl value-bands"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())


def norm(t):
    return (t or "").strip().upper().replace(".", "-")


def month_ends(first, last):
    out, y, m = [], int(first[:4]), int(first[5:7])
    while True:
        nm = date(y + (m == 12), m % 12 + 1, 1)
        d = (nm - timedelta(days=1)).isoformat()
        if d > last:
            return out
        out.append(d)
        y, m = nm.year, nm.month


def membership(now, changes):
    rows = sorted(((c.get("date") or "")[:10], norm(c.get("addedTicker")), norm(c.get("removedTicker"))) for c in changes or []
                  if len((c.get("date") or "")[:10]) == 10)
    rows.reverse()
    cur, cache = set(now), {}

    def at(day):
        if day not in cache:
            s = set(cur)
            for cd, add, rem in rows:
                if cd <= day:
                    break
                if add:
                    s.discard(add)
                if rem:
                    s.add(rem)
            s.discard("")
            cache[day] = s
        return cache[day]
    return at


def r4(x):
    return None if x is None else round(x, 4)


def lambda_handler(event=None, context=None):
    t0 = time.time()
    now = datetime.now(timezone.utc)
    client = s3()
    from managed_secret import managed_secret
    fmp = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    cons = http_json(FMP + "sp500-constituent?apikey=" + fmp)
    changes = http_json(FMP + "historical-sp500-constituent?apikey=" + fmp)
    members = [norm(c.get("symbol")) for c in cons if c.get("symbol")]
    if len(members) < 480:
        raise RuntimeError("S&P 500 list too short: %d" % len(members))
    names = {norm(c.get("symbol")): c.get("name") for c in cons}
    sectors = load(client, SECTORS) or {}
    if isinstance(sectors.get("sectors"), dict):
        sectors = sectors["sectors"]
    sectors = {norm(k): v for k, v in sectors.items() if isinstance(v, str)}
    sectors.update({norm(c.get("symbol")): c.get("sector") for c in cons if c.get("symbol") and c.get("sector")})
    at = membership(members, changes)
    last_me = (now.date().replace(day=1) - timedelta(days=1)).isoformat()
    months = month_ends("2006-01-31", last_me)
    test_months = [d for d in months if d >= START]
    ever = set()
    for d in test_months:
        ever |= at(d)
    hold = [norm((a or {}).get("s")) for a in (load(client, PORTFOLIO) or {}).get("assets") or []]
    hold = [h for h in hold if h and h not in ("BTC", "ETH", "BILL") and h.isalnum()]

    def one(t):
        q = urllib.parse.quote(t, safe="")
        return t, load(client, FH % q), load(client, AP % ("mc", q)), load(client, AP % ("pm", q))
    first, newest, mcaps, px = {}, {}, {}, {}
    with ThreadPoolExecutor(48) as ex:
        for t, f, mc, pm in ex.map(one, sorted(ever | set(members) | set(hold))):
            if f and f.get("quarters"):
                c = {"quarters": f["quarters"], "items": {k: (f.get("items") or {}).get(k) for k in B.ITEMS}}
                first[t] = B.quarter_flows(c, first=True)
                newest[t] = B.quarter_flows(c, first=False)
            if mc and mc.get("m"):
                mcaps[t] = {r[0]: float(r[1]) for r in mc["m"] if r and r[1]}
            if pm and pm.get("m"):
                px[t] = {r[0]: float(r[1]) for r in pm["m"] if r and r[1]}
    fin = lambda t: B.is_financial(sectors.get(t))
    ser = {t: B.series(mcaps.get(t) or {}, first[t], months) for t in first if t in mcaps}
    scache = {}

    def standing_at(t, d):
        if t not in ser or fin(t):
            return None
        k = (t, d)
        if k not in scache:
            scache[k] = B.standing(ser[t], d) if d in ser[t] else None
        return scache[k]

    def nxt(d):
        y, m = int(d[:4]), int(d[5:7])
        nm = date(y + (m == 12), m % 12 + 1, 1)
        return (date(nm.year + (nm.month == 12), nm.month % 12 + 1, 1) - timedelta(days=1)).isoformat()

    def ret_next(t, d):
        p = px.get(t)
        a, b = (p.get(d), p.get(nxt(d))) if p else (None, None)
        return b / a - 1 if a and b else None

    rows, stats = B.month_rows(test_months[:-1], at, standing_at, ret_next)
    record = {}
    if len(rows) >= 36:
        for key, rr, note in (("cheap", rows, "members in the cheapest fifth of their own ten-year range, equal parts, against every member"),
                              ("dear", B.dear_rows(stats), "members in the dearest fifth of their own ten-year range, against every member")):
            rec = S.strict_record(rr, kind="stocks", survivor="partly", set_from="2010-01", note=note)
            rec["label"] = S.LABEL.get(rec["verdict"])
            record[key] = rec
        record["months"] = len(rows)
        record["cheap_avg_n"] = round(sum(s[2] for s in stats) / len(stats), 1)
    # ---- the index as one company, month by month ----
    idx = []
    for d in months:
        mem = [t for t in at(d) if not fin(t)]
        a = B.aggregate([((mcaps.get(t) or {}).get(d), first.get(t) or []) for t in mem], d)
        if a and a["n"] >= 200:
            idx.append([d[:7], r4(a["pe"]), r4(a["ps"]), r4(a["pfcf"]), a["n"]])
    for i in range(len(idx) - 1, 0, -1):     # start after the last month the index could not be read, so the line has no holes
        a0, b0 = idx[i - 1][0], idx[i][0]
        if (int(b0[:4]) - int(a0[:4])) * 12 + int(b0[5:7]) - int(a0[5:7]) > 1:
            idx = idx[i:]
            break
    iser = {r[0] + "-28": {"pe": r[1], "ps": r[2], "pfcf": r[3]} for r in idx}
    sp = {"now": dict(zip(("pe", "ps", "pfcf"), idx[-1][1:4])) if idx else None, "as_of": idx[-1][0] if idx else None,
          "bands": {k: B.bands(iser, max(iser), k) for k in B.MULTS} if iser else None,
          "standing": B.standing(iser, max(iser)) if iser else None}
    prev = {}
    hist = []
    for r in idx:
        y = prev.get("%04d-%s" % (int(r[0][:4]) - 1, r[0][5:7]))
        hist.append(r + [r4(r[1] / y - 1) if (y and r[1]) else None])
        prev[r[0]] = r[1]
    # ---- today ----
    mm = load(client, MARKET_MAP) or {}
    mcap_now = {norm(x.get("t")): float(x["mc"]) for x in mm.get("tiles") or mm.get("stocks") or []
                if isinstance(x, dict) and x.get("t") and isinstance(x.get("mc"), (int, float))}
    today = now.date().isoformat()
    board = []
    for t in sorted(set(members) | set(hold)):
        if t not in newest or fin(t) or t not in ser:
            continue
        m = mcap_now.get(t) or (mcaps.get(t) or {}).get(last_me)
        x = B.multiples(m, newest[t], today)
        if not x:
            continue
        s2 = dict(ser[t])
        s2[today] = x
        st = B.standing(s2, today)
        if not st:
            continue
        row = {"t": t, "name": names.get(t), "sector": sectors.get(t), "sp500": t in members, "held": t in hold,
               "pe": r4(x.get("pe")), "ps": r4(x.get("ps")), "pfcf": r4(x.get("pfcf")), "st": {k: r4(v) for k, v in st.items()},
               "pe_band": B.bands(ser[t], last_me, "pe")}
        board.append(row)
        put(client, ONE % urllib.parse.quote(t, safe=""), {"t": t, "name": names.get(t), "fields": ["month", "pe", "ps", "pfcf"],
                                                         "months": [[d[:7], r4(v.get("pe")), r4(v.get("ps")), r4(v.get("pfcf"))] for d, v in sorted(ser[t].items())],
                                                         "now": {k: r4(v) for k, v in x.items()}, "bands": {k: B.bands(ser[t], last_me, k) for k in B.MULTS}})
    board.sort(key=lambda r: r["st"]["avg"])
    doc = {"schema": "value-bands.v1", "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
           "ok": len(board) >= 250, "rule": B.RULE, "source": SOURCE,
           "what": "Each company's price to earnings, sales and free cash flow against its own last ten years: 0% is the cheapest it "
                   "has been, 100% the dearest. Figures as filed with the SEC; banks and insurers left out.",
           "sp500": sp, "board": board, "record": record,
           "counts": {"companies": len(board), "cheap": sum(1 for r in board if r["st"]["avg"] <= B.RULE["cheap"]),
                      "dear": sum(1 for r in board if r["st"]["avg"] >= B.RULE["dear"]), "test_months": len(rows)},
           "page": "/value-bands.html", "seconds": round(time.time() - t0, 1)}
    put(client, IDX, {"engine": ENGINE, "version": VERSION, "generated_at": doc["generated_at"],
                      "fields": ["month", "pe", "ps", "pfcf", "companies", "pe change on a year"], "months": hist})
    put(client, DOC, doc)
    return {"statusCode": 200, "body": json.dumps({"ok": doc["ok"], "companies": len(board), "test_months": len(rows),
                                                    "verdict": (record.get("cheap") or {}).get("verdict"), "seconds": doc["seconds"]})}
