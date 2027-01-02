"""justhodl-debt-due - can each company pay the debt that falls due within a year from its cash and a year of its operating
cash flow? (Bloomberg's DDIS debt-distribution screen, read the way a fund's risk officer reads it.)

Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my system don't have".

Reads (all already in the bucket, plus two FMP list calls)
  data/warm/fundamentals-history/t/<T>.json.gz   each company's quarters from its own SEC filings, as first filed and as now
  asset-picker-bank/pm/<T>.json.gz               monthly closes (read only), for the test
  data/market-map.json, data/portfolio-engine.json  market values and his holdings
  FMP sp500-constituent + historical-sp500-constituent: members today and as of each month (the test keeps leavers)
Writes
  data/debt-due.json             today's board (S&P 500 as a whole first, then the squeezed), the tested record
  data/debt-due/history.json     month by month since 2010: members squeezed, the index's cover, change on a year
Starts nothing and logs no signal."""
from __future__ import annotations
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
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

import dd_build as B
import strict_test as S
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-debt-due"
VERSION = "1.2.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/debt-due.json"
HIST = "data/debt-due/history.json"
FH = "data/warm/fundamentals-history/t/%s.json.gz"
PM = "asset-picker-bank/pm/%s.json.gz"
SECTORS = "earnings-season-bank/sectors.json.gz"
MARKET_MAP = "data/market-map.json"
PORTFOLIO = "data/portfolio-engine.json"
FMP = "https://financialmodelingprep.com/stable/"
START = "2010-01-31"
SOURCE = [
    {"name": "Companies' own 10-K and 10-Q filings (SEC company facts)", "url": "https://www.sec.gov/edgar/search/",
     "note": "Debt due within a year, cash, short-term investments, operating cash flow, interest, as first filed and from the day filed."},
    {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/",
     "note": "S&P 500 members today and every change since, so the test keeps companies that later left the index."},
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


def fred_points(sid):
    """[(date, value)] from FRED's public graph file (no key); BAA10Y daily since 1986"""
    req = urllib.request.Request("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=2000-01-01" % sid)
    with urllib.request.urlopen(req, timeout=60) as r:
        lines = r.read().decode().splitlines()[1:]
    out = []
    for ln in lines:
        d, _, v = ln.partition(",")
        try:
            out.append((d, float(v)))
        except ValueError:
            pass
    return out


def http_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl debt-due"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())


def norm(t):
    return (t or "").strip().upper().replace(".", "-")


def month_ends(first, last):
    out = []
    y, m = int(first[:4]), int(first[5:7])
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
    cur = set(now)
    cache = {}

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
    last_me = (now.date().replace(day=1) - timedelta(days=1)).isoformat()     # the last finished month
    months = month_ends(START, last_me)
    ever = set()
    for d in months:
        ever |= at(d)
    hold = [norm((a or {}).get("s")) for a in (load(client, PORTFOLIO) or {}).get("assets") or []]
    hold = [h for h in hold if h and h not in ("BTC", "ETH", "BILL") and h.isalnum()]

    def one(t):
        q = urllib.parse.quote(t, safe="")
        return t, load(client, FH % q), load(client, PM % q)
    comp, px = {}, {}
    with ThreadPoolExecutor(48) as ex:
        for t, f, p in ex.map(one, sorted(ever | set(members) | set(hold))):
            if f and f.get("quarters"):
                comp[t] = {"quarters": f["quarters"], "items": {k: (f.get("items") or {}).get(k) for k in B.ITEMS}, "name": f.get("name")}
            if p and p.get("m"):
                px[t] = {r[0]: float(r[1]) for r in p["m"] if r and r[1]}
    # ---- the test ----
    rcache = {}

    def readings_at(t, d):
        if is_fin(t):
            return None
        k = (t, d)
        if k not in rcache:
            rcache[k] = B.reading(comp[t], d, first=True) if t in comp else None
        return rcache[k]

    def is_fin(t):
        return B.is_financial(sectors.get(t))

    def nxt(d):
        y, m = int(d[:4]), int(d[5:7])
        nm = date(y + (m == 12), m % 12 + 1, 1)
        return (date(nm.year + (nm.month == 12), nm.month % 12 + 1, 1) - timedelta(days=1)).isoformat()

    def ret_next(t, d):
        p = px.get(t)
        if not p:
            return None
        a, b = p.get(d), p.get(nxt(d))
        return b / a - 1 if a and b else None

    rows, stats = B.month_rows(months[:-1], at, readings_at, ret_next)
    record = {}
    if len(rows) >= 36:
        rec = S.strict_record(rows, kind="stocks", survivor="partly", set_from="2010-01",
                              note="every member except the squeezed, against every member, equal parts")
        rec["label"] = S.LABEL.get(rec["verdict"])
        record["avoid"] = rec
        sq = S.strict_record(B.squeeze_rows(stats), kind="stocks", survivor="partly", set_from="2010-01",
                             note="the squeezed names alone, against every member")
        sq["label"] = S.LABEL.get(sq["verdict"])
        record["squeezed"] = sq
        late = [s for s in stats if s[0] >= "2011-01" and s[3] is not None]
        try:   # original idea O1: leave the squeezed out only while credit spreads are wider than their own year
            wide = B.credit_wide(fred_points(B.CREDIT_RULE["series"]))
            for k, rr, note in (("avoid_credit", B.credit_rows(rows, wide), "every member except the squeezed only while Baa spreads are above their own past year, else every member"),
                                ("squeezed_credit", B.squeeze_credit_rows(stats, wide), "the squeezed names alone, only while Baa spreads are above their own past year")):
                if len(rr) >= 36:
                    x = S.strict_record(rr, kind="stocks", survivor="partly", set_from="2010-01", note=note)
                    x["label"] = S.LABEL.get(x["verdict"])
                    record[k] = x
            record["credit_rule"] = B.CREDIT_RULE
            record["credit_wide_now"] = wide.get(max(wide)) if wide else None
        except Exception as e:  # noqa: BLE001 - the idea is extra; the desk publishes without it
            record["credit_error"] = str(e)[:200]
        record["months"] = len(rows)
        record["squeezed_lag_m"] = round(sum(s[3] - s[4] for s in late) / len(late), 5) if late else None
        record["squeezed_beat_share"] = round(sum(1 for s in late if s[3] > s[4]) / len(late), 3) if late else None
    # ---- today ----
    mm = load(client, MARKET_MAP) or {}
    mcap = {norm(x.get("t")): float(x["mc"]) for x in mm.get("tiles") or mm.get("stocks") or []
            if isinstance(x, dict) and x.get("t") and isinstance(x.get("mc"), (int, float))}
    board, today = [], []
    for t in sorted(set(members) | set(hold)):
        if t not in comp or is_fin(t):
            continue
        rd = B.reading(comp[t], now.date().isoformat(), first=False)
        if not rd:
            continue
        if t in members:
            today.append(rd)
        row = {"t": t, "name": names.get(t) or comp[t].get("name"), "sector": sectors.get(t), "sp500": t in members, "held": t in hold}
        row.update({k: (round(v, 4) if isinstance(v, float) else v) for k, v in rd.items()})
        m = mcap.get(t)
        row["mcap"] = m
        row["due_pct_mcap"] = round(rd["due"] / m, 5) if m and rd["due"] else None
        board.append(row)
    board = B.sort_board(board)
    agg = B.aggregate(today)
    hist = []
    prev = {}
    for d in months:
        rs = [readings_at(t, d) for t in at(d)]
        a = B.aggregate([r for r in rs if r])
        sh = (a["squeeze"] / a["n"]) if a["n"] else None
        yago = prev.get("%04d-%s" % (int(d[:4]) - 1, d[5:7]))
        hist.append([d[:7], a["n"], a["squeeze"], a["tight"], round(sh, 4) if sh is not None else None,
                     round(a["cover"], 3) if a["cover"] else None, round(sh - yago, 4) if (sh is not None and yago is not None) else None])
        prev[d[:7]] = sh
    doc = {"schema": "debt-due.v1", "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
           "ok": len(board) >= 250, "rule": B.RULE,
           "what": "Can each company pay the debt that falls due within a year from its cash, short-term investments and a year of "
                   "operating cash flow? Below 1 it must borrow again, sell shares or sell assets. Banks and insurers are left out.",
           "source": SOURCE, "sp500": agg, "board": board, "record": record,
           "counts": {"companies": len(board), "squeeze": sum(1 for r in board if r["squeeze"]), "tight": sum(1 for r in board if r["tight"]),
                      "held": sum(1 for r in board if r["held"]), "test_months": len(rows)},
           "page": "/debt-due.html", "seconds": round(time.time() - t0, 1)}
    put(client, HIST, {"engine": ENGINE, "version": VERSION, "generated_at": doc["generated_at"],
                       "fields": ["month", "members read", "squeezed", "tight", "share squeezed", "index cover", "share squeezed, change on a year"],
                       "months": hist})
    put(client, DOC, doc)
    return {"statusCode": 200, "body": json.dumps({"ok": doc["ok"], "companies": len(board), "test_months": len(rows),
                                                    "verdict": (record.get("avoid") or {}).get("verdict"), "seconds": doc["seconds"]})}
