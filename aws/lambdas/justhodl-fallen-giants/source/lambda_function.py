"""justhodl-fallen-giants 1.0.0: the S&P 500's fallen giants, after every session.

Khalid, 2027-01-01: "Build an engine and page that tracks the biggest names in sp500 with the biggest declines and also how far are they
from their all time low and make sure that engine also monitor them when their bollinger band tightens too much and squeeze and also when
they form double bottom on weeekly and whn they are below their 250 moving average on weekly also you should be able to sort them based on
each meteics. Make sure you show their market cap, p/e , peg, p/s , their orders yoy, growth , sales yoy etc and all the important metrics".

Reads   data/fundamental-census-matrix.json     the 503 members and 280 figures each
        data/stock-order.json                   market values today; the members' table is the second source
        data/stock-compare/t/<T>.json           each company's newest filed quarter
        data/screen/bars/sp-d.json              the system's own daily closes: full names, and a second look at every last close
        data/sp500.json                         the S&P 500 as one company
        data/xbrl-raw/CIK*.json                 what each filer told the SEC: signed work not yet delivered, money paid ahead
        filing-words-bank/v1/calls.json.gz      when each company's last earnings call was (private)
        data/fallen-giants/record.json          the long test (scripts/fallen_giants/record.py, once a month)
Asks    Yahoo                                   daily closes: the last month of each name, and its whole record once a week or after a split or spin-off
        FMP earning-call-transcript             only calls not read before (about 20 KB each, 500 a quarter); one figure is kept, no text
        FMP analyst-estimates                   each company's yearly estimates, again after a new filing or five weeks (about 15 small answers a day)
Keeps   fallen-giants-bank/v1/ (private)        px.json.gz closes, orders.json.gz
Writes  data/fallen-giants.json                 one row a company, the S&P 500 first
        data/fallen-giants/t/<T>.json           one company: weekly closes since its record starts, its signals, its sales and orders
Once after each session; starts nothing. {"dry": true} writes nothing and returns counts."""
import gzip
import json
import os
import time
import urllib.parse
import urllib.request
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import fg_build as B
import fg_core as C
import fg_orders as O

VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT, NAME, BANK = "data/fallen-giants.json", "data/fallen-giants/t/%s.json", "fallen-giants-bank/v1/"
SPX, DAYS = "^GSPC", 620
ET = ZoneInfo("America/New_York")
NAMES = {"SLB": "SLB N.V."}                                                       # the list of names writes initials as a word
SOURCES = [{"name": "Yahoo Finance", "url": "https://finance.yahoo.com/", "note": "Daily closes since each company's record there starts, splits and spin-offs taken out, dividends not added"},
           {"name": "SEC company facts", "url": "https://www.sec.gov/search-filings/edgar-application-programming-interfaces", "note": "Sales, profit, signed work not yet delivered and money paid ahead, as each company filed them"},
           {"name": "FMP", "url": "https://financialmodelingprep.com/", "note": "Analyst estimates, ratios and earnings calls (personal use)"},
           {"name": "Fundamentals table", "url": "/fundamentals.html", "note": "280 figures for each S&P 500 company"}]


def raw(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def get(s3, key, default=None):
    try:
        return json.loads(raw(s3, key))
    except Exception:  # noqa: BLE001 a missing document only leaves its own columns blank; the members' table and the prices are checked below
        return default


def dash(t):
    return t.replace(".", "-")


def yahoo(t, whole, tries=4):
    """([(day, close)], {day: split or spin-off factor}) of finished sessions"""
    q = {"interval": "1d", "events": "split"}
    q.update({"period1": "-2208988800", "period2": str(int(time.time()))} if whole else {"range": "1mo"})
    u = "https://query1.finance.yahoo.com/v8/finance/chart/%s?%s" % (urllib.parse.quote(dash(t) if t != SPX else t), urllib.parse.urlencode(q))
    for a in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0", "Accept-Encoding": "gzip"}), timeout=25) as x:
                b = x.read()
            d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)["chart"]["result"][0]
            break
        except Exception:  # noqa: BLE001
            if a == tries - 1:
                return None
            time.sleep(1.5 * (a + 1))
    now, out = datetime.now(ET), {}
    for s, c in zip(d.get("timestamp") or [], d["indicators"]["quote"][0].get("close") or []):
        if c and c > 0:
            out[(datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=s)).astimezone(ET).date().isoformat()] = c
    if now.hour * 60 + now.minute < 16 * 60 + 20:
        out.pop(now.date().isoformat(), None)                                    # a session still running is no close
    return sorted(out.items())


def pack(rows):
    """a whole record -> what the bank keeps: one close a week, the last sessions one by one, and its highest and lowest close of all days"""
    w = C.weekly([d for d, _ in rows], [c for _, c in rows])
    return {"w": [[x[1], float("%.6g" % x[2])] for x in w], "d": [[d, float("%.6g" % c)] for d, c in rows[-DAYS:]],
            "hi": list(max(rows, key=lambda x: (x[1], x[0]))), "lo": list(min(rows, key=lambda x: (x[1], x[0])))}


def join(held, new):
    """the held closes with the new sessions, or None when the two disagree (a split, a spin-off, a correction): then the whole record is asked again"""
    old = dict(map(tuple, held["d"]))
    both = [(d, c) for d, c in new if d in old]
    if len(both) < 5 or any(abs(c / old[d] - 1) > .004 for d, c in both[:-1]):
        return None
    rows = {**old, **{d: float("%.6g" % c) for d, c in new}}
    d = [list(x) for x in sorted(rows.items())][-DAYS:]
    w = [x for x in held["w"] if x[0] < new[0][0]]
    tail = C.weekly([x[0] for x in d if x[0] >= new[0][0]], [x[1] for x in d if x[0] >= new[0][0]])
    for x in tail:
        if w and C.week(w[-1][0]) == x[0]:
            w.pop()
        w.append([x[1], x[2]])
    every = [tuple(held["hi"]), tuple(held["lo"])] + list(new)
    return {"w": w, "d": d, "at": held["at"], "hi": list(max(every, key=lambda x: (x[1], x[0]))), "lo": list(min(every, key=lambda x: (x[1], x[0])))}


def closes(bank, names, today):
    """the bank brought to the last session: (bank, names asked whole, names that could not be read)"""
    turn = date.fromisoformat(today).toordinal() % 7

    def one(t):
        h = bank.get(t)
        if h and h.get("at") and h.get("hi") and (zlib.crc32(t.encode()) % 7 != turn or h["at"] == today):
            new = yahoo(t, False)
            x = join(h, new) if new else h
            if x:
                return t, x, 0
        rows = yahoo(t, True)
        if rows and len(rows) > 20 and not (h and len(rows) < .8 * 5 * len(h["w"]) and rows[0][0] > h["w"][0][0]):
            return t, {**pack(rows), "at": today}, 1
        return t, h, 2
    with ThreadPoolExecutor(6) as ex:
        got = list(ex.map(one, names))
    return {t: x for t, x, _ in got if x}, [t for t, _, k in got if k == 1], [t for t, x, k in got if k == 2 or not x]


def facts(s3, cik):
    """signed work, money paid ahead and the newest share count on a cover page, from the filer's own document"""
    try:
        f = json.loads(raw(s3, "data/xbrl-raw/CIK%010d.json" % cik)).get("facts") or {}
    except Exception:  # noqa: BLE001
        return None
    today = date.today().isoformat()
    a = O.backlog(f, today)
    b = O.ahead(f, today)
    c = (((f.get("dei") or {}).get("EntityCommonStockSharesOutstanding") or {}).get("units") or {}).get("shares") or []
    c = max(((x.get("filed") or "", x.get("end") or "", x.get("val") or 0) for x in c), default=None)
    return {"log": a, "adv": b, "sh": [c[0], c[2]] if c and c[0] > (date.today() - timedelta(days=200)).isoformat() and c[2] > 1e6 else None}


def fmp(path, key=[]):   # noqa: B006 the key is asked once a run
    if not key:
        import fmp_guard
        from managed_secret import managed_secret
        fmp_guard.install()
        key.append(managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",)))
    with urllib.request.urlopen(urllib.request.Request("https://financialmodelingprep.com/stable/%s&apikey=%s" % (path, key[0]), headers={"User-Agent": "JustHodl/1.0"}), timeout=40) as x:
        return json.loads(x.read())


def estimates(bank, names, filed, today, limit=600):
    """analysts' yearly averages, asked again after a new filing or when five weeks old; a name that can't be read keeps what it had"""
    old = (date.fromisoformat(today) - timedelta(days=35)).isoformat()
    todo = [t for t in names if not bank.get(t) or bank[t]["at"] < old or (filed.get(t) or "") != bank[t].get("filed")]

    def one(t):
        try:
            L = fmp("analyst-estimates?symbol=%s&period=annual&limit=10&page=0" % urllib.parse.quote(t))
            return t, sorted([x["date"], x.get("epsAvg"), x.get("revenueAvg")] for x in L if x.get("date"))
        except Exception:  # noqa: BLE001 asked again next day
            return t, None
    n = 0
    with ThreadPoolExecutor(4) as ex:
        for t, y in ex.map(one, todo[:limit]):
            if y is not None:
                bank[t], n = {"at": today, "filed": filed.get(t) or "", "y": y}, n + 1
    return n, min(len(todo), limit) - n


def calls(s3, bank, names, limit=600):
    """reads the earnings calls not read before; keeps one figure of each, never the text"""
    dates = (get(s3, "filing-words-bank/v1/calls.json.gz", {}) or {}).get("dates") or {}
    todo = []
    for t in names:
        L = (dates.get(t) or dates.get(t.replace("-", ".")) or {}).get("l") or []
        if L:
            y, q, d = max(L, key=lambda x: x[2])
            if (bank.get(t) or {}).get("day") != d and d <= date.today().isoformat():
                todo.append((t, y, q, d))
    if not todo:
        return 0, 0
    n = bad = 0

    def one(x):
        t, y, q, d = x
        try:
            body = fmp("earning-call-transcript?symbol=%s&year=%s&quarter=%s" % (urllib.parse.quote(t), y, q))
            text = (body[0] if isinstance(body, list) and body else {}).get("content") or ""
            return t, d, len(text), O.said(text) if len(text) > 3000 else None
        except Exception:  # noqa: BLE001 asked again next day
            return t, d, 0, None
    with ThreadPoolExecutor(4) as ex:
        for t, d, size, x in ex.map(one, todo[:limit]):
            if size > 3000:
                hist = [h for h in (bank.get(t) or {}).get("hist") or [] if h[0] != d]
                bank[t] = {"day": d, "call": dict(x, day=d) if x else None, "hist": (hist + ([[d, x["yoy"]]] if x else []))[-12:]}
                n += 1
            else:
                bad += 1
    return n, bad


def index_row(doc, bars, now_day, closed):
    """the S&P 500 as one company, for the first row"""
    v = lambda part, k, w="agg": ((doc.get(part) or {}).get(k) or {}).get(w)   # noqa: E731
    d = B.prices(bars["w"], bars["d"], now_day, closed, bars["hi"], bars["lo"])
    pe, eg = v("valuation", "pe_ttm"), v("forward", "ntm_earnings_growth_pct")
    d.update(t="S&P 500", name="S&P 500 index", sector="All companies", industry="", cap=(doc.get("index") or {}).get("total_mcap"), pe=pe, fpe=v("forward", "pe_fwd"), eg=eg, peg=pe / eg if pe and eg and eg > 1 else None,
             ps=v("valuation", "ps_ttm"), pb=v("valuation", "pb"), pfcf=v("valuation", "p_fcf_ttm"), eve=v("valuation", "ev_ebitda_ttm"), fcfy=v("valuation", "fcf_yield_pct"), dy=v("yield", "dividend_yield_pct"),
             sy=v("growth", "revenue_yoy_pct"), s3=v("growth", "revenue_cagr_3y_pct"), ey=v("growth", "eps_yoy_pct"), gm=v("quality", "gross_margin_pct"), om=v("quality", "operating_margin_pct"),
             nm=v("quality", "net_margin_pct"), roe=v("quality", "roe_pct"), roic=v("quality", "roic_pct"), nde=v("balance", "netdebt_to_ebitda_ttm"), cr=v("balance", "current_ratio"),
             icov=v("balance", "interest_coverage_ttm"), z=v("balance", "altman_z"), f=v("quality", "piotroski_f"))
    return d


def run(s3, dry=False):
    t0 = time.time()
    now = datetime.now(ET)
    today, closed = now.date().isoformat(), now.hour * 60 + now.minute >= 16 * 60 + 20
    with ThreadPoolExecutor(8) as ex:
        keys = ("data/fundamental-census-matrix.json", "data/stock-order.json", "data/screen/bars/sp-d.json", "data/sp500.json", "data/xbrl-fundamentals-index.json", BANK + "px.json.gz", BANK + "orders.json.gz", "data/fallen-giants/record.json")
        mx, so, bars, spx, idx, px, od, rec = ex.map(lambda k: get(s3, k, {}), keys)
    T = mx.get("tickers") or []
    if len(T) < 480:
        raise RuntimeError("only %s members in the fundamentals table: the page keeps yesterday's" % len(T))
    px, whole, bad = closes(px, [SPX] + T, today)
    if len(px) < .95 * len(T) or SPX not in px:
        raise RuntimeError("closes for only %s of %s members: the page keeps yesterday's" % (len(px), len(T)))
    last = px[SPX]["d"][-1][0]
    idx = idx.get("tickers") or {}
    spell = lambda d, t: d.get(t) or d.get(t.replace("-", ".")) or d.get(t.replace(".", "-"))   # noqa: E731
    with ThreadPoolExecutor(24) as ex:
        sc = dict(ex.map(lambda t: (t, (get(s3, "data/stock-compare/t/%s.json" % t) or {})), T))
    od.setdefault("calls", {}), od.setdefault("facts", {})
    stale = [t for t in T if (od["facts"].get(t) or {}).get("filed", 0) != ((sc[t].get("metrics") or {}).get("filed")) or "sh" not in (od["facts"].get(t) or {})]
    with ThreadPoolExecutor(6) as ex:                                             # four megabytes a filer: only those with a new filing
        for t, f in ex.map(lambda t: (t, facts(s3, spell(idx, t)["cik"]) if spell(idx, t) else None), stale):
            if f is not None:
                od["facts"][t] = dict(f, filed=(sc[t].get("metrics") or {}).get("filed"))
    try:
        read, missed = calls(s3, od["calls"], T)
    except Exception as e:  # noqa: BLE001 without FMP the figures of the last call stay
        print("calls not read:", type(e).__name__)
        read, missed = 0, -1
    try:
        est = estimates(od.setdefault("est", {}), T, {t: (sc[t].get("metrics") or {}).get("filed") for t in T}, today)
    except Exception as e:  # noqa: BLE001 without FMP the last estimates stay
        print("estimates not read:", type(e).__name__)
        est = 0, -1
    caps, names = so.get("caps_musd") or {}, bars.get("names") or {}
    col, secn, ind = mx["cols"], mx.get("sectors") or [], mx.get("industries") or []
    rows, why, events, close2, docs = [], {}, [], [], {}
    for i, t in enumerate(T):
        h = px.get(t)
        if not h or h["d"][-1][0] < (date.fromisoformat(last) - timedelta(days=6)).isoformat():
            bad.append(t)
            continue
        d = B.prices(h["w"], h["d"], today, closed, h["hi"], h["lo"])
        M = {k: col[k][i] for k in col}
        a, n_ = spell(caps, t), M.get("revenue_ttm") / M["revenue_ps_ttm"] if M.get("revenue_ttm") and M.get("revenue_ps_ttm") else None      # the table's share count
        n_ = max(n_ or 0, ((od["facts"].get(t) or {}).get("sh") or [0, 0])[1])      # and the count on its newest filing, which has the shares of a merger first
        b = n_ * d["px"] if n_ and t != "BRK-B" else None
        cap = a * 1e6 if a else None
        if b and (not cap or b / cap > 1.3 and t not in B.MULTI):                  # newly issued shares (a merger) or a second class the first source misses
            cap = b
        d.update(t=t, name=NAMES.get(t) or (spell(names, t) or [None])[0] or sc[t].get("name") or t, sector=secn[i] if i < len(secn) else None, industry=ind[i] if i < len(ind) else None, cap=cap)
        d["lost"] = cap * (d["hi"] / d["px"] - 1) if cap else None
        money = (d["sector"] or "").startswith("Financ") and bool(B.MONEY.search(d["industry"] or "")) and not (d["industry"] or "").startswith("Financial - Data")
        w, y = B.worth(t, d["px"], cap, M, sc[t].get("metrics") or {}, money, (od["est"].get(t) or {}).get("y"), today)
        d.update(w)
        f = od["facts"].get(t) or {}
        o, y2 = B.orders(t, (od["calls"].get(t) or {}).get("call"), f.get("log"), f.get("adv"))
        d.update(o)
        y.update(y2)
        if d.get("ma") is None:
            y["ma"] = "Only %d weeks of closes; the average needs %d" % (d["weeks"], C.LONG_N)
        why[t] = {k: v for k, v in y.items() if v and d.get(k) is None}
        rows.append(d)
        x = spell(bars.get("bars") or {}, t)
        if x and bars.get("as_of") == h["d"][-1][0]:
            mine = sum(x[2]) / 10 ** x[1]
            close2.append((t, abs(mine / d["px"] - 1)))
        docs[t] = {"t": t, "name": d["name"], "as_of": h["d"][-1][0], "w": [[a_ for a_, _ in h["w"]], [c_ for _, c_ in h["w"]]], "db": d["db_x"], "ev": sorted(d["ev"], key=lambda e: e[1])[-14:],
                   "log": (f.get("log") or {}).get("hist"), "adv": (f.get("adv") or {}).get("hist"), "calls": (od["calls"].get(t) or {}).get("hist")}
    rows.sort(key=lambda d: -(d["cap"] or 0))
    start = (date.fromisoformat(last) - timedelta(days=35)).isoformat()
    for d in rows:
        events += [[day, d["t"], k] for k, day in d["ev"] if day >= start and not (k.startswith("fall") and d["dn"] > -int(k[4:]) + 5)]
    events.sort(key=lambda e: e[0], reverse=True)
    idx_row = index_row(spx, px[SPX], today, closed)
    docs["_SPX"] = {"t": "S&P 500", "name": "S&P 500 index", "as_of": last, "w": [[a_ for a_, _ in px[SPX]["w"]], [c_ for _, c_ in px[SPX]["w"]]], "ev": []}
    n = lambda f: sum(1 for d in rows if f(d))   # noqa: E731
    wk = B.finished([(C.week(d_), d_, c_, c_) for d_, c_ in px[SPX]["w"]], today, closed)[-1][1]
    counts = {"members": len(rows), "d20": n(lambda d: d["dn"] <= -20), "d30": n(lambda d: d["dn"] <= -30), "d50": n(lambda d: d["dn"] <= -50), "below": n(lambda d: (d.get("ma_gap") or 0) < 0), "with_ma": n(lambda d: d.get("ma") is not None),
              "sq": n(lambda d: d["sq"] == 1), "sq_up": n(lambda d: d["sq"] == 2), "sq_dn": n(lambda d: d["sq"] == 3), "dq": n(lambda d: d["dq"] == 1), "db1": n(lambda d: d["db"] == 1), "db2": n(lambda d: d["db"] == 2),
              "orders": n(lambda d: d.get("ord") is not None), "calls": n(lambda d: d.get("ord") is not None and "backlog" not in d["ord_k"]), "backlog": n(lambda d: d.get("ord") is not None and "backlog" in d["ord_k"]), "ahead": n(lambda d: d.get("adv") is not None)}
    doc = {"engine": "justhodl-fallen-giants", "version": VERSION, "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "as_of": last, "week": wk, "cols": B.COLS,
           "rows": [B.row(idx_row)] + [B.row(d) for d in rows], "why": why, "events": events, "near": [[d["t"], k, round(v, 1)] for d in rows for k, v in B.near(d)], "counts": counts,
           "tail": tail(rec, rows, docs), "part_orders": B.PART_ORDERS,
           "check": {"second_source": len(close2), "agree": sum(1 for _, x in close2 if x <= .005), "off": [t for t, x in close2 if x > .005][:20]}, "missing": sorted(set(bad))[:30], "sources": SOURCES,
           "asked": {"whole": len(whole), "calls": read, "calls_missed": missed, "filers": len(stale), "estimates": est[0], "estimates_missed": est[1]}}
    doc["seconds"] = round(time.time() - t0, 1)
    if dry:
        return doc, docs

    def put(key, body, private=False, zip_=False):
        b_ = json.dumps(body, separators=(",", ":"), allow_nan=False).encode()
        s3.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(b_, 6) if zip_ else b_, ContentType="application/json", CacheControl="no-store" if private else "public, max-age=300", **({"ContentEncoding": "gzip"} if zip_ and not private else {}))
    put(BANK + "px.json.gz", px, True, True)
    put(BANK + "orders.json.gz", od, True, True)
    with ThreadPoolExecutor(16) as ex:
        list(ex.map(lambda x: put(NAME % x[0], x[1], False, True), docs.items()))
    put(OUT, doc)
    return doc, docs


def tail(rec, rows, docs):
    """the weeks after the long count's last one, counted over today's members, so the history reaches the last finished week"""
    b = (rec or {}).get("breadth") or {}
    if not b.get("w"):
        return None
    ends = [d for d in docs["_SPX"]["w"][0] if d > b["w"][-1]][:12]
    out = []
    for e in ends:
        got = {"n": 0, "d20": 0, "d30": 0, "d50": 0, "ma": 0, "b": 0}
        for d in rows:
            w, c = docs[d["t"]]["w"]
            k = C.bisect_right(w, e)
            if k < 2:
                continue
            x = c[k - 1] / max(c[:k]) - 1
            got["n"] += 1
            for v in (20, 30, 50):
                got["d%d" % v] += x <= -v / 100
            if k >= C.LONG_N:
                got["ma"] += 1
                got["b"] += c[k - 1] < sum(c[k - C.LONG_N:k]) / C.LONG_N
        out.append([e] + [round(100 * got[k] / got["n"], 1) for k in ("d20", "d30", "d50")] + [round(100 * got["b"] / got["ma"], 1) if got["ma"] else None])
    return out


def lambda_handler(event=None, context=None):
    import boto3
    from botocore.config import Config
    doc, _ = run(boto3.client("s3", config=Config(max_pool_connections=40, retries={"max_attempts": 5})), bool((event or {}).get("dry")))
    return {"statusCode": 200, "body": json.dumps({"ok": True, **{k: doc[k] for k in ("as_of", "week", "counts", "check", "missing", "asked", "seconds")}})}
