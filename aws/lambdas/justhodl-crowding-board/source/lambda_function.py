"""justhodl-crowding-board - the stocks hedge funds own most at once, and which of them are most at risk of a rush for the exit.

Khalid, 2026-12-17 05:06 UTC: "I like these build all of them" (item 6 of the list he answered: hedge fund crowding,
the stocks most owned by funds at once from 13F overlap, plus short interest and borrow cost, ranked by forced-exit risk).

Data already in the system, nothing paid:
  * the SEC's Form 13F data sets banked by justhodl-sec-datasets (sec-datasets/raw/form13f/) and the EDGAR harvest
    (sec-datasets/harvest13f/); older quarters the bank does not hold are read straight from sec.gov's own data-set
    files (free, back to 2013, when the SEC began publishing them)
  * the 13F manager table (data/institutions.json's managers.json) to find the followed funds' CIKs
  * CUSIP to ticker: FMP's profile file in the warehouse, the 13F book's OpenFIGI master and the names filers write
  * the factor book (market value, price, short interest, days to cover, dollar volume), the daily bars bank, the borrow
    bank (fees; published only for the rows the boards show), the S&P 500 market map and the leaders list
  * FMP month-end prices (key already in the system) for the crowded basket's record before the bars bank starts

Writes:
  data/crowding-board.json              the page: boards, the crowded basket, the quarterly crowding record
  data/crowding-board/history.json      monthly basket record, sector weights by quarter, each board stock's quarters
  data/crowding-board/funds.json        the followed funds: style, book, largest holdings, what they bought and sold
  data/crowding-board/hf-book.json      the average followed fund's stock weights by quarter (the factor model reads it)
  crowding-bank/v1/hf/<quarter>.json.gz private: the followed funds' filings per quarter, with CUSIPs (never published)
  crowding-bank/v1/px/<T>.json.gz       private: month-end closes
Starts nothing, logs no signal, asks no AI.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import gzip
import hashlib
import json
import math
import os
import re
import time
import urllib.parse
import urllib.request
import zipfile

import boto3
from botocore.config import Config

import borrow_read
import cb_build as B
import cb_funds as F
import cb_sec as S
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-crowding-board"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/crowding-board.json"
HISTORY = "data/crowding-board/history.json"
FUNDS_DOC = "data/crowding-board/funds.json"
HF_BOOK = "data/crowding-board/hf-book.json"
BANK = "crowding-bank/v1/"
STATE = BANK + "_state.json"
HF_DIR = BANK + "hf/"
PX_DIR = BANK + "px/"
SEC_MANIFEST = "sec-datasets/_manifest.json"
HARVEST_PREFIX = "sec-datasets/harvest13f/"
MANAGERS = "data/institutions/managers.json"
MASTER_KEY = "data/13f-security-master.json"
NAMES_KEY = "data/warm/institutions/_state/names.json.gz"
BOOK = "data/warm/factor-book/matrix/"
BOOK_COLS = ("mcap", "close", "short_pct_float", "days_to_cover", "dollar_vol_20d")
EOD = "data/warm/polygon-full/eod/%s.json.gz"
MARKET_MAP = "data/market-map.json"
STOCK_ORDER = "data/stock-order.json"
SEC_PAGE = "https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets"
FMP = "https://financialmodelingprep.com/stable/historical-price-eod/full?symbol=%s&from=%s&apikey=%s"
US = ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA", "NYSEARCA", "NYSE ARCA", "NYSE AMERICAN")
ET = ZoneInfo("America/New_York")
WORK = "/tmp/crowding"
WORKERS = 32
LONG_SHOWN, SHORT_SHOWN = 300, 200
FIRST_QUARTER = "2013-03-31"
PX_FROM = "2013-01-01"
PX_REFRESH_DAYS = 25


def log(msg):
    print("[%s] %s" % (ENGINE, msg), flush=True)


_S3 = None


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(max_pool_connections=WORKERS + 8, retries={"max_attempts": 4, "mode": "adaptive"}))
    return _S3


def get_json(key):
    try:
        raw = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    try:
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(key, doc, gz=False, max_age=1800):
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    s3().put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def rnd(x, p=2):
    if x is None or isinstance(x, bool) or not isinstance(x, (int, float)) or not math.isfinite(x):
        return None
    return round(x, p)


def dot(t):
    """One spelling for a ticker: a class after a dot (BRK.B)."""
    t = str(t or "").strip().upper()
    if "-" in t and t.count("-") == 1:
        a, b = t.split("-")
        if a.isalpha() and b.isalpha() and len(b) <= 2:
            return a + "." + b
    return t


def http_get(url, timeout=60, ua=None):
    req = urllib.request.Request(url, headers={"User-Agent": ua or "Mozilla/5.0 (JustHodl research; crowding board)", "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def sec_ua():
    from edgar import USER_AGENT
    return USER_AGENT


# ------------------------------------------------------------------------------------------------- 13F windows
def window_end(name):
    m = re.search(r"-(\d{2})([a-z]{3})(\d{4})_form13f", name)
    if m and m.group(2).upper() in S.MONTHS:
        return "%s-%02d-%s" % (m.group(3), S.MONTHS[m.group(2).upper()], m.group(1))
    m = re.match(r"(\d{4})q([1-4])_form13f", name)
    if m:
        q = int(m.group(2))
        return "%s-%02d-%02d" % (m.group(1), q * 3, 31 if q in (1, 4) else 30)
    m = re.match(r"harvest-(\d{4}-\d{2}-\d{2})", name)
    return ("9999-" + m.group(1)) if m else None


def bank_windows():
    out = []
    man = get_json(SEC_MANIFEST) or {}
    for name, rec in (((man.get("sets") or {}).get("form13f") or {}).get("files") or {}).items():
        end = window_end(name)
        if "#" in name or not rec.get("key") or not end:
            continue
        out.append({"name": name, "key": rec["key"], "end": end, "mark": str(rec.get("sha256") or rec.get("bytes") or "")})
    try:
        resp = s3().list_objects_v2(Bucket=BUCKET, Prefix=HARVEST_PREFIX)
        for o in resp.get("Contents", []):
            name = o["Key"][len(HARVEST_PREFIX):]
            end = window_end(name)
            if end and name.endswith(".zip"):
                out.append({"name": name, "key": o["Key"], "end": end, "mark": o["ETag"].strip('"')})
    except Exception:  # noqa: BLE001
        pass
    return out


def sec_site_windows(have):
    """Files on sec.gov that the bank does not hold: quarterly from 2013 Q2, then the dated windows from 2024."""
    try:
        page = http_get(SEC_PAGE, ua=sec_ua()).decode("utf-8", "replace")
    except Exception as exc:  # noqa: BLE001
        log("sec.gov page not read: %s" % type(exc).__name__)
        return []
    out = []
    for href in re.findall(r'href="([^"]+_form13f\.zip)"', page, flags=re.I):
        url = urllib.parse.urljoin(SEC_PAGE, href)
        if urllib.parse.urlparse(url).hostname not in ("www.sec.gov", "sec.gov"):
            continue
        name = url.rsplit("/", 1)[-1]
        end = window_end(name.lower())
        # 2013 Q2 to 2023 Q4 come as 2024q1_form13f.zip; from 2024 the SEC names a file by the dates it covers
        # (01mar2024-31may2024_form13f.zip)
        if not end or name in have or name.lower() in have or not re.match(
                r"(\d{4}q[1-4]|\d{2}[a-z]{3}\d{4}-\d{2}[a-z]{3}\d{4})_form13f\.zip$", name.lower()):
            continue
        out.append({"name": name, "url": url, "end": end, "mark": "sec.gov"})
    return out


def fetch_window(w):
    os.makedirs(WORK, exist_ok=True)
    path = os.path.join(WORK, re.sub(r"[^A-Za-z0-9._-]", "_", w["name"]))
    if w.get("key"):
        s3().download_file(BUCKET, w["key"], path)
    else:
        req = urllib.request.Request(w["url"], headers={"User-Agent": sec_ua(), "Accept": "*/*"})
        with urllib.request.urlopen(req, timeout=300) as r, open(path, "wb") as fh:
            while True:
                chunk = r.read(1 << 20)
                if not chunk:
                    break
                fh.write(chunk)
    return path


def read_into_bank(w, ciks, banks):
    path = fetch_window(w)
    try:
        with zipfile.ZipFile(path) as zf:
            filings = S.read_window(zf, ciks)
    finally:
        try:
            os.remove(path)
        except OSError:
            pass
    by_period = {}
    for acc, f in filings.items():
        by_period.setdefault(f["period"], {})[acc] = f
    added = 0
    for period, fs in by_period.items():
        if period < FIRST_QUARTER:
            continue
        if period not in banks:
            banks[period] = (get_json(HF_DIR + period + ".json.gz") or {}).get("filings") or {}
        added += S.merge(banks[period], fs)
    return {"filings": len(filings), "added": added, "periods": sorted(by_period)}


# ------------------------------------------------------------------------------------------------- reference
def reference():
    """(cusip -> ticker, ticker -> meta, issuer name -> ticker)."""
    import fmp_bank
    rows = fmp_bank.snapshot("profile") or []
    by_cusip, rank, meta = {}, {}, {}
    for p in rows:
        sym = dot(p.get("symbol"))
        if not sym:
            continue
        is_us = str(p.get("exchange") or "").upper() in US
        if is_us or sym not in meta:
            meta[sym] = {"name": str(p.get("companyName") or "")[:70], "sector": p.get("sector") or None, "industry": p.get("industry") or None,
                         "etf": p.get("isEtf") in (True, "true", "True") or p.get("isFund") in (True, "true", "True"), "us": is_us}
        c = str(p.get("cusip") or "").upper()
        if len(c) == 9:
            score = (2 if is_us else 0) + (1 if p.get("isActivelyTrading") in (True, "true", "True") else 0)
            if score > rank.get(c, -1):
                by_cusip[c], rank[c] = sym, score
    for c, row in ((get_json(MASTER_KEY) or {}).get("by_cusip") or {}).items():
        t = dot((row or {}).get("ticker"))
        c = str(c).upper()
        if len(c) == 9 and t and (row or {}).get("status") == "resolved" and (c not in by_cusip or not (meta.get(by_cusip[c]) or {}).get("us")):
            by_cusip[c] = t
    names = {str(k).upper().strip(): dot(v) for k, v in ((get_json(NAMES_KEY) or {}).get("names") or {}).items() if v}
    return by_cusip, meta, names


def books_of(period_filings, funds, by_cusip, names):
    """One quarter's standing books by ticker -> ({cik: {style, name, positions}}, unmapped value share)."""
    style = {f["cik"]: f for f in funds}
    stand = S.standing(period_filings)
    books, total, unmapped = {}, 0.0, 0.0
    for cik, b in stand.items():
        f = style.get(cik)
        if not f:
            continue
        pos = {}
        book_val = sum(v for _s, v, _i in b["lines"].values())
        for cusip, (sh, val, issuer) in b["lines"].items():
            t = by_cusip.get(cusip) or names.get(str(issuer).upper().strip())
            share = val / book_val if book_val else 0.0
            total += share
            if not t:
                unmapped += share
                continue
            e = pos.get(t)
            pos[t] = [e[0] + sh, e[1] + val] if e else [sh, val]
        books[cik] = {"style": f["style"], "name": b.get("name") or f.get("name"), "filed": b.get("filed"), "positions": pos}
    return books, (100.0 * unmapped / total if total else None)


# ------------------------------------------------------------------------------------------------- market now
def load_book():
    idx = get_json(BOOK + "index.json.gz") or {}
    syms = idx.get("symbols") or []
    cols = {}

    def one(c):
        v = get_json(BOOK + "cols/%s.json.gz" % c)
        return c, v if isinstance(v, list) and len(v) == len(syms) else None

    with ThreadPoolExecutor(max_workers=len(BOOK_COLS)) as pool:
        for c, v in pool.map(one, BOOK_COLS):
            if v is not None:
                cols[c] = v
    scale = 1.0
    if "AAPL" in syms and cols.get("mcap"):
        a = cols["mcap"][syms.index("AAPL")]
        if isinstance(a, (int, float)) and 0 < a < 1e8:
            scale = 1e6
    out = {}
    for k, t in enumerate(syms):
        row = {}
        for c in BOOK_COLS:
            v = (cols.get(c) or [None] * len(syms))[k]
            row[c] = v if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) else None
        if row["mcap"] is not None:
            row["mcap"] *= scale
        out[dot(t)] = row
    return out, idx.get("as_of")


def bar_day(t):
    if isinstance(t, (int, float)):
        return datetime.fromtimestamp(t / 1000.0, ET).date().isoformat()
    s = str(t)
    return s[:10] if len(s) >= 10 else None


def eod_closes(t):
    doc = get_json(EOD % t) or get_json(EOD % t.replace(".", "-"))
    if not isinstance(doc, dict):
        return None
    f = doc.get("fields") or ["t", "o", "h", "l", "c", "v", "vw", "n"]
    it, ic = f.index("t"), f.index("c")
    d = {}
    for r in doc.get("rows") or []:
        try:
            day, c = bar_day(r[it]), float(r[ic])
        except Exception:  # noqa: BLE001
            continue
        if day and c > 0:
            d[day] = c
    return sorted(d.items())


def recent_stats(rows):
    if not rows or len(rows) < 70:
        return {}
    c = [x[1] for x in rows]
    rets = [math.log(c[i] / c[i - 1]) for i in range(len(c) - 63, len(c))]
    mu = sum(rets) / len(rets)
    vol = math.sqrt(sum((r - mu) ** 2 for r in rets) / (len(rets) - 1)) * math.sqrt(252) * 100.0
    return {"vol": vol, "ret1m": 100.0 * (c[-1] / c[-22] - 1.0), "ret3m": 100.0 * (c[-1] / c[-64] - 1.0), "last": rows[-1][0]}


# ------------------------------------------------------------------------------------------------- month-end prices
def month_ends(rows):
    out = {}
    for d, c in rows:
        out[d[:7]] = c                       # rows sorted: the last close of each month wins
    return out


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def monthly_closes(tickers, today, key):
    """{ticker: {'YYYY-MM': close}}: FMP month-ends (split-adjusted) since 2013, kept in the bank and refreshed monthly;
    the bars bank when FMP has nothing."""
    out, stats = {}, {"fmp": 0, "cached": 0, "bars": 0, "none": 0}

    def one(t):
        cached = get_json(PX_DIR + t + ".json.gz")
        if cached and cached.get("m") and cached.get("fetched", "") >= (today - timedelta(days=PX_REFRESH_DAYS)).isoformat():
            return t, cached["m"], "cached"
        m = None
        if key:
            for sym in dict.fromkeys([t.replace(".", "-"), t]):
                try:
                    data = json.loads(http_get(FMP % (urllib.parse.quote(sym), PX_FROM, key), timeout=40))
                except Exception:  # noqa: BLE001
                    continue
                rows = data if isinstance(data, list) else (data or {}).get("historical") or []
                pts = sorted((str(r.get("date"))[:10], float(r.get("adjClose") or r.get("close") or 0)) for r in rows if r.get("date"))
                pts = [(d, c) for d, c in pts if c > 0]
                if len(pts) > 20:
                    m = month_ends(pts)
                    break
        src = "fmp"
        if not m:
            rows = eod_closes(t)
            m = month_ends(rows) if rows else None
            src = "bars" if m else "none"
        if m:
            try:
                put_json(PX_DIR + t + ".json.gz", {"m": m, "src": src, "fetched": today.isoformat()}, gz=True)
            except Exception:  # noqa: BLE001
                pass
        elif cached and cached.get("m"):
            return t, cached["m"], "cached"
        return t, m, src

    with ThreadPoolExecutor(max_workers=8) as pool:
        for t, m, src in pool.map(one, sorted(tickers)):
            stats[src] = stats.get(src, 0) + 1
            if m:
                out[t] = m
    return out, stats


# ------------------------------------------------------------------------------------------------- handler
def lambda_handler(event, context):
    t0 = time.time()
    event = event or {}
    budget = float(event.get("budget_s") or 600)
    max_windows = int(event.get("max_windows") or 40)
    use_site = event.get("sec_site", True)
    now = datetime.now(timezone.utc)
    today = now.date()
    state = get_json(STATE) or {}
    done = state.get("windows") or {}

    # 1. the funds
    mdoc = get_json(MANAGERS) or {}
    cols = mdoc.get("columns") or []
    rows = mdoc.get("rows") or mdoc.get("managers") or []
    mgrs = []
    for r in rows:
        if isinstance(r, list) and cols:
            d = dict(zip(cols, r))
        elif isinstance(r, dict):
            d = r
        else:
            continue
        if d.get("cik") is not None:
            mgrs.append((int(d["cik"]), d.get("name"), d.get("value") or 0))
    funds, missing = F.resolve(mgrs)
    ciks = sorted(f["cik"] for f in funds)
    cik_mark = hashlib.sha1(json.dumps(ciks).encode()).hexdigest()[:12]
    log("funds %d resolved, %d not found; managers %d" % (len(funds), len(missing), len(mgrs)))

    # 2. new windows into the bank
    windows = bank_windows()
    have = {w["name"] for w in windows}
    if use_site:
        windows += sec_site_windows(have)
    pending = [w for w in windows if (done.get(w["name"]) or {}).get("mark") != w["mark"] or (done.get(w["name"]) or {}).get("ciks") != cik_mark]
    pending.sort(key=lambda w: w["end"], reverse=True)
    banks, read_log = {}, []
    for w in pending[:max_windows]:
        if time.time() - t0 > budget:
            break
        t1 = time.time()
        try:
            res = read_into_bank(w, ciks, banks)
            done[w["name"]] = {"mark": w["mark"], "ciks": cik_mark, "at": now.isoformat()[:19], **res}
            read_log.append({"window": w["name"], "seconds": round(time.time() - t1, 1), **res})
            log("window %s: %s in %.0fs" % (w["name"], res, time.time() - t1))
        except Exception as exc:  # noqa: BLE001
            read_log.append({"window": w["name"], "error": "%s: %s" % (type(exc).__name__, str(exc)[:200])})
            log("window %s failed: %s" % (w["name"], exc))
    for period, fs in banks.items():
        put_json(HF_DIR + period + ".json.gz", {"period": period, "filings": fs}, gz=True)
    remaining = len([w for w in windows if (done.get(w["name"]) or {}).get("mark") != w["mark"] or (done.get(w["name"]) or {}).get("ciks") != cik_mark])
    state.update(windows=done, version=VERSION, ciks=cik_mark, last_read=read_log, windows_left=remaining)
    put_json(STATE, state)
    if event.get("read_only") or (remaining and event.get("build_when_complete")):
        return {"ok": True, "read": read_log, "windows_left": remaining, "seconds": round(time.time() - t0, 1)}

    # 3. every quarter's books
    periods = sorted(o["Key"][len(HF_DIR):-8] for o in _list(HF_DIR) if o["Key"].endswith(".json.gz"))
    by_cusip, meta, names = reference()
    log("reference: %d CUSIPs, %d tickers, %d names" % (len(by_cusip), len(meta), len(names)))

    def is_stock(t):
        m = meta.get(t)
        return not (m and m.get("etf"))

    quarters, series, sectors, baskets = {}, [], [], []
    hf_book = []
    for p in periods:
        fs = banks.get(p) or (get_json(HF_DIR + p + ".json.gz") or {}).get("filings") or {}
        books, unmapped = books_of(fs, funds, by_cusip, names)
        if not books:
            continue
        stats, summ = B.quarter_stats(books, is_stock, F.TOP10_STYLES)
        quarters[p] = {"books": books, "stats": stats}
        summ.update(period=p, unmapped_pct=rnd(unmapped))
        series.append(summ)
        sw = B.sector_weights(stats, lambda t: (meta.get(t) or {}).get("sector"))
        sectors.append({"period": p, "weights": sw})
        top = sorted(((t, s["w"]) for t, s in stats.items()), key=lambda x: -x[1])[:1500]
        hf_book.append({"period": p, "weights": {t: round(w, 6) for t, w in top if w > 0}})
    if not series:
        return {"ok": False, "why": "no quarters banked yet", "windows_left": remaining}
    need = max(int(0.7 * max(x["funds"] for x in series)), 3)          # most of the followed funds have filed
    complete = [s["period"] for s in series if s["funds"] >= need]
    P = complete[-1] if complete else series[-1]["period"]
    P0 = S.quarter_before(P)
    newest = series[-1]["period"]
    for s in series:
        s["complete"] = s["period"] in complete
    B.quarter_change(series, "overlap")
    B.quarter_change(series, "top20_share")
    stats, prev = quarters[P]["stats"], (quarters.get(P0) or {}).get("stats") or {}

    # 4. the market today
    market_book, book_as_of = load_book()
    cand = sorted(t for t, s in stats.items() if s["n"] >= 2) + [t for t, m in market_book.items() if (m.get("short_pct_float") or 0) > 0]
    cand = sorted(set(cand))
    recent = {}

    def one(t):
        return t, recent_stats(eod_closes(t))

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for t, r in pool.map(one, cand):
            recent[t] = r
    try:
        borrow = borrow_read.load(s3())
    except Exception as exc:  # noqa: BLE001
        borrow = {"ok": False, "why": str(exc)[:120], "rows": {}}
    market = {}
    for t in cand:
        m = market_book.get(t) or {}
        r = recent.get(t) or {}
        b = borrow_read.look(borrow, t) if borrow.get("ok") else None
        close = m.get("close")
        adv_sh = (m["dollar_vol_20d"] / close) if m.get("dollar_vol_20d") and close else None
        market[t] = {"mcap": m.get("mcap"), "close": close, "adv_sh": adv_sh, "short_pct": m.get("short_pct_float"), "dtc": m.get("days_to_cover"),
                     "ret1m": r.get("ret1m"), "ret3m": r.get("ret3m"), "vol": r.get("vol"), "fee": (b or {}).get("fee")}
    longs = B.long_board(stats, prev, market)
    shorts = B.short_board(market, stats)

    # 5. lists, borrow excerpt, S&P 500
    mm = get_json(MARKET_MAP) or {}
    sp = {dot(x.get("t")) for x in mm.get("tiles") or [] if x.get("t")}
    so = get_json(STOCK_ORDER) or {}
    leaders = [dot(t) for t in so.get("leaders") or []]
    lead_rank = {t: i for i, t in enumerate(leaders)}
    shown_long, shown_short = longs[:LONG_SHOWN], shorts[:SHORT_SHOWN]
    shown = list(dict.fromkeys([r["t"] for r in shown_long] + [r["t"] for r in shown_short]))
    fees = {}
    if borrow.get("ok"):
        try:
            fees = borrow_read.excerpt(borrow, shown)
        except ValueError:
            fees = {}

    def card(r, kind):
        t = r["t"]
        mt = meta.get(t) or {}
        b = fees.get(t) or {}
        out = {"t": t, "n_": mt.get("name"), "s": mt.get("sector"), "sp": t in sp, "ld": lead_rank.get(t), "score": r["score"], "level": r["level"],
               "parts": r["parts"], "mcap_bn": rnd((r.get("mcap") or 0) / 1e9, 1), "ret1m": rnd(r.get("ret1m"), 1), "ret3m": rnd(r.get("ret3m"), 1),
               "vol": rnd(r.get("vol"), 1), "short_pct": rnd(r.get("short_pct"), 2), "dtc": rnd(r.get("dtc"), 1),
               "fee": rnd(b.get("fee"), 2), "borrow_level": borrow_read.level(b.get("fee")) if b else None, "n": r.get("n"), "t10": r.get("t10")}
        if kind == "long":
            out.update(nf=r["nf"], w=rnd(100.0 * r["w"], 3), owned=rnd(r["owned"], 2), exit_days=rnd(r["exit_days"], 1),
                       dn=r["dn"], dt10=r["dt10"], dsh=rnd(r["dsh"], 1))
        return out

    long_rows = [card(r, "long") for r in shown_long]
    short_rows = [card(r, "short") for r in shown_short]
    sp_long = [r for r in longs if r["t"] in sp]
    sp_w = sum(s["w"] for t, s in stats.items() if t in sp)
    all_w = sum(s["w"] for s in stats.values()) or 1.0
    sp_block = {"name": "S&P 500", "hf_weight_in_members_pct": rnd(100.0 * sp_w / all_w, 1), "members_on_board": len(sp_long),
                "members_high_or_above": sum(1 for r in sp_long if (r["score"] or 0) >= 65),
                "avg_score_members": rnd(sum(r["score"] or 0 for r in sp_long) / len(sp_long), 1) if sp_long else None,
                "most_at_risk": [r["t"] for r in sp_long[:10]]}

    # 6. the crowded basket since 2013
    ordered = [s["period"] for s in series if s["complete"]]
    bask = []
    for p in ordered:
        st = quarters[p]["stats"]
        bask.append((p, B.basket(st, ok=lambda t: is_stock(t) and (meta.get(t) or {}).get("us", True))))
    need_px = sorted({t for _p, names_ in bask for t in names_} | {"SPY"})
    try:
        key = fmp_key()
    except Exception:  # noqa: BLE001
        key = None
    closes, px_stats = monthly_closes(need_px, today, key)
    spy = closes.get("SPY") or {}
    last_month = (today.replace(day=1) - timedelta(days=1)).isoformat()[:7]
    months = B.basket_months(bask, closes, spy, last_month)
    g_b, g_s = B.growth(months, "basket"), B.growth(months, "bench")
    monthly = [{"m": r["m"], "basket": rnd(100.0 * r["basket"]), "bench": rnd(100.0 * r["bench"]), "n": r["n"], "q": r["period"],
                "g": a[0], "dd": a[1], "gb": b[0], "ddb": b[1]} for r, a, b in zip(months, g_b, g_s)]
    years = B.yearly(months)
    roll = B.rolling12(months)
    current_basket = []
    for t in (bask[-1][1] if bask else []):
        s = stats.get(t) or {}
        mt = meta.get(t) or {}
        lr = next((r for r in long_rows if r["t"] == t), None)
        current_basket.append({"t": t, "n_": mt.get("name"), "s": mt.get("sector"), "sp": t in sp, "t10": s.get("t10"), "nf": s.get("nf"), "n": s.get("n"),
                               "score": (lr or {}).get("score"), "ret1m": (lr or {}).get("ret1m")})

    # 7. per-stock quarters for the board rows, funds
    qhist = {}
    for t in list(dict.fromkeys([r["t"] for r in long_rows] + [r["t"] for r in current_basket])):
        qhist[t] = [[p, (quarters[p]["stats"].get(t) or {}).get("n", 0), (quarters[p]["stats"].get(t) or {}).get("t10", 0),
                     rnd(100.0 * (quarters[p]["stats"].get(t) or {}).get("w", 0.0), 3)] for p in ordered]
    fund_rows = []
    pb, ppb = quarters[P]["books"], (quarters.get(P0) or {}).get("books") or {}
    for f in funds:
        b = pb.get(f["cik"])
        if not b:
            fund_rows.append({"cik": f["cik"], "name": f.get("name"), "style": f["style"], "filed": None, "value": f.get("value"), "positions": 0, "top": []})
            continue
        wts = B.fund_weights(b["positions"])
        before = B.fund_weights((ppb.get(f["cik"]) or {}).get("positions") or {})
        top = sorted(wts.items(), key=lambda x: -x[1])[:10]
        moves = sorted(((t, wts.get(t, 0) - before.get(t, 0)) for t in set(wts) | set(before)), key=lambda x: -abs(x[1]))[:6] if before else []
        fund_rows.append({"cik": f["cik"], "name": b.get("name") or f.get("name"), "style": f["style"], "filed": b.get("filed"), "value": f.get("value"),
                          "positions": len(b["positions"]), "top": [[t, rnd(100.0 * w, 2)] for t, w in top],
                          "moves": [[t, rnd(100.0 * d, 2)] for t, d in moves],
                          "turnover": rnd(50.0 * sum(abs(wts.get(t, 0) - before.get(t, 0)) for t in set(wts) | set(before)), 1) if before else None})
    fund_rows.sort(key=lambda r: -(r.get("value") or 0))
    filed_newest = sum(1 for f in funds if f["cik"] in (quarters.get(newest) or {}).get("books", {})) if newest != P else None

    # 8. write
    latest = series[-1] if series[-1]["period"] == P else next(s for s in series if s["period"] == P)
    last12 = roll[-1] if roll else None
    summary = {"period": P, "prior": P0, "funds_followed": len(funds), "funds_reported": latest["funds"], "pickers": latest["pickers"],
               "overlap_pct": latest["overlap"], "overlap_yoy": latest.get("overlap_yoy"), "top20_share_pct": latest["top20_share"],
               "top20_share_yoy": latest.get("top20_share_yoy"), "longs_high_or_above": sum(1 for r in longs if (r["score"] or 0) >= 65),
               "shorts_high_or_above": sum(1 for r in shorts if (r["score"] or 0) >= 65), "most_crowded": [r["t"] for r in current_basket[:5]],
               "most_at_risk_long": [r["t"] for r in long_rows[:5]], "most_at_risk_short": [r["t"] for r in short_rows[:5]],
               "basket_12m": last12, "next_quarter": newest if newest != P else None, "next_quarter_filed": filed_newest,
               "basket_since": monthly[0]["m"] if monthly else None}
    sources = [
        {"name": "SEC Form 13F data sets", "url": SEC_PAGE, "note": "Quarterly holdings reports as filed; long shares only."},
        {"name": "Factor book (FMP, FINRA short interest)", "url": "/factor-model.html", "note": "Market value, price, short interest, days to cover, volume."},
        {"name": "Borrow bank", "url": "/borrow-cost.html", "note": "Shown only for the stocks on these boards."},
        {"name": "Financial Modeling Prep month-end prices", "url": "https://financialmodelingprep.com/", "note": "Split-adjusted closes for the basket record."},
    ]
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat()[:19] + "Z", "summary": summary, "sp500": sp_block,
           "longs": long_rows, "shorts": short_rows, "basket": current_basket, "quarters": series,
           "years": years, "rolling12": roll[-60:], "rules": {
               "long_parts": B.LONG_PARTS, "short_parts": B.SHORT_PARTS, "levels": B.LEVELS, "participation": B.PARTICIPATION,
               "long_min_cap": B.LONG_MIN_CAP, "long_min_holders": B.LONG_MIN_HOLDERS, "short_min_cap": B.SHORT_MIN_CAP, "basket_n": B.BASKET_N,
               "basket_lag_months": B.LAG_MONTHS, "top10_styles": list(F.TOP10_STYLES)},
           "notes": [
               "13F reports are filed up to 45 days after a quarter ends and show long US-listed positions only: no shorts, no other assets.",
               "Shares owned are compared with today's shares outstanding; a stock above 60% is left blank (a split or another share class since the report).",
               "Days to exit = the followed funds' shares over a fifth of the average daily share volume of the last 20 sessions.",
               "The crowded basket holds the 20 stocks most often in stock pickers' top ten, equal weight, from two month-ends after each quarter. "
               "Price returns, no dividends. Stocks no longer listed drop out of a month they have no price for.",
               "Borrow fees are shown only for the stocks on these boards."],
           "sources": sources, "borrow": borrow_read.source(borrow, len(fees)),
           "factor_book_as_of": book_as_of, "documents": {"history": HISTORY, "funds": FUNDS_DOC, "hf_book": HF_BOOK}}
    sizes = {DOCUMENT: put_json(DOCUMENT, doc)}
    hist = {"engine": ENGINE, "version": VERSION, "generated_at": doc["generated_at"], "monthly": monthly, "sectors": sectors, "stocks": qhist,
            "basket_quarters": [[p, names_] for p, names_ in bask], "price_sources": px_stats}
    sizes[HISTORY] = put_json(HISTORY, hist)
    sizes[FUNDS_DOC] = put_json(FUNDS_DOC, {"engine": ENGINE, "version": VERSION, "generated_at": doc["generated_at"], "period": P,
                                            "funds": fund_rows, "not_found": missing, "styles": {k: k for k in ("fundamental", "activist", "multi", "quant", "macro")}})
    sizes[HF_BOOK] = put_json(HF_BOOK, {"engine": ENGINE, "version": VERSION, "generated_at": doc["generated_at"],
                                        "note": "The average followed hedge fund's weight in each stock (each fund counts the same), by quarter.",
                                        "quarters": [q for q in hf_book if q["period"] in complete]})
    state.update(built_at=now.isoformat()[:19], period=P, quarters=len(series), sizes=sizes, px=px_stats, seconds=round(time.time() - t0, 1))
    put_json(STATE, state)
    log("built %s in %.0fs sizes %s" % (P, time.time() - t0, sizes))
    return {"ok": True, "period": P, "quarters": len(series), "windows_left": remaining, "sizes": sizes, "seconds": round(time.time() - t0, 1)}


def _list(prefix):
    out, token = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix}
        if token:
            kw["ContinuationToken"] = token
        resp = s3().list_objects_v2(**kw)
        out += resp.get("Contents", [])
        if not resp.get("IsTruncated"):
            return out
        token = resp.get("NextContinuationToken")
