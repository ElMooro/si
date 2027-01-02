"""justhodl-sell-rules -- when to sell, beside every buy pick.

Khalid, 2026-12-17 (main chat): "And also we should add stratgies about when to sell not only when to buy".

A sell rule here is a signal on a pick (take profit, cut, rotate out), not an order. Every day after the close this engine:
  1. keeps daily dividend-adjusted closes since 1990 for every S&P 500 member of the last 30 years (members that were
     later removed included, so the test is not run only on the survivors), the stock, bond, commodity, currency and
     coin funds and markets listed in sr_universe, and the symbols the buy-side pages pick. It reads the risk engine's
     private bank first and fetches only what that bank does not hold (own private bank: sell-rules-bank/v1/);
  2. once a week (or on {"full": true}) tests nineteen sell rules on every buy since 1996: each buy is judged over the
     next twelve months; a rule that fires sells at the next close and the money earns Treasury bills for the rest of
     the twelve months; the alternative is holding all twelve months. Two sets of buys: the picks of the time (top
     tenth of S&P 500 members by 12-1 month momentum; for the other assets, a 12-month return above cash) and every
     buy (each quarter for stocks, each month for the rest). Writes data/sell-rules.json;
  3. every day works out which rules fire now on every symbol and writes data/sell-signals.json: Sell, Watch or Hold,
     why, and the levels to watch (stops, trailing stop, 200-day and 10-month averages, profit target).

Sources: Financial Modeling Prep (dividend-adjusted daily closes, S&P 500 membership changes, names), FRED (3-month
Treasury bill rate DTB3, 10-year Treasury yield DGS10). Descriptive: logs no signal, starts nothing. A run that runs
short of time keeps what it fetched and finishes on the next run.
"""
from __future__ import annotations
try:  # graded on the engines' own words, also while Copp keeps their buys closed (aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

from array import array
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import csv
import gzip
import io
import json
import re
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import market_symbols as MS
import sr_rules as R
import sr_universe as U
import steady_line as SL
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-sell-rules"
VERSION = "1.2.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/sell-rules.json"
SIG = "data/sell-signals.json"
STATE = "data/sell-rules/_state.json"
BANK = "sell-rules-bank/v1/"
PICKER_ID = "asset-picker-bank/id/"
RISK_BANK = "risk-engine-bank/v1/"
CHANGES = BANK + "_sp500_changes.json.gz"
MARKET_MAP = "data/market-map.json"
ETF_FUNDS = "data/etf-universe/funds.json"
UA = "JustHodl-SellRules/1.0"
FMP = "https://financialmodelingprep.com/stable/"
WINDOWS = [("1990-01-01", "2001-12-31"), ("2002-01-01", "2013-12-31"), ("2014-01-01", None)]
FULL_EVERY_DAYS = 6
SOURCE = {"prices": "Financial Modeling Prep, dividend-adjusted daily closes",
          "membership": "Financial Modeling Prep, S&P 500 membership changes",
          "cash": "FRED DTB3 (3-month Treasury bill)", "bond": "FRED DGS10 (10-year Treasury yield)"}


# ------------------------------------------------------------------------------------------------- input and output
def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=48))


def http(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (400, 401, 403, 404):
                break
            time.sleep(2 * (k + 1))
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


def put_json(client, key, obj, gz=True, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def quoted(sym):
    return urllib.parse.quote(sym, safe="") + ".json.gz"


def fmp_sym(t):
    return str(t or "").strip().replace(".", "-").upper()


def fmp_rows(key, sym, since, to=None):
    """(date, adjusted close, volume) rows; the plain close for symbols without an adjusted series (indexes, forex)."""
    q = "symbol=%s&from=%s%s&apikey=%s" % (urllib.parse.quote(sym), since, ("&to=" + to) if to else "",
                                           urllib.parse.quote(key))
    out = []
    if not MS.plain_close(sym):
        try:
            data = json.loads(http(FMP + "historical-price-eod/dividend-adjusted?" + q))
            for x in data if isinstance(data, list) else []:
                if isinstance(x, dict):
                    out.append((x.get("date"), x.get("adjClose"), x.get("volume")))
        except Exception:  # noqa: BLE001
            out = []
    if not out:
        data = json.loads(http(FMP + "historical-price-eod/light?" + q))
        for x in data if isinstance(data, list) else []:
            if isinstance(x, dict):
                out.append((x.get("date"), x.get("price", x.get("close")), x.get("volume")))
    rows = {}
    for d, c, v in out:
        try:
            c = float(c)
        except (TypeError, ValueError):
            continue
        if isinstance(d, str) and c > 0 and math.isfinite(c):
            rows[d[:10]] = (d[:10], c, float(v) if isinstance(v, (int, float)) and math.isfinite(v) else 0.0)
    return sorted(rows.values())


def rebased(held, new, tol=0.002):
    """True when closes for days already banked moved (a split or a payout reworks an adjusted history)."""
    old = {r[0]: r[1] for r in held[-30:]}
    for r in new:
        if r[0] in old and old[r[0]] and abs(r[1] / old[r[0]] - 1) > tol:
            return True
    return False


def load_series(client, key, sym, today, deadline, fetch=True):
    """load_one, with a currency held against the dollar ("FX:JPY") read from its pair and turned over when needed."""
    if MS.is_fx_id(sym):
        pair, flip = MS.fx_source(sym)
        _, rows, note = load_one(client, key, pair, today, deadline, fetch)
        return sym, [(r[0], 1.0 / r[1], 0.0) for r in rows if r[1]] if flip else rows, note
    return load_one(client, key, sym, today, deadline, fetch)


def load_one(client, key, sym, today, deadline, fetch=True):
    """(sym, rows, note). Reads the risk engine's bank when it is current, else this engine's own bank, brought up to
    date from FMP. A symbol whose last close is over a month old (it stopped trading) is asked again only weekly."""
    own = get_json(client, BANK + quoted(sym))
    rows = [tuple(r) for r in (own or {}).get("rows") or []]
    rounded = bool(rows) and MS.plain_close(sym) and (own or {}).get("src") != "plain"     # banked to the cent before Dec 22
    if own and own.get("at") == today and (rows or own.get("missing")) and not rounded:
        return sym, rows, "kept"
    risk = get_json(client, RISK_BANK + quoted(sym))
    if risk and risk.get("rows") and (risk.get("src") == "plain" or not MS.plain_close(sym)) and (risk.get("at") or "") >= (date.fromisoformat(today) - timedelta(days=3)).isoformat():
        return sym, [tuple(r) for r in risk["rows"]], "risk bank"
    if not fetch or time.time() > deadline:
        return sym, rows, "kept" if rows else "time"
    wd = date.fromisoformat(today).weekday()
    if own and own.get("missing") and wd != 0:
        return sym, [], "not served (asked again on Mondays)"
    if rows and rows[-1][0] < (date.fromisoformat(today) - timedelta(days=35)).isoformat() and wd != 0 \
            and own.get("at", "") >= (date.fromisoformat(today) - timedelta(days=7)).isoformat():
        return sym, rows, "kept"

    def whole():
        out = []
        for a, b in WINDOWS:     # FMP answers at most 5,000 rows a call
            out += fmp_rows(key, sym, a, b)
        return sorted({r[0]: r for r in out}.values())
    note = "ok"
    if rows and MS.plain_close(sym) and (own or {}).get("src") != "plain":
        try:                     # banked before the plain close was used: rounded to the cent, read again once
            new = whole()
        except Exception:  # noqa: BLE001
            new = []
        if new:
            put_json(client, BANK + quoted(sym), {"sym": sym, "rows": [list(r) for r in new], "at": today, "src": "plain"})
            return sym, new, "history read again (plain closes)"
        return sym, rows, "kept the bank (plain closes not served)"
    try:
        if rows:
            new = fmp_rows(key, sym, (date.fromisoformat(rows[-1][0]) - timedelta(days=14)).isoformat())
            if rebased(rows, new, SL.SAME):
                joined, by = SL.join(rows, new)      # a payout or split moved every earlier close by one factor: past days keep their moves
                if joined:
                    rows, new, note = joined, [], "history kept, moved by %.4f" % by
                else:
                    new, rows, note = whole(), [], "history read again (no days in common)"
        else:
            new = whole()
    except Exception as e:  # noqa: BLE001
        return sym, rows, "kept the bank (%s)" % type(e).__name__
    if not rows and not new:
        put_json(client, BANK + quoted(sym), {"sym": sym, "rows": [], "missing": True, "at": today})
        return sym, [], "not served"
    merged = {r[0]: r for r in rows}
    merged.update({r[0]: r for r in new})
    rows = sorted(merged.values())
    put_json(client, BANK + quoted(sym), {"sym": sym, "rows": [list(r) for r in rows], "at": today,
                                               "src": "plain" if MS.plain_close(sym) else "adjusted"})
    return sym, rows, note


def fred(sid, key):
    if key:
        try:
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": U.FETCH_FROM})))
            pts = []
            for o in d.get("observations", []):
                try:
                    pts.append((o["date"], float(o["value"])))
                except (TypeError, ValueError, KeyError):
                    pass
            if pts:
                return pts
        except Exception:  # noqa: BLE001
            pass
    try:
        raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=%s" % (sid, U.FETCH_FROM))
        pts = []
        for r in list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))[1:]:
            try:
                pts.append((r[0], float(r[1])))
            except (IndexError, ValueError):
                pass
        return pts
    except Exception:  # noqa: BLE001
        return []


def sp500_now(client):
    doc = get_json(client, MARKET_MAP) or {}
    out = {}
    for t in doc.get("tiles") or []:
        s, mc = fmp_sym(t.get("t")), t.get("mc")
        if s and isinstance(mc, (int, float)) and mc > 0 and (s not in out or mc > out[s]):
            out[s] = float(mc)
    return out


def fund_assets(client):
    doc = get_json(client, ETF_FUNDS) or {}
    ix = {c: i for i, c in enumerate(doc.get("columns") or [])}
    out = {}
    for r in doc.get("rows") or []:
        try:
            t, aum = fmp_sym(r[ix["t"]]), r[ix["aum"]]
        except (KeyError, IndexError, TypeError):
            continue
        if t and isinstance(aum, (int, float)) and aum > 0:
            out[t] = max(out.get(t, 0.0), float(aum))
    return out


def sp500_changes(client, key, today):
    held = get_json(client, CHANGES)
    if held and held.get("at", "") >= (date.fromisoformat(today) - timedelta(days=7)).isoformat() and held.get("rows"):
        return held["rows"]
    try:
        rows = json.loads(http(FMP + "historical-sp500-constituent?apikey=" + urllib.parse.quote(key)))
    except Exception:  # noqa: BLE001
        rows = None
    if isinstance(rows, list) and rows:
        keep = [{"date": str(r.get("date") or "")[:10], "add": fmp_sym(r.get("addedTicker")),
                 "rem": fmp_sym(r.get("removedTicker"))} for r in rows if isinstance(r, dict)]
        put_json(client, CHANGES, {"at": today, "rows": keep})
        return keep
    return (held or {}).get("rows") or []


def reused_tickers(client, tickers):
    """Former S&P 500 tickers that now belong to another company, by the asset picker's name check.

    The asset picker compares each removed ticker's index names with today's company name once and keeps the answer
    in its private bank; a ticker it found reused is left out here, since its price history may be the new company's.
    """
    def one(t):
        d = get_json(client, PICKER_ID + urllib.parse.quote(t, safe="") + ".json.gz")
        return t if isinstance(d, dict) and d.get("same") is False else None
    if not tickers:
        return []
    with ThreadPoolExecutor(max_workers=24) as pool:
        return sorted(t for t in pool.map(one, tickers) if t)


def membership(now, changes):
    """function(ISO day) -> the S&P 500 members that day, walking the change list back from today."""
    rows = sorted(((c["date"], c["add"], c["rem"]) for c in changes if len(c.get("date") or "") == 10), reverse=True)
    cache = {}

    def at(ds):
        if ds in cache:
            return cache[ds]
        s = set(now)
        for cd, add, rem in rows:
            if cd <= ds:
                break
            if add:
                s.discard(add)
            if rem:
                s.add(rem)
        cache[ds] = s
        return s
    return at


# A ticker as the buy-side documents write it (AAPL, BRK-B, BRK.B, ^GSPC, BTCUSD, EURUSD); FRED series ids such as
# DGS10 or BAMLH0A0HYM2 that some documents list beside tickers are left out (letters and digits run together).
TICKER = re.compile(r"^(\^?[A-Z]{1,6}([.-][A-Z]{1,3})?|FX:[A-Z]{3})$")
NOT_TICKERS = {"CASH"}      # the portfolio builder's cash line, not the bank whose ticker is CASH
SERIES_ID = re.compile(r"^(DGS|DTB|DTWEX|DCOIL|BAML|T10Y|VIXCLS|SP500$|NASDAQCOM$|WALCL|RRP)")


PORTFOLIO_DOC = "data/portfolio-engine.json"
PORTFOLIO_MAP = {"BTC": "BTCUSD", "ETH": "ETHUSD", "BILL": None}   # the portfolio engine's coins and its T-bill line


def portfolio_syms(doc):
    """The portfolio engine's assets (his starting holdings and the ones it suggests: MSTR, BMNR, BTBT, COIN...), so every
    holding on the Start of day page gets a sell signal (2026-12-23). Coins map to the crypto symbols here; T-bills are cash."""
    out = []
    for a in (doc or {}).get("assets") or []:
        s = str((a or {}).get("s") or "").upper()
        if not s:
            continue
        s = PORTFOLIO_MAP.get(s, s)
        if s and TICKER.match(s) and s not in out:
            out.append(fmp_sym(s))
    return out


def pick_symbols(client):
    """Symbols the buy-side documents list (any row with a ticker), so each pick gets a sell signal; the portfolio engine's
    assets come first."""
    out = []
    pdoc = get_json(client, PORTFOLIO_DOC)
    out.extend(portfolio_syms(pdoc))
    n_port = len(out)

    def walk(x, depth=0):
        if depth > 5 or len(out) > 5000:
            return
        if isinstance(x, dict):
            for k in ("t", "ticker", "symbol", "sym", "s"):
                v = x.get(k)
                if isinstance(v, str) and TICKER.match(v) and not SERIES_ID.match(v) and v not in NOT_TICKERS:
                    out.append(fmp_sym(v))
                    break
            for v in x.values():
                if isinstance(v, (list, dict)):
                    walk(v, depth + 1)
        elif isinstance(x, list):
            for v in x:
                walk(v, depth + 1)
    found = {PORTFOLIO_DOC: n_port} if pdoc is not None else {}
    for key in U.PICK_DOCS:
        doc = get_json(client, key)
        if doc is not None:
            n0 = len(out)
            walk(doc)
            found[key] = len(set(out[n0:]))
    seen, keep = set(), []
    for s in out:
        if s not in seen:
            seen.add(s)
            keep.append(s)
    return keep[:U.MAX_EXTRA], found


def names(key, syms):
    out = {}
    parts = [syms[i:i + 50] for i in range(0, len(syms), 50)]

    def one(part):
        try:
            return json.loads(http(FMP + "batch-quote?symbols=%s&apikey=%s" % (
                urllib.parse.quote(",".join(part)), urllib.parse.quote(key)), timeout=30))
        except Exception:  # noqa: BLE001
            return []
    with ThreadPoolExecutor(max_workers=6) as pool:
        for data in pool.map(one, parts):
            for q in data if isinstance(data, list) else []:
                if isinstance(q, dict) and q.get("symbol"):
                    out[q["symbol"]] = {"n": q.get("name"), "mc": q.get("marketCap")}
    return out


# ------------------------------------------------------------------------------------------------- series
class Series:
    """A price history kept compact: day numbers, closes, volumes (None when the source has no volume)."""
    __slots__ = ("sym", "cls", "o", "c", "v")

    def __init__(self, sym, cls, rows):
        self.sym, self.cls = sym, cls
        self.o = array("i", (date.fromisoformat(r[0]).toordinal() for r in rows))
        self.c = array("d", (float(r[1]) for r in rows))
        vol = [float(r[2] or 0.0) if len(r) > 2 else 0.0 for r in rows]
        self.v = array("d", vol) if sum(1 for x in vol[-500:] if x > 0) > 0.8 * min(500, len(vol)) else None

    def days(self):
        return [date.fromordinal(o).isoformat() for o in self.o]


def ust10y(pts):
    """A ten-year Treasury held at constant maturity: daily carry plus duration (8) and convexity (80) on the yield move."""
    pts = [(d, y) for d, y in pts if y is not None]
    rows, lv, prev = [], 100.0, None
    for d, y in pts:
        if prev is not None:
            dy = (y - prev) / 100.0
            lv *= 1.0 + prev / 100.0 / 252.0 - 8.0 * dy + 0.5 * 80.0 * dy * dy
        rows.append((d, round(lv, 6), 0.0))
        prev = y
    return rows


def cash_index(pts, first, last):
    """Treasury bill growth index on every calendar day from first to last (day numbers), from DTB3 (% a year)."""
    rate = dict((date.fromisoformat(d).toordinal(), y) for d, y in pts)
    idx = array("d")
    lv, cur = 1.0, None
    for o in range(first, last + 1):
        if o in rate:
            cur = rate[o]
        idx.append(lv)
        if cur is not None:
            lv *= 1.0 + cur / 100.0 / 365.0
    return idx


def make_cash(idx, first):
    def cash_ret(a, b):
        ia = date.fromisoformat(a).toordinal() - first
        ib = date.fromisoformat(b).toordinal() - first
        if not idx or ia < 0 or ib < 0:
            return 0.0
        ia, ib = min(ia, len(idx) - 1), min(ib, len(idx) - 1)
        return idx[ib] / idx[ia] - 1.0
    return cash_ret


def no_cash(a, b):
    return 0.0


def spx_tools(spy):
    """(spx close on or before a day number, {YYYY-MM: S&P 500 month end under its 10-month average})."""
    o, c = spy.o, spy.c

    def close_on(day):
        j = bisect_right(o, day) - 1
        return c[j] if j >= 0 and day - o[j] <= 7 else None
    days = spy.days()
    me = R.month_ends(days)
    regime = {}
    for j in range(9, len(me)):
        avg = sum(c[me[i]] for i in range(j - 9, j + 1)) / 10.0
        regime[days[me[j]][:7]] = c[me[j]] < avg
    return close_on, regime


def prepare(s, cash_ret, close_on, regime):
    """Everything both the test and today's signal need for one series."""
    days = s.days()
    c = s.c
    spx = [None] * len(c)
    ind0 = R.indicators(days, c, s.v)
    for k in ind0["me"] + [len(c) - 1]:
        spx[k] = close_on(s.o[k])
    ind0["spx"] = spx
    ms = R.month_state(days, c, ind0, cash_ret, regime)
    flags = R.state_flags(c, ind0, ms)
    return days, ind0, flags


# ------------------------------------------------------------------------------------------------- the test
def entries(s, days, ind, cash_ret, member_at, mom_pick):
    """[(entry index, set)] for one series."""
    me, c = ind["me"], s.c
    out = []
    for j in range(12, len(me)):
        k = me[j]
        d = days[k]
        if d < U.START:
            continue
        if s.cls == "stock":
            if s.sym not in member_at(d):
                continue
            if d[5:7] in ("03", "06", "09", "12"):
                out.append((k, "all"))
            if (d[:7], s.sym) in mom_pick:
                out.append((k, "picks"))
        else:
            out.append((k, "all"))
            if c[k] / c[me[j - 12]] - 1.0 > cash_ret(days[me[j - 12]], d):
                out.append((k, "picks"))
    return out


def momentum_picks(stocks, member_at):
    """{(YYYY-MM, sym)} for the top tenth of S&P 500 members by 12-1 month momentum at each month end."""
    by_month = {}
    for s in stocks:
        days = [date.fromordinal(o).isoformat() for o in s.o]
        me = R.month_ends(days)
        for j in range(12, len(me)):
            d = days[me[j]]
            if d < U.START or s.sym not in member_at(d):
                continue
            a, b = s.c[me[j - 12]], s.c[me[j - 1]]
            if a > 0:
                by_month.setdefault(d[:7], []).append((b / a - 1.0, s.sym))
    pick = set()
    for m, xs in by_month.items():
        xs.sort(reverse=True)
        for _, sym in xs[:max(1, int(math.ceil(len(xs) / 10.0)))]:
            pick.add((m, sym))
    return pick, {m: len(xs) for m, xs in by_month.items()}


class Book:
    """Every trade's result under every rule, kept in compact arrays."""

    def __init__(self):
        self.cls, self.set, self.year = array("b"), array("b"), array("H")
        self.out = {r: array("f") for r in R.RULE_IDS + ["_hold"]}
        self.held = {r: array("H") for r in R.RULE_IDS + ["_hold"]}
        self.pain = {r: array("f") for r in R.RULE_IDS + ["_hold"]}
        self.sold = {r: array("b") for r in R.RULE_IDS + ["_hold"]}

    def add(self, ci, si, year, res):
        self.cls.append(ci)
        self.set.append(si)
        self.year.append(year)
        for r, (g, h, p, sd) in res.items():
            self.out[r].append(g)
            self.held[r].append(min(h, 65535))
            self.pain[r].append(p)
            self.sold[r].append(1 if sd else 0)

    def __len__(self):
        return len(self.cls)


def backtest(series, cash_ret, close_on, regime, member_at, last_day, deadline):
    cls_ids = {c: i for i, (c, _) in enumerate(U.CLASSES)}
    set_ids = {s: i for i, (s, _) in enumerate(U.SETS)}
    stocks = [s for s in series.values() if s.cls == "stock"]
    mom_pick, month_counts = momentum_picks(stocks, member_at)
    book = Book()
    tested = {c: 0 for c, _ in U.CLASSES}
    for s in series.values():
        if time.time() > deadline:
            raise TimeoutError("backtest ran out of time")
        if len(s.c) < 300:
            continue
        cr = no_cash if MS.price_only(s.sym) else cash_ret
        days, ind, flags = prepare(s, cr, close_on, regime)
        ent = entries(s, days, ind, cr, member_at, mom_pick)
        if not ent:
            continue
        nxt = {rid: R.next_true(flags[rid]) for rid in R.STATE_IDS}
        h = R.H_CRYPTO if s.cls == "crypto" else R.H
        n = len(s.c)
        ended = s.o[-1] < last_day - 10
        did = False
        for e, st in ent:
            if e < R.WARM:
                continue
            end = e + h
            if end > n - 1:
                if not ended:
                    continue
                end = n - 1
            if end - e < 5:
                continue
            res = R.trade(days, s.c, e, end, ind["atr"], nxt, cr)
            book.add(cls_ids[s.cls], set_ids[st], int(days[e][:4]), res)
            did = True
        if did:
            tested[s.cls] += 1
    return book, tested, month_counts


def summarize(book):
    """The record of every rule: overall, by asset class, by half, by year, and its verdict."""
    n = len(book)
    cls_name = [c for c, _ in U.CLASSES]
    set_name = [s for s, _ in U.SETS]
    groups = {}
    for i in range(n):
        c, st, y = cls_name[book.cls[i]], set_name[book.set[i]], book.year[i]
        half = 0 if y < U.SPLIT_YEAR else 1
        for g in (("all", st), (c, st)):
            groups.setdefault(g, []).append(i)
            groups.setdefault(g + (half,), []).append(i)
        groups.setdefault(("year", st, y), []).append(i)
    hold, hheld, hpain = book.out["_hold"], book.held["_hold"], book.pain["_hold"]
    rec = {}
    for rid in R.RULE_IDS:
        out, held, pain, sold = book.out[rid], book.held[rid], book.pain[rid], book.sold[rid]

        def st(idx):
            return R.stats(out, hold, held, pain, hpain, sold, idx) if idx else None
        r = {"all": {}, "by_class": {}, "halves": {}, "years": {}, "verdict": {}}
        for sname in set_name:
            full = st(groups.get(("all", sname)))
            halves = [st(groups.get(("all", sname, 0))), st(groups.get(("all", sname, 1)))]
            r["all"][sname] = full
            r["halves"][sname] = halves
            r["verdict"][("all" if sname == "picks" else "all_every")] = R.verdict(halves, full)
            yrs = []
            for y in sorted({k[2] for k in groups if k[0] == "year" and k[1] == sname}):
                s = st(groups[("year", sname, y)])
                yrs.append([y, s["n"], s["mean"], s["mean_hold"], s["cvar5"], s["cvar5_hold"]])
            r["years"][sname] = yrs
        for c in cls_name:
            r["by_class"][c] = {}
            for sname in set_name:
                full = st(groups.get((c, sname)))
                r["by_class"][c][sname] = full
                if sname == "picks":
                    hv = [st(groups.get((c, sname, 0))), st(groups.get((c, sname, 1)))]
                    r["verdict"][c] = R.verdict(hv, full) if full and full["n"] >= 150 else "untested"
        rec[rid] = r
    counts = {}
    for c in cls_name:
        counts[c] = {s: len(groups.get((c, s), [])) for s in set_name}
    return rec, counts


def held_years(book):
    hold = book.out["_hold"]
    return {"trades": len(book), "first_year": min(book.year) if len(book) else None,
            "last_year": max(book.year) if len(book) else None,
            "hold_mean": round(sum(hold) / len(hold), 5) if len(hold) else None}


# ------------------------------------------------------------------------------------------------- today's signal
def can_sell(verdicts):
    """Classes where Sell can appear at all: two or more rules worked in the test (the class's own grade, else all's)."""
    va = verdicts.get("all") or {}
    out = {}
    for c, _ in U.CLASSES:
        v = verdicts.get(c) or {}
        out[c] = sum(1 for r in R.RULE_IDS if (va.get(r) if v.get(r) in (None, "untested") else v.get(r)) == "works") >= 2
    return out


FAMILY_ACTION = {"Take profit": "Take profit", "Relative strength": "Rotate out", "Market regime": "De-risk"}


def signal(s, days, ind, flags, verdicts):
    """Which rules fire on the last close, the verdict, and the levels to watch."""
    c, n = s.c, len(s.c)
    k = n - 1
    px = c[k]
    me = ind["me"]
    fire = []
    for rid in R.STATE_IDS:
        rule = R.BY_ID[rid]
        if rule.get("month"):
            if me and flags[rid][me[-1]]:
                fire.append(rid)
        elif flags[rid][k]:
            fire.append(rid)
    hi63 = max(c[max(0, n - 63):])
    hi252 = max(c[bisect_right(s.o, s.o[k] - 365):])
    atr = ind["atr"][k]
    chand = hi63 - 3.0 * atr if atr is not None else None
    if chand is not None and px <= chand:
        fire.append("chand3")
    if px <= 0.80 * hi252:
        fire.append("trail20")
    if "chand3" in fire and "sma10m" in fire:
        fire.append("stack_trend")
    v = verdicts.get(s.cls) or {}
    va = verdicts.get("all") or {}

    def grade(rid):
        g = v.get(rid)
        return va.get(rid) if g in (None, "untested") else g
    works = [r for r in fire if grade(r) == "works"]
    mixed = [r for r in fire if grade(r) == "mixed"]
    if len(works) >= 2:
        verdict = "Sell"
    elif works or len(mixed) >= 2:
        verdict = "Watch"
    else:
        verdict = "Hold"
    lead = (works or mixed or fire or [None])[0]
    why = FAMILY_ACTION.get(R.BY_ID[lead]["family"], "Cut") if lead and verdict != "Hold" else None
    ten = [c[i] for i in me[-9:]] + [px]
    lv = {
        "stop8": px * 0.92, "stop15": px * 0.85, "tp25": px * 1.25,
        "chand": chand, "trail20": 0.80 * hi252, "ma200": ind["ma200"][k], "ma50": ind["ma50"][k],
        "ma10m": sum(ten) / len(ten) if len(ten) == 10 else None,
    }

    def ret(cal_days):          # calendar days back, so coins (seven days a week) read the same months as stocks
        j = bisect_right(s.o, s.o[k] - cal_days) - 1
        return c[k] / c[j] - 1.0 if j >= 0 and s.o[k] - cal_days - s.o[j] <= 7 and c[j] > 0 else None
    recheck = (date.fromordinal(s.o[k]) + timedelta(days=91)).isoformat()
    return {"t": s.sym, "cls": s.cls, "d0": days[k], "px": round(px, 4),
            "r1d": rnd(c[k] / c[k - 1] - 1.0 if k and c[k - 1] > 0 else None), "r3m": rnd(ret(91)), "r12m": rnd(ret(365)),
            "v": verdict, "why": why, "fire": fire, "grade": {r: grade(r) for r in fire},
            "lv": {a: (round(b, 4) if b is not None else None) for a, b in lv.items()}, "recheck": recheck}


def rnd(x, p=5):
    return round(x, p) if x is not None and math.isfinite(x) else None


# ------------------------------------------------------------------------------------------------- run
def run(event=None, context=None):
    event = event or {}
    t0 = time.time()
    left = (context.get_remaining_time_in_millis() / 1000.0) if context else 880.0
    end_by = t0 + left - 45.0
    client = s3()
    key = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    if not key:
        raise RuntimeError("no FMP key")
    fkey = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    today = date.today().isoformat()
    state = get_json(client, STATE) or {}

    now_mc = sp500_now(client)
    aum = fund_assets(client)
    changes = sp500_changes(client, key, today)
    member_at = membership(set(now_mc), changes)
    ever = set(now_mc)
    for ch in changes:
        if ch["date"] >= U.START and ch["rem"]:
            ever.add(ch["rem"])
        if ch["date"] >= U.START and ch["add"]:
            ever.add(ch["add"])
    m1996 = member_at("1996-01-31")
    ever |= m1996
    extra, pick_found = pick_symbols(client)

    cls_of = {}
    for t, c in U.FIXED:
        cls_of[t] = c
    for t in sorted(ever):
        cls_of.setdefault(t, "stock")
    for t in extra:
        cls_of.setdefault(t, MS.class_of(t, aum))
    fixed = dict(U.FIXED)
    extra_set = set(extra)
    syms = [t for t in cls_of if t != U.SYNTH_BOND]
    # current members and the fixed list first, so a short run serves today's signals first
    syms.sort(key=lambda t: (0 if t in now_mc or t in fixed else (1 if t in extra_set else 2), t))

    fill_until = min(end_by - 200.0, t0 + 520.0)
    bank, notes = {}, {}
    with ThreadPoolExecutor(max_workers=24) as pool:
        for sym, rows, note in pool.map(lambda s: load_series(client, key, s, today, fill_until), syms):
            if rows:
                bank[sym] = rows
            if note not in ("ok", "kept", "risk bank"):
                notes[sym] = note
    behind = sorted(s for s, n in notes.items() if n == "time")
    with ThreadPoolExecutor(max_workers=2) as pool:
        dtb3, dgs10 = list(pool.map(lambda sid: fred(sid, fkey), ["DTB3", "DGS10"]))
    if dgs10:
        bank[U.SYNTH_BOND] = ust10y(dgs10)
    if "SPY" not in bank:
        raise RuntimeError("no S&P 500 fund history")

    series = {}
    for sym, rows in bank.items():
        rows = [r for r in rows if r[0] >= U.FETCH_FROM]
        if len(rows) >= 60:
            series[sym] = Series(sym, cls_of.get(sym, "stock"), rows)
    del bank
    spy = series["SPY"]
    first = date.fromisoformat(U.FETCH_FROM).toordinal()
    cash = make_cash(cash_index(dtb3, first, date.fromisoformat(today).toordinal()), first)
    close_on, regime = spx_tools(spy)
    last_day = spy.o[-1]

    # coverage of the S&P 500 test: members each month end with a price history that month
    cover_m = cover_h = 0
    for y in range(1996, int(today[:4]) + 1):
        for mo in (1, 4, 7, 10):
            d = "%d-%02d-28" % (y, mo)
            if d > today:
                break
            mem = member_at(d)
            od = date.fromisoformat(d).toordinal()
            cover_m += len(mem)
            cover_h += sum(1 for t in mem if t in series and series[t].o[0] <= od <= series[t].o[-1] + 5)
    removed = sorted(ever - set(now_mc))
    reused = reused_tickers(client, [t for t in removed if t in series])
    for t in reused:
        # the ticker now names something else: kept for today's signal when it is on the fixed list or picked (GLD is the
        # gold fund, once an S&P 500 member's ticker), never counted as the old member in the test
        if t not in fixed and t not in extra_set:
            series.pop(t, None)
        elif t in series:
            series[t].cls = fixed.get(t) or MS.class_of(t, aum)
    member_ok = member_at if not reused else (lambda d, _bad=frozenset(reused): member_at(d) - _bad)
    removed_found = sum(1 for t in removed if t in series and t not in reused)

    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    due = event.get("full") or not state.get("test_at") or \
        state["test_at"][:10] <= (date.fromisoformat(today) - timedelta(days=FULL_EVERY_DAYS)).isoformat()
    tested_now, test_note = False, None
    doc = get_json(client, DOC) if not due else None
    if due and (behind and not event.get("full")):
        test_note = "waiting for the price bank to fill (%d symbols left)" % len(behind)
        doc = get_json(client, DOC)
    elif due and end_by - time.time() < 240:
        test_note = "not enough time left this run"
        doc = get_json(client, DOC)
    elif due:
        try:
            book, tested, months = backtest(series, cash, close_on, regime, member_ok, last_day, end_by - 120.0)
            rec, counts = summarize(book)
            doc = build_doc(rec, counts, tested, months, book, generated, spy, cover_h, cover_m, removed,
                            removed_found, m1996, changes, len(reused))
            put_json(client, DOC, doc, max_age=3600)
            tested_now = True
        except TimeoutError as e:
            test_note = str(e)
            doc = get_json(client, DOC)

    verdicts = {}
    if doc:
        for rid, r in (doc.get("records") or {}).items():
            for g, v in (r.get("verdict") or {}).items():
                verdicts.setdefault(g, {})[rid] = v
    # today's signals: S&P 500 fund first, then everything held now by size
    sig_syms = [t for t in series if t in now_mc or t in fixed or t in extra_set]
    meta = names(key, [t for t in sig_syms if t not in U.NAMES and t != U.SYNTH_BOND and not MS.is_fx_id(t)])
    rows = []
    for t in sig_syms:
        s = series[t]
        if s.o[-1] < last_day - 10 or len(s.c) < 260:
            continue
        days, ind, flags = prepare(s, no_cash if MS.price_only(s.sym) else cash, close_on, regime)
        r = signal(s, days, ind, flags, verdicts)
        r["n"] = U.NAMES.get(t) or (MS.fx_name(t) if MS.is_fx_id(t) else None) or (meta.get(t) or {}).get("n") or t
        r["mc"] = now_mc.get(t) or aum.get(t) or (meta.get(t) or {}).get("mc")
        r["sp"] = t in now_mc
        r["pick"] = t in extra_set
        rows.append(r)
    rows.sort(key=lambda r: (r["t"] != "SPY", -(r["mc"] or 0), r["t"]))
    spx_rows = [r for r in rows if r["sp"]]
    breadth = {v: sum(1 for r in spx_rows if r["v"] == v) for v in ("Sell", "Watch", "Hold")}
    sig = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": spy.days()[-1],
           "tested_at": (doc or {}).get("generated_at"), "breadth_sp500": breadth, "members": len(spx_rows),
           "rules": [{"id": r["id"], "name": r["name"], "family": r["family"]} for r in R.RULES],
           "verdict_rule": "Sell when two or more rules that worked in the test fire; Watch when one does, or two that "
                           "tested mixed; Hold otherwise. Rules that hurt in the test are shown but never counted.",
           "can_sell": can_sell(verdicts), "worked": {c: sorted(r for r, g in (verdicts.get(c) or {}).items() if g == "works") for c, _ in U.CLASSES},
           "pick_docs": pick_found, "rows": rows}
    put_json(client, SIG, sig)
    out = {"engine": ENGINE, "version": VERSION, "ran_at": generated, "as_of": sig["as_of"],
           "seconds": round(time.time() - t0, 1), "symbols": len(syms), "series": len(series),
           "behind": len(behind), "signals": len(rows), "tested": tested_now,
           "test_at": generated if tested_now else state.get("test_at"), "test_note": test_note,
           "notes": dict(list(notes.items())[:60]), "notes_count": len(notes),
           "fred": {"DTB3": len(dtb3 or []), "DGS10": len(dgs10 or [])}, "pick_docs": pick_found}
    put_json(client, STATE, out, gz=False)
    return out


def build_doc(rec, counts, tested, months, book, generated, spy, cover_h, cover_m, removed, removed_found, m1996,
              changes, reused_n=0):
    ranked = sorted(R.RULE_IDS, key=lambda r: -(edge(rec[r]["all"]["picks"]) or -9))
    tally = {}
    for r in R.RULE_IDS:
        v = rec[r]["verdict"].get("all")
        tally[v] = tally.get(v, 0) + 1
    hold = rec[R.RULE_IDS[0]]["all"]
    first_change = min((c["date"] for c in changes if c.get("date")), default=None)
    return {
        "engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": spy.days()[-1],
        "window": {"sessions": R.H, "crypto_days": R.H_CRYPTO, "from": U.START, "split_year": U.SPLIT_YEAR},
        "rules": R.RULES, "ranked": ranked, "tally": tally,
        "hold": {s: ({k: hold[s][k] for k in ("n", "mean_hold", "median_hold", "sd_hold", "cvar5_hold", "win_hold",
                                             "pain_hold", "rr_hold")} if hold.get(s) else None) for s in hold},
        "records": rec,
        "classes": [{"id": c, "name": n, "tested": tested.get(c, 0), "trades": counts.get(c)} for c, n in U.CLASSES],
        "sets": [{"id": s, "name": n} for s, n in U.SETS],
        "research": U.RESEARCH,
        "trades": held_years(book),
        "survivorship": {
            "members_1996": len(m1996), "removed_since_1996": len(removed), "removed_with_prices": removed_found,
            "reused_tickers_left_out": reused_n,
            "member_quarters": cover_m, "member_quarters_with_prices": cover_h,
            "coverage": round(cover_h / cover_m, 4) if cover_m else None, "changes_from": first_change,
            "pick_months": len(months),
            "note": "S&P 500 membership is rebuilt for each month end from the list of changes, so stocks later removed "
                    "are tested while they were members. Removed stocks whose prices the source does not keep are "
                    "missing: coverage says how much of the membership was priced. A removed ticker that the asset "
                    "picker's name check found reused by another company is left out."},
        "method": [
            "Each buy is made at a month-end close and judged over the next %d sessions (%d days for coins)." % (R.H, R.H_CRYPTO),
            "A rule decides on a close using only what was known that day and sells at the next close; the money then "
            "earns 3-month Treasury bills until the twelve months are up. The alternative is holding all twelve months.",
            "A stock that stops trading ends its window at its last close, for the rule and for holding alike.",
            "Picks: each month end, the top tenth of S&P 500 members by return from 12 months to 1 month ago; for "
            "funds, indexes, bonds, commodities, currencies and coins, a 12-month return above cash. Every buy: each "
            "quarter end for stocks, each month end for the rest.",
            "Worst 5% is the average of the worst twentieth of results. Reward for the risk is the average result over "
            "the worst 5% (as a loss).",
            "Verdict: works when a rule beat holding on reward for the risk in both halves (1996-2010 and 2011 on), "
            "cut the worst 5%, and gave up no more than 1.5 points of average result; hurts when it did worse in both "
            "halves; mixed otherwise. Settings are the textbook ones, fixed before the test.",
            "No trading costs or taxes are charged; a rule that trades more would lose a little more in practice."],
        "source": SOURCE,
    }


def edge(s):
    if not s or s.get("rr") is None or s.get("rr_hold") is None:
        return None
    return s["rr"] - s["rr_hold"]


def lambda_handler(event, context):
    return run(event, context)
