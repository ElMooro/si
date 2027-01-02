"""fmp_bankfirst -- answer FMP /stable requests from the warehouse banks before the provider, for engines that build
their own urllib requests (the consumer-conversion lane, Khalid 2026-10-25: "100% pulled AND USED").

    from fmp_bankfirst import install
    install()                      # once, at import time; idempotent; a no-op inside the banks themselves

After install(), urllib.request.urlopen(url_or_Request) for a URL on financialmodelingprep.com/stable/ is answered from
the banks when they hold a FRESH answer with the SAME meaning as the live call (FMP's own JSON shape, verbatim banked
rows); every other URL - and every FMP request the banks cannot answer exactly - goes to the real urlopen untouched.
requests users are not intercepted (urllib only).  Any failure inside the shim falls through to the network.

Meaning guards (the bank may only answer what the live call would have returned):
  * query whitelist per request: symbol/limit/period/from/to (+ cik/name/exchange/year/quarter where the dataset keys
    on them).  Anything else - page, datatype=csv, structure, symbols=, ... - is a shape the bank cannot reproduce: live.
  * from/to windows are applied to the banked rows' `date`; rows without a date under a window: live.
  * statements (income/balance/cash-flow, growth, ratios, key-metrics) only with an explicit limit <= 12 annual /
    16 quarterly: FMP's default depth without a limit is the provider's to define, not the bank's.
Freshness guards (a bank must never masquerade as today's print):
  * price / market-cap histories: the banked file's newest `date` must BE the last completed US session (and during the
    13:30-21:30 UTC session window with no `to` in the past the request goes live - the partial bar is the provider's).
  * fast families (estimates, grades, targets, insiders, Senate/House, news, press releases, earnings, dividends, splits,
    ETF holdings...): the banked object's pulled_at (a date; the walker runs 23:27 UTC) is today or yesterday
    (FAST_MAX_AGE_DAYS 2 against midnight = pulled within ~24 h) - older is live.
  * slow families from the walker (as-reported, segmentation, executives, employees, ESG...): within SLOW_MAX_AGE_DAYS (30).
  * bulk-bank answers (profile-class snapshots, statements): the bank manifest's updated_at within BULK_MAX_AGE_DAYS
    (3.2: the bulk bank runs Monday, Wednesday and Friday night since 2027-01-01, so no session is ever two behind).
  * the three statements from the system's OWN bank of SEC filings (fmp_bank.own_statements, 2026-12-07): the bank's
    heartbeat within two days; it answers at any depth, in the paid source's shape, and is counted as `own`.
  * never: quotes, searches, screeners, calendars, snapshots, treasury/market-risk - always live.
Cost guards (the bank must be cheaper than the provider or it steps aside for the rest of the invocation):
  * MISS_STORM (25) consecutive misses on one dataset -> that dataset goes live for the rest of the process;
  * fmp_bank.thrashing() (tables evicted and re-read), the last 10 attempts averaging > 0.5 s with no hit among them
    (slow AND useless - a warm-up that pays off is not penalised), or 90 s of bank time in total -> everything goes live
    for the rest of the 15-minute window (one log line); a running-stats line every 50 attempts and on the first hit.
The plan's data is finite (150 GB per 30 days for the whole account, spent on 2027-01-01), so since that day:
  * a price history the bank holds up to an earlier session is not downloaded again: only the days since (a week of
    overlap) are asked for and put on the banked rows (`tail`). Every shared close must agree, else the whole history is;
  * while FMP refuses the account (fmp_guard.held) the banks answer with the last rows they hold, whatever their age
    (`last_good`, header X-JH-As-Of), quotes with the last close, stamped with its own session. What they do not hold is the 429.
Counters: STATS = {"hits", "misses", "stale", "unshaped", "passthrough", "errors", "bypassed"}; print_stats() logs one line.
"""
from __future__ import annotations

import io
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http.client import HTTPMessage

import fmp_guard

FAST_MAX_AGE_DAYS = 2.0            # the walker stamps pulled_at as a DATE (its run is 23:27 UTC): "today or yesterday" = pulled within ~24 h
SLOW_MAX_AGE_DAYS = 30.0
BULK_MAX_AGE_DAYS = 3.2
MISS_STORM = 25
BANK_TIME_CAP_S = float(os.environ.get("FMP_BANKFIRST_TIME_CAP_S") or 90)
BANK_TIME_SHARE = float(os.environ.get("FMP_BANKFIRST_TIME_SHARE") or 0.35)    # of the control window's wall time (15 min -> up to 315 s)
CAP_WHEN_USEFUL = 8
STATEMENT_LIMIT_MAX = {"annual": 12, "quarter": 16}
STATS = {"hits": 0, "misses": 0, "stale": 0, "unshaped": 0, "passthrough": 0, "errors": 0, "bypassed": 0, "own": 0, "tail": 0, "last_good": 0}     # own = hits answered by the system's own bank of SEC filings
_installed = {"done": False, "real": None}
_ctl = {"bank_time": 0.0, "attempts": 0, "off": None, "miss_run": {}, "off_heads": set(), "since": 0.0, "recent": [], "hits": 0}
CTL_WINDOW_S = 900.0                   # a warm container serves many invocations: the cost guards reset every 15 minutes
RECENT_N = 10                          # the marginal rule looks at the last RECENT_N attempts, not the warm-up average
RECENT_SLOW_S = 0.5
STATS_EVERY = 50                       # one running-stats line every STATS_EVERY attempts (and on the first hit)


def _reset_ctl(now=None):
    _ctl.update(bank_time=0.0, attempts=0, off=None, miss_run={}, off_heads=set(), since=(now if now is not None else time.time()), recent=[], hits=0, last_good_s=0.0)
STATEMENT_HEADS = {"income-statement", "balance-sheet-statement", "cash-flow-statement", "income-statement-growth", "balance-sheet-statement-growth",
                   "cash-flow-statement-growth", "key-metrics", "ratios", "financial-growth"}
COMMON_PARAMS = {"symbol", "limit", "period", "from", "to"}
EXTRA_PARAMS = {"economic-indicators": {"name"}, "commitment-of-traders-report": set(), "commitment-of-traders-analysis": set(),
                "institutional-ownership/dates": {"cik"}, "institutional-ownership/holder-performance-summary": {"cik"},
                "institutional-ownership/holder-industry-breakdown": {"cik", "year", "quarter"}, "institutional-ownership/extract": {"cik", "year", "quarter"},
                "institutional-ownership/symbol-positions-summary": {"year", "quarter"}, "institutional-ownership/extract-analytics/holder": {"year", "quarter"},
                "earning-call-transcript": {"year", "quarter"}, "funds/disclosure": {"year", "quarter"},
                "exchange-market-hours": {"exchange"}, "holidays-by-exchange": {"exchange"},
                "historical-sector-performance": {"sector", "exchange"}, "historical-industry-performance": {"industry", "exchange"}}
# The warehouse banks and the provider probes must always reach the live provider; a bank answered from itself would
# freeze the warehouse at whatever it last held.  install() is a no-op inside these functions whatever the source says.
NEVER_INSTALL_IN = {"justhodl-fmp-bank", "justhodl-fmp-walker", "justhodl-fmp-ratios", "justhodl-provider-catalog", "justhodl-provider-coverage",
                    "justhodl-provider-bank", "justhodl-polygon-bank", "justhodl-eia-bank"}

PRICE_HEADS = {"historical-price-eod/full", "historical-price-eod/light", "historical-price-eod/dividend-adjusted", "historical-price-eod/non-split-adjusted", "historical-market-capitalization"}
FAST_HEADS = {"analyst-estimates", "price-target", "price-target-consensus", "price-target-news", "grades", "grades-historical", "grades-news", "ratings-historical", "historical-rating",
              "analyst-stock-recommendations", "insider-trading/search", "insider-trading/statistics", "senate-trades", "house-trades", "news/stock", "news/press-releases",
              "earnings", "earnings-surprises", "dividends", "splits", "acquisition-of-beneficial-ownership", "fail_to_deliver", "historical/social-sentiment", "market-capitalization",
              "etf/holdings", "etf/info", "etf/sector-weightings", "etf/country-weightings", "etf/asset-exposure", "etf/holder", "institutional-ownership/symbol-positions-summary"}
NEVER_HEADS = {"quote", "quote-short", "batch-quote", "batch-quote-short", "aftermarket-quote", "aftermarket-trade", "batch-aftermarket-quote", "batch-aftermarket-trade",
               "company-screener", "stock-screener", "search-symbol", "search-name", "search-cik", "search-cusip", "search-isin", "search-exchange-variants",
               "earnings-calendar", "dividends-calendar", "splits-calendar", "ipos-calendar", "economic-calendar", "earning-calendar-confirmed", "sec-filings-8k", "sec-filings-financials",
               "stock-price-change", "biggest-gainers", "biggest-losers", "most-actives", "sector-performance-snapshot", "industry-performance-snapshot", "sector-pe-snapshot", "industry-pe-snapshot",
               "treasury-rates", "market-risk-premium", "pre-post-market", "quotes/commodity", "quotes/forex", "quotes/crypto", "batch-index-quotes", "batch-etf-quotes"}


def _head(path):
    p = path.strip("/")
    parts = p.split("/")
    for n in (3, 2, 1):
        cand = "/".join(parts[:n])
        if cand in PRICE_HEADS or cand in FAST_HEADS or cand in NEVER_HEADS:
            return cand
    return parts[0] if parts else p


def _age_days(iso):
    try:
        t = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - t).total_seconds() / 86400.0
    except Exception:  # noqa: BLE001
        return None


def _last_completed_session(now=None):
    """The most recent US equity session whose close is final: today once 21:30 UTC has passed (16:00 ET + settle, DST
    or not), else the previous weekday.  Exchange holidays are not modelled: on a holiday the bank's newest date is one
    session older than this and the request simply goes live."""
    now = now or datetime.now(timezone.utc)
    d = now.date()
    if now.hour * 60 + now.minute < 21 * 60 + 30:
        d -= timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def _in_session_window(now=None):
    now = now or datetime.now(timezone.utc)
    m = now.hour * 60 + now.minute
    return now.weekday() < 5 and 13 * 60 + 30 <= m < 21 * 60 + 30


def _newest_date(rows):
    newest = None
    for r in rows if isinstance(rows, list) else []:
        d = str((r or {}).get("date") or "")[:10] if isinstance(r, dict) else ""
        if d and (newest is None or d > newest):
            newest = d
    return newest


def _window(rows, q):
    """Apply from/to to rows carrying a `date`; None when the rows cannot be windowed."""
    lo, hi = str(q.get("from") or "")[:10], str(q.get("to") or "")[:10]
    if not lo and not hi:
        return rows
    if not isinstance(rows, list) or not all(isinstance(r, dict) and r.get("date") for r in rows):
        return None
    out = [r for r in rows if (not lo or str(r["date"])[:10] >= lo) and (not hi or str(r["date"])[:10] <= hi)]
    return out


def _shaped(head, path, q):
    """True when the request's parameters are ones the bank reproduces exactly."""
    allowed = COMMON_PARAMS | EXTRA_PARAMS.get(head, set()) | EXTRA_PARAMS.get(path, set())
    if set(q) - allowed:
        return False
    if head in STATEMENT_HEADS or path in STATEMENT_HEADS:
        lim = str(q.get("limit", ""))
        if not lim.isdigit():
            return False
        period = str(q.get("period", "annual")).lower()
        if period not in ("fy", "annual", "quarter", "quarterly", "q1", "q2", "q3", "q4"):
            return False
        ceiling = STATEMENT_LIMIT_MAX["annual"] if period in ("fy", "annual") else STATEMENT_LIMIT_MAX["quarter"]
        if int(lim) <= ceiling:
            return True
        # deeper than the year-file scan allows: fine when the system's own bank or the history book (wave 3) holds
        # the symbol - one small read either way
        try:
            import fmp_bank
            name = head if head in STATEMENT_HEADS else path
            kind = "annual" if period in ("fy", "annual") else ("quarter" if period in ("quarter", "quarterly") else period.upper())
            return bool(q.get("symbol")) and (fmp_bank.own_has(name, q.get("symbol"), kind) or fmp_bank.history_has(name, q.get("symbol"), period))
        except Exception:  # noqa: BLE001
            return False
    return True


def _fresh_enough(head, rows, q, now=None):
    """True when the banked answer may stand in for a live call."""
    import fmp_bank
    if head in NEVER_HEADS:
        return False
    now = now or datetime.now(timezone.utc)
    if head in PRICE_HEADS:
        newest = _newest_date(rows)
        if not newest:
            return False
        to = str(q.get("to") or "")[:10]
        today = now.date().isoformat()
        if not to or to >= today:
            if _in_session_window(now):
                return False                         # the live answer would carry today's partial bar
            return newest == _last_completed_session(now).isoformat()
        try:
            want = datetime.fromisoformat(to).date()
        except ValueError:
            return False
        while want.weekday() >= 5:
            want -= timedelta(days=1)
        return newest >= want.isoformat()            # the bank must reach the window's end; being newer is fine
    key = fmp_bank._LAST.get("key") or ""
    if _own(key):
        return True                                  # the system's own bank: fmp_bank.own_statements has already held it to its heartbeat
    if key.startswith(fmp_bank.ROOT) or key.startswith(getattr(fmp_bank, "HISTORY_ROOT", "data/warm/history-book/")):
        # bulk bank, or the history book inverted from it (wave 3): the bank manifest's updated_at is the clock
        age = _age_days(fmp_bank.as_of())
        return age is not None and age <= BULK_MAX_AGE_DAYS
    meta = fmp_bank._LAST.get("meta") or {}
    age = _age_days(meta.get("pulled_at") or meta.get("as_of") or meta.get("date"))
    if age is None:
        return False
    return age <= (FAST_MAX_AGE_DAYS if head in FAST_HEADS else SLOW_MAX_AGE_DAYS)


def _own(key):
    """Is a banked object the system's own bank of SEC filings (not the paid bank)?"""
    try:
        import fmp_bank
        root = getattr(fmp_bank, "OWN_ROOT", None)
        return bool(root) and str(key or "").startswith(root)
    except Exception:  # noqa: BLE001
        return False


def _bypass(reason):
    if _ctl["off"] is None:
        _ctl["off"] = reason
        print("[fmp-bankfirst] bank stepped aside for the rest of this invocation: %s (attempts=%d bank_time=%.1fs)" % (reason, _ctl["attempts"], _ctl["bank_time"]))


def answer(url):
    """Bank answer (bytes) for an FMP /stable URL, or None."""
    import fmp_bank
    if time.time() - _ctl["since"] > CTL_WINDOW_S:
        _reset_ctl()
    if _ctl["off"]:
        STATS["bypassed"] += 1
        return None
    u = urllib.parse.urlparse(url)
    if "financialmodelingprep.com" not in u.netloc or not u.path.startswith("/stable/"):
        return None
    path = u.path[len("/stable/"):].strip("/")
    q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
    q.pop("apikey", None)
    head = _head(path)
    if head in NEVER_HEADS or head in _ctl["off_heads"]:
        STATS["bypassed" if head in _ctl["off_heads"] else "passthrough"] += 1
        return None
    if not _shaped(head, path, q):
        STATS["unshaped"] += 1
        return None
    t0 = time.time()
    _ctl["attempts"] += 1
    fmp_bank.reset_last_answer()
    rows = fmp_bank.try_bank(path, urllib.parse.urlencode({k: v for k, v in q.items() if k not in ("from", "to")}))
    spent = time.time() - t0
    _ctl["bank_time"] += spent
    served = None
    if rows is None:
        STATS["misses"] += 1
        n = _ctl["miss_run"][head] = _ctl["miss_run"].get(head, 0) + 1
        if n >= MISS_STORM:
            _ctl["off_heads"].add(head)
            print("[fmp-bankfirst] %s: %d consecutive misses - live for the rest of this invocation" % (head, n))
    else:
        _ctl["miss_run"][head] = 0
        if not _fresh_enough(head, rows, q):
            STATS["stale"] += 1
            longer = _tail(url, head, q, rows) if head in PRICE_HEADS else None
            if longer is not None:
                STATS["tail"] += 1
                _ctl["hits"] += 1
                served = json.dumps(longer, separators=(",", ":"), default=str).encode("utf-8")
        else:
            win = _window(rows, q)
            if win is None:
                STATS["unshaped"] += 1
            else:
                STATS["hits"] += 1
                _ctl["hits"] += 1
                if _own(fmp_bank._LAST.get("key")):
                    STATS["own"] += 1
                served = json.dumps(win, separators=(",", ":"), default=str).encode("utf-8")
                if _ctl["hits"] == 1:
                    print_stats("[fmp-bankfirst] first hit:")
    # cost guards: the first table of a family costs seconds (fetch + decode + index once per container) and that is an
    # investment, so the marginal rule judges the LAST RECENT_N attempts - slow AND useless (no hit among them) steps aside;
    # thrashing (tables evicted and re-read) and the absolute cap step aside whatever the hit rate.
    rec = _ctl["recent"]
    rec.append((spent, served is not None))
    if len(rec) > RECENT_N:
        del rec[0]
    # the absolute cap scales with the window's wall time: a request-serving container (the why.html desk) spends a few
    # seconds of bank time per request across hundreds of requests in 15 minutes - a flat 90 s put it into bypass (every
    # ask live -> 429 under the FMP block -> "0/43 endpoints returned data"); a single batch invocation is unaffected
    cap = max(BANK_TIME_CAP_S, BANK_TIME_SHARE * max(0.0, time.time() - _ctl["since"]))
    # 2027-01-01: the time is added up over all threads, so a bank that answered every one of 212 questions was left after 43 s
    # and the other 291 histories were downloaded. A bank that answers most of what it is asked keeps CAP_WHEN_USEFUL times the cap.
    if _ctl["hits"] >= 0.5 * _ctl["attempts"]:
        cap *= CAP_WHEN_USEFUL
    if _ctl["bank_time"] > cap:
        _bypass("bank time cap %.0fs" % cap)
    elif len(rec) >= RECENT_N and sum(x[0] for x in rec) / len(rec) > RECENT_SLOW_S and not any(x[1] for x in rec):
        _bypass("last %d attempts averaged %.2fs with no hit" % (RECENT_N, sum(x[0] for x in rec) / len(rec)))
    elif fmp_bank.thrashing():
        _bypass("table cache thrashing (working set exceeds this container's text budget)")
    if _ctl["attempts"] % STATS_EVERY == 0:
        print_stats()
    return served


# ---------------------------------------------------------------- the days since, and the last good rows -----------------
TAIL_OVERLAP_DAYS = 7
TAIL_MIN_ROWS = 60                     # a shorter history costs nothing to ask for whole
LAST_GOOD_CAP_S = 240.0
LAST_GOOD_BATCH = 600
CALENDARS = {"earnings-calendar", "dividends-calendar", "splits-calendar", "ipos-calendar", "economic-calendar"}
TODAY_LISTS = {"biggest-gainers", "biggest-losers", "most-actives", "batch-index-quotes", "batch-etf-quotes", "treasury-rates", "market-risk-premium"}
DAY_FILES = {"sector-performance-snapshot", "industry-performance-snapshot", "sector-pe-snapshot", "industry-pe-snapshot"}
QUOTES = {"quote", "quote-short", "batch-quote", "batch-quote-short"}


def _close(row):
    for k in ("close", "adjClose", "price", "marketCap"):
        if isinstance(row.get(k), (int, float)):
            return float(row[k])
    return None


def _tail(url, head, q, rows):
    """Banked history + the days since, asked live. None: ask for the whole history as before."""
    newest = _newest_date(rows)
    if not newest or len(rows) < TAIL_MIN_ROWS or fmp_guard.held():
        return None
    start = (datetime.fromisoformat(newest) - timedelta(days=TAIL_OVERLAP_DAYS)).date().isoformat()
    if str(q.get("from") or "")[:10] >= start:
        return None                                      # a short question already
    u = urllib.parse.urlsplit(url)
    ask = [(k, v) for k, v in urllib.parse.parse_qsl(u.query) if k not in ("from", "limit")] + [("from", start)]
    try:
        with _installed["real"](urllib.parse.urlunsplit(u._replace(query=urllib.parse.urlencode(ask))), timeout=20) as r:
            new = json.loads(r.read())
    except Exception:  # noqa: BLE001
        return None
    if not isinstance(new, list) or not new or not all(isinstance(r, dict) and r.get("date") for r in new):
        return None
    had, shared = {str(r["date"])[:10]: r for r in rows if isinstance(r, dict) and r.get("date")}, 0
    for r in new:
        a, b = _close(had.get(str(r["date"])[:10]) or {}), _close(r)
        if a is not None and b is not None:
            shared += 1
            if abs(a - b) > 0.0005 * max(abs(a), abs(b)):
                return None                              # a split or a restatement: every row has moved
    if not shared:
        return None
    first = min(str(r["date"])[:10] for r in new)
    out = sorted(new, key=lambda r: str(r["date"]), reverse=True) + [r for r in rows if str(r.get("date") or "")[:10] < first]
    lim = str(q.get("limit") or "")
    return _window(out[: int(lim)] if lim.isdigit() else out, q)


def _last_quote(symbol):
    """FMP's quote row made of the banked daily history: the last close, stamped with its own session's end."""
    import fmp_bank
    rows = fmp_bank.walker("historical-price-eod-full", symbol)
    rows = [r for r in rows or [] if isinstance(r, dict) and r.get("date") and _close(r)] if isinstance(rows, list) else []
    if not rows:
        return None
    a, year, c = rows[0], rows[:252], _close(rows[0])
    before = _close(rows[1]) if len(rows) > 1 else None
    mean = lambda n: round(sum(_close(r) for r in rows[:n]) / n, 4) if len(rows) >= n else None      # noqa: E731
    day = datetime.fromisoformat(str(a["date"])[:10]).replace(hour=21, tzinfo=timezone.utc)
    return {"symbol": symbol, "name": None, "price": c, "changePercentage": round(100 * (c / before - 1), 4) if before else None, "change": round(c - before, 4) if before else None,
            "volume": a.get("volume"), "dayLow": a.get("low"), "dayHigh": a.get("high"), "yearHigh": max(r.get("high") or _close(r) for r in year), "yearLow": min(r.get("low") or _close(r) for r in year),
            "marketCap": None, "priceAvg50": mean(50), "priceAvg200": mean(200), "exchange": None, "open": a.get("open"), "previousClose": before, "timestamp": int(day.timestamp()), "asOf": str(a["date"])[:10]}


def _named(rows):
    """Name, exchange and market value of a short list of quotes, from the bulk bank's profiles (a long list would load the whole table)."""
    import fmp_bank
    for r in rows if len(rows) <= 60 else []:
        try:
            x = (fmp_bank.try_bank("profile", "symbol=" + urllib.parse.quote(r["symbol"])) or [{}])[0]
        except Exception:  # noqa: BLE001
            return rows
        r["name"], r["exchange"] = x.get("companyName"), x.get("exchange")
        cap, price = x.get("marketCap"), x.get("price")
        if isinstance(cap, (int, float)) and isinstance(price, (int, float)) and price > 0:
            r["marketCap"] = round(cap * r["price"] / price)
    return rows


def _price_change(symbol):
    """FMP's stock-price-change row made of the banked daily history."""
    import fmp_bank
    rows = [r for r in fmp_bank.walker("historical-price-eod-full", symbol) or [] if isinstance(r, dict) and r.get("date") and _close(r)]
    if len(rows) < 2:
        return None
    last, c = datetime.fromisoformat(str(rows[0]["date"])[:10]), _close(rows[0])

    def back(**k):
        want = (last - timedelta(**k)).date().isoformat()
        return next((r for r in rows if str(r["date"])[:10] <= want), None)
    at = {"1D": rows[1], "5D": rows[5] if len(rows) > 5 else None, "1M": back(days=30), "3M": back(days=91), "6M": back(days=182), "1Y": back(days=365), "3Y": back(days=1096),
          "5Y": back(days=1826), "10Y": back(days=3652), "ytd": next((r for r in rows if str(r["date"])[:4] < str(last.year)), None), "max": rows[-1]}
    return {"symbol": symbol, **{k: round(100 * (c / _close(r) - 1), 5) if r else None for k, r in at.items()}}, str(rows[0]["date"])[:10]


def last_good(url):
    """(bytes, as_of) from the banks whatever their age, for a request FMP refuses; None when they hold nothing for it."""
    import fmp_bank
    if _ctl.get("last_good_s", 0.0) > LAST_GOOD_CAP_S:
        return None
    u = urllib.parse.urlparse(url)
    if not u.path.startswith("/stable/"):
        return None
    path, t0 = u.path[len("/stable/"):].strip("/"), time.time()
    q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
    q.pop("apikey", None)
    head, rows = _head(path), None
    as_of = None
    try:
        if str(q.pop("page", "0")) not in ("0", ""):
            rows = []                                    # the first page already carried everything the bank holds
        elif head in QUOTES:
            names = [s.strip() for s in str(q.get("symbols") or q.get("symbol") or "").split(",") if s.strip()][:LAST_GOOD_BATCH]
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(12) as ex:
                rows = _named([r for r in ex.map(_last_quote, names) if r])
            as_of = max((r["asOf"] for r in rows), default=None)
            if head.endswith("short"):
                rows = [{k: r[k] for k in ("symbol", "price", "change", "volume")} for r in rows]
        elif head == "stock-price-change" and q.get("symbol"):
            got = _price_change(q["symbol"])
            rows, as_of = ([got[0]], got[1]) if got else (None, None)
        elif head in DAY_FILES:
            day = datetime.fromisoformat(str(q.get("date") or datetime.now(timezone.utc).date().isoformat())[:10])
            for i in range(6):
                as_of = (day - timedelta(days=i)).date().isoformat()
                rows = fmp_bank.walker(head, day=as_of)
                if rows:
                    break
        elif head in CALENDARS:
            lo, hi = str(q.get("from") or "")[:10], str(q.get("to") or "")[:10]
            if lo and hi and lo <= hi:
                y, m, rows = int(lo[:4]), int(lo[5:7]), []
                while "%04d-%02d" % (y, m) <= hi[:7]:
                    rows += fmp_bank.walker(head, day="%04d-%02d" % (y, m)) or []
                    y, m = (y, m + 1) if m < 12 else (y + 1, 1)
                rows = _window(rows, q)
        elif head in TODAY_LISTS:
            rows = fmp_bank.walker(head)
            if isinstance(rows, list) and (q.get("from") or q.get("to")):
                rows = _window(rows, q)
        else:
            if head in STATEMENT_HEADS and not str(q.get("limit") or "").isdigit():
                q["limit"] = "12"
            fmp_bank.reset_last_answer()
            rows = fmp_bank.try_bank(path, urllib.parse.urlencode({k: v for k, v in q.items() if k not in ("from", "to")}))
            if rows is not None:
                meta = fmp_bank._LAST.get("meta") or {}
                as_of = (_newest_date(rows) if head in PRICE_HEADS else None) or meta.get("pulled_at") or meta.get("as_of") or fmp_bank.as_of()
                rows = _window(rows, q)
    except Exception:  # noqa: BLE001
        STATS["errors"] += 1
        rows = None
    _ctl["last_good_s"] = _ctl.get("last_good_s", 0.0) + time.time() - t0
    if not rows:
        return None
    STATS["last_good"] += 1
    if STATS["last_good"] == 1:
        print("[fmp-bankfirst] FMP refuses the account: the banks answer with the last rows they hold (first: %s, as of %s)" % (head, as_of))
    return json.dumps(rows, separators=(",", ":"), default=str).encode("utf-8"), str(as_of or "")[:10]


def _headers(n, source="fmp-bank"):
    """A real http.client.HTTPMessage (email.message.Message): .get / .get_all / .get_content_charset /
    .get_content_type / .items / ['X'] / `in` all behave as they do on a live response."""
    h = HTTPMessage()
    h["Content-Type"] = "application/json; charset=utf-8"
    h["Content-Length"] = str(n)
    h["X-JH-Source"] = source
    return h


class _Resp(io.BytesIO):
    """Enough of an http.client.HTTPResponse for the fleet's call sites (surveyed 2026-10-25 across aws/lambdas): read()
    / read1 / readline / json.load(resp), status / code / reason / msg, getcode(), geturl(), headers.get(...),
    headers.get_all(...), headers.get_content_charset(), info(), length, context-manager.  No Content-Encoding header:
    the body is plain JSON bytes, so gzip branches at call sites stay cold."""

    status = 200
    code = 200
    reason = "OK"
    version = 11
    chunked = False
    debuglevel = 0

    def __init__(self, body, url, source="fmp-bank"):
        super().__init__(body)
        self.url = url
        self.length = len(body)
        self.headers = _headers(len(body), source)
        self.msg = self.headers
        self.fp = self

    def getcode(self):
        return 200

    def getheader(self, name, default=None):
        return self.headers.get(name, default)

    def getheaders(self):
        return list(self.headers.items())

    def geturl(self):
        return self.url

    def info(self):
        return self.headers

    def isclosed(self):
        return self.closed

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.close()
        return False


def _last_good_answer(target):
    """The banks' last rows as a response, when FMP refuses the account; None when they hold nothing for the request."""
    try:
        old = last_good(target)
    except Exception:  # noqa: BLE001
        STATS["errors"] += 1
        return None
    if old is None:
        return None
    resp = _Resp(old[0], target, "fmp-bank-last-good")
    resp.headers["X-JH-As-Of"] = old[1]
    return resp


def _urlopen(url, data=None, timeout=None, *args, **kwargs):
    real, ours, target = _installed["real"], False, ""
    try:
        target = url.full_url if isinstance(url, urllib.request.Request) else str(url)
        if data is None and "financialmodelingprep.com/stable/" in target:
            ours = True
            body = answer(target)
            if body is not None:
                import fmp_bank
                return _Resp(body, target, "sec-fundamentals" if _own(fmp_bank._LAST.get("key")) else "fmp-bank")
            old = _last_good_answer(target) if fmp_guard.held() else None
            if old is not None:
                return old
        else:
            STATS["passthrough"] += 1
    except Exception:  # noqa: BLE001
        STATS["errors"] += 1
    if timeout is not None:
        args = (timeout,) + args
    try:
        return real(url, data, *args, **kwargs)
    except urllib.error.HTTPError as e:
        old = _last_good_answer(target) if ours and e.code == 429 and fmp_guard.held() else None      # the request that found out
        if old is None:
            raise
        return old


def install():
    if _installed["done"]:
        return
    if os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "") in NEVER_INSTALL_IN or os.environ.get("FMP_BANKFIRST_DISABLE") == "1":
        return
    fmp_guard.install()
    _installed["real"] = urllib.request.urlopen
    urllib.request.urlopen = _urlopen
    _installed["done"] = True


def uninstall():
    if _installed["done"] and _installed["real"]:
        urllib.request.urlopen = _installed["real"]
    _installed["done"] = False


def print_stats(prefix="[fmp-bankfirst]"):
    print("%s hits=%d own=%d tail=%d last_good=%d stale=%d misses=%d unshaped=%d passthrough=%d bypassed=%d errors=%d bank_time=%.1fs%s" % (
        prefix, STATS["hits"], STATS.get("own", 0), STATS["tail"], STATS["last_good"], STATS["stale"], STATS["misses"], STATS["unshaped"], STATS["passthrough"], STATS["bypassed"], STATS["errors"],
        _ctl["bank_time"], (" off=%s" % _ctl["off"]) if _ctl["off"] else ""))
