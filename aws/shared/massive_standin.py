"""massive_standin - answer a Massive (Polygon) request from the warehouse when Massive will not.

Massive is about to close the account (Khalid, 2026-11-29).  About 130 engines build their own urllib requests to
api.polygon.io / api.massive.com.  After install() (polygon_bankfirst.install() calls it; an engine whose own file is
another lane's gets it through its entry module, source/massive_door.py), every urllib request to those two hosts goes
through one place:

    mode "auto" (the default)   Massive is asked as before.  Only when it REFUSES (HTTP 401 / 402 / 403) is the request
                                answered from the warehouse, in Massive's own envelope.  Nothing changes while it answers.
    mode "off"                  Massive is not asked at all: the warehouse answers, or the caller gets the HTTP 403 it
                                would get from a closed account.  This is the day the account ends, and the rehearsal.
                                One kind is refused as "not found" (HTTP 404) instead: the bars of ONE name the
                                warehouse does not keep.  A 403 there would say more than is true - the corporate
                                actions engine reads a 403 on an old session as the floor of the whole account's
                                history and stops asking for every other ticker's older dividends (ops 6806).
    mode "live"                 this module does nothing.
    mode "first"                the warehouse is asked FIRST; only what it cannot answer goes to Massive, as before.
                                The engines run on the new sources while Massive is still there for the rest
                                (Khalid, 2026-12-02: "rewire the engines to the new sources instead of massive"), so
                                the day the account ends only the leftovers are refused.

The mode is one small object, read at most every five minutes:  data/warm/polygon-full/_switch.json  {"massive": "off"}
(env MASSIVE_STANDIN_MODE overrides it).  A missing or unreadable switch means "auto".  The switch may name the
functions it is for - {"massive": "first", "only": ["justhodl-a", "justhodl-b"]} - and every other function stays "auto".
    {"massive": "first", "except": ["justhodl-c"]} is every engine but the ones named (they stay in auto).

What the warehouse answers (anything else is not answered):
    /v2/aggs/ticker/<T>/range/1/day/<from>/<to>, /v2/aggs/ticker/<T>/prev, /v2/aggs/ticker/<T>/range/1/month/<from>/<to>
        stocks and funds   the FMP price bank's own daily rows + today's forming bar (a month is its days put together);
                           a ticker's own file is refreshed when its turn comes, so the sessions it has not caught up
                           with are taken from the whole-market day files, which are written once a night for everyone
                           adjusted=false: the same rows multiplied back by the splits executed after each day, when the
                           ticker's whole split history is on the shelf; without it there is no answer
        C:<pair>           the FMP price bank's currency rows;  I:<index> its index rows;  X:<coin> a coin's rows
        O:<contract>       the options bank
    /v2/aggs/grouped/locale/us/market/stocks/<date>     the whole-market file the warehouse holds for that session
        (the same file is a stock's previous close: /prev answers from it for every ticker it holds)
    /v2/snapshot/locale/us/markets/stocks/tickers[/<T>], /gainers, /losers   today's forming bars + the session before
    /v3/snapshot/options/..., /v3/reference/options/contracts   the options bank (aws/shared/options_bank_read.py)
    /v3/reference/tickers?market=..., /v3/reference/tickers/<T>, /v1/related-companies/<T>
        the list, the details and the related companies as banked (market_cap worked again from the newest close)
    /v3/reference/dividends?ticker=<T>, /v3/reference/splits?ticker=<T>   a ticker's whole history from the shelf
    /v2/aggs/grouped/locale/global/market/crypto|fx/<date>   the whole-market coin / currency file kept for that day
    /v2/reference/news[?ticker=<T>]   the articles of the three publishers Massive carries (Zacks, The Motley Fool,
        GlobeNewswire) as the FMP bank keeps FMP's news a day at a time; no insights, no keywords, no author

Reference answers are looked for on the shelf first (data/warm/massive-standin/<dataset>/..., written in Massive's own
shapes by top-up banks, so they stay fresh after Massive is gone) and then in the Polygon bank's verbatim copy.  A list or
a details object older than REFERENCE_STALE_DAYS is not an answer.

News is a day's file at a time: the bank writes it once, late in the evening UTC, so the newest article can be a day old.

No provider is asked here: every answer is read from the bucket.  A stand-in answer carries a top-level "stand_in"
block naming where it came from; its bars carry no vw and no n (the sources do not have them).  Any failure inside this
module falls through to the caller's own request.

install(leave=...) takes a rule naming requests this module never touches.  evidence_request is one: a lane that files
a provider's own bytes as evidence must get Massive's answer or Massive's refusal, never a stand-in filed under its name.
"""
from __future__ import annotations

import base64
import gzip
import hashlib
import io
import json
import os
import re
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http.client import HTTPMessage

VERSION = "1.9.0"   # 1.9.0 (2026-12-24): a session the warehouse has no whole-market file for is answered from Khalid's Sharadar bank (private backup, server side only); 1.8.0 (2026-12-06): a day without a session is answered as Massive answers it (no results), a coin's day is handed out only once it is finished at its source, the switch may give a function a mode of its own, "off" says what it withheld; 1.7.0 (2026-12-03): a coin's volume is brought to the level of Massive's venues (the coin bank's factor); 1.6.0: an evidence lane's request is never answered here; the switch's "except"; 1.5.0: mode "first"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SWITCH_KEY = "data/warm/polygon-full/_switch.json"
FMP_ROOT = "data/warm/fmp/historical-price-eod-full/"
EXCHANGE_ROOT = "data/warm/exchange-bars/"            # coins and crosses the FMP price bank does not keep (same row shape)
TODAY_KEY = "data/warm/polygon-full/today.json.gz"
GROUPED_KEY = "data/warm/polygon-full/grouped/%s/%s.json.gz"
# Khalid, 2026-12-15: "You should also use sharadar as a backup source for data since we already pay for it anyway".
# His Sharadar bank keeps every US stock (SEP) and fund (SFP) each session: {ticker: [o, h, l, c, v, closeadj, closeunadj]},
# split-adjusted; put back to the prices as traded so the rows sit beside the warehouse's.  Private, read here only.
US_EOD_GROUPED_KEY = "data/warm/us-eod/grouped/%s/%s.json.gz"     # justhodl-us-eod's own build of the session, before Sharadar
SHARADAR_DAY_KEYS = ("sharadar-bank/sep/d/%s/%s.json.gz", "sharadar-bank/sfp/d/%s/%s.json.gz")
REFUSALS = (401, 402, 403)
STALE_DAYS = 5                    # a series whose newest row is older than this is not an answer for a window reaching today
MODES = ("auto", "off", "live", "first")
NEVER_INSTALL_IN = {"justhodl-polygon-full", "justhodl-polygon-eod", "justhodl-polygon-bank", "justhodl-tv-bars", "justhodl-provider-catalog",
                    "justhodl-provider-coverage", "justhodl-polygon-today", "justhodl-us-eod", "justhodl-options-bank"}
INDEX = {"SPX": "^GSPC", "NDX": "^NDX", "VIX": "^VIX", "DJI": "^DJI", "RUT": "^RUT", "COMP": "^IXIC", "TNX": "^TNX", "DXY": "DX-Y.NYB"}
STATS = {"first": 0, "sent_on": 0, "off": 0, "withheld": 0, "asked": 0, "refused": 0, "stood_in": 0, "no_answer": 0, "errors": 0, "bars": 0, "grouped": 0, "snapshot": 0, "options": 0, "reference": 0}
HOST_RE = re.compile(r"^https://api\.(?:polygon\.io|massive\.com)/")
RANGE_RE = re.compile(r"^/v2/aggs/ticker/([^/]+)/range/(\d+)/([a-z]+)/([^/]+)/([^/]+)/?$")
PREV_RE = re.compile(r"^/v2/aggs/ticker/([^/]+)/prev/?$")
GROUPED_RE = re.compile(r"^/v2/aggs/grouped/locale/us/market/stocks/(\d{4}-\d{2}-\d{2})/?$")
SNAP_RE = re.compile(r"^/v2/snapshot/locale/us/markets/stocks/(tickers|gainers|losers)(?:/([A-Za-z0-9.\-]+))?/?$")
OPTION_RE = re.compile(r"^/v3/snapshot/options/|^/v3/reference/options/contracts/?$")
SHELF_ROOT = "data/warm/massive-standin/"             # top-up banks write here in Massive's own shapes; looked at before the Polygon bank
BANK_ROOT = "data/warm/polygon-bank/"                 # the Polygon bank's verbatim copies
NO_SESSION_DOCS = (("data/warm/polygon-full/manifest.json", "holidays", "the whole-market bank"),     # where a day without a session is written down
                   ("data/warm/us-eod/manifest.json", "no_session", "the FMP day-file bank"))
REFERENCE_STALE_DAYS = 45         # a ticker list or a details object older than this is not an answer
RELATED_STALE_DAYS = 180          # related companies move slowly
LISTS = {"stocks": "tickers-stocks-active", "crypto": "tickers-crypto", "fx": "tickers-fx", "indices": "tickers-indices"}
DETAILS_RE = re.compile(r"^/v3/reference/tickers/([A-Za-z0-9.\-:]{1,24})/?$")
TICKERS_RE = re.compile(r"^/v3/reference/tickers/?$")
RELATED_RE = re.compile(r"^/v1/related-companies/([A-Za-z0-9.\-]{1,16})/?$")
ACTIONS_RE = re.compile(r"^/v3/reference/(dividends|splits)/?$")
GLOBAL_RE = re.compile(r"^/v2/aggs/grouped/locale/global/market/(crypto|fx)/(\d{4}-\d{2}-\d{2})/?$")
NEWS_RE = re.compile(r"^/v2/reference/news/?$")
NEWS_ROOT = "data/warm/fmp/"                          # the FMP bank keeps FMP's news feeds a day at a time: <feed>/<day>.json.gz
NEWS_FEEDS = ("news-stock-latest", "news-press-releases-latest")
# Massive's news is three publishers (ops 7175: 2,000 of its newest 2,000 articles).  FMP's feed is ten times as wide; an
# engine that counts what a month of news says must be handed the same kind of month, so only these three are answered.
NEWS_PUBLISHERS = {"zacks.com": ("Zacks Investment Research", "https://www.zacks.com/"),
                   "fool.com": ("The Motley Fool", "https://www.fool.com/"),
                   "globenewswire.com": ("GlobeNewswire Inc.", "https://www.globenewswire.com")}
NEWS_DAYS = 35                    # the furthest back a request with a from-date is read
NEWS_TICKER_DAYS = 14             # one ticker's news without a from-date
NEWS_DEFAULT_DAYS = 7             # the newest news without a from-date
NEWS_STALE_DAYS = 3               # no day file newer than this: the feed stopped, no answer
ACTION_DATE = {"dividends": "ex_dividend_date", "splits": "execution_date"}
ACTION_SORTS = {"dividends": ("ex_dividend_date", "pay_date", "record_date", "declaration_date", "cash_amount"), "splits": ("execution_date",)}
_installed = {"done": False, "real": None, "leave": None}
_switch = {"at": 0.0, "mode": "auto"}
_said = {"refused": False}
# A coin's volume.  The sources keep a coin's DOLLARS traded WORLDWIDE; Massive's v is COINS traded on ITS venues: 31 times
# less at the median coin, 1.3 to 399 times across coins (ops 7191, 307 coins).  An engine that keeps its own coin series
# and adds a day at a time would see that step as a volume spike.  justhodl-exchange-bars measures, coin by coin, Massive's
# figure over the worldwide one on the days both hold (the median), and keeps the factors on the shelf; they stand when
# Massive's files stop.  A coin's volume here is the worldwide figure times its factor (the market's own factor for a coin
# that has none), and the answer says so.
# Rehearsed on what the bucket holds (ops 7193, 68 coins): 1.006 of Massive's level at the median coin, 25.8 without it.
SCALE_KEY = SHELF_ROOT + "_index/coin-volume-scale.json.gz"
# A coin's FINISHED day.  FMP fills a coin's daily row in after the day has ended: read twenty minutes after midnight UTC,
# the row of the day just over carried 29-56% of the dollars it carries a day later, and a close 0.4% off (ops 7270, 7271:
# ten large coins, four days).  Massive's bar of that day is final at midnight.  So a coin's row is handed out only when the
# file that holds it was written at least this many hours after the day ended; the newer rows are withheld and the answer
# says so.  The switch object may carry another figure ("coin_day_final_after_hours") once the source's hour is measured
# and the coin bank runs after it - no deploy needed.
COIN_SETTLE_HOURS = 20.0
# Rehearsed on the real warehouse (ops 7270, 2026-12-06): 25 coins, 123 bars beside Massive's own, none an unfinished day;
# the year's 8 holidays answered with Massive's own counts; off: a kept name answered, an unkept one 404, an option chain 403.
# The importers' own tests pass on the runner too, where the live switch is read (ops 7276).
_withheld = {}                   # coin symbol -> the first day withheld from its rows as read (for the answer's label)
SCALE_MAX = 5.0
_scale = {"at": 0.0, "doc": None}
# Lanes that retain a provider's answer as that provider's own original bytes ask under these names.  Whatever the mode,
# such a request gets Massive's answer or Massive's refusal: a warehouse answer must never be retained as Massive's.
#   JustHodl-SourceEvidence/1.0       justhodl-daily-report-v3 (daily_market_store.py; it names the warehouse itself)
#   JustHodl-native-prices/1.0        justhodl-tradingview (price_io.py)
#   JustHodl-ProspectiveResearch/1.0  justhodl-prospective-evaluator
# Proven on the real network in modes first and off (ops 7180, 2026-12-03): each got Massive's own bytes.
EVIDENCE_AGENTS = ("JustHodl-SourceEvidence/1.0", "JustHodl-native-prices/1.0", "JustHodl-ProspectiveResearch/1.0")
_left = set()                    # kinds of request this container sent on to Massive in mode "first" (each said once)
LEFT_SAID_MAX = 8
_series_cache: dict = {}
_doc_cache: dict = {}
_object_cache: dict = {}
_news_cache: dict = {}
_market_cache: dict = {}
PREV_STAMP_HOURS = 4              # Massive stamps a stock's previous close at 04:00 New York of its session (ops 7177); a range's day bar at midnight
_MAX_SERIES = 24
_S3 = None


def _s3():
    global _S3
    if _S3 is None:
        import boto3
        _S3 = boto3.client("s3", region_name="us-east-1")
    return _S3


def _raw_at(key):
    """(the object's bytes, when it was written) or (None, None)."""
    try:
        got = _s3().get_object(Bucket=BUCKET, Key=key)
        body, written = got["Body"].read(), got.get("LastModified")
    except Exception:  # noqa: BLE001
        return None, None
    try:
        return (gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body), (written if isinstance(written, datetime) else None)
    except Exception:  # noqa: BLE001
        return None, None


def _raw(key):
    return _raw_at(key)[0]


def _coin_settle_hours():
    doc = _doc(SWITCH_KEY, 300)
    v = doc.get("coin_day_final_after_hours") if isinstance(doc, dict) else None
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) and 0 <= v <= 72 else COIN_SETTLE_HOURS


def _finished_by(day_iso, written, hours):
    """Was the day over for `hours` when the file was written?  Nothing known about the writing: nothing is withheld."""
    if written is None:
        return True
    try:
        return (written - timedelta(hours=hours)).date() > datetime.strptime(day_iso, "%Y-%m-%d").date()
    except (TypeError, ValueError):
        return True


def _doc(key, ttl):
    now = time.time()
    hit = _doc_cache.get(key)
    if hit and now - hit[0] < ttl:
        return hit[1]
    raw = _raw(key)
    try:
        val = json.loads(raw) if raw else None
    except Exception:  # noqa: BLE001
        val = None
    if len(_doc_cache) >= 8:
        _doc_cache.pop(next(iter(_doc_cache)))
    _doc_cache[key] = (now, val)
    return val


def mode(now=None):
    """auto | off | live | first.  The environment first, then the switch object (read at most every five minutes).  A
    switch that names functions ("only") is for those functions alone: every other one runs in auto; "except" leaves the
    named ones in auto; "modes" gives a function a mode of its own ({"massive": "off", "modes": {"an-engine": "first"}}:
    everyone off, that engine still sends on to Massive what the warehouse does not hold) and is read last."""
    env = (os.environ.get("MASSIVE_STANDIN_MODE") or "").strip().lower()
    if env in MODES:
        return env
    now = now if now is not None else time.time()
    if now - _switch["at"] > 300:
        _switch["at"] = now
        got = "auto"
        raw = _raw(SWITCH_KEY)
        if raw:
            try:
                doc = json.loads(raw) or {}
                got = str(doc.get("massive") or "auto").lower()
                only = doc.get("only")
                me = os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "")
                if only is not None and me not in (only if isinstance(only, list) else []):
                    got = "auto"
                if isinstance(doc.get("except"), list) and me in doc["except"]:
                    got = "auto"
                own = doc.get("modes")
                if isinstance(own, dict) and str(own.get(me) or "").lower() in MODES:
                    got = str(own[me]).lower()
            except Exception:  # noqa: BLE001
                got = "auto"
        _switch["mode"] = got if got in MODES else "auto"
    return _switch["mode"]


# ----------------------------------------------------------------------------------------------- clocks
def _new_york_offset(at):
    year = at.year
    march = datetime(year, 3, 8, 7, tzinfo=timezone.utc)
    march += timedelta(days=(6 - march.weekday()) % 7)
    november = datetime(year, 11, 1, 6, tzinfo=timezone.utc)
    november += timedelta(days=(6 - november.weekday()) % 7)
    return timedelta(hours=4 if march <= at < november else 5)


def _midnight_ms(day_iso, kind):
    """Massive stamps a daily bar at the start of its day: New York's midnight for a stock, Chicago's for an index
    (an hour later), UTC's for a coin or a pair.  Measured against Massive's own bars, ops 7135 and 7136."""
    at = datetime.strptime(day_iso, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    if kind in ("stock", "index"):
        at += _new_york_offset(at + timedelta(hours=12)) + (timedelta(hours=1) if kind == "index" else timedelta(0))
    return int(at.timestamp()) * 1000


def _last_completed_session(now):
    d = now.date()
    if now.hour * 60 + now.minute < 21 * 60 + 30:
        d -= timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def _day_before_new_yorks(now):
    """Massive's "previous close" is the newest session before New York's own calendar day (it turns at New York's
    midnight, not at the close): measured 2026-12-01 23:09 UTC, when /prev still gave Monday's bar."""
    return ((now - _new_york_offset(now)).date() - timedelta(days=1))


def _date_arg(v):
    s = str(v)
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return datetime.strptime(s, "%Y-%m-%d").date()
    if s.isdigit():
        n = int(s)
        return datetime.fromtimestamp(n / (1000.0 if n > 10 ** 11 else 1.0), tz=timezone.utc).date()
    raise ValueError(s)


# ----------------------------------------------------------------------------------------------- daily bars
def source_of(ticker):
    """Massive's ticker -> (kind, the price bank's symbol), or None.  kind: stock | pair | index | coin."""
    t = str(ticker)
    if t.startswith("C:"):
        return ("pair", t[2:].replace("-", "")) if re.fullmatch(r"C:[A-Z]{3}-?[A-Z]{3}", t) else None
    if t.startswith("X:"):
        return ("coin", t[2:].replace("-", "")) if re.fullmatch(r"X:[A-Z0-9]{2,10}-?USD[TC]?", t) else None
    if t.startswith("I:"):
        return ("index", INDEX[t[2:]]) if t[2:] in INDEX else None
    if ":" in t or not re.fullmatch(r"[A-Z][A-Z0-9]{0,6}(?:[.\-][A-Z]{1,2})?", t):
        return None
    return "stock", t.replace(".", "-")


def _key_name(symbol):
    return "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in str(symbol)) + ".json.gz"


def _series(kind, symbol):
    """[(date, o, h, l, c, v)] oldest first from the price bank (a coin or a cross: the exchange-bars folder when the
    price bank has none), or None.  Kept small: tuples, at most _MAX_SERIES of them a container."""
    now = time.time()
    hit = _series_cache.get(symbol)
    if hit and now - hit[0] < 900:
        return hit[1]
    rows = None
    for root in ((FMP_ROOT, EXCHANGE_ROOT) if kind in ("coin", "pair") else (FMP_ROOT,)):
        raw, written = _raw_at(root + _key_name(symbol))
        if not raw:
            continue
        try:
            doc = json.loads(raw)
        except Exception:  # noqa: BLE001
            continue
        got = doc if isinstance(doc, list) else (doc or {}).get("rows") or (doc or {}).get("historical") or (doc or {}).get("data") or []
        out = {}
        for x in got:
            if not isinstance(x, dict):
                continue
            d, c = str(x.get("date") or "")[:10], x.get("close")
            if len(d) == 10 and isinstance(c, (int, float)) and not isinstance(c, bool) and c > 0:
                f = lambda k: x.get(k) if isinstance(x.get(k), (int, float)) and not isinstance(x.get(k), bool) else None    # noqa: E731
                out[d] = (d, f("open"), f("high"), f("low"), c, f("volume"))
        if out:
            rows = [out[d] for d in sorted(out)]
            if kind == "coin":
                hours = _coin_settle_hours()
                done = [r for r in rows if _finished_by(r[0], written, hours)]      # the rows are in day order: a prefix
                _withheld.pop(symbol, None)
                if len(done) < len(rows):
                    if len(_withheld) >= 64:
                        _withheld.pop(next(iter(_withheld)))
                    _withheld[symbol] = rows[len(done)][0]
                    rows = done
                if not rows:
                    rows = None
                    continue                           # nothing finished in this file: the next shelf, or no answer
                k, _whose = _coin_scale(symbol)
                if k:                                  # the worldwide figure at the level of Massive's venues
                    rows = [(r[0], r[1], r[2], r[3], r[4], None if r[5] is None else r[5] * k) for r in rows]
            break
    if len(_series_cache) >= _MAX_SERIES:
        _series_cache.pop(next(iter(_series_cache)))
    _series_cache[symbol] = (now, rows)
    return rows


def _coin_scale(symbol):
    """(factor, whose) for a coin's volume: its own factor, else the market's, else (None, None).  Read once an hour."""
    now = time.time()
    if now - _scale["at"] > 3600:
        _scale["at"] = now
        raw = _raw(SCALE_KEY)
        try:
            doc = json.loads(raw) if raw else None
        except Exception:  # noqa: BLE001
            doc = None
        _scale["doc"] = doc if isinstance(doc, dict) else None
    doc = _scale["doc"] or {}
    for whose, hit in (("its own", (doc.get("coins") or {}).get(symbol)), ("the market's", doc.get("market"))):
        k = hit.get("k") if isinstance(hit, dict) else None
        if isinstance(k, (int, float)) and not isinstance(k, bool) and 0 < k <= SCALE_MAX:
            return float(k), whose
    return None, None


def _forming(ticker):
    """Today's forming bar of a stock from the forming-bar file: (date, o, h, l, c, v) or None."""
    doc = _doc(TODAY_KEY, 120)
    if not isinstance(doc, dict) or not isinstance(doc.get("rows"), dict):
        return None
    row = doc["rows"].get(ticker)
    if not isinstance(row, list) or len(row) < 5 or not row[3]:
        return None
    return (str(doc.get("session"))[:10], row[0], row[1], row[2], row[3], row[4])


def _bar(row, kind, ticker=None, later_ms=0):
    v = None if kind == "index" else row[5]
    if kind == "coin" and v is not None:
        v = round(v / row[4], 6)                      # the sources keep a coin's DOLLARS traded; Massive's v is coins
    d = {"v": v, "o": row[1], "c": row[4], "h": row[2], "l": row[3], "t": _midnight_ms(row[0], kind) + later_ms}
    d = {k: v for k, v in d.items() if v is not None}
    return {"T": ticker, **d} if ticker else d


def _bars_body(ticker, rows, source, kind, with_ticker=False, adjusted=True, later_ms=0):
    out = [_bar(r, kind, ticker if with_ticker else None, later_ms) for r in rows]
    body = {"ticker": ticker, "queryCount": len(out), "resultsCount": len(out), "adjusted": adjusted, "results": out, "status": "OK",
            "request_id": "bank-" + hashlib.sha256(("%s|%d|%s" % (ticker, len(out), rows[-1][0] if rows else "")).encode()).hexdigest()[:16],
            "count": len(out), "stand_in": {"source": source, "newest": rows[-1][0] if rows else None, "not_carried": ["vw", "n"]}}
    if kind == "coin":
        late = _withheld.get((source_of(ticker) or (None, ""))[1])
        if late:
            body["stand_in"]["withheld"] = "%s and later: not a finished day at the source when its file was written (a coin's day counts %g h after it ends)" % (late, _coin_settle_hours())
        k, whose = _coin_scale((source_of(ticker) or (None, ""))[1])
        body["stand_in"]["volume"] = ("dollars traded worldwide / the close, times %s (%s factor): the level of Massive's venues" % (("%.6g" % k), whose)) if k else \
            "dollars traded worldwide / the close; no factor is kept, so NOT at the level of Massive's venues"
    return json.dumps(body, separators=(",", ":")).encode("utf-8")


def _aggs(path, q, now):
    m = RANGE_RE.match(path)
    prev = PREV_RE.match(path) if not m else None
    ticker = urllib.parse.unquote((m or prev).group(1))
    if ticker.startswith("O:"):
        return None                                   # the caller hands option contracts to the options bank
    how = str(q.get("adjusted", "true")).lower()
    if how not in ("true", "1", "false", "0") or set(q) - {"adjusted", "sort", "limit"}:
        return None
    adjusted = how in ("true", "1")
    src = source_of(ticker)
    if not src:
        return None
    kind, symbol = src
    rows = _series(kind, symbol)
    if not rows:
        return None
    rows = list(rows)
    source = "fmp-price-bank"
    from_day_files, forming_day = set(), None
    if kind == "stock":
        caught_up = _newest_sessions(ticker, rows[-1][0], now)
        if caught_up:
            rows += caught_up
            source = "fmp-price-bank+day-files"
            from_day_files = {r[0] for r in caught_up}
        forming = _forming(ticker)
        if forming and forming[0] > rows[-1][0]:
            rows.append(forming)
            source += "+forming-bar"
            forming_day = forming[0]

    def read_from(label, given):
        """The answer's label names only the files whose rows are IN it (ops 7187: a window ending yesterday said
        "+forming-bar" because today's row had been read, then cut off by the window)."""
        held = {r[0] for r in given}
        if not from_day_files & held:
            label = label.replace("+day-files", "")
        if forming_day not in held:
            label = label.replace("+forming-bar", "")
        return label
    if kind == "pair":
        rows = [r for r in rows if datetime.strptime(r[0], "%Y-%m-%d").weekday() != 5]      # Massive writes no Saturday bar for a pair
        if not rows:
            return None
    if not adjusted and kind == "stock":
        rows = _as_traded(ticker, rows)
        if rows is None:
            return None
        source += " x splits"
    last_session = _last_completed_session(now) if kind in ("stock", "index") else (now - timedelta(days=1)).date()
    newest = datetime.strptime(rows[-1][0], "%Y-%m-%d").date()
    if prev:
        before = _day_before_new_yorks(now) if kind in ("stock", "index") else last_session
        done = [r for r in rows if r[0] <= before.isoformat()]
        if kind == "stock" and adjusted:
            # the whole-market day file IS the previous close of every ticker it holds (ops 7177 and 7178: Massive's own
            # bar on every name asked); a ticker's own file can carry another close for the same session (BRK.B 574.46 / 573.72)
            market, day = _session_before((before + timedelta(days=1)).isoformat())
            row = market.get(ticker)
            if row is not None and (before - datetime.strptime(day, "%Y-%m-%d").date()).days <= STALE_DAYS and (not done or day >= done[-1][0]):
                done, source = [(day,) + tuple(row)], "whole-market day file"
        if not done or (before - datetime.strptime(done[-1][0], "%Y-%m-%d").date()).days > STALE_DAYS:
            return None
        if kind == "coin" and _withheld.get(symbol) and _withheld[symbol] <= before.isoformat():
            return None                               # the day before today is not finished at the source: an older bar is not "the previous close"
        return _bars_body(ticker, done[-1:], read_from(source, done[-1:]), kind, with_ticker=True, adjusted=adjusted,
                          later_ms=PREV_STAMP_HOURS * 3600 * 1000 if kind == "stock" else 0)
    _t, mult, span, a, b = m.groups()
    if mult != "1" or span not in ("day", "month") or (span == "month" and kind not in ("stock", "index")):
        return None
    try:
        d_from, d_to = _date_arg(a), _date_arg(b)
        limit = int(q.get("limit") or 5000)
    except ValueError:
        return None
    sort = str(q.get("sort", "asc")).lower()
    if limit < 1 or limit > 50000 or d_from > d_to or sort not in ("asc", "desc"):
        return None
    if d_to >= last_session and (last_session - newest).days > STALE_DAYS:
        return None                                   # the series stopped: not an answer for a window reaching today
    if d_to < last_session and newest < d_to and (d_to - newest).days > STALE_DAYS:
        return None
    lo, hi = d_from.isoformat(), d_to.isoformat()
    if span == "month":
        # Massive widens the window to whole months.  Its limit counts the days read, ours the months given: the same
        # answer whenever the limit covers the window (the callers ask for 5000)
        days = [r for r in rows if lo[:7] <= r[0][:7] <= hi[:7]]
        sel = _months(days)
        source = read_from(source, days) + ", days put together"
    else:
        sel = [r for r in rows if lo <= r[0] <= hi]
        source = read_from(source, sel)
        if kind == "coin" and not sel and _withheld.get(symbol) and hi >= _withheld[symbol]:
            return None                               # every day asked is one withheld as unfinished: "no bars" would not be true
    if sort == "desc":
        sel.reverse()
    return _bars_body(ticker, sel[:limit], source, kind, adjusted=adjusted)


def _market_day(day_iso):
    """{ticker: (o, h, l, c, v)} of one whole-market day file, kept small (the parsed file itself is let go), or None when
    the warehouse has no file for the day."""
    hit = _market_cache.get(day_iso)
    if hit and time.time() - hit[0] < 3600:
        return hit[1]
    out, raw = None, (_raw(GROUPED_KEY % (day_iso[:4], day_iso)) or _raw(US_EOD_GROUPED_KEY % (day_iso[:4], day_iso))
                      or _sharadar_grouped(day_iso))
    if raw:
        try:
            doc = json.loads(raw)
            if isinstance(doc, dict) and doc.get("results"):
                out = {r.get("T"): (r.get("o"), r.get("h"), r.get("l"), r.get("c"), r.get("v")) for r in doc["results"] if isinstance(r, dict) and r.get("c")}
        except Exception:  # noqa: BLE001
            out = None
    if len(_market_cache) >= 9:
        _market_cache.pop(next(iter(_market_cache)))
    _market_cache[day_iso] = (time.time(), out or None)
    return out or None


def _newest_sessions(ticker, newest, now):
    """The ticker's rows of the whole-market day files for the sessions after its own file's newest row, oldest first.
    A ticker's own file is refreshed when its turn comes (ops 7177: seven of sixteen large names a session behind in the
    afternoon); the day files are written once a night for every ticker.  Looks no further back than STALE_DAYS."""
    out, day = [], _day_before_new_yorks(now)
    for _ in range(STALE_DAYS + 2):
        iso = day.isoformat()
        if iso <= newest:
            break
        if day.weekday() < 5:
            row = (_market_day(iso) or {}).get(ticker)
            if row is not None and isinstance(row[3], (int, float)) and row[3] > 0:
                out.append((iso,) + tuple(row))
        day -= timedelta(days=1)
    out.reverse()
    return out


def _months(rows):
    """Daily rows put together by calendar month: first open, highest high, lowest low, last close, volume added up.  The
    month still running is a bar of the days so far, as Massive's is."""
    out = []
    for r in rows:
        o, h, l = (r[4] if r[k] is None else r[k] for k in (1, 2, 3))      # a day kept without its range is its close
        if out and out[-1][0][:7] == r[0][:7]:
            m = out[-1]
            m[2], m[3], m[4] = max(m[2], h), min(m[3], l), r[4]
            m[5] += r[5] or 0
        else:
            out.append([r[0][:7] + "-01", o, h, l, r[4], r[5] or 0])
    return out


def _as_traded(ticker, rows):
    """The rows as they traded (adjusted=false).  The price bank keeps split-adjusted rows, so a row is multiplied back by
    every split executed after its day (volume divided).  The ticker's whole split history has to be on the shelf (the
    actions index writes it); without it, or with a split it cannot read, there is no answer.  A split dated after the
    newest row has not happened to these rows yet and is left out."""
    name = ticker.upper()
    doc, _written = _object("%ssplits/%s.json.gz" % (SHELF_ROOT, name))
    if not isinstance(doc, dict) or doc.get("ticker") != name or doc.get("complete") is not True or not isinstance(doc.get("results"), list):
        return None
    newest, steps = rows[-1][0], []
    for r in doc["results"]:
        try:
            day, a, b = str(r["execution_date"])[:10], float(r["split_from"]), float(r["split_to"])
            datetime.strptime(day, "%Y-%m-%d")
        except (KeyError, TypeError, ValueError):
            return None
        if a <= 0 or b <= 0:
            return None
        if a != b and day <= newest:
            steps.append((day, b / a))
    if not steps:
        return rows
    steps.sort()
    out, f, i = [], 1.0, len(steps) - 1
    for r in reversed(rows):
        while i >= 0 and steps[i][0] > r[0]:
            f *= steps[i][1]
            i -= 1
        out.append(r if f == 1.0 else [r[0]] + [None if x is None else round(x * f, 4) for x in r[1:5]] + [None if r[5] is None else round(r[5] / f, 2)])
    out.reverse()
    return out


# ----------------------------------------------------------------------------------------------- whole market
def _grouped(path, q, now=None):
    day = GROUPED_RE.match(path).group(1)
    if str(q.get("adjusted", "true")).lower() not in ("true", "1") or set(q) - {"adjusted", "include_otc"}:
        return None
    return (_raw(GROUPED_KEY % (day[:4], day)) or _raw(US_EOD_GROUPED_KEY % (day[:4], day)) or _sharadar_grouped(day)
            or _no_session(day, now or datetime.now(timezone.utc)))


def _sharadar_rows(day_iso):
    """[{"T", "o", "h", "l", "c", "v", "t"}] of one session from the Sharadar bank, as traded; [] when it holds no file."""
    rows, stamp = [], _midnight_ms(day_iso, "stock") + 20 * 3600 * 1000      # the warehouse stamps a session 20:00 New York
    seen = set()
    for pattern in SHARADAR_DAY_KEYS:
        raw = _raw(pattern % (day_iso[:4], day_iso))
        if not raw:
            continue
        try:
            doc = json.loads(raw)
        except Exception:  # noqa: BLE001
            continue
        if not isinstance(doc, dict):
            continue
        for t, r in doc.items():
            if t in seen or not isinstance(r, list) or len(r) < 5:
                continue
            nums = [x if isinstance(x, (int, float)) and not isinstance(x, bool) else None for x in r[:7]]
            o, h, l, c, v = nums[:5]
            unadj = nums[6] if len(nums) > 6 else None
            if not c or c <= 0:
                continue
            f = unadj / c if unadj and unadj > 0 else 1.0
            px = lambda x: None if x is None else round(x * f, 4)                       # noqa: E731
            rows.append({"T": t, "o": px(o), "h": px(h), "l": px(l), "c": round(c * f, 4),
                         "v": None if v is None else round(v / f, 2), "t": stamp})
            seen.add(t)
    return rows


def _sharadar_grouped(day_iso):
    rows = _sharadar_rows(day_iso)
    if not rows:
        return None
    body = {"adjusted": True, "queryCount": len(rows), "resultsCount": len(rows), "results": rows, "status": "OK",
            "request_id": "stand-in", "stand_in": {"source": "sharadar-bank sep+sfp (private backup)"}}
    return json.dumps(body, separators=(",", ":")).encode()


def _no_session(day_iso, now):
    """Massive's own answer for a day on which the market did not open - HTTP 200, both counts 0, no results (ops 7269:
    Thanksgiving and a Saturday, 111 bytes each) - for a Saturday, a Sunday, or a weekday the banks have RECORDED as no
    session: the whole-market bank writes a holiday down when Massive answers a day with nothing, the FMP day-file bank
    when FMP's file holds no US rows of the date.  Nothing is inferred from a missing file: a weekday neither bank has
    written down is not answered (engines ask the eight holidays of a year again at every run)."""
    try:
        day = datetime.strptime(day_iso, "%Y-%m-%d").date()
    except ValueError:
        return None
    why = "a weekend"
    if day.weekday() < 5:
        if day >= now.date():
            return None
        why = None
        for key, field, who in NO_SESSION_DOCS:
            if day_iso in ((_doc(key, 3600) or {}).get(field) or ()):
                why = "recorded as no session by " + who
                break
        if not why:
            return None
    body = {"adjusted": True, "queryCount": 0, "resultsCount": 0, "status": "OK", "request_id": "stand-in",
            "stand_in": {"source": "no whole-market file for %s: %s" % (day_iso, why)}}
    return json.dumps(body, separators=(",", ":")).encode()


def _session_before(day_iso):
    """{ticker: (o, h, l, c, v)} of the newest whole-market file before a day, and its date; ({}, None) when none."""
    day = datetime.strptime(day_iso, "%Y-%m-%d").date()
    for back in range(1, 8):
        d = (day - timedelta(days=back)).isoformat()
        market = _market_day(d)
        if market:
            return market, d
    return {}, None


def _snap_one(ticker, row, before, updated_ns):
    day = {k: v for k, v in zip(("o", "h", "l", "c", "v"), row[:5]) if v is not None}
    out = {"ticker": ticker, "day": day, "updated": updated_ns}
    if before and before[3]:
        out["prevDay"] = {k: v for k, v in zip(("o", "h", "l", "c", "v"), before) if v is not None}
        out["todaysChange"] = round(row[3] - before[3], 4)
        out["todaysChangePerc"] = round((row[3] / before[3] - 1.0) * 100.0, 4)
    return out


def _snapshot(path, q):
    what, one = SNAP_RE.match(path).groups()
    if set(q) - {"tickers", "include_otc"} or (what != "tickers" and one):
        return None
    doc = _doc(TODAY_KEY, 120)
    if not isinstance(doc, dict) or not isinstance(doc.get("rows"), dict) or not doc.get("session"):
        return None
    rows, session = doc["rows"], str(doc["session"])[:10]
    stand_in = {"source": "forming-bar-file", "session": session, "as_of": doc.get("as_of"), "not_carried": ["lastTrade", "lastQuote", "min", "vw"]}
    before, _d = _session_before(session)

    def obj(t):
        row = rows.get(t)
        if not isinstance(row, list) or len(row) < 5 or not row[3]:
            return None
        upd = int(row[6]) * 1000000 if len(row) > 6 and row[6] else 0
        return _snap_one(t, row, before.get(t), upd)
    if one:
        got = obj(one.upper())
        if got is None:
            return None
        return json.dumps({"status": "OK", "request_id": "bank-today-" + session, "ticker": got, "stand_in": stand_in}, separators=(",", ":")).encode()
    if what == "tickers":
        names = [t.strip().upper() for t in q["tickers"].split(",") if t.strip()] if q.get("tickers") else list(rows)
        out = [o for o in (obj(t) for t in names) if o]
    else:
        movers = [o for o in (obj(t) for t in rows) if o and "todaysChangePerc" in o and (o["day"].get("v") or 0) >= 10000]
        movers.sort(key=lambda o: o["todaysChangePerc"], reverse=(what == "gainers"))
        out = movers[:20]
    return json.dumps({"status": "OK", "request_id": "bank-today-" + session, "count": len(out), "tickers": out, "stand_in": stand_in}, separators=(",", ":")).encode()


# ----------------------------------------------------------------------------------------------- reference
def _object(key, ttl=600):
    """(document, the day it was written) of one object, or (None, None).  A small cache: a list is paged through."""
    now = time.time()
    hit = _object_cache.get(key)
    if hit and now - hit[0] < ttl:
        return hit[1], hit[2]
    doc = written = None
    try:
        got = _s3().get_object(Bucket=BUCKET, Key=key)
        body = got["Body"].read()
        doc = json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
        written = got.get("LastModified")
    except Exception:  # noqa: BLE001
        doc = written = None
    if len(_object_cache) >= 6:
        _object_cache.pop(next(iter(_object_cache)))
    _object_cache[key] = (now, doc, written)
    return doc, written


def _kept(dataset, name, now, stale_days=None):
    """The shelf's object, else the Polygon bank's: (document, where, the day written) or (None, None, None)."""
    for root, where in ((SHELF_ROOT, "shelf"), (BANK_ROOT, "polygon-bank")):
        doc, written = _object("%s%s/%s.json.gz" % (root, dataset, name))
        if doc is None:
            continue
        if stale_days is not None and written is not None and (now - written).days > stale_days:
            continue
        return doc, where, (written.date().isoformat() if written is not None else None)
    return None, None, None


def _cursor(q, offset):
    return "jh1." + base64.urlsafe_b64encode(json.dumps({"q": q, "o": offset}, sort_keys=True, separators=(",", ":")).encode()).decode().rstrip("=")


def _uncursor(text):
    if not str(text).startswith("jh1."):
        return None, None
    raw = str(text)[4:]
    got = json.loads(base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)))
    return ({str(k): str(v) for k, v in got["q"].items()}, int(got["o"])) if isinstance(got.get("q"), dict) else (None, None)


def _page(u, q, rows, stand_in, top=1000, default=10):
    """One page of rows in Massive's list envelope; the next page is asked from the host that was asked."""
    try:
        limit = max(1, min(top, int(q.get("limit", default))))
    except ValueError:
        return None
    offset = int(q.get("_offset", 0))
    out = {"results": rows[offset:offset + limit], "status": "OK", "request_id": "stand-in", "count": len(rows[offset:offset + limit])}
    if offset + limit < len(rows):
        keep = {k: v for k, v in q.items() if k != "_offset"}
        out["next_url"] = "https://%s%s?cursor=%s" % (u.netloc, u.path, _cursor(keep, offset + limit))
    out["stand_in"] = stand_in
    return json.dumps(out, separators=(",", ":")).encode()


def _ranged(q, field, value):
    """Does a row's value pass the request's field / field.gte / .gt / .lte / .lt filters (text order, as Massive's dates and tickers)?"""
    v = "" if value is None else str(value)
    for op, test in (("", lambda x: v == x), (".gte", lambda x: v >= x), (".gt", lambda x: v > x), (".lte", lambda x: v <= x), (".lt", lambda x: v < x)):
        if field + op in q and not test(q[field + op]):
            return False
    return True


def _range_keys(field):
    return {field, field + ".gte", field + ".gt", field + ".lte", field + ".lt"}


def _newest_close(ticker, now=None):
    """(close, its day) of a stock from the forming-bar file, else from the newest whole-market file; (None, None) when neither has it.
    Counted from the request's own time, as every other door here is, not the wall clock."""
    bar = _forming(ticker)
    if bar and bar[4]:
        return float(bar[4]), bar[0]
    before, day = _session_before(((now or datetime.now(timezone.utc)).date() + timedelta(days=1)).isoformat())
    row = before.get(ticker)
    return (float(row[3]), day) if row and row[3] else (None, None)


def _tickers(u, q, now):
    if "cursor" in q:
        q, offset = _uncursor(q["cursor"])
        if q is None:
            return None
        q = dict(q, _offset=offset)
    allowed = {"market", "type", "active", "limit", "sort", "order", "exchange", "_offset"} | _range_keys("ticker")
    if set(q) - allowed or q.get("market") not in LISTS or str(q.get("active", "true")).lower() != "true" or q.get("sort", "ticker") != "ticker":
        return None
    doc, where, written = _kept(LISTS[q["market"]], "latest", now, REFERENCE_STALE_DAYS)
    rows = doc if isinstance(doc, list) else (doc.get("results") if isinstance(doc, dict) else None)
    if not isinstance(rows, list) or not rows:
        return None
    rows = [r for r in rows if isinstance(r, dict) and r.get("ticker") and r.get("active", True)
            and ("type" not in q or r.get("type") == q["type"]) and ("exchange" not in q or r.get("primary_exchange") == q["exchange"])
            and _ranged(q, "ticker", r.get("ticker"))]
    rows.sort(key=lambda r: r["ticker"], reverse=(str(q.get("order", "asc")).lower() == "desc"))
    return _page(u, q, rows, {"source": "%s %s/latest" % (where, LISTS[q["market"]]), "as_of": written, "listed": len(rows)}, default=100)


def _details(ticker, q, now):
    if q:                                                                      # a point-in-time ?date= is not kept
        return None
    doc, where, written = _kept("ticker-details", ticker, now, REFERENCE_STALE_DAYS)
    res = doc.get("results") if isinstance(doc, dict) else None
    if not isinstance(res, dict) or res.get("ticker") != ticker:
        return None
    res = dict(res)
    note = {"source": "%s ticker-details" % where, "as_of": written}
    if res.get("market_cap"):
        # Massive's own figure is weighted shares outstanding x a daily close (measured 2026-12-02: the close before the
        # newest one at 03:25 UTC).  A banked figure is days old, so it is worked again; a fund has none and gets none.
        note["market_cap"] = "as banked"
        shares = res.get("weighted_shares_outstanding") or res.get("share_class_shares_outstanding")
        close, day = _newest_close(ticker, now) if res.get("market") == "stocks" else (None, None)
        if shares and close:
            res["market_cap"] = round(float(shares) * close, 2)
            note["market_cap"] = "shares outstanding as banked x the close of %s" % day
    return json.dumps({"request_id": "stand-in", "results": res, "status": "OK", "stand_in": note}, separators=(",", ":")).encode()


def _related(ticker, q, now):
    doc, where, written = _kept("related-companies", ticker, now, RELATED_STALE_DAYS)
    if q or not isinstance(doc, dict) or not isinstance(doc.get("results"), list):
        return None
    out = {"request_id": "stand-in", "results": doc["results"], "status": "OK", "ticker": ticker,
           "stand_in": {"source": "%s related-companies" % where, "as_of": written}}
    return json.dumps(out, separators=(",", ":")).encode()


def _actions(u, what, q, now):
    """A ticker's dividends or splits from its own file on the shelf: the whole history, or no answer at all (a partial
    history would be taken for the whole one by an engine that builds adjustment factors from it)."""
    if "cursor" in q:
        q, offset = _uncursor(q["cursor"])
        if q is None:
            return None
        q = dict(q, _offset=offset)
    field = ACTION_DATE[what]
    allowed = {"ticker", "limit", "sort", "order", "_offset"} | _range_keys(field) | ({"dividend_type", "frequency"} if what == "dividends" else set())
    ticker = str(q.get("ticker", "")).upper()
    if set(q) - allowed or not re.fullmatch(r"[A-Z0-9.\-]{1,16}", ticker) or q.get("sort", field) not in ACTION_SORTS[what]:
        return None
    doc, written = _object("%s%s/%s.json.gz" % (SHELF_ROOT, what, ticker))
    if not isinstance(doc, dict) or doc.get("ticker") != ticker or doc.get("complete") is not True or not isinstance(doc.get("results"), list):
        return None
    rows = [r for r in doc["results"] if isinstance(r, dict) and r.get(field) and _ranged(q, field, r.get(field))
            and ("dividend_type" not in q or r.get("dividend_type") == q["dividend_type"])
            and ("frequency" not in q or str(r.get("frequency")) == q["frequency"])]
    key = q.get("sort", field)
    rows.sort(key=lambda r: (r.get(key) is None, r.get(key) if isinstance(r.get(key), (int, float)) else str(r.get(key) or ""), str(r.get(field))),
              reverse=(str(q.get("order", "desc")).lower() != "asc"))
    note = {"source": "shelf %s" % what, "as_of": written.date().isoformat() if written is not None else None, "built_from": doc.get("sources")}
    return _page(u, q, rows, note, default=10)


def _news_day(day):
    """One banked day of FMP's news (both feeds) cut to the publishers Massive carries, in Massive's shape: {address:
    article}, or None when the bank has no file for the day.  FMP gives a row a ticker and stamps it with New York's
    clock; the rows of one article are joined and the stamp is turned to UTC."""
    hit = _news_cache.get(day)
    if hit and time.time() - hit[0] < 900:
        return hit[1]
    out, found = {}, False
    for feed in NEWS_FEEDS:
        raw = _raw("%s%s/%s.json.gz" % (NEWS_ROOT, feed, day))
        if not raw:
            continue
        try:
            doc = json.loads(raw)
        except Exception:  # noqa: BLE001
            continue
        found = True
        for x in doc if isinstance(doc, list) else (doc or {}).get("rows") or []:
            if not isinstance(x, dict) or not x.get("url") or not x.get("title"):
                continue
            url = str(x["url"])
            host = urllib.parse.urlsplit(url).netloc.lower()
            who = next((v for k, v in NEWS_PUBLISHERS.items() if host == k or host.endswith("." + k)), None)
            if who is None:
                continue
            art = out.get(url)
            if art is None:
                try:
                    local = datetime.strptime(str(x.get("publishedDate"))[:19].replace("T", " "), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
                except ValueError:
                    continue
                at = local + _new_york_offset(local + timedelta(hours=5))
                art = out[url] = {"id": hashlib.sha256(url.encode()).hexdigest(), "publisher": {"name": who[0], "homepage_url": who[1]},
                                  "title": str(x["title"]), "published_utc": at.strftime("%Y-%m-%dT%H:%M:%SZ"), "article_url": url, "tickers": [],
                                  "description": str(x.get("text") or ""), "keywords": [], "insights": []}
                if x.get("image"):
                    art["image_url"] = str(x["image"])
            sym = str(x.get("symbol") or "").upper()
            if re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,9}", sym) and sym not in art["tickers"]:
                art["tickers"].append(sym)
    got = out if found else None
    if len(_news_cache) >= NEWS_DAYS + 2:
        _news_cache.pop(next(iter(_news_cache)))
    _news_cache[day] = (time.time(), got)
    return got


def _news(u, q, now):
    """Massive's news list from the FMP bank's day files: newest first unless asked otherwise, one ticker's or everyone's,
    paged the way Massive pages.  How far back is read depends on the request alone, so every page of one walk sees the
    same list."""
    if "cursor" in q:
        q, offset = _uncursor(q["cursor"])
        if q is None:
            return None
        q = dict(q, _offset=offset)
    field = "published_utc"
    if set(q) - ({"ticker", "limit", "order", "sort", "_offset"} | _range_keys(field)) or q.get("sort", field) != field:
        return None
    ticker = str(q.get("ticker", "")).upper()
    if "ticker" in q and not re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,9}", ticker):
        return None
    order = str(q.get("order", "desc")).lower()
    if order not in ("asc", "desc"):
        return None
    floor = min((str(q[k])[:10] for k in (field, field + ".gte", field + ".gt") if k in q), default=None)
    today = now.date()
    if floor is not None:
        try:
            back = (today - datetime.strptime(floor, "%Y-%m-%d").date()).days + 2      # a day's file reaches into the day before
        except ValueError:
            return None
        back = max(1, min(NEWS_DAYS, back))
    else:
        back = NEWS_TICKER_DAYS if ticker else NEWS_DEFAULT_DAYS
    seen, newest_file = {}, None
    for i in range(back + 1):
        day = (today - timedelta(days=i)).isoformat()
        got = _news_day(day)
        if got is None:
            continue
        newest_file = newest_file or day
        for url, art in got.items():
            old = seen.get(url)
            if old is None:
                seen[url] = art
            elif len(art["tickers"]) > len(old["tickers"]):
                seen[url] = art
    if newest_file is None or (today - datetime.strptime(newest_file, "%Y-%m-%d").date()).days > NEWS_STALE_DAYS:
        return None                                   # the feed stopped: not an answer for "the news"
    # Massive gives no article without a ticker (ops 7175: none of 2,000); a press release FMP ties to no company is left out
    rows = [a for a in seen.values() if a["tickers"] and _ranged(q, field, a[field]) and (not ticker or ticker in a["tickers"])]
    rows.sort(key=lambda a: (a[field], a["id"]), reverse=(order != "asc"))
    note = {"source": "fmp news bank", "newest_day_kept": newest_file, "days_read": back + 1, "publishers": sorted(v[0] for v in NEWS_PUBLISHERS.values()),
            "not_carried": ["insights", "keywords", "author"]}
    return _page(u, q, rows, note, default=10)


def _reference(u, q, now):
    path = u.path
    q = {k: v for k, v in q.items() if k != "_offset"}                           # ours alone: it travels inside a cursor
    if TICKERS_RE.match(path):
        return _tickers(u, q, now)
    m = ACTIONS_RE.match(path)
    if m:
        return _actions(u, m.group(1), q, now)
    m = RELATED_RE.match(path)
    if m:
        return _related(m.group(1).upper(), q, now)
    m = DETAILS_RE.match(path)
    if m and m.group(1) != "types":
        return _details(urllib.parse.unquote(m.group(1)).upper(), q, now)
    return None


def _grouped_global(path, q, now):
    """The whole-market coin or currency file of one day, as kept (Massive's own answer, or a top-up bank's in its shape)."""
    market, day = GLOBAL_RE.match(path).groups()
    if str(q.get("adjusted", "true")).lower() not in ("true", "1") or set(q) - {"adjusted"}:
        return None
    # A coin day the coin bank built from FMP's rows (the shelf's place, written once Massive's own files stop) is an answer
    # only when it was written after the day was finished at the source (COIN_SETTLE_HOURS): twenty minutes after midnight
    # FMP's row of the day just over carries well under half of the day's dollars (ops 7270, 7271), and the coin 200-day
    # engine prunes its list by the newest day's dollars traded.  The copies under _built/ are never read.
    doc = where = written = None
    for root, label in ((SHELF_ROOT, "shelf"), (BANK_ROOT, "polygon-bank")):
        got, at = _object("%sgrouped-%s/%s/%s.json.gz" % (root, market, day[:4], day))
        if got is None or (label == "shelf" and market == "crypto" and not _finished_by(day, at, _coin_settle_hours())):
            continue
        doc, where, written = got, label, (at.date().isoformat() if at is not None else None)
        break
    if not isinstance(doc, dict) or not isinstance(doc.get("results"), list) or not doc["results"]:
        return None
    out = dict(doc)
    out["stand_in"] = {"source": "%s grouped-%s" % (where, market), "as_of": written}
    return json.dumps(out, separators=(",", ":")).encode()


# ----------------------------------------------------------------------------------------------- one door
def stand_in(url, now=None):
    """Bytes in Massive's envelope for a Massive URL from the warehouse, or None.  Never raises."""
    try:
        u = urllib.parse.urlsplit(url)
        if u.scheme != "https" or u.netloc not in ("api.polygon.io", "api.massive.com"):
            return None
        q = {k: v for k, v in urllib.parse.parse_qsl(u.query, keep_blank_values=True) if k not in ("apiKey", "apikey")}
        now = now or datetime.now(timezone.utc)
        if OPTION_RE.match(u.path) or (PREV_RE.match(u.path) and "/ticker/O:" in urllib.parse.unquote(u.path)):
            import options_bank_read
            body, kind = options_bank_read.answer(url, now), "options"
        elif RANGE_RE.match(u.path) or PREV_RE.match(u.path):
            body, kind = _aggs(u.path, q, now), "bars"
        elif GROUPED_RE.match(u.path):
            body, kind = _grouped(u.path, q, now), "grouped"
        elif SNAP_RE.match(u.path):
            body, kind = _snapshot(u.path, q), "snapshot"
        elif GLOBAL_RE.match(u.path):
            body, kind = _grouped_global(u.path, q, now), "grouped"
        elif TICKERS_RE.match(u.path) or ACTIONS_RE.match(u.path) or RELATED_RE.match(u.path) or DETAILS_RE.match(u.path):
            body, kind = _reference(u, q, now), "reference"
        elif NEWS_RE.match(u.path):
            body, kind = _news(u, q, now), "reference"
        else:
            body, kind = None, None
        if body is None:
            STATS["no_answer"] += 1
            return None
        STATS["stood_in"] += 1
        STATS[kind] += 1
        return body
    except Exception:  # noqa: BLE001
        STATS["errors"] += 1
        return None


def _headers(n):
    h = HTTPMessage()
    h["Content-Type"] = "application/json; charset=utf-8"
    h["Content-Length"] = str(n)
    h["X-JH-Source"] = "warehouse-stand-in"
    return h


class _Resp(io.BytesIO):
    status = 200
    code = 200
    reason = "OK"
    version = 11
    chunked = False
    debuglevel = 0

    def __init__(self, body, url):
        super().__init__(body)
        self.url = url
        self.length = len(body)
        self.headers = _headers(len(body))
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


def _no_key(url):
    return re.sub(r"([?&](?:apiKey|apikey)=)[^&]*", r"\1***", str(url))


def _family(url):
    """The kind of a request, for the log: its path with the names and the days taken out.  Never the query, so never a key."""
    path = urllib.parse.urlsplit(str(url)).path
    path = re.sub(r"/\d{4}-\d{2}-\d{2}(?=/|$)", "/<day>", path)
    path = re.sub(r"/(?:[A-Z]{1,2}:)?[A-Z][A-Z0-9.\-]{0,28}(?=/|$)", "/<name>", path)
    return path[:90]


def _refusal(url):
    """What the caller gets when Massive is off and the warehouse holds no answer: a closed account's HTTP 403 - but for the
    bars of ONE name (a range or a previous close; never an option contract, whose whole kind is the options bank's) a
    404, because that says only what is true: this name is not kept.  See the note on mode "off" at the top."""
    try:
        path = urllib.parse.urlsplit(str(url)).path
        m = RANGE_RE.match(path) or PREV_RE.match(path)
        one_name = bool(m) and not urllib.parse.unquote(m.group(1)).startswith("O:")
    except Exception:  # noqa: BLE001
        one_name = False
    if one_name:
        body = b'{"status":"NOT_FOUND","request_id":"stand-in","message":"Massive is switched off for this system and the warehouse keeps no bars of this name for this request."}'
        return urllib.error.HTTPError(_no_key(url), 404, "Not Found", _headers(len(body)), io.BytesIO(body))
    body = b'{"status":"NOT_AUTHORIZED","request_id":"stand-in","message":"Massive is switched off for this system and the warehouse holds no answer for this request."}'
    return urllib.error.HTTPError(_no_key(url), 403, "Forbidden", _headers(len(body)), io.BytesIO(body))


def _open(self, fullurl, data=None, timeout=socket._GLOBAL_DEFAULT_TIMEOUT):
    real = _installed["real"]
    target = None
    try:
        if data is None:
            if isinstance(fullurl, urllib.request.Request):
                if fullurl.data is None and fullurl.get_method() == "GET":
                    target = fullurl.full_url
            elif isinstance(fullurl, str):
                target = fullurl
        if target is not None and not HOST_RE.match(target):
            target = None
        if target is not None and _installed["leave"] is not None and _installed["leave"](fullurl):
            target = None                              # this request is the caller's and Massive's alone
        if target is not None and evidence_agent(fullurl):
            target = None                              # an evidence lane's request: Massive's answer or Massive's refusal
        how = mode() if target is not None else "live"
    except Exception:  # noqa: BLE001
        target, how = None, "live"
    if target is None or how == "live":
        return real(self, fullurl, data, timeout)
    STATS["asked"] += 1
    if how == "first":
        body = stand_in(target)
        if body is not None:
            STATS["first"] += 1
            if not _said.get("first"):
                _said["first"] = True
                print("[massive-standin] warehouse first: answering from the warehouse, Massive only for what it does not hold")
            return _Resp(body, _no_key(target))
        STATS["sent_on"] += 1
        try:
            kind = _family(target)
            if kind not in _left and len(_left) < LEFT_SAID_MAX:
                _left.add(kind)
                print("[massive-standin] warehouse first: nothing held for %s - Massive asked" % kind)
        except Exception:  # noqa: BLE001
            pass
        return real(self, fullurl, data, timeout)       # the warehouse has no answer: Massive's, as before
    if how == "off":
        body = stand_in(target)
        if not _said.get("off"):
            _said["off"] = True
            print("[massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here")
        if body is not None:
            STATS["off"] += 1
            return _Resp(body, _no_key(target))
        STATS["withheld"] += 1
        try:
            kind = _family(target)
            if kind not in _left and len(_left) < LEFT_SAID_MAX:
                _left.add(kind)
                print("[massive-standin] Massive is off: nothing held for %s - refused here" % kind)
        except Exception:  # noqa: BLE001
            pass
        raise _refusal(target)
    try:
        return real(self, fullurl, data, timeout)
    except urllib.error.HTTPError as exc:
        if exc.code not in REFUSALS:
            raise
        STATS["refused"] += 1
        body = stand_in(target)
        if body is None:
            raise
        if not _said["refused"]:
            _said["refused"] = True
            print("[massive-standin] Massive refused (HTTP %s): answering from the warehouse" % exc.code)
        return _Resp(body, _no_key(target))


def evidence_request(request):
    """True for a request that carries its own Authorization header.  The daily report's research lane asks that way and
    files what comes back as the provider's own bytes (report_source_store): a warehouse answer must never be filed as
    Massive's, so with install(leave=evidence_request) such a request gets Massive's answer or Massive's refusal."""
    return isinstance(request, urllib.request.Request) and request.has_header("Authorization")


def evidence_agent(request):
    """True for a request an evidence lane sends (EVIDENCE_AGENTS), in any engine and in any mode."""
    try:
        return isinstance(request, urllib.request.Request) and (request.get_header("User-agent") or "") in EVIDENCE_AGENTS
    except Exception:  # noqa: BLE001
        return False


LEAVE_IN = {"justhodl-daily-report-v3": evidence_request}       # engines whose install() carries a rule without naming it


def install(leave=None):
    """leave: a rule (request -> bool) naming requests this module never touches; set by the first install only.  An
    engine named in LEAVE_IN gets its rule by itself."""
    if _installed["done"]:
        return
    fn = os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "")
    if fn in NEVER_INSTALL_IN or os.environ.get("MASSIVE_STANDIN_DISABLE") == "1":
        return
    _installed["leave"] = leave if callable(leave) else LEAVE_IN.get(fn)
    _installed["real"] = urllib.request.OpenerDirector.open
    urllib.request.OpenerDirector.open = _open
    _installed["done"] = True


def uninstall():
    if _installed["done"] and _installed["real"]:
        urllib.request.OpenerDirector.open = _installed["real"]
    _installed["done"], _installed["leave"] = False, None


def print_stats(prefix="[massive-standin]"):
    print("%s mode=%s asked=%d refused=%d stood_in=%d (bars %d, whole-market %d, snapshot %d, options %d, reference %d) no_answer=%d errors=%d" % (
        prefix, _switch["mode"], STATS["asked"], STATS["refused"], STATS["stood_in"], STATS["bars"], STATS["grouped"], STATS["snapshot"], STATS["options"],
        STATS["reference"], STATS["no_answer"], STATS["errors"]))
