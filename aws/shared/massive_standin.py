"""massive_standin - answer a Massive (Polygon) request from the warehouse when Massive will not.

Massive is about to close the account (Khalid, 2026-11-29).  About 130 engines build their own urllib requests to
api.polygon.io / api.massive.com.  After install() (polygon_bankfirst.install() calls it), every urllib request to those
two hosts goes through one place:

    mode "auto" (the default)   Massive is asked as before.  Only when it REFUSES (HTTP 401 / 402 / 403) is the request
                                answered from the warehouse, in Massive's own envelope.  Nothing changes while it answers.
    mode "off"                  Massive is not asked at all: the warehouse answers, or the caller gets the HTTP 403 it
                                would get from a closed account.  This is the day the account ends, and the rehearsal.
    mode "live"                 this module does nothing.

The mode is one small object, read at most every five minutes:  data/warm/polygon-full/_switch.json  {"massive": "off"}
(env MASSIVE_STANDIN_MODE overrides it).  A missing or unreadable switch means "auto".

What the warehouse answers (anything else is not answered):
    /v2/aggs/ticker/<T>/range/1/day/<from>/<to>, /v2/aggs/ticker/<T>/prev   (adjusted)
        stocks and funds   the FMP price bank's own daily rows + today's forming bar
        C:<pair>           the FMP price bank's currency rows;  I:<index> its index rows;  X:<coin> a coin's rows
        O:<contract>       the options bank
    /v2/aggs/grouped/locale/us/market/stocks/<date>     the whole-market file the warehouse holds for that session
    /v2/snapshot/locale/us/markets/stocks/tickers[/<T>], /gainers, /losers   today's forming bars + the session before
    /v3/snapshot/options/..., /v3/reference/options/contracts   the options bank (aws/shared/options_bank_read.py)

No provider is asked here: every answer is read from the bucket.  A stand-in answer carries a top-level "stand_in"
block naming where it came from; its bars carry no vw and no n (the sources do not have them).  Any failure inside this
module falls through to the caller's own request.
"""
from __future__ import annotations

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

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SWITCH_KEY = "data/warm/polygon-full/_switch.json"
FMP_ROOT = "data/warm/fmp/historical-price-eod-full/"
EXCHANGE_ROOT = "data/warm/exchange-bars/"            # coins and crosses the FMP price bank does not keep (same row shape)
TODAY_KEY = "data/warm/polygon-full/today.json.gz"
GROUPED_KEY = "data/warm/polygon-full/grouped/%s/%s.json.gz"
REFUSALS = (401, 402, 403)
STALE_DAYS = 5                    # a series whose newest row is older than this is not an answer for a window reaching today
MODES = ("auto", "off", "live")
NEVER_INSTALL_IN = {"justhodl-polygon-full", "justhodl-polygon-eod", "justhodl-polygon-bank", "justhodl-tv-bars", "justhodl-provider-catalog",
                    "justhodl-provider-coverage", "justhodl-polygon-today", "justhodl-us-eod", "justhodl-options-bank"}
INDEX = {"SPX": "^GSPC", "NDX": "^NDX", "VIX": "^VIX", "DJI": "^DJI", "RUT": "^RUT", "COMP": "^IXIC", "TNX": "^TNX", "DXY": "DX-Y.NYB"}
STATS = {"asked": 0, "refused": 0, "stood_in": 0, "no_answer": 0, "errors": 0, "bars": 0, "grouped": 0, "snapshot": 0, "options": 0}
HOST_RE = re.compile(r"^https://api\.(?:polygon\.io|massive\.com)/")
RANGE_RE = re.compile(r"^/v2/aggs/ticker/([^/]+)/range/(\d+)/([a-z]+)/([^/]+)/([^/]+)/?$")
PREV_RE = re.compile(r"^/v2/aggs/ticker/([^/]+)/prev/?$")
GROUPED_RE = re.compile(r"^/v2/aggs/grouped/locale/us/market/stocks/(\d{4}-\d{2}-\d{2})/?$")
SNAP_RE = re.compile(r"^/v2/snapshot/locale/us/markets/stocks/(tickers|gainers|losers)(?:/([A-Za-z0-9.\-]+))?/?$")
OPTION_RE = re.compile(r"^/v3/snapshot/options/|^/v3/reference/options/contracts/?$")
_installed = {"done": False, "real": None}
_switch = {"at": 0.0, "mode": "auto"}
_said = {"refused": False}
_series_cache: dict = {}
_doc_cache: dict = {}
_MAX_SERIES = 24
_S3 = None


def _s3():
    global _S3
    if _S3 is None:
        import boto3
        _S3 = boto3.client("s3", region_name="us-east-1")
    return _S3


def _raw(key):
    try:
        body = _s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    try:
        return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body
    except Exception:  # noqa: BLE001
        return None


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
    if len(_doc_cache) >= 4:
        _doc_cache.pop(next(iter(_doc_cache)))
    _doc_cache[key] = (now, val)
    return val


def mode(now=None):
    """auto | off | live.  The environment first, then the switch object (read at most every five minutes)."""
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
                got = str((json.loads(raw) or {}).get("massive") or "auto").lower()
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
        raw = _raw(root + _key_name(symbol))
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
            break
    if len(_series_cache) >= _MAX_SERIES:
        _series_cache.pop(next(iter(_series_cache)))
    _series_cache[symbol] = (now, rows)
    return rows


def _forming(ticker):
    """Today's forming bar of a stock from the forming-bar file: (date, o, h, l, c, v) or None."""
    doc = _doc(TODAY_KEY, 120)
    if not isinstance(doc, dict) or not isinstance(doc.get("rows"), dict):
        return None
    row = doc["rows"].get(ticker)
    if not isinstance(row, list) or len(row) < 5 or not row[3]:
        return None
    return (str(doc.get("session"))[:10], row[0], row[1], row[2], row[3], row[4])


def _bar(row, kind, ticker=None):
    d = {"v": None if kind == "index" else row[5], "o": row[1], "c": row[4], "h": row[2], "l": row[3], "t": _midnight_ms(row[0], kind)}
    d = {k: v for k, v in d.items() if v is not None}
    return {"T": ticker, **d} if ticker else d


def _bars_body(ticker, rows, source, kind, with_ticker=False):
    out = [_bar(r, kind, ticker if with_ticker else None) for r in rows]
    body = {"ticker": ticker, "queryCount": len(out), "resultsCount": len(out), "adjusted": True, "results": out, "status": "OK",
            "request_id": "bank-" + hashlib.sha256(("%s|%d|%s" % (ticker, len(out), rows[-1][0] if rows else "")).encode()).hexdigest()[:16],
            "count": len(out), "stand_in": {"source": source, "newest": rows[-1][0] if rows else None, "not_carried": ["vw", "n"]}}
    return json.dumps(body, separators=(",", ":")).encode("utf-8")


def _aggs(path, q, now):
    m = RANGE_RE.match(path)
    prev = PREV_RE.match(path) if not m else None
    ticker = urllib.parse.unquote((m or prev).group(1))
    if ticker.startswith("O:"):
        return None                                   # the caller hands option contracts to the options bank
    if str(q.get("adjusted", "true")).lower() not in ("true", "1") or set(q) - {"adjusted", "sort", "limit"}:
        return None
    src = source_of(ticker)
    if not src:
        return None
    kind, symbol = src
    rows = _series(kind, symbol)
    if not rows:
        return None
    rows = list(rows)
    source = "fmp-price-bank"
    if kind == "stock":
        forming = _forming(ticker)
        if forming and forming[0] > rows[-1][0]:
            rows.append(forming)
            source = "fmp-price-bank+forming-bar"
    if kind == "pair":
        rows = [r for r in rows if datetime.strptime(r[0], "%Y-%m-%d").weekday() != 5]      # Massive writes no Saturday bar for a pair
        if not rows:
            return None
    last_session = _last_completed_session(now) if kind in ("stock", "index") else (now - timedelta(days=1)).date()
    newest = datetime.strptime(rows[-1][0], "%Y-%m-%d").date()
    if prev:
        before = _day_before_new_yorks(now) if kind in ("stock", "index") else last_session
        done = [r for r in rows if r[0] <= before.isoformat()]
        if not done or (before - datetime.strptime(done[-1][0], "%Y-%m-%d").date()).days > STALE_DAYS:
            return None
        return _bars_body(ticker, done[-1:], source, kind, with_ticker=True)
    _t, mult, span, a, b = m.groups()
    if mult != "1" or span != "day":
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
    sel = [r for r in rows if lo <= r[0] <= hi]
    if sort == "desc":
        sel.reverse()
    return _bars_body(ticker, sel[:limit], source, kind)


# ----------------------------------------------------------------------------------------------- whole market
def _grouped(path, q):
    day = GROUPED_RE.match(path).group(1)
    if str(q.get("adjusted", "true")).lower() not in ("true", "1") or set(q) - {"adjusted", "include_otc"}:
        return None
    return _raw(GROUPED_KEY % (day[:4], day))


def _session_before(day_iso):
    """{ticker: (o, h, l, c, v)} of the newest whole-market file before a day, and its date; ({}, None) when none."""
    day = datetime.strptime(day_iso, "%Y-%m-%d").date()
    for back in range(1, 8):
        d = (day - timedelta(days=back)).isoformat()
        doc = _doc(GROUPED_KEY % (d[:4], d), 3600)
        if isinstance(doc, dict) and doc.get("results"):
            return {r.get("T"): (r.get("o"), r.get("h"), r.get("l"), r.get("c"), r.get("v")) for r in doc["results"] if isinstance(r, dict) and r.get("c")}, d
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
            body, kind = _grouped(u.path, q), "grouped"
        elif SNAP_RE.match(u.path):
            body, kind = _snapshot(u.path, q), "snapshot"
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


def _refusal(url):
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
        how = mode() if target is not None else "live"
    except Exception:  # noqa: BLE001
        target, how = None, "live"
    if target is None or how == "live":
        return real(self, fullurl, data, timeout)
    STATS["asked"] += 1
    if how == "off":
        body = stand_in(target)
        if body is not None:
            return _Resp(body, _no_key(target))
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


def install():
    if _installed["done"]:
        return
    if os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "") in NEVER_INSTALL_IN or os.environ.get("MASSIVE_STANDIN_DISABLE") == "1":
        return
    _installed["real"] = urllib.request.OpenerDirector.open
    urllib.request.OpenerDirector.open = _open
    _installed["done"] = True


def uninstall():
    if _installed["done"] and _installed["real"]:
        urllib.request.OpenerDirector.open = _installed["real"]
    _installed["done"] = False


def print_stats(prefix="[massive-standin]"):
    print("%s mode=%s asked=%d refused=%d stood_in=%d (bars %d, whole-market %d, snapshot %d, options %d) no_answer=%d errors=%d" % (
        prefix, _switch["mode"], STATS["asked"], STATS["refused"], STATS["stood_in"], STATS["bars"], STATS["grouped"], STATS["snapshot"], STATS["options"],
        STATS["no_answer"], STATS["errors"]))
