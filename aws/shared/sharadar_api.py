"""sharadar_api - Sharadar's OWN data service (api.sharadar.com), the one Khalid's bundle was bought from.

His Dec 15 2026 receipt is from sharadar.com (Sharadar Bundle, full history, personal use), not Nasdaq Data Link, so
its key only opens this service.  Key: Parameter Store /justhodl/sharadar/api-key (never printed, never in a doc).

Tables keep the codes the bank has always used (SEP, SFP, SF1, SF2, SF3A ...) and rows come back with those column
names: the service calls the filing day of a financials row "date" (old name datekey) and of an insider row "date"
(old name filingdate); both names are set.  from/to default to the last year on their side, so every call here names
its own window.  One call at a time, GAP_S apart; a 401, 403 or 429 stops this process (Blocked), never a retry."""
from __future__ import annotations

import csv
import io
import json
import os
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import datetime, timedelta, timezone

VERSION = "1.0.0"
API = "https://api.sharadar.com/v1.0/data/"
PARAM = "/justhodl/sharadar/api-key"
UA = "justhodl-sharadar-bank/2.0 (personal research)"
GAP_S = 1.0
NAMES = {"SEP": "stocks", "SFP": "funds", "SF1": "fundamentals", "DAILY": "daily", "METRICS": "metrics",
         "TICKERS": "tickers", "ACTIONS": "actions", "EVENTS": "events", "SP500": "sp500", "SF2": "insiders",
         "SF3": "holdings", "SF3A": "holdings_ticker", "SF3B": "holdings_investor", "INDICATORS": "descriptions"}
CODES = {v: k for k, v in NAMES.items()}
UNDATED = {"TICKERS", "INDICATORS"}
FIRST_DAY = "1950-01-01"
_KEY = {}
_S = {"last": 0.0, "blocked": None}
_LOCK = threading.Lock()


class Blocked(RuntimeError):
    """Sharadar answered 401, 403 or 429: no further call from this process."""


def key():
    if "v" not in _KEY:
        try:
            import boto3
            _KEY["v"] = boto3.client("ssm", region_name="us-east-1").get_parameter(
                Name=PARAM, WithDecryption=True)["Parameter"]["Value"].strip()
        except Exception:  # noqa: BLE001
            _KEY["v"] = ""
    return _KEY["v"]


def release():
    """Kept so the engine can end a run the same way with either service; nothing is held here."""


class _NoKeyOnRedirect(urllib.request.HTTPRedirectHandler):
    """Bulk files answer with a redirect to storage: the key must not travel there."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None and urllib.parse.urlparse(newurl).hostname != urllib.parse.urlparse(req.full_url).hostname:
            for h in list(new.headers):
                if h.lower() == "x-api-key":
                    del new.headers[h]
        return new


def _open(url, timeout):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "x-api-key": key()})
    return urllib.request.build_opener(_NoKeyOnRedirect).open(req, timeout=timeout)


def call(table, params, timeout=120, tries=3, sink=None):
    """One spaced request. Returns the body, or writes it to `sink` (an open file) and returns its size."""
    if _S["blocked"]:
        raise Blocked(_S["blocked"])
    if not key():
        raise Blocked("no Sharadar key in Parameter Store")
    url = API + NAMES.get(table, table) + "?" + urllib.parse.urlencode(params)
    with _LOCK:
        for i in range(tries):
            wait = GAP_S - (time.time() - _S["last"])
            if wait > 0:
                time.sleep(wait)
            _S["last"] = time.time()
            try:
                with _open(url, timeout) as h:
                    if sink is None:
                        return h.read()
                    n = 0
                    while True:
                        b = h.read(1 << 20)
                        if not b:
                            return n
                        sink.write(b)
                        n += len(b)
            except urllib.error.HTTPError as e:
                txt = e.read()[:200].decode("utf-8", "replace").replace(key(), "<KEY>")
                if e.code in (401, 403, 429):
                    _S["blocked"] = "Sharadar HTTP %d on %s: %s" % (e.code, table, txt)
                    raise Blocked(_S["blocked"])
                if e.code < 500 or i == tries - 1:
                    raise RuntimeError("Sharadar HTTP %d on %s: %s" % (e.code, table, txt))
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                if i == tries - 1:
                    raise RuntimeError("Sharadar %s: %s" % (table, type(e).__name__))
            if sink is not None:
                sink.seek(0)
                sink.truncate()
            time.sleep(5 * (i + 1))
    raise RuntimeError("Sharadar %s: no answer" % table)


def old_names(table, r):
    """The column names the bank and its readers use."""
    if table == "SF1" and "datekey" not in r:
        r["datekey"] = r.get("date")
    elif table == "SF2" and "filingdate" not in r:
        r["filingdate"] = r.get("date")
    elif table in ("SF3", "SF3A", "SF3B") and "calendardate" not in r:
        r["calendardate"] = r.get("date")
    elif table == "TICKERS":
        r["table"] = CODES.get(str(r.get("table") or "").lower(), r.get("table"))
    return r


def _window(table, params):
    p = {}
    for k, v in params.items():
        if k == "date.gte":
            p["from"] = v
        elif k == "date.lte":
            p["to"] = v
        else:
            p[k] = v
    if table not in UNDATED:
        p.setdefault("from", FIRST_DAY)
        p.setdefault("to", (datetime.now(timezone.utc).date() + timedelta(days=1)).isoformat())
    return p


def rows(table, params=None, per_page=10000, max_pages=200):
    p = _window(table, params or {})
    for page in range(max_pages):
        doc = json.loads(call(table, dict(p, format="json", limit=per_page, skip=page * per_page)))
        got = doc.get("data") or []
        for r in got:
            yield old_names(table, r)
        if len(got) < per_page:
            return
    raise RuntimeError("%s: more than %d pages" % (table, max_pages))


def access():
    """paid = prices of a name outside the free Dow sample; sample = only the sample answers; none = refused."""
    try:
        since = (datetime.now(timezone.utc).date() - timedelta(days=20)).isoformat()
        got = {r.get("ticker") for r in rows("SEP", {"ticker": "AAPL,F", "date.gte": since}, per_page=100, max_pages=1)}
    except Exception:  # noqa: BLE001
        return "none"
    return "paid" if "F" in got else "sample" if got else "none"


def status(table):
    """Sharadar's own note on its bulk file: name, size and when it was last rebuilt."""
    return json.loads(call(table, {"status": "True"}))


def bulk_to(table, path, years="full"):
    """Download the table's zipped CSV to `path`; returns bytes."""
    with open(path, "wb") as f:
        return call(table, {"years": years}, timeout=600, sink=f)


def read_bulk(table, path):
    with zipfile.ZipFile(path) as z:
        for n in z.namelist():
            if n.lower().endswith(".csv"):
                with z.open(n) as h:
                    for r in csv.DictReader(io.TextIOWrapper(h, encoding="utf-8", newline="")):
                        yield old_names(table, r)


def bulk_rows(table, years="full"):
    fd, path = tempfile.mkstemp(suffix=".zip")
    os.close(fd)
    try:
        bulk_to(table, path, years)
        yield from read_bulk(table, path)
    finally:
        os.unlink(path)
