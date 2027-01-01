"""justhodl-polygon-today - today's forming daily bar for EVERY US stock and ETF, from ONE Polygon all-tickers snapshot.

Khalid, 2026-11-10 09:46 ET: "my system doesn't seem to be pulling live data, SPY definitely is delayed almost 24 hours,
why? I want all the stocks and ETFs data to be accurate."

Why it was 24 hours behind (ops 6768): every bar bank the pages read is end-of-day - the TradingView bank's US names are
appended from Polygon grouped daily at 22:52 UTC (justhodl-tv-bars polygon-append, since TradingView refused its socket
on 2026-10-12), the Polygon EOD bank folds the session at 03:10 UTC, the desks (strength, leaders, bottom) rank from
that fold.  During the session the chart's last SPY bar was yesterday's close and its AUTO refresh re-read the same bank.
Polygon itself answered at 09:52 ET with the forming day bar for 9,200 names (15-minute delayed - the Stocks Starter
entitlement; /v2/last/trade is NOT_AUTHORIZED).

What this engine does (a member of the jhk-tick-session-5min fan-out: every 5 minutes 09:00-16:55 New York, Mon-Fri):
  one GET /v2/snapshot/locale/us/markets/stocks/tickers (include_otc=false, ~13k tickers in under a second) ->
  data/warm/polygon-full/today.json.gz  {session, as_of, delay_minutes, t (the bank's 09:30 ET bar stamp), rows: {T: [o,h,l,c,v,vw,updated_ms]}}
  data/warm/polygon-full/today-manifest.json  (small: session, as_of, n, delay, generated_at, seconds)
Readers merge it as the LAST bar when their bank's last session is older (justhodl-symdir banked_ohlc -> the Worker /ohlc
-> chart.html; the strength desk's by-day feed).  Pre-market (before 09:30 ET) and when the snapshot carries no forming
day the engine writes nothing and says why.  After the close the last run holds the final day bar until the nightly
appends land; the 03:10 UTC fold makes it moot for that session (a reader only uses it when it is NEWER than the bank).
Real data only: no trade is ever synthesized; the snapshot's own `updated` stamp is the as_of.

1.1.0 (2026-12-01, Khalid: "substitute the data i get from massive ... they are about to cancel my account"; "keep adding
the other data source"): when Massive's snapshot is refused on both hosts (or there is no key) the forming bars come from
FMP's whole-exchange quote files instead - four requests (NASDAQ, NYSE, AMEX, CBOE), each name's open, day high / low,
last price, volume and the quote's own stamp (real time: ops 7130 found them seconds old, where Massive's tape is 15
minutes behind; 95.7% of Massive's names and 99.85% of the dollars traded, 12,293 names in 4 s) - for the tickers listed in the United States, in the
warehouse's spelling (Nasdaq Trader's directory, kept by justhodl-us-eod).  Same key, same rows (no VWAP: FMP carries
none), a `stand_in` block that says so, and the delay measured from the quotes' own stamps.  Massive is still asked
first on every run, so the day it answers again it is the source again.

1.2.0 (2027-01-01): FMP's four files are about 5 MB, 78 times a session, out of a plan of 150 GB a month that ran out. The
stand-in is read every STAND_IN_EVERY_MIN minutes (the delay Massive's own tape always had), the last time after the close.
"""
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import gzip
import json
import os
import re
import time
import urllib.parse
import urllib.request

import boto3

import chain_guard          # the fleet-wide trigger cap: every engine start is admitted, counted and stamped
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)
from managed_secret import managed_secret   # keys live in SSM, never in code or logs

VERSION = "1.2.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = os.environ.get("OUT_KEY", "data/warm/polygon-full/today.json.gz")
MANIFEST_KEY = os.environ.get("MANIFEST_KEY", "data/warm/polygon-full/today-manifest.json")
DELAY_MINUTES = int(os.environ.get("DELAY_MINUTES", "15"))          # the Stocks Starter tape is 15-minute delayed
HOSTS = ("https://api.massive.com", "https://api.polygon.io")
NY = ZoneInfo("America/New_York")
SESSION_OPEN = (9, 30)
FMP_QUOTES = "https://financialmodelingprep.com/stable/batch-exchange-quote?exchange=%s&short=false&apikey=%s"
FMP_EXCHANGES = ("NASDAQ", "NYSE", "AMEX", "CBOE")     # the fourth carries the Cboe-listed funds (1,644 US names: IEFA, IGV, GOVT, ARKK...)
UNIVERSE_KEY = os.environ.get("UNIVERSE_KEY", "data/warm/us-eod/universe/latest.txt.gz")
STAND_IN_EVERY_MIN = 15     # minutes between two readings of FMP's whole-exchange files
STAND_IN_MIN = 3000         # a session's forming bars are 9,000 names and more; fewer than this is not written
_PREF = re.compile(r"^([A-Z]+)p([A-Z]*)$")
S3 = boto3.client("s3", region_name="us-east-1")


def f(v, nd=4):
    try:
        v = float(v)
    except (TypeError, ValueError):
        return None
    if v != v or v in (float("inf"), float("-inf")):
        return None
    return round(v, nd)


def session_open_ts(d):
    """Bank convention (justhodl-tv-bars): a daily bar is stamped at the regular-session open, 09:30 America/New_York."""
    return int(datetime(d.year, d.month, d.day, SESSION_OPEN[0], SESSION_OPEN[1], tzinfo=NY).timestamp())


def snapshot(key):
    """ONE request: every US stock / ETF's day bar, last minute and prevDay. Massive first, Polygon second."""
    last = None
    for host in HOSTS:
        url = host + "/v2/snapshot/locale/us/markets/stocks/tickers?" + urllib.parse.urlencode({"include_otc": "false", "apiKey": key})
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "justhodl-polygon-today/" + VERSION, "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=10) as resp:      # it answers in under a second; a host that hangs must leave time for the stand-in
                raw = resp.read()
                if resp.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
            doc = json.loads(raw)
            if doc.get("status") in ("OK", "DELAYED") and isinstance(doc.get("tickers"), list):
                return doc, host
            last = "%s: status %s %s" % (host, doc.get("status"), str(doc.get("message") or "")[:120])
        except Exception as e:  # noqa: BLE001
            last = "%s: %s" % (host, str(e)[:160])
    raise RuntimeError(last or "no host answered")


def norm(sym):
    """One spelling across vendors for a class share or a preferred (justhodl-us-eod's rule): BRK.B = BRK-B, HPEpC = HPE-PC."""
    t = str(sym or "").strip()
    m = _PREF.match(t)
    if m:
        return m.group(1) + "-P" + m.group(2)
    return re.sub(r"[./ ]", "-", t.upper())


def universe():
    """{norm: ticker in the warehouse's spelling} from Nasdaq Trader's directory as justhodl-us-eod keeps it; {} when it cannot be read."""
    try:
        raw = S3.get_object(Bucket=BUCKET, Key=UNIVERSE_KEY)["Body"].read()
        text = (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw).decode("utf-8", "replace")
    except Exception:  # noqa: BLE001
        return {}
    lines = [x for x in text.splitlines() if x.strip()]
    if not lines or "|" not in lines[0]:
        return {}
    head = [h.strip() for h in lines[0].split("|")]
    if "Symbol" not in head or "Test Issue" not in head:
        return {}
    ix = {h: i for i, h in enumerate(head)}
    out = {}
    for line in lines[1:]:
        cells = line.split("|")
        if len(cells) < len(head) or line.startswith("File Creation Time") or cells[ix["Test Issue"]].strip().upper() == "Y":
            continue
        t = (cells[ix["CQS Symbol"]].strip() if "CQS Symbol" in ix else "") or cells[ix["Symbol"]].strip()
        if t and " " not in t:
            out[norm(t)] = t
    return out


def fmp_quotes(key):
    """FMP's whole-exchange quote files: ([quote, ...], exchanges that answered). The address is never logged."""
    quotes, answered = [], []
    for ex in FMP_EXCHANGES:
        try:
            req = urllib.request.Request(FMP_QUOTES % (ex, key), headers={"User-Agent": "justhodl-polygon-today/" + VERSION, "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=8) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
            doc = json.loads(raw)
        except Exception:  # noqa: BLE001
            continue
        if isinstance(doc, list) and doc:
            quotes.extend(q for q in doc if isinstance(q, dict))
            answered.append(ex)
    return quotes, answered


def stand_in_rows(quotes, uni, now_utc):
    """The forming day bars of the current New York session from FMP's quotes, for the tickers listed in the United
    States: a name counts when its quote was stamped today at or after the open and carries a price. The day's high and
    low are never inside the open and the last price (a quote file's range can trail its own last price by a tick).
    Returns (rows, as_of_ms, n_stale)."""
    today = now_utc.astimezone(NY).date()
    open_ts = session_open_ts(today)
    rows, newest, n_stale = {}, 0, 0
    for q in quotes:
        t = uni.get(norm(q.get("symbol")))
        try:
            o, h, l, c, v = (float(q.get(k) or 0) for k in ("open", "dayHigh", "dayLow", "price", "volume"))
            stamp = int(float(q.get("timestamp") or 0))
        except (TypeError, ValueError):
            continue
        stamp = stamp // 1000 if stamp > 1e11 else stamp
        if not t or c <= 0 or not stamp:
            continue
        if stamp < open_ts or datetime.fromtimestamp(stamp, tz=NY).date() != today or o <= 0 or v <= 0:
            n_stale += 1
            continue
        h, l = max(h, o, c), min(x for x in (l, o, c) if x > 0)
        rows[t] = [f(o), f(h), f(l), f(c), f(v, 0), None, stamp * 1000]
        newest = max(newest, stamp * 1000)
    return rows, newest, n_stale


def forming_rows(tickers, now_utc):
    """The forming day bars of the CURRENT New York session: a ticker counts when its snapshot `updated` stamp falls on
    today's NY date at or after the open and its day block carries a close. Returns (rows, as_of_ms, n_seen, n_stale)."""
    today = now_utc.astimezone(NY).date()
    open_ts = session_open_ts(today)
    rows, newest, n_stale = {}, 0, 0
    for tk in tickers:
        t = str(tk.get("ticker") or "").strip().upper()
        day = tk.get("day") or {}
        upd = tk.get("updated") or 0
        try:
            upd_ms = int(upd) // 1_000_000 if int(upd) > 1e15 else int(upd)
        except (TypeError, ValueError):
            upd_ms = 0
        if not t or not day or day.get("c") in (None, 0) or not upd_ms:
            continue
        if upd_ms < open_ts * 1000 or datetime.fromtimestamp(upd_ms / 1000, tz=NY).date() != today:
            n_stale += 1                                               # last touched on an earlier session: not a forming bar
            continue
        rows[t] = [f(day.get("o")), f(day.get("h")), f(day.get("l")), f(day.get("c")), f(day.get("v"), 0), f(day.get("vw")), upd_ms]
        if upd_ms > newest:
            newest = upd_ms
    return rows, newest, n_stale


def last_reading(now):
    """Minutes since the last stand-in reading of today's session was stored, or None."""
    try:
        man = json.loads(S3.get_object(Bucket=BUCKET, Key=MANIFEST_KEY)["Body"].read())
        if not man.get("stand_in") or man.get("session") != now.astimezone(NY).date().isoformat():
            return None
        return (now - datetime.fromisoformat(man["generated_at"])).total_seconds() / 60.0
    except Exception:  # noqa: BLE001
        return None


def lambda_handler(event, context=None, now=None):
    chain_guard.begin(event, context)
    t0 = time.time()
    now = now or datetime.now(timezone.utc)
    ny = now.astimezone(NY)
    out = {"engine": "justhodl-polygon-today", "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "ny_time": ny.strftime("%Y-%m-%d %H:%M"), "delay_minutes": DELAY_MINUTES}
    if ny.weekday() >= 5 or (ny.hour, ny.minute) < SESSION_OPEN:
        out.update({"wrote": False, "why": "outside a New York session (weekend or before 09:30 ET)", "seconds": round(time.time() - t0, 2)})
        print(json.dumps(out))
        return out
    stand_in, delay, source = None, DELAY_MINUTES, "polygon snapshot v2 (all US tickers, %d-minute delayed): day o/h/l/c/v/vw per ticker, updated stamp" % DELAY_MINUTES
    try:
        key = managed_secret(("POLYGON_API_KEY", "POLYGON_KEY", "POLY_KEY"), ("/justhodl/polygon/api-key",))
        if not key:
            raise LookupError("no Polygon key in SSM")
        doc, host = snapshot(key)
        tickers = doc.get("tickers") or []
        rows, newest_ms, n_stale = forming_rows(tickers, now)
        out.update({"host": host, "snapshot_status": doc.get("status"), "n_tickers": len(tickers), "n_forming": len(rows), "n_stale": n_stale})
    except Exception as e:  # noqa: BLE001 - Massive refused or is gone: FMP's whole-exchange quotes stand in (the error's name only, never its text)
        why = type(e).__name__
        ago = last_reading(now)
        if ago is not None and 0 <= ago < STAND_IN_EVERY_MIN - 1 and not (event or {}).get("force"):
            out.update({"wrote": False, "massive": why, "why": "FMP's whole-exchange files were read %.0f minutes ago (every %d minutes)" % (ago, STAND_IN_EVERY_MIN), "seconds": round(time.time() - t0, 2)})
            print(json.dumps(out))
            return out
        try:
            fmp_key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        except Exception:  # noqa: BLE001
            fmp_key = None
        quotes, answered = fmp_quotes(fmp_key) if fmp_key else ([], [])
        rows, newest_ms, n_stale = stand_in_rows(quotes, universe(), now)
        host, tickers = "fmp:batch-exchange-quote", quotes
        out.update({"host": host, "massive": why, "stand_in": True, "exchanges": answered, "n_tickers": len(quotes), "n_forming": len(rows), "n_stale": n_stale})
        if len(rows) < STAND_IN_MIN:
            out.update({"wrote": False, "why": "Massive's snapshot was not read (%s) and FMP's quotes do not make a session (%d names with a bar of today)" % (why, len(rows)),
                        "seconds": round(time.time() - t0, 2)})
            print(json.dumps(out))
            return out
        delay = max(0, int(round((now.timestamp() * 1000 - newest_ms) / 60000.0)))
        out["delay_minutes"] = delay
        stand_in = {"for": "Massive's all-tickers snapshot", "why": why, "source": "fmp-batch-exchange-quote", "exchanges": answered, "no": ["vw"]}
        source = "FMP whole-exchange quotes (%s): open, day high / low, last price, volume per name, the quote's own stamp - standing in for Massive's snapshot" % ", ".join(answered)
    if not rows:
        out.update({"wrote": False, "why": "the snapshot carries no forming day bar for this session yet (holiday, or the delayed tape has not reached the open)", "seconds": round(time.time() - t0, 2)})
        print(json.dumps(out))
        return out
    session = ny.date()
    as_of = datetime.fromtimestamp(newest_ms / 1000, tz=timezone.utc).isoformat(timespec="seconds")
    body = {"engine": "justhodl-polygon-today", "version": VERSION, "session": session.isoformat(), "t": session_open_ts(session), "as_of": as_of, "delay_minutes": delay,
            "generated_at": out["generated_at"], "source": source,
            "fields": ["o", "h", "l", "c", "v", "vw", "updated_ms"], "n": len(rows), "rows": rows}
    if stand_in:
        body["stand_in"] = stand_in
    S3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=gzip.compress(json.dumps(body, separators=(",", ":")).encode()), ContentType="application/json", ContentEncoding="gzip", CacheControl="public, max-age=60")
    man = {k: body[k] for k in ("engine", "version", "session", "t", "as_of", "delay_minutes", "generated_at", "n")}
    man.update({"key": OUT_KEY, "host": host, "stand_in": stand_in, "n_tickers": len(tickers), "n_stale": n_stale, "seconds": round(time.time() - t0, 2),
                "sample": {t: rows[t] for t in ("SPY", "QQQ", "AAPL", "TLT", "GLD") if t in rows}})
    S3.put_object(Bucket=BUCKET, Key=MANIFEST_KEY, Body=json.dumps(man).encode(), ContentType="application/json", CacheControl="public, max-age=60")
    out.update({"wrote": True, "session": body["session"], "as_of": as_of, "n": len(rows), "sample_spy": rows.get("SPY"), "seconds": man["seconds"]})
    print(json.dumps(out))
    return out
