"""justhodl-options-bank - every option chain our engines read, kept in the warehouse once a day.

Ten engines asked Massive (Polygon) for option chains, each for itself.  Massive no longer answers option snapshots
(HTTP 403 NOT_AUTHORIZED, ops 7391), and Cboe refuses a client that says who it is.  This engine is the one that asks a
provider: once a day, after the US options session has ended, it reads Alpaca's option snapshots (the free
"indicative" feed: delayed trades, quotes derived from OPRA, implied volatility and greeks) with Alpaca's contract
list (open interest) for each underlying our engines use, and keeps the chain, one write-once document a chain a
session:

    options-bank/cboe/<year>/<session>/<SYMBOL>.json.gz      the chain (see ob_build); "source" says whose it is
    options-bank/cboe/manifest.json.gz                       every underlying's newest session and where it is
    options-bank/cboe/_state/state.json.gz

(The folder keeps its first name: the shared reader, options_bank_read, reads it there, and every engine carries that
reader.)  The chains are kept outside data/ on purpose: they are a provider's quotes, read by our engines, never served.

Alpaca's keys are read from SSM (KEY_ID, KEY_SECRET below, SecureString) at every run.  Until both are there, a run
asks nothing, writes nothing and says it is waiting for the keys: the day they are stored, the next run starts the bank.

A day without a session (a holiday) is told from the first chain: not one SPY contract traded that day, so nothing is
written.  A chain already kept for the session is not asked for again.

Events:  {}                             the daily run
         {"dry_run": true}              read, build and check; write nothing; return the summary
         {"symbols": ["SPY", ...]}      these underlyings instead of the list
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3

import ob_build as B

ENGINE = "justhodl-options-bank"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "options-bank/cboe/"
CHAIN = ROOT + "%s/%s/%s.json.gz"
MANIFEST = ROOT + "manifest.json.gz"
STATE = ROOT + "_state/state.json.gz"
SOURCE = "alpaca-indicative"
DATA = "https://data.alpaca.markets"
TRADING = ("https://paper-api.alpaca.markets", "https://api.alpaca.markets")    # paper keys answer on the first, live keys on the second
KEY_ID = "/justhodl/alpaca/api-key-id"
KEY_SECRET = "/justhodl/alpaca/api-secret-key"
HEADERS = {"User-Agent": "JustHodl-options-bank/2.0 (+https://justhodl.ai)", "Accept": "application/json"}
GAP_S = 0.34                # one call every 0.34 s at most, across the workers: under the free plan's 200 a minute
HORIZON_DAYS = 1100         # contracts out to three years (Alpaca lists only the next week's unless told)
MAX_PAGES = 60
DESKS = {"tickets": "data/trade-tickets.json", "cascade": "data/theme-cascade.json", "radar": "data/convergence-radar.json",
         "momentum": "data/momentum-leaders.json"}
SENTINEL = "SPY"            # the first chain read: it says whether there was a session
WORKERS = 4
TIMEOUT_S = 25
MAX_BYTES = 48 * 1024 * 1024
BUDGET_S = 780
MAX_SYMBOLS = 400
KEEP_SESSIONS = 60          # sessions listed in the manifest

s3 = boto3.client("s3")
ssm = boto3.client("ssm")
_gate = threading.Lock()
_last = [0.0]
_trading = []               # the trading host the keys answered on, once found


# ----------------------------------------------------------------------------------------------- the bucket
def _get(key):
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                                # noqa: BLE001
        return None
    return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body


def _json(key):
    raw = _get(key)
    try:
        return json.loads(raw) if raw else None
    except Exception:                                # noqa: BLE001
        return None


def _put(key, doc, meta=None):
    body = gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 6)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", ContentEncoding="gzip",
                  CacheControl="no-store", Metadata=meta or {})
    return len(body)


# ----------------------------------------------------------------------------------------------- the provider
def keys():
    """(key id, secret) from SSM, or None while either is not stored.  Read at every run, never cached across runs."""
    got = []
    for name in (KEY_ID, KEY_SECRET):
        try:
            got.append((ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"].get("Value") or "").strip())
        except Exception as exc:                     # noqa: BLE001 - ParameterNotFound until Khalid stores it
            if "ParameterNotFound" not in type(exc).__name__ + str(exc):
                print("[options-bank] %s could not be read: %s" % (name, type(exc).__name__))
            return None
    return tuple(got) if all(got) else None


def call(url, auth):
    """(json, None) or (None, why).  Paced across threads; a 429 or a 5xx is asked again, twice."""
    headers = dict(HEADERS, **{"APCA-API-KEY-ID": auth[0], "APCA-API-SECRET-KEY": auth[1]})
    why = None
    for attempt in range(3):
        with _gate:
            wait = _last[0] + GAP_S - time.time()
            if wait > 0:
                time.sleep(wait)
            _last[0] = time.time()
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=TIMEOUT_S) as resp:
                raw = resp.read(MAX_BYTES + 1)
        except urllib.error.HTTPError as exc:
            why = "HTTP %s" % exc.code
            if exc.code == 429 or exc.code >= 500:
                time.sleep(2 + 3 * attempt)
                continue
            return None, why
        except Exception as exc:                     # noqa: BLE001
            why = type(exc).__name__
            time.sleep(1 + attempt)
            continue
        if len(raw) > MAX_BYTES:
            return None, "larger than %d MB" % (MAX_BYTES // 1048576)
        try:
            return json.loads(raw), None
        except Exception:                            # noqa: BLE001
            return None, "not JSON"
    return None, why


def pages(base, params, auth, take):
    """Every page of a paged answer: take(body) -> the page's items (a dict or a list), merged; (items, None) or (None, why)."""
    out, token = None, None
    for _ in range(MAX_PAGES):
        q = dict(params, **({"page_token": token} if token else {}))
        body, why = call(base + "?" + urllib.parse.urlencode(q), auth)
        if body is None:
            return None, why
        part = take(body)
        if isinstance(part, dict):
            out = dict(out or {}, **part)
        else:
            out = (out or []) + list(part or [])
        token = body.get("next_page_token")
        if not token:
            return (out if out is not None else []), None
    return None, "more than %d pages" % MAX_PAGES


def contract_list(symbol, session, auth):
    """Alpaca's active contracts of the underlying (with open interest), from the trading host the keys answer on."""
    day = datetime.fromisoformat(session).date()
    params = {"underlying_symbols": symbol, "status": "active", "expiration_date_gte": day.isoformat(),
              "expiration_date_lte": (day + timedelta(days=HORIZON_DAYS)).isoformat(), "limit": 10000}
    why = None
    for host in (_trading or list(TRADING)):
        got, why = pages(host + "/v2/options/contracts", params, auth, lambda b: b.get("option_contracts") or [])
        if got is not None:
            if not _trading:
                _trading.append(host)
            return got, None
        if why not in ("HTTP 401", "HTTP 403"):
            break
    return None, why


def read_chain(symbol, session, auth, stamp):
    """(payload in the shape ob_build.chain reads, None, contracts asked) or (None, why, 0)."""
    contracts, why = contract_list(symbol, session, auth)
    if contracts is None:
        return None, "contract list: %s" % why, 0
    snaps, why = pages(DATA + "/v1beta1/options/snapshots/" + urllib.parse.quote(symbol, safe=""),
                       {"feed": "indicative", "limit": 1000}, auth, lambda b: b.get("snapshots") or {})
    if snaps is None:
        return None, "snapshots: %s" % why, 0
    stock, why = call(DATA + "/v2/stocks/snapshots?" + urllib.parse.urlencode({"symbols": symbol, "feed": "iex"}), auth)
    stock = (stock or {}).get(symbol) if isinstance(stock, dict) else None
    return B.alpaca_payload(symbol, snaps, contracts, stock, session, stamp), None, len(snaps)


def lambda_handler(event, context):
    event = event if isinstance(event, dict) else {}
    dry = bool(event.get("dry_run"))
    started = time.time()
    now = datetime.now(timezone.utc)
    stamp = now.isoformat(timespec="seconds")
    session = B.session_of(now)
    state = _json(STATE) or {}
    state.setdefault("symbols", {})
    state.setdefault("sessions", {})
    state.setdefault("no_session", {})

    asked = event.get("symbols")
    if isinstance(asked, list) and asked:
        names, from_desks = [str(s).upper() for s in asked if B.SYMBOL.match(str(s).upper())][:MAX_SYMBOLS], 0
    else:
        names, from_desks = B.pick(B.CORE, {k: _json(v) for k, v in DESKS.items()})
    names = names[:MAX_SYMBOLS]
    summary = {"engine": ENGINE, "version": B.VERSION, "generated_at": stamp, "dry_run": dry, "session": session,
               "underlyings": len(names), "from_the_desks": from_desks}

    auth = keys()
    if auth is None:
        summary.update(waiting_for_keys="Alpaca's keys are not in SSM (%s, %s): nothing is asked or written" % (KEY_ID, KEY_SECRET),
                       seconds=round(time.time() - started, 1))
        print("[options-bank] %s" % json.dumps(summary))
        return summary

    if session in state["no_session"] and not dry:
        summary.update(no_session=state["no_session"][session], seconds=round(time.time() - started, 1))
        print("[options-bank] %s" % json.dumps(summary))
        return summary

    done = {s for s, v in state["symbols"].items() if v.get("session") == session}
    kept, not_kept, wire = {}, {}, 0

    def before_of(symbol):
        rec = state["symbols"].get(symbol) or {}
        return _json(rec["key"]) if rec.get("key") and rec.get("session") != session else None

    def one(symbol):
        if time.time() - started > BUDGET_S:
            return symbol, None, "the run's time was up", 0
        payload, why, size = read_chain(symbol, session, auth, stamp)
        if payload is None:
            return symbol, None, why, size
        try:
            doc = B.chain(symbol, payload, stamp, session, SOURCE)
        except ValueError as exc:
            return symbol, None, str(exc), size
        return symbol, doc, None, size

    def keep(symbol, doc, size):
        rec = {"session": session, "key": CHAIN % (session[:4], session, symbol), "captured_at": stamp, **doc["counts"]}
        if not dry:
            rec["bytes"] = _put(rec["key"], doc, {"session": session, "symbol": symbol, "contracts": str(doc["counts"]["contracts"])})
            state["symbols"][symbol] = rec
        kept[symbol] = rec

    # the sentinel first: was there a session at all?
    todo = [s for s in names if s not in done]
    if SENTINEL in todo:
        symbol, doc, why, size = one(SENTINEL)
        wire += size
        if doc is None:
            summary.update(stopped="%s could not be read (%s): nothing is written without it" % (SENTINEL, why), seconds=round(time.time() - started, 1))
            print("[options-bank] %s" % json.dumps(summary))
            return summary
        refused = B.idle(doc) or B.check(doc, before_of(SENTINEL))
        if refused and "no session" in refused:
            if not dry:
                state["no_session"][session] = refused
                _put(STATE, state)
            summary.update(no_session=refused, seconds=round(time.time() - started, 1))
            print("[options-bank] %s" % json.dumps(summary))
            return summary
        if refused:
            not_kept[SENTINEL] = refused
        else:
            keep(SENTINEL, doc, size)
        todo = [s for s in todo if s != SENTINEL]

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for symbol, doc, why, size in pool.map(one, todo):
            wire += size
            if doc is None:
                not_kept[symbol] = why
                continue
            refused = B.check(doc)
            if refused:
                not_kept[symbol] = refused
                continue
            keep(symbol, doc, size)

    summary.update({
        "kept": len(kept), "kept_before_this_run": len(done), "not_kept": not_kept,
        "contracts": sum(v["contracts"] for v in kept.values()),
        "snapshots_read": wire, "mb_written": round(sum(v.get("bytes", 0) for v in kept.values()) / 1e6, 1),
        "seconds": round(time.time() - started, 1),
    })
    if dry:
        summary["sample"] = {s: kept[s] for s in list(kept)[:5]}
        print("[options-bank] %s" % json.dumps({k: summary[k] for k in ("version", "dry_run", "session", "underlyings", "kept", "contracts", "seconds")}))
        return summary
    if kept:
        state["sessions"][session] = {"kept": len(kept) + len(done), "at": stamp}
    state["sessions"] = {d: state["sessions"][d] for d in sorted(state["sessions"])[-KEEP_SESSIONS:]}
    state["no_session"] = {d: state["no_session"][d] for d in sorted(state["no_session"])[-KEEP_SESSIONS:]}
    _put(STATE, state)
    _put(MANIFEST, {
        "schema": "options-bank-manifest.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": stamp,
        "what": "Alpaca's option snapshots (indicative feed) with its open interest, every underlying our engines read, one document a chain a "
                "session, kept once a day after the US options session. Engines read it through options_bank_read; none of them asks a provider.",
        "source": SOURCE, "newest_session": (sorted(state["sessions"]) or [None])[-1], "sessions": state["sessions"],
        "no_session": state["no_session"], "symbols": state["symbols"], "fields": B.FIELDS,
        "last_run": {k: summary[k] for k in ("session", "underlyings", "from_the_desks", "kept", "kept_before_this_run", "not_kept", "contracts", "snapshots_read", "mb_written", "seconds")},
    })
    print("[options-bank] %s" % json.dumps({k: summary[k] for k in ("version", "dry_run", "session", "underlyings", "kept", "kept_before_this_run", "contracts", "mb_written", "seconds")}))
    return summary
