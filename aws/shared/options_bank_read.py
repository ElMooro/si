"""options_bank_read - read the options bank, and answer a Massive (Polygon) option request from it in Massive's envelope.

The bank (justhodl-options-bank) keeps Cboe's delayed chain of every underlying our engines read, once a day:
    options-bank/cboe/<year>/<session>/<SYMBOL>.json.gz        options-bank/cboe/manifest.json.gz

    chain("SPY")                      -> the bank's own document (see the engine's ob_build), or None
    answer(url)                       -> bytes in Massive's envelope for
        /v3/snapshot/options/<SYM>                 (expiration_date / strike_price filters, contract_type, sort, order,
                                                    limit, and the cursor it hands out itself)
        /v3/snapshot/options/<SYM>/<O:contract>
        /v3/reference/options/contracts            (underlying_ticker given)
        /v2/aggs/ticker/<O:contract>/prev
      or None when the bank cannot answer (not kept, too old, a parameter it does not reproduce).

What an answer is and is not: the chain as it stood after the session named in it (stand_in.session), not the live
tape; open interest is the figure Cboe showed that day; a contract Cboe quoted no volatility for carries no
implied_volatility and no greeks (never a zero).  Every answer says so in a top-level "stand_in" block.
"""
from __future__ import annotations

import base64
import gzip
import hashlib
import json
import os
import re
import time
import urllib.parse
from datetime import datetime, timedelta, timezone

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "options-bank/cboe/"
MANIFEST = ROOT + "manifest.json.gz"
MAX_AGE_DAYS = 5                    # a chain older than this is not an answer (covers a long weekend)
HOSTS = ("api.polygon.io", "api.massive.com")
CHAIN_RE = re.compile(r"^/v3/snapshot/options/([A-Z][A-Z0-9.]{0,9})/?$")
ONE_RE = re.compile(r"^/v3/snapshot/options/([A-Z][A-Z0-9.]{0,9})/(O:[A-Z0-9]{16,24})/?$")
CONTRACTS_RE = re.compile(r"^/v3/reference/options/contracts/?$")
PREV_RE = re.compile(r"^/v2/aggs/ticker/(O:[A-Z0-9]{16,24})/prev/?$")
OCC = re.compile(r"^([A-Z][A-Z0-9]{0,5})(\d{2})(\d{2})(\d{2})([CP])(\d{8})$")
RANGED = ("expiration_date", "strike_price")
OPS = ("", ".gte", ".gt", ".lte", ".lt")
STATS = {"hits": 0, "not_kept": 0, "too_old": 0, "unshaped": 0, "errors": 0}
_TTL = 900
_MAX_DOCS = 12
_cache: dict = {}
_S3 = None


def _s3():
    global _S3
    if _S3 is None:
        import boto3
        _S3 = boto3.client("s3", region_name="us-east-1")
    return _S3


def _get(key):
    now = time.time()
    hit = _cache.get(key)
    if hit and now - hit[0] < _TTL:
        return hit[1]
    try:
        raw = _s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
        val = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        val = None
    if len(_cache) >= _MAX_DOCS:
        _cache.pop(next(iter(_cache)))
    _cache[key] = (now, val)
    return val


def manifest():
    return _get(MANIFEST) or {}


def chain(symbol, now=None, max_age_days=MAX_AGE_DAYS):
    """The newest chain kept for an underlying, or None when none is kept or it is older than max_age_days."""
    rec = (manifest().get("symbols") or {}).get(str(symbol).upper())
    if not isinstance(rec, dict) or not rec.get("key") or not rec.get("session"):
        STATS["not_kept"] += 1
        return None
    today = (now or datetime.now(timezone.utc)).date()
    try:
        age = (today - datetime.strptime(rec["session"], "%Y-%m-%d").date()).days
    except ValueError:
        return None
    if age > max_age_days:
        STATS["too_old"] += 1
        return None
    doc = _get(rec["key"])
    if not isinstance(doc, dict) or not isinstance(doc.get("rows"), list) or doc.get("symbol") != str(symbol).upper():
        STATS["not_kept"] += 1
        return None
    return doc


def occ(name):
    m = OCC.match(str(name or ""))
    if not m:
        return None
    root, yy, mm, dd, cp, strike = m.groups()
    k = int(strike) / 1000.0
    return {"root": root, "expiry": "20%s-%s-%s" % (yy, mm, dd), "kind": "call" if cp == "C" else "put", "strike": int(k) if k == int(k) else k}


def _new_york_offset(at):
    year = at.year
    march = datetime(year, 3, 8, 7, tzinfo=timezone.utc)
    march += timedelta(days=(6 - march.weekday()) % 7)
    november = datetime(year, 11, 1, 6, tzinfo=timezone.utc)
    november += timedelta(days=(6 - november.weekday()) % 7)
    return timedelta(hours=4 if march <= at < november else 5)


def _ns(iso):
    try:
        at = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
    except ValueError:
        return None
    if at.tzinfo is None:
        at = at.replace(tzinfo=timezone.utc)
    return int(at.timestamp()) * 1000000000


def _trade_ns(text, ceiling):
    """Cboe writes a contract's last trade in New York time without a zone; never later than the capture."""
    try:
        local = datetime.fromisoformat(str(text)[:19])
    except ValueError:
        return None
    at = local.replace(tzinfo=timezone.utc)
    at += _new_york_offset(at)
    ns = int(at.timestamp()) * 1000000000
    return ns if 946684800000000000 <= ns <= ceiling else None


def _clean(d):
    return {k: v for k, v in d.items() if v is not None}


def result(doc, row, parsed=None):
    """One contract in the shape of a row of Massive's option-chain snapshot."""
    i = {f: n for n, f in enumerate(doc["fields"])}
    p = parsed or occ(row[0])
    g = lambda f: row[i[f]] if f in i else None        # noqa: E731
    stamp = _ns(doc.get("captured_at")) or 0
    spot = (doc.get("underlying") or {}).get("price")
    bid, ask, last, pc, vol = g("bid"), g("ask"), g("last"), g("pc"), g("vol")
    mid = (bid + ask) / 2.0 if (bid or 0) > 0 and (ask or 0) > 0 else None
    out = {}
    even = None
    if mid is not None:
        even = round(p["strike"] + mid if p["kind"] == "call" else p["strike"] - mid, 4)
        out["break_even_price"] = even
    day = {}
    if (vol or 0) > 0:
        day = _clean({
            "change": round(last - pc, 4) if last is not None and pc else None,
            "change_percent": round((last / pc - 1.0) * 100.0, 4) if last is not None and pc else None,
            "close": last, "high": g("high") or None, "low": g("low") or None, "open": g("open") or None,
            "previous_close": pc or None, "volume": int(vol), "last_updated": stamp})
    out["day"] = day
    out["details"] = {"contract_type": p["kind"], "exercise_style": "american", "expiration_date": p["expiry"],
                      "shares_per_contract": 100, "strike_price": p["strike"], "ticker": "O:" + row[0]}
    iv = g("iv")
    if (iv or 0) > 0:
        out["greeks"] = _clean({"delta": g("delta"), "gamma": g("gamma"), "theta": g("theta"), "vega": g("vega")})
        out["implied_volatility"] = iv
    else:
        out["greeks"] = {}
    if bid is not None or ask is not None:
        out["last_quote"] = _clean({"ask": ask, "ask_size": g("as"), "bid": bid, "bid_size": g("bs"), "midpoint": round(mid, 4) if mid is not None else None,
                                    "last_updated": stamp, "timeframe": "DELAYED"})
    trade = _trade_ns(g("lt"), stamp) if g("lt") else None
    if last and trade:
        out["last_trade"] = {"price": last, "sip_timestamp": trade, "timeframe": "DELAYED"}
    out["open_interest"] = int(g("oi") or 0)
    out["underlying_asset"] = _clean({"change_to_break_even": round(even - spot, 4) if even is not None and spot else None,
                                      "last_updated": stamp, "price": spot, "ticker": doc["symbol"], "timeframe": "DELAYED"})
    return out


def _filters(q):
    """The query's filters as {field: [(op, value)]}, plus contract_type; None for a parameter not reproduced."""
    out = {"expiration_date": [], "strike_price": [], "contract_type": None}
    for key, value in q.items():
        if key in ("limit", "sort", "order", "cursor", "underlying_ticker", "expired"):
            continue
        if key == "contract_type":
            if value not in ("call", "put"):
                return None
            out["contract_type"] = value
            continue
        base, _, op = key.partition(".")
        if base not in RANGED or ("." + op if op else "") not in OPS:
            return None
        if base == "strike_price":
            try:
                value = float(value)
            except ValueError:
                return None
        elif not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            return None
        out[base].append((op or "eq", value))
    return out


def _passes(value, tests):
    for op, want in tests:
        if op == "eq" and value != want:
            return False
        if op == "gte" and value < want:
            return False
        if op == "gt" and value <= want:
            return False
        if op == "lte" and value > want:
            return False
        if op == "lt" and value >= want:
            return False
    return True


def select(doc, flt, sort="ticker", order="asc"):
    """[(row, parsed)] of the chain passing the filters, the underlying's own contracts only, in Massive's order."""
    root = doc["symbol"].replace(".", "")
    out = []
    for row in doc["rows"]:
        p = occ(row[0])
        if not p or p["root"] != root:
            continue
        if flt["contract_type"] and p["kind"] != flt["contract_type"]:
            continue
        if not _passes(p["expiry"], flt["expiration_date"]) or not _passes(float(p["strike"]), flt["strike_price"]):
            continue
        out.append((row, p))
    if sort == "expiration_date":
        out.sort(key=lambda x: (x[1]["expiry"], x[0][0]))
    elif sort == "strike_price":
        out.sort(key=lambda x: (float(x[1]["strike"]), x[0][0]))
    if order == "desc":
        out.reverse()
    return out


def _pack(d):
    return base64.urlsafe_b64encode(json.dumps(d, separators=(",", ":"), sort_keys=True).encode()).decode().rstrip("=")


def _unpack(text):
    try:
        return json.loads(base64.urlsafe_b64decode(text + "=" * (-len(text) % 4)))
    except Exception:  # noqa: BLE001
        return None


def _stand_in(doc):
    return {"source": doc.get("source"), "session": doc.get("session"), "captured_at": doc.get("captured_at"), "bank": "justhodl-options-bank"}


def _body(d):
    return json.dumps(d, separators=(",", ":")).encode("utf-8")


def _request_id(*parts):
    return "bank-cboe-" + hashlib.sha256("|".join(str(p) for p in parts).encode()).hexdigest()[:16]


def answer(url, now=None):
    """Bank answer (bytes, Massive's envelope) for a Massive option URL, or None."""
    try:
        u = urllib.parse.urlsplit(url)
        if u.netloc not in HOSTS:
            return None
        pairs = urllib.parse.parse_qsl(u.query, keep_blank_values=True)
        q = {k: v for k, v in pairs if k not in ("apiKey", "apikey")}
        if len(q) != len([1 for k, _v in pairs if k not in ("apiKey", "apikey")]):
            STATS["unshaped"] += 1
            return None
        m = CHAIN_RE.match(u.path)
        if m:
            return _chain_answer(u, m.group(1), q, now)
        m = ONE_RE.match(u.path)
        if m:
            return _one_answer(m.group(1), m.group(2), q, now)
        if CONTRACTS_RE.match(u.path):
            return _contracts_answer(u, q, now)
        m = PREV_RE.match(u.path)
        if m:
            return _prev_answer(m.group(1), q, now)
        return None
    except Exception:  # noqa: BLE001
        STATS["errors"] += 1
        return None


def _page(u, q, default_limit, max_limit):
    """(state, None) from the query or the cursor we handed out; (None, True) when it is not reproduced."""
    if "cursor" in q:
        state = _unpack(q["cursor"])
        if not isinstance(state, dict) or state.get("p") != u.path or set(q) - {"cursor", "limit", "sort", "order"}:
            return None
        return state
    try:
        limit = int(q.get("limit") or default_limit)
    except ValueError:
        return None
    sort, order = q.get("sort", "ticker"), q.get("order", "asc")
    if not 1 <= limit <= max_limit or sort not in ("ticker", "expiration_date", "strike_price") or order not in ("asc", "desc"):
        return None
    flt = _filters(q)
    if flt is None:
        return None
    return {"p": u.path, "o": 0, "l": limit, "s": sort, "r": order, "f": flt, "u": q.get("underlying_ticker")}


def _chain_answer(u, symbol, q, now):
    state = _page(u, q, 10, 250)
    if state is None:
        STATS["unshaped"] += 1
        return None
    doc = chain(symbol, now)
    if doc is None:
        return None
    if state.get("d") and state["d"] != doc.get("session"):
        STATS["unshaped"] += 1                       # the bank moved on between two pages: the chain is asked again
        return None
    flt = {"expiration_date": [tuple(x) for x in state["f"]["expiration_date"]], "strike_price": [tuple(x) for x in state["f"]["strike_price"]],
           "contract_type": state["f"]["contract_type"]}
    rows = select(doc, flt, state["s"], state["r"])
    page = rows[state["o"]:state["o"] + state["l"]]
    body = {"results": [result(doc, r, p) for r, p in page], "status": "OK",
            "request_id": _request_id(symbol, doc.get("session"), state["o"], len(page)), "stand_in": _stand_in(doc)}
    if state["o"] + state["l"] < len(rows):
        nxt = dict(state, o=state["o"] + state["l"], d=doc.get("session"))
        body["next_url"] = "https://%s%s?cursor=%s" % (u.netloc, u.path, _pack(nxt))
    STATS["hits"] += 1
    return _body(body)


def _one_answer(symbol, contract, q, now):
    if q:
        STATS["unshaped"] += 1
        return None
    doc = chain(symbol, now)
    if doc is None:
        return None
    name = contract[2:]
    for row in doc["rows"]:
        if row[0] == name:
            STATS["hits"] += 1
            return _body({"results": result(doc, row), "status": "OK", "request_id": _request_id(contract, doc.get("session")), "stand_in": _stand_in(doc)})
    STATS["not_kept"] += 1
    return None


def _contracts_answer(u, q, now):
    symbol = str(q.get("underlying_ticker") or "")
    if "cursor" not in q and (not re.fullmatch(r"[A-Z][A-Z0-9.]{0,9}", symbol) or str(q.get("expired", "false")).lower() != "false"):
        STATS["unshaped"] += 1
        return None
    state = _page(u, q, 10, 1000)
    if state is None or not state.get("u"):
        STATS["unshaped"] += 1
        return None
    doc = chain(state["u"], now)
    if doc is None:
        return None
    flt = {"expiration_date": [tuple(x) for x in state["f"]["expiration_date"]], "strike_price": [tuple(x) for x in state["f"]["strike_price"]],
           "contract_type": state["f"]["contract_type"]}
    rows = select(doc, flt, state["s"], state["r"])
    page = rows[state["o"]:state["o"] + state["l"]]
    body = {"results": [{"cfi": "OC" if p["kind"] == "call" else "OP", "contract_type": p["kind"], "exercise_style": "american",
                         "expiration_date": p["expiry"], "primary_exchange": "BATO", "shares_per_contract": 100, "strike_price": p["strike"],
                         "ticker": "O:" + r[0], "underlying_ticker": doc["symbol"]} for r, p in page],
            "status": "OK", "request_id": _request_id("contracts", doc["symbol"], doc.get("session"), state["o"], len(page)), "stand_in": _stand_in(doc)}
    if state["o"] + state["l"] < len(rows):
        body["next_url"] = "https://%s%s?cursor=%s" % (u.netloc, u.path, _pack(dict(state, o=state["o"] + state["l"])))
    STATS["hits"] += 1
    return _body(body)


def _prev_answer(contract, q, now):
    """A contract's bar of the banked session, as Massive's previous-close answer; no trade that session = no row."""
    if set(q) - {"adjusted"}:
        STATS["unshaped"] += 1
        return None
    p = occ(contract[2:])
    if not p:
        return None
    doc = chain(p["root"], now)
    if doc is None:
        return None
    i = {f: n for n, f in enumerate(doc["fields"])}
    rows = []
    for row in doc["rows"]:
        if row[0] != contract[2:]:
            continue
        if (row[i["vol"]] or 0) > 0 and row[i["last"]]:
            close = datetime.strptime(doc["session"], "%Y-%m-%d").replace(hour=21, tzinfo=timezone.utc)
            close -= timedelta(hours=1) if _new_york_offset(close) == timedelta(hours=4) else timedelta(0)
            rows = [_clean({"T": contract, "v": int(row[i["vol"]]), "o": row[i["open"]] or None, "c": row[i["last"]], "h": row[i["high"]] or None,
                            "l": row[i["low"]] or None, "t": int(close.timestamp()) * 1000})]
        break
    else:
        STATS["not_kept"] += 1
        return None
    STATS["hits"] += 1
    return _body({"ticker": contract, "queryCount": len(rows), "resultsCount": len(rows), "adjusted": True, "results": rows, "status": "OK",
                  "request_id": _request_id("prev", contract, doc.get("session")), "count": len(rows), "stand_in": _stand_in(doc)})
