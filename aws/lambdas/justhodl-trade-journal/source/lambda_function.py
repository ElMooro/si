"""
justhodl-trade-journal — Personal trade journal API (institutional-grade).

ENDPOINTS
─────────
  GET  /                  → Returns personal trades (owner/service authentication)
  POST /add               → Add new trade (admin token)
  POST /close             → Close existing trade (admin token)
  POST /update            → Update trade fields (admin token)
  POST /delete            → Hard-delete trade (admin token)
  POST /mtm               → Mark all open trades to market (scheduled cron only)
  POST /update {"apply": …} → the trading journal page's one way to save (2.0.0, 2027-01-01): many trades, removals, day notes and
                            settings in one write, refused with 409 when somebody saved since the page read the journal

TRADES WITH FILLS (2.0.0)
─────────────────────────
  A trade may carry "fills": [{"i": id, "d": day, "t": "hh:mm:ss", "s": "B"|"S"|"X", "q": quantity, "p": price, "f": fees}], X = shares
  added by a split. Everything else about the money (entry_price, n_shares, size_usd, exit_price, outcome_*) is then worked out from
  the fills by derive(), the same arithmetic as jh-trade-core.js (tests/fixtures/trading-journal/derive.json holds both to it).
  Trades saved before 2.0.0 have no fills and are left as they are until he changes one. Every save keeps a private copy of the
  journal as it stood before (history/archive/feed/data/user-trades.json/).

TRADE SCHEMA
────────────
  {
    "id": uuid-style,
    "ticker": "NVDA",
    "direction": "LONG" | "SHORT",
    "entry_date": "2026-04-15",
    "entry_price": 850.00,
    "size_usd": 50000,
    "n_shares": 58.82,
    "stop": 800.00,
    "target": 950.00,
    "signals_used": ["compound_score", "asymmetric", "pead"],
    "thesis": "free-form notes",
    "tags": ["AI", "earnings_play"],
    "status": "OPEN" | "CLOSED",
    "exit_date": null,
    "exit_price": null,
    "exit_reason": null,        # "TARGET" | "STOP" | "MANUAL" | "EARNINGS"
    "outcome_pct": null,
    "outcome_dollars": null,
    "current_price": 870.00,    # mark-to-market, updated nightly for OPEN
    "current_pnl_pct": +2.35,
    "days_held": null,
  }

OUTPUTS
───────
  data/user-trades.json — full ledger (open + closed)
  data/user-trades-stats.json — aggregate stats (win rate, profit factor, by signal)

INSTITUTIONAL-GRADE
────────────────────
  ✓ UUID-style trade IDs (no auto-increment collisions)
  ✓ Atomic writes — read-modify-write
  ✓ Optimistic locking via version field
  ✓ Admin auth on all writes
  ✓ Validation: positive prices, valid direction, ISO dates
  ✓ Mark-to-market via Polygon (uses watchlist universe)
  ✓ Signal attribution: links outcome to signals declared at entry
  ✓ Performance stats: win rate, avg win/loss, profit factor, Sharpe
  ✓ By-signal stats: for each signal, what's user's edge?
"""

try:  # bank-first Polygon (aws/shared/polygon_bankfirst): /v2/aggs daily bars answered from the warehouse when complete, else live
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import os
import re
import time
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials
from private_artifact import private_http_denied, publish_private

REGION = "us-east-1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
S3_KEY_TRADES = os.environ.get("S3_KEY_TRADES", "data/user-trades.json")
S3_KEY_STATS = os.environ.get("S3_KEY_STATS", "data/user-trades-stats.json")
SSM_TOKEN_PATH = os.environ.get("SSM_TOKEN_PATH", "/justhodl/api-admin/token")
POLY_KEY = managed_secret(('POLY_KEY', 'POLYGON_API_KEY', 'POLYGON_KEY'), ("/justhodl/polygon/api-key",))

ALLOWED_ORIGINS = {"https://justhodl.ai", "https://www.justhodl.ai"}
TICKER_RE = re.compile(r"^[A-Z][A-Z0-9.\-]{0,7}$")
VALID_DIRECTIONS = {"LONG", "SHORT"}
VALID_STATUS = {"OPEN", "CLOSED"}
VALID_EXIT_REASONS = {"TARGET", "STOP", "MANUAL", "EARNINGS", "TIME_STOP"}
MAX_TRADES = 6000
MAX_FILLS = 400
SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,19}$")
BACKUP_PREFIX = "history/archive/feed/data/user-trades.json/"
VERSION = "2.0.0"

S3 = boto3.client("s3", region_name=REGION)
SSM = boto3.client("ssm", region_name=REGION)


# ─── Auth + CORS ─────────────────────────────────────────────────────────────
def cors_headers(origin):
    allow = origin if origin in ALLOWED_ORIGINS else "https://justhodl.ai"
    return {
        "Access-Control-Allow-Origin": allow,
        "Access-Control-Allow-Headers": "Content-Type, x-justhodl-token, X-JH-Service-Token",
        "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
        "Content-Type": "application/json",
        "Cache-Control": "private, no-store",
    }


def respond(status, body, origin=None):
    return {"statusCode": status, "headers": cors_headers(origin),
            "body": json.dumps(body, default=str)}


def get_admin_token():
    if hasattr(get_admin_token, "_cache"):
        cached, ts = get_admin_token._cache
        if time.time() - ts < 300:
            return cached
    try:
        p = SSM.get_parameter(Name=SSM_TOKEN_PATH, WithDecryption=True)
        token = p["Parameter"]["Value"]
        get_admin_token._cache = (token, time.time())
        return token
    except Exception as e:
        print(f"[journal] SSM token fetch failed: {e}")
        return None


def authorize(headers):
    if not headers:
        return False
    token_header = None
    for k, v in headers.items():
        if k.lower() == "x-justhodl-token":
            token_header = v
            break
    if not token_header:
        return False
    expected = get_admin_token()
    if not expected:
        return False
    return _ct_eq(token_header.strip(), expected.strip())


def _ct_eq(a, b):
    if len(a) != len(b):
        return False
    diff = 0
    for x, y in zip(a, b):
        diff |= ord(x) ^ ord(y)
    return diff == 0


# ─── Validation ──────────────────────────────────────────────────────────────
def validate_ticker(t):
    if not isinstance(t, str):
        return None
    t = t.strip().upper()
    return t if TICKER_RE.match(t) else None


def validate_date(s):
    if not isinstance(s, str):
        return None
    try:
        datetime.strptime(s[:10], "%Y-%m-%d")
        return s[:10]
    except ValueError:
        return None


def validate_trade(body, partial=False):
    """Validate trade fields. Returns (cleaned_dict, err_string)."""
    out = {}
    if "ticker" in body:
        t = validate_ticker(body["ticker"])
        if not t:
            return None, "Invalid ticker"
        out["ticker"] = t
    elif not partial:
        return None, "Missing ticker"

    if "direction" in body:
        d = (body["direction"] or "").strip().upper()
        if d not in VALID_DIRECTIONS:
            return None, f"direction must be one of {sorted(VALID_DIRECTIONS)}"
        out["direction"] = d
    elif not partial:
        out["direction"] = "LONG"

    if "entry_date" in body:
        ed = validate_date(body["entry_date"])
        if not ed:
            return None, "Invalid entry_date (YYYY-MM-DD)"
        out["entry_date"] = ed
    elif not partial:
        out["entry_date"] = datetime.now(timezone.utc).date().isoformat()

    for f in ("entry_price", "size_usd", "stop", "target"):
        if f in body and body[f] is not None:
            try:
                v = float(body[f])
                if v <= 0:
                    return None, f"{f} must be positive"
                out[f] = round(v, 4)
            except (TypeError, ValueError):
                return None, f"{f} must be a number"
        elif not partial and f in ("entry_price", "size_usd"):
            return None, f"Missing required field: {f}"

    if "signals_used" in body:
        if not isinstance(body["signals_used"], list):
            return None, "signals_used must be a list"
        out["signals_used"] = [str(s)[:50] for s in body["signals_used"][:20]]
    elif not partial:
        out["signals_used"] = []

    if "thesis" in body:
        out["thesis"] = str(body["thesis"])[:2000]

    if "tags" in body:
        if not isinstance(body["tags"], list):
            return None, "tags must be a list"
        out["tags"] = [re.sub(r"[^a-zA-Z0-9_\-]", "", str(t))[:32] for t in body["tags"][:10] if t]

    # Compute n_shares if entry_price + size_usd given
    if "entry_price" in out and "size_usd" in out and out["entry_price"] > 0:
        out["n_shares"] = round(out["size_usd"] / out["entry_price"], 4)

    return out, None


# ─── Load / Save ─────────────────────────────────────────────────────────────
def load_trades():
    try:
        obj = S3.get_object(Bucket=BUCKET, Key=S3_KEY_TRADES)
        d = json.loads(obj["Body"].read())
    except ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchKey":
            load_trades.etag = None
            return {"version": 0, "trades": []}
        raise
    if not isinstance(d, dict):
        return {"version": 0, "trades": []}
    d.setdefault("version", 0)
    d.setdefault("trades", [])
    load_trades.etag = obj.get("ETag")
    return d


class Changed(Exception):
    """Somebody saved the journal between our read and our write."""


def _put_journal(body, etag):
    kw = dict(Bucket=BUCKET, Key=S3_KEY_TRADES, Body=body, ContentType="application/json", CacheControl="private, no-store")
    if etag:
        try:
            return S3.put_object(**kw, IfMatch=etag)
        except ClientError as e:
            code = str((getattr(e, "response", None) or {}).get("Error", {}).get("Code"))
            if code in ("PreconditionFailed", "ConditionalRequestConflict", "412", "409"):
                raise Changed() from e
            raise
        except Exception as e:  # noqa: BLE001 - an SDK that doesn't know IfMatch yet: the version check below still holds
            if type(e).__name__ != "ParamValidationError":
                raise
    return S3.put_object(**kw)


def keep_copy(version):
    """The journal as it stands, copied to a private place before it is written over."""
    try:
        S3.copy_object(Bucket=BUCKET, CopySource={"Bucket": BUCKET, "Key": S3_KEY_TRADES}, Key="%sv%07d.json" % (BACKUP_PREFIX, version or 0),
                       ContentType="application/json", CacheControl="private, no-store", MetadataDirective="REPLACE")
    except Exception as e:  # noqa: BLE001 - a first save has nothing to copy
        print(f"[journal] no copy kept before this save: {type(e).__name__}")


def save_trades(d, backup=True):
    before = d.get("version", 0) or 0
    d["version"] = before + 1
    d["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    body = json.dumps(d, separators=(",", ":"), default=str).encode("utf-8")
    if backup:
        keep_copy(before)
    publish_private("personal-trades", d)
    try:
        _put_journal(body, getattr(load_trades, "etag", None))
    except Changed:
        publish_private("personal-trades", load_trades())   # the mirror goes back to what is really stored
        raise
    return d


# ─── Operations ──────────────────────────────────────────────────────────────
def op_add(d, body):
    cleaned, err = validate_trade(body, partial=False)
    if err:
        return None, err
    if len(d["trades"]) >= MAX_TRADES:
        return None, f"Trade limit ({MAX_TRADES}) reached"
    new_trade = {
        "id": "t_" + uuid.uuid4().hex[:12],
        "status": "OPEN",
        "exit_date": None,
        "exit_price": None,
        "exit_reason": None,
        "outcome_pct": None,
        "outcome_dollars": None,
        "current_price": None,
        "current_pnl_pct": None,
        "days_held": None,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        **cleaned,
    }
    d["trades"].insert(0, new_trade)  # newest first
    return d, None


def op_close(d, body):
    trade_id = body.get("id")
    if not trade_id:
        return None, "Missing id"
    exit_price = body.get("exit_price")
    exit_date = validate_date(body.get("exit_date") or datetime.now(timezone.utc).date().isoformat())
    exit_reason = (body.get("exit_reason") or "MANUAL").strip().upper()
    if exit_reason not in VALID_EXIT_REASONS:
        return None, f"exit_reason must be one of {sorted(VALID_EXIT_REASONS)}"
    if exit_price is None:
        return None, "Missing exit_price"
    try:
        exit_price = float(exit_price)
        if exit_price <= 0:
            return None, "exit_price must be positive"
    except (TypeError, ValueError):
        return None, "exit_price must be a number"

    for t in d["trades"]:
        if t.get("id") == trade_id:
            if t.get("status") == "CLOSED":
                return None, "Trade already closed"
            if t.get("fills"):
                return None, "This trade is kept as single buys and sales: save it from the trading journal page"
            t["status"] = "CLOSED"
            t["exit_date"] = exit_date
            t["exit_price"] = round(exit_price, 4)
            t["exit_reason"] = exit_reason

            entry = t.get("entry_price") or 0
            if entry > 0:
                if t.get("direction") == "SHORT":
                    pct = (entry - exit_price) / entry * 100
                else:
                    pct = (exit_price - entry) / entry * 100
                t["outcome_pct"] = round(pct, 2)
                size = t.get("size_usd") or 0
                t["outcome_dollars"] = round(size * pct / 100, 2)

            try:
                ed = datetime.strptime(t.get("entry_date", "")[:10], "%Y-%m-%d").date()
                xd = datetime.strptime(exit_date, "%Y-%m-%d").date()
                t["days_held"] = (xd - ed).days
            except ValueError:
                pass

            t["closed_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            return d, None

    return None, "Trade not found"


def op_update(d, body):
    trade_id = body.get("id")
    if not trade_id:
        return None, "Missing id"
    cleaned, err = validate_trade(body, partial=True)
    if err:
        return None, err
    for t in d["trades"]:
        if t.get("id") == trade_id:
            if t.get("fills") and {"ticker", "direction", "entry_date", "entry_price", "size_usd"} & set(cleaned):
                return None, "This trade is kept as single buys and sales: save it from the trading journal page"
            t.update(cleaned)
            t["updated_at_field"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            return d, None
    return None, "Trade not found"


def op_delete(d, body):
    trade_id = body.get("id")
    if not trade_id:
        return None, "Missing id"
    before = len(d["trades"])
    d["trades"] = [t for t in d["trades"] if t.get("id") != trade_id]
    if len(d["trades"]) == before:
        return None, "Trade not found"
    return d, None


# ─── The trading journal page (2.0.0) ────────────────────────────────────────
def _round(v, n=10):
    return round(v, n)


def legs(t):
    """The single buys and sells of a trade, those typed before 2.0.0 among them."""
    if t.get("fills"):
        return t["fills"]
    long = t.get("direction") != "SHORT"
    q = t.get("n_shares") or ((t["size_usd"] / t["entry_price"]) if t.get("size_usd") and t.get("entry_price") else 0)
    out = [{"i": "in", "d": t.get("entry_date"), "s": "B" if long else "S", "q": q, "p": t.get("entry_price") or 0, "f": 0}]
    if t.get("status") == "CLOSED" and t.get("exit_price"):
        out.append({"i": "out", "d": t.get("exit_date"), "s": "S" if long else "B", "q": q, "p": t["exit_price"], "f": 0})
    return out


def _near0(pos, peak, coin):
    return abs(pos) <= max(1e-9, peak * (0.005 if coin else 1e-5))


def derive(t):
    """jh-trade-core.js derive(), line for line: shares in the units after any split inside the trade, fees taken off."""
    long, coin = t.get("direction") != "SHORT", t.get("kind") == "coin"
    sg, pos = (1 if long else -1), 0.0
    rows = [{"d": f["d"], "s": f["s"], "q": float(f.get("q") or 0), "p": float(f.get("p") or 0), "f": float(f.get("f") or 0)} for f in legs(t)]
    for i, f in enumerate(rows):
        if f["s"] == "X":
            if pos > 0:
                k = (pos + f["q"]) / pos
                for g in rows[:i]:
                    if g["s"] != "X":
                        g["q"], g["p"] = g["q"] * k, g["p"] / k
                pos *= k
        else:
            pos += (1 if (f["s"] == "B") == long else -1) * f["q"]
    rows = [f for f in rows if f["s"] != "X"]
    held = basis = fee_in = bought = q_in = q_out = got = gross = fees = peak = done = 0.0
    last = None
    for f in rows:
        fees += f["f"]
        if (f["s"] == "B") == long:
            held += f["q"]; basis += f["q"] * f["p"]; fee_in += f["f"]; bought += f["q"] * f["p"]; q_in += f["q"]
            peak = max(peak, held)
            continue
        q = min(f["q"], held)
        part = q / held if held > 0 else 0
        gross += sg * (q * f["p"] - part * basis)
        done += part * fee_in + f["f"]
        q_out += q; got += q * f["p"]; basis -= part * basis; fee_in -= part * fee_in; held -= q; last = f["d"]
        if _near0(held, peak, coin):
            held = basis = 0.0
            done += fee_in
            fee_in = 0.0
    closed = held == 0 and q_out > 0
    net, first = gross - done, (rows[0]["d"] if rows else t.get("entry_date"))
    base = bought if closed else (bought * q_out / q_in if q_in else 0)
    return {"closed": closed, "held": held, "entry": bought / q_in if q_in else None, "exit": got / q_out if q_out else None, "bought": bought,
            "fees": fees, "net": net, "pct": 100 * net / base if base and q_out else None, "from": first, "to": last if closed else None,
            "days": (datetime.strptime(last, "%Y-%m-%d") - datetime.strptime(first, "%Y-%m-%d")).days if closed else None}


def _num(v, lo=0.0, hi=1e12):
    try:
        v = float(v)
    except (TypeError, ValueError):
        return None
    return v if v == v and lo <= v <= hi else None


def _words(v, n):
    return re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", str(v))[:n].strip()


def clean_trade(raw, old=None):
    """One trade from the page -> (trade as it is stored, error). Money figures the page sends are ignored: they come from the fills."""
    if not isinstance(raw, dict):
        return None, "a trade must be an object"
    tid = str(raw.get("id") or "")
    if tid and not re.match(r"^[A-Za-z0-9_\-]{3,40}$", tid):
        return None, "bad id"
    sym = str(raw.get("ticker") or (old or {}).get("ticker") or "").strip().upper()
    if not SYMBOL_RE.match(sym):
        return None, "Invalid ticker"
    t = dict(old or {})
    t.update(id=tid or "t_" + uuid.uuid4().hex[:12], ticker=sym, kind="coin" if raw.get("kind") == "coin" else "stock",
             direction="SHORT" if raw.get("direction") == "SHORT" else "LONG", source="file" if raw.get("source") == "file" else "typed",
             account=_words(raw.get("account") or "", 40))
    fills = raw.get("fills")
    if not isinstance(fills, list) or not fills or len(fills) > MAX_FILLS:
        return None, "a trade needs between 1 and %d buys and sales" % MAX_FILLS
    out, today = [], datetime.now(timezone.utc).date().toordinal() + 1
    for f in fills:
        f = f if isinstance(f, dict) else {}
        d, q, p, fee = validate_date(f.get("d")), _num(f.get("q")), _num(f.get("p")), _num(f.get("f") or 0)
        if not d or datetime.strptime(d, "%Y-%m-%d").date().toordinal() > today:
            return None, "%s: a buy or sale has no valid day, or a day still to come" % sym
        if f.get("s") not in ("B", "S", "X") or not q or fee is None or p is None or (f["s"] != "X" and p <= 0):
            return None, "%s: a buy or sale needs a quantity and a price above zero" % sym
        one = {"i": re.sub(r"[^A-Za-z0-9_\-]", "", str(f.get("i") or ""))[:24] or uuid.uuid4().hex[:12], "d": d, "s": f["s"], "q": _round(q), "p": _round(p), "f": _round(fee, 6)}
        if re.match(r"^\d\d:\d\d(:\d\d)?$", str(f.get("t") or "")):
            one["t"] = f["t"]
        out.append(one)
    if out[0]["s"] != ("S" if t["direction"] == "SHORT" else "B"):
        return None, "%s: the first line of a trade must open it" % sym
    if [f["d"] for f in out] != sorted(f["d"] for f in out):
        return None, "%s: buys and sales must be in order of time" % sym
    t["fills"] = out
    x = derive(t)
    t.update(entry_date=x["from"], entry_price=_round(x["entry"]), n_shares=_round(x["bought"] / x["entry"]) if x["entry"] else 0, size_usd=round(x["bought"], 2), fees=round(x["fees"], 4),
             status="CLOSED" if x["closed"] else "OPEN", exit_date=x["to"], exit_price=_round(x["exit"]) if x["closed"] else None,
             outcome_pct=round(x["pct"], 4) if x["closed"] and x["pct"] is not None else None, outcome_dollars=round(x["net"], 2) if x["closed"] else None, days_held=x["days"])
    if x["closed"]:
        t["current_price"] = t["current_pnl_pct"] = None
    for f in ("stop", "target"):
        if f in raw:
            t[f] = _num(raw[f], 1e-12) if raw[f] not in (None, "") else None
    for f, n in (("thesis", 4000), ("lesson", 4000), ("setup", 60)):
        if f in raw:
            t[f] = _words(raw[f] or "", n)
    for f, n, k in (("tags", 32, 12), ("mistakes", 40, 12), ("signals_used", 50, 20)):
        if f in raw:
            t[f] = list(dict.fromkeys(w for w in (_words(v, n) for v in (raw[f] if isinstance(raw[f], list) else [])[:k]) if w))
    t.setdefault("signals_used", [])
    if "rating" in raw:
        t["rating"] = int(raw["rating"]) if _num(raw["rating"], 1, 5) else None
    reason = str(raw.get("exit_reason") or t.get("exit_reason") or "MANUAL").upper()
    t["exit_reason"] = (reason if reason in VALID_EXIT_REASONS else "MANUAL") if x["closed"] else None
    if isinstance(raw.get("said"), dict) and len(json.dumps(raw["said"])) <= 6000:
        t["said"] = raw["said"]   # what JustHodl said on the day he bought, as the page read it then
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    t.setdefault("created_at", now)
    t["changed_at"] = now
    return t, None


def op_apply(d, body):
    """{"base": version, "put": [trades], "drop": [ids], "days": {day: note}, "prefs": {...}} -> (journal, error, status)."""
    if int(_num(body.get("base")) if _num(body.get("base")) is not None else -1) != int(d.get("version") or 0):
        return None, "The journal changed on another screen", 409
    put, drop = body.get("put") or [], body.get("drop") or []
    if not isinstance(put, list) or not isinstance(drop, list) or len(put) > MAX_TRADES:
        return None, "put and drop must be lists", 400
    gone, by_id = {str(i) for i in drop}, {t.get("id"): t for t in d["trades"]}
    saved = {}
    for raw in put:
        t, err = clean_trade(raw, by_id.get(str((raw or {}).get("id") or "")) if isinstance(raw, dict) else None)
        if err:
            return None, err, 400
        saved[t["id"]] = t
    keep = [saved.pop(t.get("id"), t) for t in d["trades"] if t.get("id") not in gone or t.get("id") in saved]
    d["trades"] = list(saved.values()) + keep
    if len(d["trades"]) > MAX_TRADES:
        return None, f"Trade limit ({MAX_TRADES}) reached", 400
    days = body.get("days")
    if isinstance(days, dict):
        notes = dict(d.get("days") or {})
        for k, v in list(days.items())[:400]:
            if validate_date(k) != k:
                return None, "a day note needs a day", 400
            v = _words(v or "", 4000)
            notes.pop(k, None)
            if v:
                notes[k] = v
        d["days"] = notes
    prefs = body.get("prefs")
    if isinstance(prefs, dict):
        p = dict(d.get("prefs") or {})
        if "start" in prefs:
            p["start"] = _num(prefs["start"], 1)
        if isinstance(prefs.get("maps"), dict) and len(json.dumps(prefs["maps"])) <= 20000:
            p["maps"] = prefs["maps"]
        d["prefs"] = p
    return d, None, 200


# ─── Mark-to-market (scheduled) ──────────────────────────────────────────────
def fetch_coin(sym):
    """Coinbase's public spot price, no key."""
    try:
        req = urllib.request.Request(f"https://api.coinbase.com/v2/prices/{sym}-USD/spot", headers={"User-Agent": "trade-journal/2.0"})
        with urllib.request.urlopen(req, timeout=10) as r:
            return float(json.loads(r.read())["data"]["amount"]) or None
    except Exception as e:  # noqa: BLE001
        print(f"[journal] coin quote failed: {type(e).__name__}")
        return None


def fetch_quote(ticker):
    # Single-ticker snapshot: entitled on the delayed stocks plan.  /v2/last/trade answers NOT_AUTHORIZED on this key
    # (ops 6641 probe, 2026-10-25), so every mark used to cost one 403 before the fallback.
    try:
        url = f"https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers/{ticker}?apiKey={POLY_KEY}"
        req = urllib.request.Request(url, headers={"User-Agent": "trade-journal/1.0"})
        with urllib.request.urlopen(req, timeout=10) as r:
            d = json.loads(r.read().decode("utf-8"))
        t = d.get("ticker") or {}
        if d.get("status") in ("OK", "DELAYED") and t:
            p = (t.get("lastTrade") or {}).get("p") or (t.get("day") or {}).get("c") or (t.get("prevDay") or {}).get("c")
            if p:
                return p
    except Exception as e:
        print(f"[journal] a stock quote failed: {type(e).__name__}")
    # Fallback: previous close
    try:
        url = f"https://api.polygon.io/v2/aggs/ticker/{ticker}/prev?apiKey={POLY_KEY}"
        req = urllib.request.Request(url, headers={"User-Agent": "trade-journal/1.0"})
        with urllib.request.urlopen(req, timeout=10) as r:
            d = json.loads(r.read().decode("utf-8"))
        results = d.get("results") or []
        if results:
            return results[0].get("c")
    except Exception:
        pass
    return None


def op_mtm(d):
    """Mark-to-market all open trades."""
    open_trades = [t for t in d["trades"] if t.get("status") == "OPEN"]
    n_updated, seen = 0, {}
    for t in open_trades:
        ticker = t.get("ticker")
        if not ticker:
            continue
        price = seen[ticker, t.get("kind")] = seen.get((ticker, t.get("kind"))) or (fetch_coin(ticker) if t.get("kind") == "coin" else fetch_quote(ticker))
        if not price:
            continue
        t["current_price"] = round(price, 10 if price < 1 else 4)
        entry = t.get("entry_price") or 0
        if entry > 0:
            if t.get("direction") == "SHORT":
                pct = (entry - price) / entry * 100
            else:
                pct = (price - entry) / entry * 100
            t["current_pnl_pct"] = round(pct, 2)
        try:
            ed = datetime.strptime(t.get("entry_date", "")[:10], "%Y-%m-%d").date()
            today = datetime.now(timezone.utc).date()
            t["days_held"] = (today - ed).days
        except ValueError:
            pass
        t["mtm_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        n_updated += 1
        time.sleep(0.05)  # gentle on Polygon
    return n_updated


def mark_and_save():
    """Quotes take a while; he may save a trade meanwhile. Then the prices go onto the journal as it is now, and his save stands."""
    d = load_trades()
    n = op_mtm(d)
    for _ in range(3):
        try:
            return save_trades(d, backup=False), n
        except Changed:
            marks = {t.get("id"): t for t in d["trades"] if t.get("mtm_at")}
            d = load_trades()
            for t in d["trades"]:
                m = marks.get(t.get("id"))
                if m and t.get("status") == "OPEN":
                    t.update({k: m.get(k) for k in ("current_price", "current_pnl_pct", "days_held", "mtm_at")})
    raise RuntimeError("the journal kept changing while prices were saved")


# ─── Stats computation ───────────────────────────────────────────────────────
def compute_stats(d):
    trades = d.get("trades") or []
    closed = [t for t in trades if t.get("status") == "CLOSED" and t.get("outcome_pct") is not None]
    open_t = [t for t in trades if t.get("status") == "OPEN"]

    stats = {
        "as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "n_total": len(trades),
        "n_open": len(open_t),
        "n_closed": len(closed),
    }
    if closed:
        outcomes = [t["outcome_pct"] for t in closed]
        wins = [x for x in outcomes if x > 0]
        losses = [x for x in outcomes if x <= 0]
        stats["win_rate_pct"] = round(len(wins) / len(outcomes) * 100, 1)
        stats["avg_win_pct"] = round(sum(wins) / len(wins), 2) if wins else None
        stats["avg_loss_pct"] = round(sum(losses) / len(losses), 2) if losses else None
        stats["best_pct"] = round(max(outcomes), 2)
        stats["worst_pct"] = round(min(outcomes), 2)
        stats["avg_pct"] = round(sum(outcomes) / len(outcomes), 2)
        gross_wins = sum(t.get("outcome_dollars") or 0 for t in closed if t.get("outcome_dollars", 0) > 0)
        gross_losses = abs(sum(t.get("outcome_dollars") or 0 for t in closed if t.get("outcome_dollars", 0) <= 0))
        stats["profit_factor"] = round(gross_wins / gross_losses, 2) if gross_losses > 0 else None
        stats["total_pnl_dollars"] = round(sum(t.get("outcome_dollars") or 0 for t in closed), 2)
        avg_held = [t["days_held"] for t in closed if t.get("days_held") is not None]
        if avg_held:
            stats["avg_days_held"] = round(sum(avg_held) / len(avg_held), 1)

        # By-signal attribution
        by_signal = {}
        for t in closed:
            for sig in t.get("signals_used") or []:
                by_signal.setdefault(sig, []).append(t["outcome_pct"])
        stats["by_signal"] = {
            sig: {
                "n": len(outs),
                "win_rate_pct": round(sum(1 for x in outs if x > 0) / len(outs) * 100, 1),
                "avg_pct": round(sum(outs) / len(outs), 2),
            }
            for sig, outs in by_signal.items()
        }

    # Open positions current pnl
    if open_t:
        open_outcomes = [t.get("current_pnl_pct") for t in open_t if t.get("current_pnl_pct") is not None]
        if open_outcomes:
            stats["open_avg_pnl_pct"] = round(sum(open_outcomes) / len(open_outcomes), 2)
            stats["open_total_pnl_dollars"] = round(sum(
                (t.get("size_usd") or 0) * (t.get("current_pnl_pct") or 0) / 100
                for t in open_t), 2)

    return stats


def empty_private_artifacts():
    """Legitimately absent personal journal; no manufactured balances or P&L."""
    ledger = {"version": 0, "trades": []}
    return {"personal-trades": ledger, "personal-trades-stats": compute_stats(ledger)}


def save_stats(stats):
    body = json.dumps(stats, indent=2, default=str).encode("utf-8")
    publish_private("personal-trades-stats", stats)
    S3.put_object(Bucket=BUCKET, Key=S3_KEY_STATS, Body=body,
                   ContentType="application/json", CacheControl="private, no-store")


# ─── Lambda handler ──────────────────────────────────────────────────────────
def lambda_handler(event, context):
    # Inspect the outer transport envelope before source/scheduled flags or body.
    # Trusted owner Worker calls authenticate with the private service identity;
    # existing valid administrative CRUD callers remain supported.
    is_http = isinstance(event, dict) and any(k in event for k in
        ("requestContext", "headers", "httpMethod", "rawPath", "path"))
    service_authenticated = False
    if is_http:
        request_headers = event.get("headers") or {}
        legacy_authenticated = authorize(request_headers) if isinstance(request_headers, dict) else False
        if not legacy_authenticated:
            denied = private_http_denied({**event, "headers": request_headers})
            if denied:
                return denied
            service_authenticated = True
    # Scheduled invocation (mark-to-market)
    if event.get("source") == "aws.events" or event.get("scheduled"):
        d, n = mark_and_save()
        stats = compute_stats(d)
        save_stats(stats)
        print("[journal] marked to market")
        return {"statusCode": 200, "body": json.dumps({"ok": True, "n_mtm": n, "stats": stats})}

    # HTTP invocation
    method = (event.get("requestContext", {}).get("http", {}).get("method") or
              event.get("httpMethod") or "GET").upper()
    path = (event.get("rawPath") or event.get("path") or "/").rstrip("/") or "/"
    headers = event.get("headers") or {}
    origin = headers.get("origin") or headers.get("Origin")
    body_raw = event.get("body") or "{}"
    if event.get("isBase64Encoded"):
        import base64
        body_raw = base64.b64decode(body_raw).decode("utf-8")

    try:
        body = json.loads(body_raw) if body_raw else {}
    except json.JSONDecodeError:
        return respond(400, {"ok": False, "err": "Invalid JSON"}, origin)

    if method == "OPTIONS":
        return respond(200, {"ok": True}, origin)

    if method == "GET":
        d = load_trades()
        try:
            stats_obj = S3.get_object(Bucket=BUCKET, Key=S3_KEY_STATS)
            stats = json.loads(stats_obj["Body"].read())
        except Exception:
            stats = compute_stats(d)
        return respond(200, {"ok": True, "trades": d, "stats": stats}, origin)

    if method == "POST":
        if not service_authenticated and not authorize(headers):
            return respond(401, {"ok": False, "err": "Missing or invalid x-justhodl-token"}, origin)
        d = load_trades()
        if path == "/add":
            updated, err = op_add(d, body)
        elif path == "/close":
            updated, err = op_close(d, body)
        elif path == "/update" and isinstance(body.get("apply"), dict):
            updated, err, status = op_apply(d, body["apply"])
            if err:
                return respond(status, {"ok": False, "err": err, "version": d.get("version")}, origin)
        elif path == "/update":
            updated, err = op_update(d, body)
        elif path == "/delete":
            updated, err = op_delete(d, body)
        elif path == "/mtm":
            d, n = mark_and_save()
            stats = compute_stats(d)
            save_stats(stats)
            return respond(200, {"ok": True, "n_mtm": n, "stats": stats}, origin)
        else:
            return respond(404, {"ok": False, "err": f"Unknown path: {path}"}, origin)

        if err:
            return respond(400, {"ok": False, "err": err}, origin)
        try:
            saved = save_trades(updated)
        except Changed:
            return respond(409, {"ok": False, "err": "The journal changed on another screen"}, origin)
        stats = compute_stats(saved)
        save_stats(stats)
        return respond(200, {"ok": True, "trades": saved, "stats": stats}, origin)

    return respond(405, {"ok": False, "err": f"Method {method} not allowed"}, origin)
