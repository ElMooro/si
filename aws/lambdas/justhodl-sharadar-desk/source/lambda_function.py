"""justhodl-sharadar-desk 1.0.1 - Khalid's own look into the Sharadar data he pays for: a day's board, any ticker, any table.

Khalid, 2026-12-24 01:57 UTC: "Make sure you put an icon for sharadar under go so i can review its data".
Sharadar's data is licensed to him for personal use, so this engine answers one caller only: the data service's owner route
(/owner-api/sharadar/..., which lets in his own signed-in account), told apart by the private service token on every request.
Anyone else gets a fixed refusal before anything is read. Answers are never stored in a public place; what was read for a ticker
is kept in the private bank for the day (sharadar-bank/desk/) so the same question is asked of Sharadar once.

  GET /board                        the last trading day: S&P 500 fund, its members, other companies, the most traded funds
  GET /find?q=                      tickers and names, those that no longer exist included
  GET /ticker?t=&part=              info | prices | value | fin | insiders | funds | holders | news
  GET /rows?table=&t=&from=&to=     raw rows of any table, newest first

No schedule: it runs only when the page asks. Sharadar allows one call a second, so the page asks one part at a time."""
from __future__ import annotations
try:  # the site's sign-in door (aws/shared/jh_pass)
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass

import base64
import gzip
import json
import time
from datetime import date, datetime, timedelta, timezone

import private_artifact as PA
import sd_build as D
import sharadar_api as SA
import sharadar_bank as B

VERSION = "1.0.2"   # 1.0.2: returns and yields as shares, holdings in dollars and shares; 1.0.1: a name that no longer trades shows its last quarter's holders
PARTS = ("info", "prices", "value", "fin", "insiders", "funds", "holders", "news")
ASK = tuple(SA.NAMES)
_W = {}
_AGAIN_S = 300


class Ask(Exception):
    """A question this desk does not answer; the words go back to the page."""


def answer(code, doc):
    raw = json.dumps(doc, separators=(",", ":"), default=str).encode()
    head = {"Content-Type": "application/json", "Cache-Control": "private, no-store"}
    if len(raw) > 50_000:                                    # an answer may carry 6 MB, a long price record is more before packing
        return {"statusCode": code, "headers": dict(head, **{"Content-Encoding": "gzip"}), "isBase64Encoded": True,
                "body": base64.b64encode(gzip.compress(raw, 5)).decode()}
    return {"statusCode": code, "headers": head, "body": raw.decode()}


def ask(table, params, per_page=10000, max_pages=1):
    """Sharadar's service, one call a second. A refusal rests for five minutes in this process, then may be tried again."""
    if SA._S["blocked"]:
        if time.time() - _W.get("blocked_at", 0) < _AGAIN_S:
            raise Ask("Sharadar asked for a pause. Try again in a few minutes.")
        SA._S["blocked"] = None
    try:
        out = []
        for r in SA.rows(table, params, per_page=per_page, max_pages=max_pages):
            out.append(r)
        return out
    except SA.Blocked:
        _W["blocked_at"] = time.time()
        raise Ask("Sharadar did not open this just now. Try again in a few minutes.")
    except RuntimeError as e:
        if "more than" in str(e) and out:
            return out
        raise


def years_of(table, t, a, b):
    """A ticker's rows of the years a to b, halved until no question needs a second page (the service keeps no fixed order)."""
    got = ask(table, {"ticker": t, "date.gte": "%d-01-01" % a, "date.lte": "%d-12-31" % b})
    if len(got) >= 10000 and a < b:
        mid = (a + b) // 2
        return years_of(table, t, a, mid) + years_of(table, t, mid + 1, b)
    return got


def last_day(s3):
    st = B.state(s3)
    return st.get("sep_last_day") or "", st


def kept(s3, key, day, make):
    k = "sharadar-bank/desk/" + key
    old = B.get_json(s3, k)
    if old and old.get("bank_day") == day and old.get("v") == VERSION:
        return old
    doc = dict(make(), bank_day=day, v=VERSION, read_at=datetime.now(timezone.utc).isoformat(timespec="seconds"))
    B.put_json(s3, k, doc)
    return doc


def who(s3, day):
    if _W.get("who_day") != day:
        _W["who"] = D.names(B.get_json(s3, "sharadar-bank/tickers.json.gz", {}) or {})
        _W["who_day"] = day
    return _W["who"]


def guide(s3, day):
    """Sharadar's own words for each column, and the names of the event codes."""
    if "guide" not in _W:
        def make():
            t, codes = {}, {}
            for r in ask("INDICATORS", {}):
                tb = SA.CODES.get(str(r.get("table") or "").lower(), str(r.get("table") or "").upper())
                if "EVENTCODE" in tb.upper():
                    codes[str(r.get("indicator"))] = r.get("title")
                else:
                    t.setdefault(tb, {})[str(r.get("indicator"))] = [r.get("title"), r.get("description"), r.get("unittype")]
            return {"tables": t, "codes": codes}
        _W["guide"] = kept(s3, "guide.json.gz", day[:7], make)
    return _W["guide"]


def before(s3, kind, day):
    """The banked day before this one (a holiday or a weekend can stand between)."""
    d = date.fromisoformat(day)
    for i in range(1, 8):
        got = B.get_json(s3, B.day_key(kind, (d - timedelta(days=i)).isoformat()))
        if got:
            return got
    return {}


def board(s3, day):
    def make():
        rd = lambda kind: B.get_json(s3, B.day_key(kind, day), {}) or {}  # noqa: E731
        since = (date.fromisoformat(day) - timedelta(days=6)).isoformat()
        m = {}
        for r in ask("METRICS", {"date.gte": since}, max_pages=8):
            if str(r.get("date")) >= str((m.get(r.get("ticker")) or {}).get("date") or ""):
                m[r.get("ticker")] = r
        sp = (B.get_json(s3, "sharadar-bank/sp500.json", {}) or {}).get("current") or []
        return D.board(day, rd("sep"), before(s3, "sep", day), rd("sfp"), before(s3, "sfp", day), rd("daily"), list(m.values()), who(s3, day), sp)
    return kept(s3, "board.json.gz", day, make)


def quarters(s3):
    ks, tok = [], None
    while True:
        r = s3.list_objects_v2(**dict({"Bucket": B.BUCKET, "Prefix": "sharadar-bank/sf3/"}, **({"ContinuationToken": tok} if tok else {})))
        ks += [o["Key"] for o in r.get("Contents") or []]
        tok = r.get("NextContinuationToken")
        if not tok:
            return sorted(k.rsplit("/", 1)[1][:10] for k in ks if k.endswith(".csv.gz"))


def holders(s3, t, last=None):
    """last: the last day it traded, for a name that is gone."""
    qs = [q for q in quarters(s3) if not last or q <= last]
    if not qs:
        return {"n": 0, "columns": [], "rows": [], "sold_out": []}
    q = qs[-1]
    want = [q, qs[-2] if len(qs) > 1 else None, "%d%s" % (int(q[:4]) - 1, q[4:])]
    got, nm = [], {}
    for x in want:
        if x not in qs:
            got.append({"SHR": {}, "PUT": {}, "CLL": {}, "filers": set()})
            continue
        text = gzip.decompress(s3.get_object(Bucket=B.BUCKET, Key="sharadar-bank/sf3/%s.csv.gz" % x)["Body"].read())
        p = D.positions(text, t)
        del text
        f = B.get_json(s3, "sharadar-bank/sf3b/%s.json.gz" % x, {}) or {}
        ids = {str(r[0]): r[1] for r in f.get("rows") or []}
        for k, v in ids.items():
            nm.setdefault(k, v)
        got.append(dict(p, filers=set(ids)))
    return dict(D.holders(got[0], got[1], got[2], nm), quarter=q, before=want[1], year=want[2])


def ticker(s3, day, t, part):
    x = who(s3, day).get(t)
    if not x:
        raise Ask("Sharadar has no stock or fund called %s." % t)
    if part == "info":
        sp = B.get_json(s3, "sharadar-bank/sp500.json", {}) or {}
        return {"t": t, "name": x[0], "sector": x[1], "kind": x[2], "gone": x[3], "first": x[4], "last": x[5], "exchange": x[6], "category": x[7],
                "sp500": t in set(sp.get("current") or []), "index_moves": [[c[0], c[1]] for c in sp.get("changes") or [] if c[2] == t], "bank_day": day}
    fund = x[2] == "fund"

    def make():
        if part == "prices":
            return D.bars(ask("SFP" if fund else "SEP", {"ticker": t}, max_pages=2))
        if part == "value":
            return D.values(ask("DAILY", {"ticker": t}, max_pages=2)) if not fund else {"columns": [], "rows": []}
        if part == "fin":
            return D.statements(ask("SF1", {"ticker": t}), list((guide(s3, day)["tables"].get("SF1") or {}))) if not fund else {"columns": [], "dims": {}}
        if part == "insiders":
            return D.insiders(years_of("SF2", t, 2003, int(day[:4]) + 1))
        if part == "funds":
            return D.fund_totals(ask("SF3A", {"ticker": t}))
        if part == "holders":
            return holders(s3, t, str(x[5] or "") if x[3] else None)
        return D.news(ask("ACTIONS", {"ticker": t}), ask("EVENTS", {"ticker": t}), guide(s3, day)["codes"])
    return dict(kept(s3, "t/%s/%s.json.gz" % (t, part), day, make), t=t, part=part)


def raw_rows(s3, day, q):
    table = str(q.get("table") or "").upper()
    if table not in ASK:
        raise Ask("There is no table called %s." % table[:20])
    t, a, b = str(q.get("t") or "").upper(), q.get("from") or "", q.get("to") or ""
    for d in (a, b):
        if d and not D.DAY.match(d):
            raise Ask("A day is written like 2026-12-23.")
    if t and not D.TICKER.match(t):
        raise Ask("That is not a ticker.")
    try:
        limit = max(1, min(5000, int(q.get("limit") or 500)))
    except ValueError:
        limit = 500
    p = {}
    if t and table not in ("SF3B", "INDICATORS"):
        p["ticker"] = t
    if a:
        p["date.gte"] = a
    if b:
        p["date.lte"] = b
    if table == "SF1":
        dim = str(q.get("dim") or ("" if t else "ARQ")).upper()
        if dim:
            if dim not in ("ARQ", "ART", "ARY", "MRQ", "MRT", "MRY"):
                raise Ask("There is no such kind of statement.")
            p["dimension"] = dim
    if table == "SF3" and not t:
        raise Ask("Type a ticker first: every fund's every position is more than a million rows a quarter.")
    if (not t or table == "SF3") and not a and table not in SA.UNDATED:          # without a ticker or a day: the newest of it
        qs = quarters(s3) if table in ("SF3", "SF3A", "SF3B") else None
        back = {"SEP": 0, "SFP": 0, "DAILY": 0, "METRICS": 0, "EVENTS": 2, "SF2": 2, "ACTIONS": 5, "SF1": 14, "SP500": 900}.get(table, 0)
        p["date.gte"] = qs[-1] if qs else (date.fromisoformat(b or day) - timedelta(days=back)).isoformat()
        p.setdefault("date.lte", qs[-1] if qs else day if back == 0 else (date.fromisoformat(day) + timedelta(days=2)).isoformat())
    g = guide(s3, day)["tables"].get(table) or {}
    got = ask(table, p)
    b = {} if t else B.get_json(s3, "sharadar-bank/desk/board.json.gz", {}) or {}
    out = D.table_page(table, got, limit, list(g), {r[0]: (3 if r[0] == "SPY" else 2 if r[4] else 1, r[10] or 0) for r in b.get("rows") or []})
    out.update(guide={c: g[c] for c in out["columns"] if c in g}, full=len(got) >= 10000, asked={"t": t or None, "from": p.get("date.gte"), "to": p.get("date.lte"), "dim": p.get("dimension")})
    return out


def serve(path, q, s3=None):
    s3 = s3 or B.s3c()
    day, _ = last_day(s3)
    if not day:
        raise Ask("The Sharadar bank is not loaded yet.")
    if path == "/board":
        return board(s3, day)
    if path == "/find":
        b = B.get_json(s3, "sharadar-bank/desk/board.json.gz", {}) or {}
        return {"rows": D.find(who(s3, day), q.get("q"), {r[0]: r[10] or 0 for r in b.get("rows") or []})}
    if path == "/ticker":
        t, part = str(q.get("t") or "").upper(), str(q.get("part") or "info")
        if not D.TICKER.match(t) or part not in PARTS:
            raise Ask("Type a ticker, like NVDA.")
        return ticker(s3, day, t, part)
    if path == "/rows":
        return raw_rows(s3, day, q)
    return None


def lambda_handler(event, context):
    event = event if isinstance(event, dict) else {}
    http = any(k in event for k in ("requestContext", "headers", "httpMethod", "rawPath"))
    if http:
        denied = PA.private_http_denied(dict(event, headers=event.get("headers") or {}))
        if denied:
            return denied
        if ((event.get("requestContext") or {}).get("http") or {}).get("method", "GET") != "GET":
            return answer(405, {"error": "read only"})
    path, q = str(event.get("rawPath") or "/").rstrip("/") or "/", event.get("queryStringParameters") or {}
    try:
        out = serve(path, q)
        return answer(200, dict(out, ok=True)) if out is not None else answer(404, {"error": "unknown question"})
    except Ask as e:
        return answer(422, {"error": str(e)})
    except Exception as e:  # noqa: BLE001
        print("sharadar desk %s: %s" % (path, type(e).__name__), str(e)[:200].replace(SA.key() or "\0", "<KEY>"))
        return answer(502, {"error": "Sharadar's data could not be read just now."})
