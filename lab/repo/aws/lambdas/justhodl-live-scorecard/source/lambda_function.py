"""justhodl-live-scorecard - every pick and final decision, logged the day it is made and graded against the S&P 500.

Khalid, 2026-12-21 22:02 UTC: "Build all three". This is the second of the three: "log every pick and final decision from today
against the S&P 500, so you see what works on real calls and not only in history tests".

Once a day before the US open it reads what the decision and pick engines published (ls_sources.py), writes that day's calls once
to a private log that is never rewritten (each part carries the SHA-256 of the one before it, and a write to an existing key is
refused by S3), and grades every call from the next close on (ls_core.py), dividends included, against the S&P 500 over the same
closes. The older signals keep their own loop (justhodl-outcome-checker, data/signal-grades); its summary is shown beside this one.

Reads the engines' documents, the Polygon end-of-day bank and splits (aws/shared/price_bank.py), FMP's dividend calendar, Yahoo for
the few things the bank does not hold (crypto, four futures, some currencies) and FRED. Nothing paid beyond what the system already
has. Writes data/live-scorecard.json, data/live-scorecard/calls.json and its own private bank. Starts nothing, sends nothing.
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

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import csv
import gzip
import hashlib
import io
import json
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import price_bank as PB
import yahoo_currency

import ls_build as B
import ls_corrections as C
import ls_core as K
import ls_sources as S
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-live-scorecard"
VERSION = "1.2.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/live-scorecard.json"
CALLS = "data/live-scorecard/calls.json"
BANK = "live-scorecard-bank/"
LOG = BANK + "log/"
STATE = BANK + "state.json.gz"
DIVS = BANK + "dividends.json.gz"
TODAY = "data/warm/polygon-full/today.json.gz"
SUMMARY = "data/signal-grades/summary.json"
UA = "Mozilla/5.0 (compatible; LiveScorecard/1.0)"
KINDS = {s[0]: s[3] for s in S.SOURCES}
FRED_IDS = ["DTB3", "INDPRO", "PAYEMS", "CPIAUCSL", "NFCI", "BAMLH0A0HYM2", "DGS10"]
SOURCE = [
    {"name": "JustHodl engines: final decisions, regime verdict, buy checklist, combined score, pick models, opportunity finder, theme heat, sell signals, asset picker, regime board, portfolio builder", "url": "https://justhodl.ai/"},
    {"name": "Polygon end-of-day bank and splits (closes of every US stock and fund)", "url": "https://polygon.io/"},
    {"name": "Financial Modeling Prep: dividend calendar", "url": "https://site.financialmodelingprep.com/"},
    {"name": "Yahoo Finance: crypto, heating oil, cotton, coffee and cattle futures, some currencies", "url": "https://finance.yahoo.com/"},
    {"name": "FRED, Federal Reserve Bank of St. Louis: Treasury bills, inflation, output, jobs, financial conditions, spreads, yields", "url": "https://fred.stlouisfed.org/"},
]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=40))


def missing(e):
    code = str(((getattr(e, "response", None) or {}).get("Error") or {}).get("Code") or "")
    return code in ("NoSuchKey", "404", "NotFound")


def get_obj(client, key, required=False):
    """(document, last write). A missing key gives (None, None); any other failure raises when required."""
    try:
        o = client.get_object(Bucket=BUCKET, Key=key)
        raw = o["Body"].read()
    except Exception as e:  # noqa: BLE001
        if required and not missing(e):
            raise
        return None, None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw), o.get("LastModified")
    except ValueError:
        if required:
            raise
        return None, o.get("LastModified")


def put_json(client, key, obj, public=True, max_age=600):
    body = gzip.compress(json.dumps(obj, separators=(",", ":"), allow_nan=False).encode(), 6)
    extra = {"ContentEncoding": "gzip", "CacheControl": "max-age=%d" % max_age} if public else {}
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", **extra)
    return len(body)


def http(url, timeout=40, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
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
    raise RuntimeError("%s from %s" % (type(last).__name__, urllib.parse.urlsplit(url).netloc))


def fred(sid, key):
    if key:
        try:
            q = urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "2024-06-01"})
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + q))
            out = [(o["date"], float(o["value"])) for o in d.get("observations") or [] if o.get("value") not in (None, ".", "")]
            if out:
                return out
        except Exception:  # noqa: BLE001 - the public file below is the second way
            pass
    try:
        rows = csv.reader(io.StringIO(http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=2024-06-01" % sid).decode()))
        next(rows)
        return [(r[0], float(r[1])) for r in rows if len(r) > 1 and r[1] not in (".", "")]
    except Exception:  # noqa: BLE001
        return []


# ---------------------------------------------------------------------------------------------- the log
def canon(part):
    return json.dumps(part, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()


def read_log(client):
    """every part of the log in order, and whether the chain of hashes is unbroken."""
    keys, token = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": LOG}
        if token:
            kw["ContinuationToken"] = token
        r = client.list_objects_v2(**kw)
        keys += [o["Key"] for o in r.get("Contents") or [] if o["Key"].endswith(".json.gz")]
        token = r.get("NextContinuationToken")
        if not token:
            break
    keys.sort()

    def one(k):
        raw = gzip.decompress(client.get_object(Bucket=BUCKET, Key=k)["Body"].read())
        return json.loads(raw), hashlib.sha256(raw).hexdigest()
    with ThreadPoolExecutor(max_workers=16) as ex:
        got = list(ex.map(one, keys))
    parts, ok, bad, prev = [], True, None, None
    for k, (p, sha) in zip(keys, got):
        if p.get("prev_sha") != prev:
            ok, bad = False, bad or k.rsplit("/", 1)[1]
        prev = sha
        p["sha"] = sha
        parts.append(p)
    return parts, {"ok": ok, "broken_at": bad, "checked": len(parts)}


def write_part(client, part):
    raw = canon(part)
    client.put_object(Bucket=BUCKET, Key=LOG + part["id"] + ".json.gz", Body=gzip.compress(raw, 9, mtime=0), ContentType="application/gzip", IfNoneMatch="*")
    return hashlib.sha256(raw).hexdigest()


# ---------------------------------------------------------------------------------------------- prices
def yahoo(sym, start):
    """{"days", "closes", "divs"} from Yahoo's chart API (closes split-adjusted to today, days in the exchange's own zone)."""
    p1 = int(datetime(start.year, start.month, start.day, tzinfo=timezone.utc).timestamp())
    u = "https://query1.finance.yahoo.com/v8/finance/chart/%s?interval=1d&events=div&period1=%d&period2=%d" % (urllib.parse.quote(sym), p1, int(time.time()) + 86400)
    res = json.loads(http(u, 30, 3))["chart"]["result"][0]
    tz = ZoneInfo((res.get("meta") or {}).get("exchangeTimezoneName") or "America/New_York")
    out = {}
    for t, c in zip(*yahoo_currency.own_days(sym, res.get("timestamp") or [], res["indicators"]["quote"][0])):   # Yahoo closes a currency's day where it opened
        if c is not None and c > 0 and math.isfinite(c):
            out[datetime.fromtimestamp(t, tz).date().isoformat()] = float(c)
    divs = {}
    for v in ((res.get("events") or {}).get("dividends") or {}).values():
        divs[datetime.fromtimestamp(v["date"], tz).date().isoformat()] = float(v["amount"])
    days = sorted(out)
    if not days:
        raise RuntimeError("no Yahoo closes")
    return {"days": days, "closes": [out[d] for d in days], "divs": divs}


def dividends(client, key, start, today, notes, dry):
    """{ex-date: {symbol: cash per share}} kept in the private bank; the last week is asked again each run (late entries)."""
    bank, _ = get_obj(client, DIVS, required=True)
    bank = bank or {"days": {}, "to": None}
    a = max(start, date.fromisoformat(bank["to"]) - timedelta(days=7)) if bank.get("to") else start
    ok = bool(key)

    def ask(d1, d2):
        q = urllib.parse.urlencode({"from": d1.isoformat(), "to": d2.isoformat(), "apikey": key})
        rows = json.loads(http("https://financialmodelingprep.com/stable/dividends-calendar?" + q, 60, 3))
        if not isinstance(rows, list):
            raise RuntimeError("dividend calendar gave no list")
        if len(rows) >= 4000 and d2 > d1:
            mid = d1 + (d2 - d1) // 2
            return ask(d1, mid) + ask(mid + timedelta(days=1), d2)
        return rows
    if ok:
        try:
            got, d = {}, a
            while d <= today:
                e = min(today, d + timedelta(days=2))
                for r in ask(d, e):
                    v = S.num(r.get("dividend"))
                    if v and r.get("symbol") and r.get("date"):
                        got.setdefault(str(r["date"])[:10], {})[str(r["symbol"]).upper()] = v
                d = e + timedelta(days=1)
            for day, m in got.items():
                bank["days"].setdefault(day, {}).update({s: v for s, v in m.items() if "." not in s or s.rsplit(".", 1)[1] in ("A", "B", "C")})
            bank["to"] = today.isoformat()
            if not dry:
                put_json(client, DIVS, bank, public=False)
        except Exception as e:  # noqa: BLE001
            ok = False
            notes.append("dividend calendar not refreshed (%s): the bank's own days are used" % str(e)[:80])
    else:
        notes.append("no key for the dividend calendar")
    by = {}
    for day, m in bank["days"].items():
        for sym, v in m.items():
            by.setdefault(sym, {})[day] = v
    return by


class Prices:
    """aligned closes and total returns since the first log, on one calendar (the sessions SPY printed)."""

    def __init__(self, client, first_day, now, notes):
        self.client, self.now, self.notes = client, now, notes
        self.bank = PB.Bank(client, BUCKET, now)
        spy = self.bank.equity("SPY")
        if spy is None or not len(spy):
            raise RuntimeError("the S&P 500 fund is not in the price bank")
        lo = PB.et_midnight_ms((date.fromisoformat(first_day) - timedelta(days=12)).isoformat())
        self.cal = [PB.session_of(t) for t in spy.t if t >= lo]
        self.first = self.cal[0]
        t, _ = get_obj(client, TODAY)
        self.today = t or {}
        self.yahoo_used = []

    def equity(self, sym, divs):
        ser = self.bank.equity(sym)
        if ser is None or not len(ser):
            return None
        lo = PB.et_midnight_ms(self.first)
        ix = [i for i in range(len(ser)) if ser.t[i] >= lo]
        if not ix:
            return None
        days = [PB.session_of(ser.t[i]) for i in ix]
        z, factors, problem, plan = ix[-1], [1.0] * len(ix), None, []
        rec = self.bank.splits(ser.symbol, days[0], days[-1])
        if rec is None:
            problem = "split_reference_unreadable"
        elif rec:
            for n, i in enumerate(ix):
                if i == z:
                    continue
                pl, f, problem = PB.split_plan(self.bank, ser, i, z)
                if problem:
                    break
                factors[n] = f
                plan = plan or pl
        if not problem and len(ix) > 1:
            problem = PB.integrity_problem(ser, ix[0], z, plan)
        closes = [ser.c[i] for i in ix]
        dv = divs.get(sym) or divs.get(sym.replace(".", "-")) or divs.get(sym.replace("-", ".")) or {}
        out = {"days": days, "problem": problem, "src": "bank", "last": [days[-1], closes[-1]]}
        big = False
        for d, v in dv.items():
            j = next((n for n, x in enumerate(days) if x >= d), None)
            if j and v / closes[j - 1] > 0.10:
                big = True
        if big and not problem:
            out["problem"] = "dividend_over_10_per_cent"
        out["p"], out["tr"] = B.total_return(days, closes, factors, {} if big else dv)
        return out

    def from_yahoo(self, sym):
        try:
            y = yahoo(sym, date.fromisoformat(self.first))
        except Exception as e:  # noqa: BLE001
            return {"problem": "no price (%s)" % str(e)[:50]}
        days = [d for d in y["days"]]
        p, tr = B.total_return(days, y["closes"], [1.0] * len(days), y["divs"])
        self.yahoo_used.append(sym)
        return {"days": days, "p": p, "tr": tr, "problem": None, "src": "yahoo", "last": [days[-1], y["closes"][-1]]}

    def load(self, syms, divs, dtb3):
        syms = sorted(set(syms) | {"SPY"})
        eq = [s for s in syms if "=" not in s and not s.endswith("-USD")]
        self.bank.preload(equities=eq, threads=32)
        raw, again = {}, [s for s in syms if s not in eq]
        for s in eq:
            r = self.equity(s, divs)
            if r is None or r.get("problem"):
                again.append(s)
            raw[s] = r
        with ThreadPoolExecutor(max_workers=5) as ex:
            for s, y in zip(again[:250], ex.map(self.from_yahoo, again[:250])):
                if not y.get("problem"):
                    raw[s] = y
                elif raw.get(s) is None:
                    raw[s] = y
        if len(again) > 250:
            self.notes.append("%d names had no clean bank price; the first 250 were asked at Yahoo" % len(again))
        px = {}
        for s, r in raw.items():
            if r.get("problem"):
                px[s] = {"problem": r["problem"], "tr": [None] * len(self.cal), "p": [None] * len(self.cal), "last": r.get("last")}
            else:
                px[s] = {"tr": K.align(self.cal, r["days"], r["tr"]), "p": K.align(self.cal, r["days"], r["p"]), "problem": None, "last": r["last"], "src": r["src"]}
        px[K.BILLS] = {"tr": B.bill_index(self.cal, dtb3), "p": [None] * len(self.cal), "problem": None}
        return px

    def at_log(self, sym, px):
        """[day, close] known when the call is logged: today's close file when it is newer than the bank, else the bank's last."""
        last = (px.get(sym) or {}).get("last")
        d = str(self.today.get("session") or "")[:10]
        if d and "=" not in sym and not sym.endswith("-USD") and (not last or d > last[0]):
            f = self.today.get("fields") or []
            r = (self.today.get("rows") or {}).get(PB.bank_symbol(sym))
            closed = self.now >= K.close_dt(d).astimezone(timezone.utc)
            if closed and isinstance(r, list) and "c" in f and S.num(r[f.index("c")]):
                return [d, float(r[f.index("c")])]
        return last


def compact(rd):
    """what one source's reading keeps in the log."""
    keep = {k: rd[k] for k in ("status", "doc", "generated_at", "written", "as_of", "hist", "expo", "text", "weights", "axes", "error") if rd.get(k) is not None}
    if "calls" in rd:
        keep["calls"] = rd["calls"]
        if rd.get("no_price"):
            keep["no_price"] = rd["no_price"]
    return keep


def lambda_handler(event=None, context=None):
    event = event or {}
    dry = bool(event.get("dry"))
    t0 = time.time()
    now = datetime.now(timezone.utc)
    gen = now.strftime("%Y-%m-%dT%H:%M:%S+00:00")
    day = now.astimezone(K.ET).date().isoformat()
    client, notes = s3(), []
    with ThreadPoolExecutor(max_workers=8) as ex:
        got = dict(zip(S.DOCS, ex.map(lambda k: get_obj(client, k), S.DOCS)))
    docs, written = {k: v[0] for k, v in got.items()}, {k: v[1] for k, v in got.items()}
    readings, conclusion = S.collect(docs, written, now)
    n_read = sum(1 for r in readings.values() if r["status"] in ("read", "empty"))
    if n_read < 10:
        raise RuntimeError("only %d of %d lists could be read" % (n_read, len(readings)))
    fkey = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    with ThreadPoolExecutor(max_workers=3) as ex:
        fr = dict(zip(FRED_IDS, ex.map(lambda s: fred(s, fkey), FRED_IDS)))
    notes += ["FRED %s not read" % s for s, v in fr.items() if not v]
    if not fr["DTB3"]:
        raise RuntimeError("Treasury bill rate not read")

    parts, chain = read_log(client)
    state, _ = get_obj(client, STATE, required=True)
    known = {p["id"]: p.get("sha") for p in (state or {}).get("parts", [])}
    if not state or any(known.get(p["id"], p["sha"]) != p["sha"] for p in parts) or len(known) > len(parts):
        if state:
            notes.append("ledger rebuilt from the log")
        state = K.new_state(parts[0]["logged_at"] if parts else gen)
    for p in parts:
        if p["id"] not in {x["id"] for x in state["parts"]}:
            K.apply_part(state, p, KINDS)

    done = K.logged_today(parts, day)
    todo = {sid: r for sid, r in readings.items() if sid not in done}
    fresh = any(r["status"] in ("read", "empty") for r in todo.values())
    syms = {e["k"] for e in state["eps"]} | {c["k"] for r in todo.values() for c in r.get("calls") or []}
    syms |= {k for h in state["weights"].values() for c in h for k in c[1]} | {k for r in todo.values() for k in r.get("weights") or {}}
    first_day = K.parse(state["started"]).astimezone(K.ET).date().isoformat()
    P = Prices(client, first_day, now, notes)
    divs = dividends(client, secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",)), date.fromisoformat(first_day), now.date(), notes, dry)
    px = P.load(syms, divs, fr["DTB3"])
    part = None
    if fresh:
        for r in todo.values():
            for c in r.get("calls") or []:
                last = P.at_log(c["k"], px)
                if last:
                    c["cd"], c["c"] = last[0], round(last[1], 6)
            for a in r.get("axes") or []:
                b = K.macro_base(a["id"], fr)
                if b:
                    a["base"] = b
        nth = sum(1 for p in parts if p["day"] == day) + 1
        part = {"schema": "live-scorecard-log.v1", "id": "%s-%d" % (day, nth), "day": day, "logged_at": gen, "engine": VERSION,
                "prev_sha": parts[-1]["sha"] if parts else None, "sources": {sid: compact(r) for sid, r in todo.items()}}
        found = [c for c in C.pending({c["id"] for c in state.get("corrections") or []}) if c["part"] in {p["id"] for p in state["parts"]}]
        if found:
            part["corrections"] = found
        part["n_calls"] = sum(len(s.get("calls") or []) for s in part["sources"].values())
        part = json.loads(canon(part))
        sha = hashlib.sha256(canon(part)).hexdigest() if dry else write_part(client, part)
        part["sha"] = sha
        K.apply_part(state, part, KINDS)
        chain["checked"] += 1
    state["hist"] = {**(state.get("hist") or {}), **{i: r["hist"] for i, r in readings.items() if r.get("hist")}}
    if part is None and not parts:
        raise RuntimeError("nothing to log and no log yet")

    cal = P.cal
    start = K.first_after(cal, state["started"])
    K.grade_episodes(state, cal, px)
    K.grade_macro(state, cal, px, fr, day)
    summary, _ = get_obj(client, SUMMARY)
    log = dict(chain, parts=[{k: p.get(k) for k in ("id", "day", "t", "sha", "n")} for p in state["parts"][-40:]][::-1], total=len(state["parts"]))
    doc, calls = B.documents(state, readings, conclusion, cal, px, start, log, summary, gen, cal[-1], notes)
    doc["version"], doc["source"] = VERSION, SOURCE
    doc["coverage"] = {"symbols": len(syms), "from_yahoo": len(P.yahoo_used), "yahoo": sorted(P.yahoo_used)[:60],
                       "problems": {k: v["problem"] for k, v in sorted(px.items()) if v.get("problem")}, "bank": P.bank.stats}
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    out = {"day": day, "logged": part["id"] if part else None, "log_calls": part["n_calls"] if part else 0, "counts": doc["counts"], "chain": chain,
           "headline": doc["headline"], "as_of": cal[-1], "status": {i: r["status"] for i, r in readings.items() if r["status"] != "read"},
           "n": {r["id"]: r.get("calls") for r in doc["rows"] if r.get("calls") is not None}, "coverage": doc["coverage"], "notes": notes,
           "elapsed": doc["elapsed_seconds"], "dry": dry}
    if dry:
        out["sample"] = {i: [[c["k"], c.get("o"), c.get("n"), c.get("px"), c.get("cd"), c.get("c")] for c in r.get("calls") or []][:event.get("sample", 8)]
                         for i, r in todo.items() if r.get("calls")}
        out["texts"] = {i: [r.get("expo"), r.get("text"), r.get("hist")] for i, r in todo.items() if "expo" in r}
        out["macro"] = [[m["a"], m["call"], m["label"], m.get("base"), m.get("due")] for m in state["macro"]]
        out["no_code"] = {i: [c.get("o") for c in r["no_price"]] for i, r in todo.items() if r.get("no_price")}
        return out
    put_json(client, STATE, state, public=False)
    out["bytes"] = [put_json(client, CALLS, calls), put_json(client, DOC, doc)]
    out["elapsed"] = round(time.time() - t0, 1)
    return out
