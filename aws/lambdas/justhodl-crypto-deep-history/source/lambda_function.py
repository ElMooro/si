"""justhodl-crypto-deep-history 1.0.0 - every banked coin's daily price back to its first trading day.

Khalid, 2026-12-17 19:54 UTC: "Why does eth history only goes back to 2017? It should go farther than that."
ops 10200: the chart's coin tape is the bank (data/warm/katlin/crypto-bars, Polygon X:<COIN>USD) plus Yahoo <COIN>-USD for older
years, and Yahoo starts every older coin on 2017-11-09 (bitcoin and litecoin on 2014-09-17). Ether traded from 2015-08-07.

For each banked coin this engine joins, below the bank, the older days of three sources (pure rules in cdh_build.py):
FMP historical-price-eod/full (key already held), Bitfinex public daily candles, and the Coin Metrics community price the
justhodl-coinmetrics bank already keeps (CC BY-NC 4.0, credited). Each must be the same coin as the bank.

  OUT    data/crypto-deep/<SYM>.json   {"rows": [[day, o, h, l, c, v, src], ...] up to 90 days past the bank's first day, ...}
         data/crypto-deep.json         one row per coin: first day, sources, refused
  STATE  data/warm/crypto-deep/_state.json
The data proxy joins a coin's rows under Yahoo and the bank (src/crypto-deep.js). Old prices do not change, so a coin is rebuilt
when its bank's first day moves, when its document is a week old, or on {"full": true}.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import cdh_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-crypto-deep-history"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BUDGET_S = int(os.environ.get("CDH_BUDGET_S", "800") or 800)
BANK_ROOT = "data/warm/katlin/crypto-bars/"
CM_BANK = "data/warm/coinmetrics/a/%s.json.gz"
OUT = "data/crypto-deep/%s.json"
INDEX = "data/crypto-deep.json"
STATE = "data/warm/crypto-deep/_state.json"
FMP = "https://financialmodelingprep.com/stable/historical-price-eod/full"
BITFINEX = "https://api-pub.bitfinex.com/v2/candles/trade:1D:%s/hist"
CM_LINK = "https://coinmetrics.io/community-network-data/"
CM_LICENSE = "CC BY-NC 4.0 (Coin Metrics community data)"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research crypto-deep-history/1.0)", "Accept": "application/json"}
REBUILD_DAYS = 7
BFX_GAP_S = 2.2            # Bitfinex public REST allows about 30 candle calls a minute
BFX_ALIAS = {"DASH": "DSH", "IOTA": "IOT", "MANA": "MNA", "QTUM": "QTM", "BCH": "BCHN", "ALGO": "ALG", "ATOM": "ATO",
             "DOGE": "DOGE", "XTZ": "XTZ", "USDT": None, "USDC": None}
_t0 = [time.time()]
_s3 = [None]
_bfx_lock = threading.Lock()
_bfx_last = [0.0]


def s3():
    if _s3[0] is None:
        import boto3
        _s3[0] = boto3.client("s3", region_name="us-east-1")
    return _s3[0]


def left():
    return BUDGET_S - (time.time() - _t0[0])


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def jget(key):
    try:
        body = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if key.endswith(".gz"):
        body = gzip.decompress(body)
    try:
        return json.loads(body)
    except ValueError:
        return None


def jput(key, obj, cache="max-age=3600"):
    s3().put_object(Bucket=BUCKET, Key=key, Body=json.dumps(obj, separators=(",", ":")).encode(),
                    ContentType="application/json", CacheControl=cache)


def http_json(url, tries=3, timeout=40):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code not in (429, 500, 502, 503, 504):
                break
        except Exception as e:  # noqa: BLE001
            last = str(e)[:120]
        time.sleep(3 * (k + 1))
    raise RuntimeError(last or "no answer")


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def bank_symbols():
    out, token = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": BANK_ROOT, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        page = s3().list_objects_v2(**kw)
        for o in page.get("Contents") or []:
            name = o["Key"][len(BANK_ROOT):]
            if name.endswith(".json.gz") and "/" not in name:
                out.append(name[:-8])
        if not page.get("IsTruncated"):
            return sorted(out)
        token = page.get("NextContinuationToken")


def fetch_fmp(sym, key, until):
    """FMP's daily bars for <SYM>USD from 2009 to `until`, in windows of 3,000 days (FMP caps an answer near 5,000 rows)."""
    rows = []
    a = date(2009, 1, 1)
    end = date.fromisoformat(until)
    while a <= end:
        b = min(end, a + timedelta(days=3000))
        q = urllib.parse.urlencode({"symbol": sym + "USD", "from": a.isoformat(), "to": b.isoformat(), "apikey": key})
        try:
            got = http_json(FMP + "?" + q)
        except Exception:  # noqa: BLE001
            got = []
        if isinstance(got, list):
            rows.extend(got)
        a = b + timedelta(days=1)
    return rows


def bitfinex_pair(sym):
    code = BFX_ALIAS.get(sym, sym)
    if not code:
        return None
    return "t%sUSD" % code if len(code) == 3 else "t%s:USD" % code


def fetch_bitfinex(sym):
    pair = bitfinex_pair(sym)
    if not pair:
        return []
    with _bfx_lock:
        wait = BFX_GAP_S - (time.time() - _bfx_last[0])
        if wait > 0:
            time.sleep(wait)
        _bfx_last[0] = time.time()
        try:
            got = http_json(BITFINEX % pair + "?sort=1&start=0&limit=10000", tries=2)
        except Exception:  # noqa: BLE001
            return []
    return got if isinstance(got, list) and got and isinstance(got[0], list) else []


def one(sym, key, prior, full):
    bank_doc = jget(BANK_ROOT + sym + ".json.gz") or {}
    bank = B.bank_rows(bank_doc.get("rows"))
    if len(bank) < B.SAME["min_days"]:
        return sym, None, "bank too short"
    bank_first = min(bank)
    p = prior.get(sym) or {}
    if not full and p.get("bank_first") == bank_first and p.get("built_at", "") >= (datetime.now(timezone.utc) - timedelta(days=REBUILD_DAYS)).strftime("%Y-%m-%d"):
        return sym, None, "kept"
    # the newest 30 bank days are the same-coin reference, so every source is asked up to today
    today = datetime.now(timezone.utc).date().isoformat()
    sources = {}
    if key:
        sources["fmp"] = B.fmp_rows(fetch_fmp(sym, key, today))
    sources["bitfinex"] = B.bitfinex_rows(fetch_bitfinex(sym))
    cm = jget(CM_BANK % sym.lower()) or {}
    sources["coinmetrics"], sources["cm_metric"], sources["cm_vol"] = B.coinmetrics_rows(cm.get("m"))
    doc = B.build(sym, bank, sources)
    return sym, doc, None


def lambda_handler(event=None, context=None):
    event = event or {}
    _t0[0] = time.time()
    state = jget(STATE) or {}
    if float(state.get("lease_until") or 0) > time.time() and not event.get("ignore_lease"):
        return {"engine": ENGINE, "version": VERSION, "skipped": "another run holds the lease"}
    state["lease_until"] = time.time() + BUDGET_S + 60
    jput(STATE, state, cache="no-store")
    try:
        key = fmp_key()
    except Exception:  # noqa: BLE001
        key = None
    syms = event.get("symbols") or bank_symbols()
    prior = state.get("coins") or {}
    full = bool(event.get("full"))
    built, kept, errors = [], [], {}
    todo = list(syms)
    i = 0
    while i < len(todo) and left() > 90:
        batch = todo[i:i + 12]
        i += len(batch)
        with ThreadPoolExecutor(4) as ex:
            for sym, doc, why in ex.map(lambda s: _safe(s, key, prior, full), batch):
                if why == "kept":
                    kept.append(sym)
                    continue
                if doc is None:
                    errors[sym] = why
                    continue
                doc.update(engine=ENGINE, version=VERSION, generated_at=now(),
                           credit={"coinmetrics": "Coin Metrics community data, %s, %s" % (CM_LICENSE, CM_LINK),
                                   "fmp": "Financial Modeling Prep", "bitfinex": "Bitfinex public market data"})
                jput(OUT % sym, doc)
                prior[sym] = dict(B.summary_row(doc), built_at=now(), bank_first=doc.get("bank_first") or prior.get(sym, {}).get("bank_first"))
                built.append(sym)
    rows = sorted(prior.values(), key=lambda r: (r.get("first") or "9999", r["s"]))
    lead = [r for r in rows if r["s"] in ("BTC", "ETH")]
    rows = sorted(lead, key=lambda r: r["s"]) + [r for r in rows if r["s"] not in ("BTC", "ETH")]
    index = {"engine": ENGINE, "version": VERSION, "generated_at": now(), "coins": rows, "n": len(rows),
             "deeper": sum(1 for r in rows if r.get("first") and r.get("bank_first") and r["first"] < r["bank_first"]),
             "built_this_run": len(built), "kept": len(kept), "left": len(todo) - i, "errors": dict(list(errors.items())[:30]),
             "sources": "FMP historical-price-eod/full; Bitfinex public daily candles; Coin Metrics community PriceUSD / ReferenceRateUSD",
             "credit": "Coin Metrics community data, %s, %s" % (CM_LICENSE, CM_LINK),
             "rule": "A source joins only when it is the same coin as the bank: median close distance within 3% on the newest 30 shared days; an older era joins a newer one only within 8% on the newer era's oldest 30 days. A close-only day (Coin Metrics) is drawn from the day before's close to its own."}
    jput(INDEX, index)
    state.update(lease_until=0, coins=prior, updated_at=now(), last={"built": len(built), "kept": len(kept), "errors": len(errors)})
    jput(STATE, state, cache="no-store")
    return {k: index[k] for k in ("engine", "version", "n", "deeper", "built_this_run", "kept", "left", "errors")}


def _safe(sym, key, prior, full):
    try:
        return one(sym, key, prior, full)
    except Exception as e:  # noqa: BLE001
        return sym, None, str(e)[:150]
