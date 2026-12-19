"""justhodl-quant-tools - eight tools hedge funds use every day, tested on history since 1996.

Khalid, 2026-12-19 (on a list of eight): "Any other mathematical tools worth adding to my system? Focus on the widely used
by hedge funds and institutional invetsors first" ... "Test and add all 8".

The eight: 12-1 time-series momentum, volatility targeting (position size from a GARCH forecast), GARCH(1,1) volatility
forecast, market regimes (3-state hidden Markov model on the S&P 500: calm, stressed, crisis), Hurst exponent, carry
across assets (currency rate gaps, the Treasury curve), Kalman filter trend, conditional value at risk (CVaR, filtered
historical simulation). Each was tested walk-forward (rules picked on 1996-2010, checked on 2011-2026); the records are in
qt_records.py and the verdicts say plainly when a tool only cuts risk or shows no edge (Hurst).

1.1.0 (Khalid, 2026-12-19 04:49 UTC: "I loveeeee these mathematical formulas keep adding whatever ones that you think would
improve my system"): a second batch, same test rule (qt_records.RECORD_MORE): volatility risk premium (VIX against GARCH),
correlation with the S&P 500 and the crash-day link, CUSUM trend breaks, credit spread trend (ICE BofA CCC & lower high yield since 2026-12-19; was Baa minus 10-year), drawdown and
Ulcer (pain), and fragility (absorption ratio over 41 large US stocks, financial turbulence over 13 markets). The 41 stocks'
dividend-adjusted daily closes come from FMP (the system's key) into a private bank, quant-tools-bank/v1/, read again only from
two weeks back after the first run. Writes data/quant-tools/market.json and data/quant-tools/spx.json too.

1.2.0 (Khalid, 2026-12-19 12:57 UTC: "Add more proven hedge funds and institutional investors tools that my system dont have.
Start with the most popular ones"): a third batch of six market timing tools (qt_timing.py, records qt_records.RECORD_TIMING):
calendar effects (turn of the month, pre-holiday, FOMC days, Halloween, Santa rally), VIX term structure (VIX over the 3-month
VIX), Cboe SKEW, a risk appetite index, Shiller CAPE and the excess CAPE yield, and Fed net liquidity. New free inputs: FRED
VXVCLS, WALCL, WTREGEN, RRPONTSYD; Cboe's SKEW history file; Shiller's monthly data (datasets/s-and-p-500 on GitHub); the
Fed's FOMC calendar page for new meeting dates. Writes data/quant-tools/timing.json; quant-tools.json gains timing_now.

Reads only what the system already keeps, nothing paid and no new account:
  * risk-engine-bank/v1/<SYM>.json.gz    FMP dividend-adjusted daily closes (funds, bitcoin, ether), private
  * asset-performance-bank/v2/<SYM>.json.gz   FMP daily closes (indexes, gold, silver, copper, oil, gas, dollar index), private
  * data/carry-trade/_cache.json.gz      FRED H.10 exchange rates and OECD short rates (the carry trade engine's cache)
  * FRED (API with the system's key, fredgraph.csv as fallback): Treasury yields and the 3-month bill

Writes data/quant-tools.json (board, S&P 500 first), data/quant-tools/history.json (weekly and monthly series since 1996
for the page), data/quant-tools/regime.json (daily regime probabilities, read by the chart pane), data/quant-tools/carry.json
(rate gaps, the curve and the carry basket, read by the chart pane) and data/quant-tools/_state.json. Descriptive only:
starts nothing, logs no signal.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import csv
import gzip
import io
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import qt_build as B
import qt_build_more as BM
import qt_records as QR
import qt_timing as TM
import qt_universe as U

ENGINE = "justhodl-quant-tools"
VERSION = "1.2.2"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/quant-tools.json"
HIST = "data/quant-tools/history.json"
REGIME = "data/quant-tools/regime.json"
CARRY = "data/quant-tools/carry.json"
MARKET = "data/quant-tools/market.json"
SPXF = "data/quant-tools/spx.json"
TIMING = "data/quant-tools/timing.json"
STOCK_BANK = "quant-tools-bank/v1/%s.json.gz"
FMP_WINDOWS = [("1990-01-01", "2001-12-31"), ("2002-01-01", "2013-12-31"), ("2014-01-01", None)]
STATE = "data/quant-tools/_state.json"
RISK_BANK = "risk-engine-bank/v1/%s.json.gz"
AP_BANK = "asset-performance-bank/v2/%s.json.gz"
CARRY_CACHE = "data/carry-trade/_cache.json.gz"
UA = "JustHodl-QuantTools/1.0"
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
SOURCE = [
    {"name": "Financial Modeling Prep daily closes (banked by the risk and asset performance engines)", "url": "https://site.financialmodelingprep.com/"},
    {"name": "FRED: Treasury yields, 3-month bill, H.10 exchange rates, OECD short rates", "url": "https://fred.stlouisfed.org/"},
]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    return boto3.client("s3")


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def put_json(client, key, obj, gz=True, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def http(url, timeout=60, tries=3):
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
    raise last


def fred(sid, key):
    if key:
        try:
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1990-01-01"})))
            pts = []
            for o in d.get("observations", []):
                try:
                    pts.append((o["date"], float(o["value"])))
                except (TypeError, ValueError, KeyError):
                    pass
            if pts:
                return pts
        except Exception:  # noqa: BLE001
            pass
    try:
        raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=1990-01-01" % sid)
        pts = []
        for r in list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))[1:]:
            try:
                pts.append((r[0], float(r[1])))
            except (IndexError, ValueError):
                pass
        return pts
    except Exception:  # noqa: BLE001
        return []


def warehouse(sid, timeout=90):
    """[(date, value)] of a FRED series as the warehouse keeps it, through the site's resolver (full ICE BofA history)."""
    try:
        d = json.loads(http(RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid), timeout))
    except Exception:  # noqa: BLE001
        return []
    out = {}
    for o in d.get("obs") or []:
        try:
            if isinstance(o, (list, tuple)) and len(o) >= 2 and o[1] is not None:
                out[str(o[0])[:10]] = float(o[1])
        except (TypeError, ValueError):
            pass
    return sorted(out.items())


def bank_rows(client, key):
    doc = get_json(client, key)
    return [(r[0], r[1]) for r in (doc or {}).get("rows") or [] if isinstance(r, (list, tuple)) and len(r) >= 2]


def monthly_rates(inputs):
    """annual % short rate by month per currency: the call rate first, the 3-month interbank rate over it where it has a
    month (as the carry trade engine does), Germany's rates before the euro."""
    out = {}
    for prefix in ("rc:", "r3:"):
        for k, pts in inputs.items():
            if not k.startswith(prefix) or not isinstance(pts, list):
                continue
            cur = k[3:]
            row = out.setdefault(cur, {})
            for p in pts:
                if isinstance(p, (list, tuple)) and len(p) >= 2 and isinstance(p[1], (int, float)):
                    row[str(p[0])[:7]] = float(p[1])
    if "DEM" in out:
        eur = out.setdefault("EUR", {})
        for m, v in out["DEM"].items():
            if m < "1999-01":
                eur[m] = v
    return out


def fmp_rows(key, sym, since, to=None):
    q = "symbol=%s&from=%s%s&apikey=%s" % (urllib.parse.quote(sym), since, ("&to=" + to) if to else "", urllib.parse.quote(key))
    data = json.loads(http("https://financialmodelingprep.com/stable/historical-price-eod/dividend-adjusted?" + q))
    out = {}
    for x in data if isinstance(data, list) else []:
        try:
            d, c = x.get("date"), float(x.get("adjClose"))
        except (TypeError, ValueError, AttributeError):
            continue
        if isinstance(d, str) and c > 0:
            out[d[:10]] = c
    return out


def stock_rows(client, fkey, sym, deadline):
    """(sym, rows, note): the private bank of one stock's adjusted closes, brought up to date from FMP. A payout or split
    changes every earlier adjusted close, so when the overlap disagrees the whole history is read again."""
    k = STOCK_BANK % urllib.parse.quote(sym, safe="")
    held = get_json(client, k) or {}
    rows = {r[0]: r[1] for r in held.get("rows") or [] if isinstance(r, list) and len(r) >= 2}
    if not fkey or time.time() > deadline:
        return sym, sorted(rows.items()), "kept" if rows else "no key or time"
    note = "ok"
    try:
        if rows:
            last = max(rows)
            new = fmp_rows(fkey, sym, (date.fromisoformat(last) - timedelta(days=14)).isoformat())
            same = [d for d in new if d in rows]
            if same and any(abs(new[d] / rows[d] - 1) > 0.002 for d in same):
                rows, note = {}, "read again (adjusted closes changed)"
                for a, b in FMP_WINDOWS:
                    rows.update(fmp_rows(fkey, sym, a, b))
            else:
                rows.update(new)
        else:
            for a, b in FMP_WINDOWS:
                rows.update(fmp_rows(fkey, sym, a, b))
            note = "first read"
    except Exception as e:  # noqa: BLE001
        return sym, sorted(rows.items()), "kept the bank (%s)" % type(e).__name__
    if rows:
        put_json(client, k, {"sym": sym, "rows": [[d, rows[d]] for d in sorted(rows)], "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}, max_age=3600)
    return sym, sorted(rows.items()), note


def read_inputs(client, key, log):
    px, notes = {}, {}
    jobs = []
    for aid, name, cls, src, sym in U.BOARD:
        if src == "bank":
            jobs.append((aid, RISK_BANK % urllib.parse.quote(sym, safe="")))
        elif src == "ap":
            jobs.append((aid, AP_BANK % urllib.parse.quote(sym, safe="")))
    for sym in U.TSMOM + ["^GSPC"]:
        if sym.startswith("^") or (sym.endswith("USD") and not sym.startswith("FX:")):
            jobs.append((sym, AP_BANK % urllib.parse.quote(sym, safe="")))
    seen = set()
    jobs = [j for j in jobs if not (j[0] in seen or seen.add(j[0]))]
    with ThreadPoolExecutor(max_workers=12) as pool:
        for (aid, k), rows in zip(jobs, pool.map(lambda j: bank_rows(client, j[1]), jobs)):
            if rows:
                px[aid] = rows
            else:
                notes[aid] = "no banked closes at " + k
    cache = get_json(client, CARRY_CACHE) or {}
    inputs = cache.get("inputs") or {}
    fx = {}
    for c in set(U.CARRY_G10 + U.CARRY_EM + [r[4] for r in U.BOARD if r[3] == "fx"]):
        pts = inputs.get("fx:" + c)
        if isinstance(pts, list) and pts:
            fx[c] = [(p[0], p[1]) for p in pts if isinstance(p, (list, tuple)) and len(p) >= 2]
        else:
            notes["FX:" + c] = "not in the carry trade cache"
    rates = monthly_rates(inputs)
    with ThreadPoolExecutor(max_workers=5) as pool:
        fr = dict(zip(U.FRED, pool.map(lambda s: fred(s, key), U.FRED)))
    for s in U.WAREHOUSE:
        wh = warehouse(s)
        if wh:
            merged = dict(wh)
            merged.update(dict(fr.get(s) or []))   # FRED's own newest prints win where both have a day
            fr[s] = sorted(merged.items())
        else:
            notes["warehouse:" + s] = "not read; FRED's recent years only"
    for s, pts in fr.items():
        if not pts:
            notes["fred:" + s] = "not read"
    fkey = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    deadline = time.time() + 240
    stocks = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for sym, rows, note in pool.map(lambda s_: stock_rows(client, fkey, s_, deadline), BM.AR_SET):
            if rows:
                stocks[sym] = rows
            if note not in ("ok", "kept"):
                notes["stock:" + sym] = note
    log("inputs: %d stocks for the absorption ratio" % len(stocks))
    timing = read_timing(client, key, notes, log)
    log("inputs: %d price series, %d currencies, %d rate tables, FRED %s" % (len(px), len(fx), len(rates),
                                                                              {k: len(v) for k, v in fr.items()}))
    return {"px": px, "fx": fx, "rates": rates, "fred": fr, "stocks": stocks, "timing": timing}, notes


def read_timing(client, key, notes, log):
    """third batch inputs: banked closes (SPY, XLY, XLP, ^GSPC, ^RUT, copper, gold), FRED, Cboe SKEW, Shiller, FOMC dates."""
    t = {}
    jobs = [(s_, RISK_BANK % urllib.parse.quote(s_, safe="")) for s_ in U.TIMING_BANK] + \
           [(s_, AP_BANK % urllib.parse.quote(s_, safe="")) for s_ in U.TIMING_AP]
    with ThreadPoolExecutor(max_workers=8) as pool:
        for (s_, k), rows in zip(jobs, pool.map(lambda j: bank_rows(client, j[1]), jobs)):
            t[s_] = rows
            if not rows:
                notes["timing:" + s_] = "no banked closes at " + k
    with ThreadPoolExecutor(max_workers=4) as pool:
        for s_, pts in zip(U.FRED_TIMING, pool.map(lambda x: fred(x, key), U.FRED_TIMING)):
            t[s_] = pts
            if not pts:
                notes["fred:" + s_] = "not read"
    try:
        t["skew"] = TM.parse_cboe(http(U.CBOE_SKEW, timeout=40).decode("utf-8", "replace"))
    except Exception as e:  # noqa: BLE001
        t["skew"] = []
        notes["skew"] = "Cboe SKEW file not read (%s)" % type(e).__name__
    try:
        t["shiller"] = TM.parse_shiller(http(U.SHILLER, timeout=40).decode("utf-8", "replace"))
    except Exception as e:  # noqa: BLE001
        t["shiller"] = []
        notes["shiller"] = "Shiller data not read (%s)" % type(e).__name__
    fomc = set(U.FOMC_DATES)
    try:
        new = TM.parse_fomc_current(http(U.FED_CALENDAR, timeout=30).decode("utf-8", "replace"))
        fomc.update(new)
        if not new:
            notes["fomc"] = "no dates read from the Fed's calendar page (the built-in list is used)"
    except Exception as e:  # noqa: BLE001
        notes["fomc"] = "Fed calendar page not read (%s); the built-in list is used" % type(e).__name__
    t["fomc"] = sorted(fomc)
    log("timing inputs: %s, skew %d, shiller %d, fomc %d" % ({k: len(v) for k, v in t.items() if k not in ("skew", "shiller", "fomc")},
                                                             len(t["skew"]), len(t["shiller"]), len(t["fomc"])))
    return t


def build_timing(inputs, fx_raw, fred, notes):
    """(timing file, today's readings) or (None, None) when the S&P 500 fund closes are missing."""
    t = inputs.get("timing") or {}
    spy = sorted((d, v) for d, v in (t.get("SPY") or []) if isinstance(v, (int, float)) and v > 0)
    if len(spy) < 2000:
        notes["timing"] = "SPY closes missing, timing tools not built"
        return None, None
    days, vals = [d for d, _ in spy], [v for _, v in spy]
    inp = {"gspc": t.get("^GSPC") or [], "rut": t.get("^RUT") or [], "hg": t.get("HGUSD") or [], "gc": t.get("GCUSD") or [],
           "xly": t.get("XLY") or [], "xlp": t.get("XLP") or [], "aud": fx_raw.get("AUD") or [], "jpy": fx_raw.get("JPY") or [],
           "skew": t.get("skew") or [], "shiller": t.get("shiller") or []}
    for s_ in ("VIXCLS", "BAA10Y", "DGS10", "DTB3"):
        inp[s_] = fred.get(s_) or []
    for s_ in U.FRED_TIMING:
        inp[s_] = t.get(s_) or []
    doc, now = TM.build_timing(days, vals, inp, t.get("fomc") or U.FOMC_DATES, U.NYSE_HOLIDAYS)
    return doc, now


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    inputs, notes = read_inputs(client, key, log)
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc, hist, regime, carry, market, spx = B.build(inputs, generated)
    doc.update({"version": VERSION, "source": SOURCE, "elapsed_seconds": round(time.time() - t0, 1)})
    try:
        timing, timing_now = build_timing(inputs, inputs.get("fx") or {}, inputs.get("fred") or {}, notes)
    except Exception as e:  # noqa: BLE001 - the third batch never stops the first two
        timing, timing_now = None, None
        notes["timing"] = "error %s: %s" % (type(e).__name__, str(e)[:160])
    if timing_now:
        doc["timing_now"] = timing_now
    doc["record_timing"] = QR.RECORD_TIMING
    doc["coverage"]["input_notes"] = notes
    if len(doc["board"]) < 20 or not doc.get("regime"):
        raise RuntimeError("too little data to publish: %d markets, regime %s" % (len(doc["board"]), bool(doc.get("regime"))))
    if event.get("dry"):
        return {"dry": True, "as_of": doc["as_of"], "board": len(doc["board"]), "notes": notes, "market_now": doc.get("market_now"),
                "timing_now": doc.get("timing_now"), "timing_days": len((timing or {}).get("d") or [])}
    sizes = {"doc": put_json(client, DOC, doc), "hist": put_json(client, HIST, hist, max_age=3600)}
    if regime:
        sizes["regime"] = put_json(client, REGIME, regime, max_age=1800)
    if carry:
        sizes["carry"] = put_json(client, CARRY, carry, max_age=3600)
    if market:
        sizes["market"] = put_json(client, MARKET, market, max_age=1800)
    if spx:
        sizes["spx"] = put_json(client, SPXF, spx, max_age=1800)
    if timing:
        timing.update({"engine": ENGINE, "version": VERSION, "generated": generated, "as_of": (timing_now or {}).get("as_of"),
                       "now": timing_now})
        sizes["timing"] = put_json(client, TIMING, timing, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": doc["as_of"], "board": len(doc["board"]),
             "regime": (doc.get("regime") or {}).get("now"), "market_now": doc.get("market_now"), "timing_now": doc.get("timing_now"), "notes": notes, "bytes": sizes,
             "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %s in %.1f s" % (sizes, time.time() - t0))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
