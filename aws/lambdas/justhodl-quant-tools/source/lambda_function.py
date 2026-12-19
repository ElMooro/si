"""justhodl-quant-tools - eight tools hedge funds use every day, tested on history since 1996.

Khalid, 2026-12-19 (on a list of eight): "Any other mathematical tools worth adding to my system? Focus on the widely used
by hedge funds and institutional invetsors first" ... "Test and add all 8".

The eight: 12-1 time-series momentum, volatility targeting (position size from a GARCH forecast), GARCH(1,1) volatility
forecast, market regimes (3-state hidden Markov model on the S&P 500: calm, stressed, crisis), Hurst exponent, carry
across assets (currency rate gaps, the Treasury curve), Kalman filter trend, conditional value at risk (CVaR, filtered
historical simulation). Each was tested walk-forward (rules picked on 1996-2010, checked on 2011-2026); the records are in
qt_records.py and the verdicts say plainly when a tool only cuts risk or shows no edge (Hurst).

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
from datetime import datetime, timezone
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
import qt_universe as U

ENGINE = "justhodl-quant-tools"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/quant-tools.json"
HIST = "data/quant-tools/history.json"
REGIME = "data/quant-tools/regime.json"
CARRY = "data/quant-tools/carry.json"
STATE = "data/quant-tools/_state.json"
RISK_BANK = "risk-engine-bank/v1/%s.json.gz"
AP_BANK = "asset-performance-bank/v2/%s.json.gz"
CARRY_CACHE = "data/carry-trade/_cache.json.gz"
UA = "JustHodl-QuantTools/1.0"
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
    for s, pts in fr.items():
        if not pts:
            notes["fred:" + s] = "not read"
    log("inputs: %d price series, %d currencies, %d rate tables, FRED %s" % (len(px), len(fx), len(rates),
                                                                              {k: len(v) for k, v in fr.items()}))
    return {"px": px, "fx": fx, "rates": rates, "fred": fr}, notes


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    inputs, notes = read_inputs(client, key, log)
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc, hist, regime, carry = B.build(inputs, generated)
    doc.update({"version": VERSION, "source": SOURCE, "elapsed_seconds": round(time.time() - t0, 1)})
    doc["coverage"]["input_notes"] = notes
    if len(doc["board"]) < 20 or not doc.get("regime"):
        raise RuntimeError("too little data to publish: %d markets, regime %s" % (len(doc["board"]), bool(doc.get("regime"))))
    if event.get("dry"):
        return {"dry": True, "as_of": doc["as_of"], "board": len(doc["board"]), "notes": notes}
    sizes = {"doc": put_json(client, DOC, doc), "hist": put_json(client, HIST, hist, max_age=3600)}
    if regime:
        sizes["regime"] = put_json(client, REGIME, regime, max_age=1800)
    if carry:
        sizes["carry"] = put_json(client, CARRY, carry, max_age=3600)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": doc["as_of"], "board": len(doc["board"]),
             "regime": (doc.get("regime") or {}).get("now"), "notes": notes, "bytes": sizes,
             "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %s in %.1f s" % (sizes, time.time() - t0))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
