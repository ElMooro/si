"""justhodl-regime-verdict - one market regime decision from every engine, tested since 1996.

Khalid, 2026-12-19 17:48 UTC: "I agree on smthg you said earlier where we need to consolidate all my engines to be able to come
up with one unified decision that takes all the info from various engines and process them and analyze them to come up with one
single decision for ex: risk on , risk off, inflation, deflation etc".

Seven calls (risk on/off, growth, inflation/disinflation, liquidity, credit, rates, dollar), each a forecast with its own outcome,
each fed by readings from the system's engines (quant tools, combined score, beta vs leaders, earnings growth, the regime engine,
the regime board, US cycle) and FRED. The risk call itself is the one of
justhodl-risk-on-off (since 2026-12-31), so the site gives one answer. Weights are each reading's tested edge on 1996-2010, frozen and judged on 2011 onward
(rv_build.py). Engines without history before 2011 are shown with today's reading and carry no weight (rv_context.py).

Reads only what the system already keeps or publishes free: the engines' documents in the bucket, FRED (the system's key,
fredgraph.csv as fallback), and the warehouse's copy of the ICE BofA spreads through the site's resolver. Nothing paid, no new
account. Writes data/regime-verdict.json, data/regime-verdict/history.json and data/regime-verdict/_state.json. Starts nothing,
sends nothing, logs no signal.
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
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass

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

import rv_build as B
import rv_context as C
import watch_plug

ENGINE = "justhodl-regime-verdict"
VERSION = B.VERSION
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/regime-verdict.json"
HIST = "data/regime-verdict/history.json"
STATE = "data/regime-verdict/_state.json"
UA = "JustHodl-RegimeVerdict/1.0"
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
ENGINE_DOCS = {"qt_market": "data/quant-tools/market.json", "qt_timing": "data/quant-tools/timing.json",
               "spx": "data/quant-tools/spx.json", "cs_hist": "data/combined-score/history.json",
               "eg_hist": "data/earnings-growth/history.json", "bl_series": "data/beta-leaders/series.json",
               "rb_hist": "data/regime-board/history.json", "regime": "data/regime.json", "us_cycle": "data/us-cycle.json",
               "switch": "data/risk-on-off.json"}
WAREHOUSE = ["BAMLH0A0HYM2", "BAMLH0A3HYC"]
SOURCE = [
    {"name": "FRED, Federal Reserve Bank of St. Louis: growth, inflation, rates, financial conditions, money, credit", "url": "https://fred.stlouisfed.org/"},
    {"name": "ICE BofA US high yield and CCC spreads (FRED, full history from the system's warehouse)", "url": "https://fred.stlouisfed.org/series/BAMLH0A0HYM2"},
    {"name": "JustHodl engines: quant tools, combined score, beta vs leaders, earnings growth, regime engine, regime board, US cycle", "url": "https://justhodl.ai/"},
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
    try:
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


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
                {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1985-01-01"}), 60))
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
        raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=1985-01-01" % sid)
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


def gather(client):
    t0 = time.time()
    key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    inp, notes = {"fred": {}, "wh": {}}, []
    keys = dict(ENGINE_DOCS)
    with ThreadPoolExecutor(max_workers=8) as ex:
        docs = dict(zip(list(keys) + C.CONTEXT_KEYS, ex.map(lambda k: get_json(client, k), list(keys.values()) + C.CONTEXT_KEYS)))
    for name in ENGINE_DOCS:
        inp[name] = docs.get(name)
        if not inp[name]:
            notes.append("%s not read" % ENGINE_DOCS[name])
    spx = inp.get("spx") or {}
    inp["spx"] = list(zip(spx.get("d") or [], spx.get("c") or []))
    context_docs = {k: docs.get(k) for k in C.CONTEXT_KEYS if docs.get(k)}
    sids = sorted(set(B.FRED_MONTHLY_LAG) | set(B.FRED_DAILY))
    with ThreadPoolExecutor(max_workers=2) as ex:
        for sid, pts in zip(sids, ex.map(lambda s: fred(s, key), sids)):
            inp["fred"][sid] = pts
            if not pts:
                notes.append("FRED %s not read" % sid)
    for sid in WAREHOUSE:
        inp["wh"][sid] = warehouse(sid)
        if not inp["wh"][sid]:
            notes.append("warehouse %s not read" % sid)
    return inp, context_docs, notes, round(time.time() - t0, 1)


def lambda_handler(event=None, context=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    inp, ctx_docs, notes, fetch_s = gather(client)
    if not inp["spx"]:
        raise RuntimeError("S&P 500 closes (data/quant-tools/spx.json) not read")
    as_of = str(inp["spx"][-1][0])[:10]
    end = as_of[:7]
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00")
    rows = C.rows(ctx_docs)
    doc, hist, state = B.build(inp, end, rows, now)
    doc["as_of"] = as_of
    # his watchlists in the risk reading, as a warning of a 10% fall (they made it better at that in every period); the risk call stays its own
    fall = watch_plug.turn(watch_plug.load(client), "regime-verdict", doc["headline"].get("risk_score"), places=3)
    if fall and fall.get("odds") is not None:
        doc["headline"]["fall"] = fall
    doc["engines_tally"] = C.tally(rows)
    doc["source"] = SOURCE
    doc["inputs_missing"] = notes
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    doc["fetch_seconds"] = fetch_s
    hist.update({"engine": ENGINE, "version": VERSION, "as_of": as_of, "generated_at": now})
    summary = {"as_of": as_of, "headline": doc["headline"]["text"], "axes": {a["id"]: [a["call"], a["score"], a["verdict"]] for a in doc["axes"]},
               "engines": len(rows), "notes": notes[:12], "counts": doc["counts"], "elapsed": doc["elapsed_seconds"]}
    if event.get("dry"):
        summary["dry"] = True
        return summary
    put_json(client, DOC, doc)
    put_json(client, HIST, hist)
    state.update({"engine": ENGINE, "version": VERSION, "as_of": as_of, "generated_at": now, "notes": notes[:20]})
    put_json(client, STATE, state, gz=False)
    summary["written"] = [DOC, HIST, STATE]
    return summary
