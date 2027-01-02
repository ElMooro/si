"""justhodl-decision-desk - one graded final decision per topic from every JustHodl engine, and one overall conclusion.

Khalid, 2026-12-21 14:45 UTC: "Ok now keep working on my system unifiying different data from different engines and pages to come
with with one unified decision is the main goal we should work on. Bcs we have different engines with different data but we need
one final decision that takes all the data from all the the different engines for that topic. Analyze them all , rank them based
on their importance and grade them all and finally come up with one final conclusion".

Seventeen topics: the market regime verdict's seven macro calls (read from its document, not recomputed), nine markets (US
stocks, US tech, stocks outside the US, emerging markets, long Treasuries, gold, oil, copper, bitcoin) and US sectors. Under each
topic every engine that speaks to it is ranked by importance and graded A-F (dd_build.py); the call is the weighted average of
the readings that carry a tested edge, and the call is graded by its own record after 2010.

Reads only what the system already keeps: the engines' documents in the bucket (with their write times, for staleness), the risk
engine's and asset performance engine's private banks of FMP closes, FRED (the system's key, fredgraph.csv as fallback) and the
warehouse copy of the ICE BofA high yield spread through the site's resolver. Nothing paid, no new account. Writes
data/decision-desk.json, data/decision-desk/history.json and data/decision-desk/_state.json. Starts nothing, sends nothing.
"""
from __future__ import annotations
try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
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

import dd_build as B
import dd_context as C
import watch_plug

ENGINE = "justhodl-decision-desk"
VERSION = B.VERSION
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/decision-desk.json"
HIST = "data/decision-desk/history.json"
STATE = "data/decision-desk/_state.json"
UA = "JustHodl-DecisionDesk/1.0"
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
ENGINE_DOCS = {"rv": "data/regime-verdict.json", "rv_hist": "data/regime-verdict/history.json",
               "cs_hist": "data/combined-score/history.json", "qt_timing": "data/quant-tools/timing.json",
               "qt_market": "data/quant-tools/market.json", "bl_series": "data/beta-leaders/series.json",
               "eg_hist": "data/earnings-growth/history.json", "rb_hist": "data/regime-board/history.json"}
RISK_SYMS = ["SPY", "QQQ", "EFA", "EEM", "TLT", "BTCUSD", "XLK", "XLF", "XLV", "XLY", "XLP", "XLI", "XLE", "XLU", "XLB", "SMH", "VNQ"]
AP_SYMS = ["^GSPC", "^NDX", "GCUSD", "CLUSD", "HGUSD", "BTCUSD"]
FRED_IDS = ["DGS30", "DGS10", "TB3MS", "DFII10", "T10YIE", "T10Y3M", "PCOPPUSDM", "DTWEXBGS"]
# usual write intervals beyond the daily default (hours): monthly and weekly documents
LIMITS = {"data/equity-risk-premium.json": 40 * 24,
          "data/industry-cycle.json": 40 * 24, "data/aaii-sentiment.json": 10 * 24, "data/cot-extremes.json": 10 * 24,
          "data/sell-signals.json": 4 * 24, "data/regime-board.json": 4 * 24, "data/pick-models.json": 4 * 24}
SOURCE = [
    {"name": "JustHodl engines: market regime verdict, combined score, quant tools, beta vs leaders, earnings growth, regime board and every desk listed under a topic", "url": "https://justhodl.ai/"},
    {"name": "Financial Modeling Prep: daily closes banked by the risk and asset performance engines", "url": "https://site.financialmodelingprep.com/"},
    {"name": "FRED, Federal Reserve Bank of St. Louis: Treasury yields, real yields, breakevens, bills, copper, the dollar", "url": "https://fred.stlouisfed.org/"},
    {"name": "ICE BofA US high yield spread (FRED, full history from the system's warehouse)", "url": "https://fred.stlouisfed.org/series/BAMLH0A0HYM2"},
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


def get_obj(client, key):
    """(document, last write) or (None, None)."""
    try:
        o = client.get_object(Bucket=BUCKET, Key=key)
        raw = o["Body"].read()
        lm = o.get("LastModified")
    except Exception:  # noqa: BLE001
        return None, None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw), lm
    except Exception:  # noqa: BLE001
        return None, lm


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


def month_closes(rows):
    out = {}
    for r in sorted((x[0], x[1]) for x in rows or [] if isinstance(x, (list, tuple)) and len(x) >= 2 and isinstance(x[1], (int, float)) and x[1] > 0):
        out[str(r[0])[:7]] = float(r[1])
    return out


def gather(client):
    t0 = time.time()
    key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    inp, notes, lastmod = {"fred": {}, "closes": {}}, [], {}
    keys = list(ENGINE_DOCS.values()) + C.KEYS + ["data/_freshness-manifest.json"]
    keys = list(dict.fromkeys(keys))
    with ThreadPoolExecutor(max_workers=12) as ex:
        got = dict(zip(keys, ex.map(lambda k: get_obj(client, k), keys)))
        jobs = [("risk:" + s, "risk-engine-bank/v1/%s.json.gz" % urllib.parse.quote(s, safe="")) for s in RISK_SYMS] + \
               [("ap:" + s, "asset-performance-bank/v2/%s.json.gz" % urllib.parse.quote(s, safe="")) for s in AP_SYMS]
        for (name, _), (doc, _lm) in zip(jobs, ex.map(lambda j: get_obj(client, j[1]), jobs)):
            mc = month_closes((doc or {}).get("rows"))
            if mc:
                inp["closes"][name] = mc
            else:
                notes.append("no banked closes for %s" % name)
    docs = {}
    for k, (doc, lm) in got.items():
        if doc is not None:
            docs[k] = doc
        if lm is not None:
            lastmod[k] = lm
    for name, k in ENGINE_DOCS.items():
        inp[name] = docs.get(k)
        if not inp[name]:
            notes.append("%s not read" % k)
    with ThreadPoolExecutor(max_workers=3) as ex:
        for sid, pts in zip(FRED_IDS, ex.map(lambda s: fred(s, key), FRED_IDS)):
            inp["fred"][sid] = pts
            if not pts:
                notes.append("FRED %s not read" % sid)
    hy = warehouse("BAMLH0A0HYM2")
    if hy:
        inp["fred"]["BAMLH0A0HYM2"] = hy
    else:
        notes.append("warehouse BAMLH0A0HYM2 not read")
    return inp, docs, lastmod, notes, round(time.time() - t0, 1)


def lambda_handler(event=None, context=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    inp, docs, lastmod, notes, fetch_s = gather(client)
    if not inp.get("rv") or not inp.get("rv_hist"):
        raise RuntimeError("the market regime verdict (data/regime-verdict.json) was not read")
    if not inp["closes"]:
        raise RuntimeError("no banked closes read")
    now = datetime.now(timezone.utc)
    ages = {k: (now - lm).total_seconds() / 3600.0 for k, lm in lastmod.items()}
    over = (docs.get("data/_freshness-manifest.json") or {}).get("key_overrides") or {}
    limits = {}
    for k in C.KEYS:
        lim = max(96.0, float(LIMITS.get(k, 0)))
        try:
            lim = max(lim, float(over.get(k) or 0))
        except (TypeError, ValueError):
            pass
        limits[k] = lim
    ctx_rows = C.rows(docs)
    spx = inp["closes"].get("risk:SPY") or {}
    end = max(spx) if spx else now.strftime("%Y-%m")
    gen = now.strftime("%Y-%m-%dT%H:%M:%S+00:00")
    doc, hist, state = B.build(inp, end, ctx_rows, ages, limits, gen)
    doc["as_of"] = (inp["rv"] or {}).get("as_of")
    spy = next((t for t in doc["topics"] if t["id"] == "spy"), {})
    fall = B.fall_odds(doc["conclusion"], watch_plug.load(client), "decisions", spy.get("score"), watch_plug.turn)
    if fall:                                                           # the calls stay their own: his lists made the warning better, not the direction
        spy["fall"] = fall
        doc["conclusion"]["text"] += " " + fall["text"]
    doc["source"] = SOURCE
    doc["inputs_missing"] = notes
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    doc["fetch_seconds"] = fetch_s
    doc["documents_read"] = len(docs)
    hist.update({"engine": ENGINE, "version": VERSION, "as_of": doc["as_of"], "generated_at": gen})
    summary = {"as_of": doc["as_of"], "conclusion": doc["conclusion"]["text"],
               "topics": {t["id"]: [t["label"], t.get("score"), t["grade"], t["verdict"]] for t in doc["topics"]},
               "counts": doc["counts"], "notes": notes[:12], "context_rows": len(ctx_rows), "elapsed": doc["elapsed_seconds"]}
    if event.get("dry"):
        summary["dry"] = True
        return summary
    put_json(client, DOC, doc)
    put_json(client, HIST, hist)
    state.update({"engine": ENGINE, "version": VERSION, "as_of": doc["as_of"], "generated_at": gen, "notes": notes[:20]})
    put_json(client, STATE, state, gz=False)
    summary["written"] = [DOC, HIST, STATE]
    return summary
