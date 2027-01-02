"""justhodl-earnings-growth: the S&P 500 earnings growth desk (data/earnings-growth.json).

Khalid, 2026-12-19 15:37 UTC: "Add an icon under go that tracks different companies sp500 earnings growth or flat or dump.
Also add a historical chart for also add there whatever tools hedge funds and institutional investors use to track that",
and right after: "Also add Dxy as indicator".

Which S&P 500 companies have growing, flat or falling ("dumping") earnings today, how many in each sector, how that breadth
has moved every month since 1996, and the gauges funds use for earnings: breadth and net breadth, S&P 500 earnings growth and
its acceleration, beat rate and surprise size, revenue growth breadth, profit margins, earnings yield against the 10-year,
sector earnings growth and the dollar index (DXY) against earnings growth. Each gauge is tested as a rule for holding the
S&P 500 (picked on 1996-2010, checked on 2011 onward), and the dollar index is tested as a lead for earnings growth.

Reads (nothing new to pay for, no account):
  * earnings-season-bank/earn/<T>.json.gz and sectors.json.gz: the earnings season engine's private bank of reported and
    estimated EPS and revenue per company (FMP, current and former S&P 500 members) - read only, never written here
  * data/earnings-season.json (market values and sectors of today's members), data/quant-tools/spx.json (S&P 500 closes)
  * FMP (the system's key): today's S&P 500 list and its change history (2 calls)
  * FRED (the system's key): H.10 exchange rates for the dollar index, the 10-year yield, the 3-month bill, corporate profits
    after tax and GDP
  * Shiller's monthly S&P 500 file (datasets/s-and-p-500 on GitHub): the index's reported 12-month earnings and dividends
Writes data/earnings-growth.json, data/earnings-growth/history.json (monthly since 1990), data/earnings-growth/q.json
(each member's last 28 quarters) and data/earnings-growth/_state.json. Event {"dry": true} builds and writes nothing.
"""
from __future__ import annotations
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
import csv
import gzip
import io
import json
import os
import time
import urllib.parse
import urllib.request

import eg_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-earnings-growth"
VERSION = B.VERSION
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/earnings-growth.json"
HIST = "data/earnings-growth/history.json"
QDOC = "data/earnings-growth/q.json"
STATE = "data/earnings-growth/_state.json"
BANK = "earnings-season-bank/"
SEASON = "data/earnings-season.json"
SPX = "data/quant-tools/spx.json"
SHILLER = "https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv"
FRED_IDS = ["DEXUSEU", "DEXJPUS", "DEXUSUK", "DEXCAUS", "DEXSDUS", "DEXSZUS", "DEXGEUS", "EXGEUS", "DGS10", "TB3MS", "CP", "GDP"]
UA = "JustHodl-EarningsGrowth/1.0"
SOURCES = [
    {"name": "Financial Modeling Prep: reported and estimated earnings per share and revenue per company (the earnings season "
             "engine's bank), the S&P 500 list and its changes", "url": "https://site.financialmodelingprep.com/"},
    {"name": "Robert Shiller's monthly S&P 500 data (S&P's reported 12-month earnings and dividends)",
     "url": "https://github.com/datasets/s-and-p-500"},
    {"name": "FRED: H.10 exchange rates (dollar index), 10-year Treasury yield, 3-month bill, corporate profits after tax, GDP",
     "url": "https://fred.stlouisfed.org/"},
]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return os.environ.get(names[0], "")


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=20))


def http(url, timeout=45, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def put_json(client, key, obj, gz=True, max_age=900):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def fred(sid, key):
    try:
        d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
            {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1970-01-01"})))
    except Exception:  # noqa: BLE001
        return []
    out = []
    for o in d.get("observations") or []:
        try:
            out.append([o["date"], float(o["value"])])
        except (KeyError, TypeError, ValueError):
            continue
    return out


def parse_shiller(text):
    rows = []
    for r in csv.DictReader(io.StringIO(text or "")):
        k = (r.get("Date") or "")[:7]
        if len(k) == 7:
            rows.append([k, B.num(r.get("SP500")), B.num(r.get("Dividend")), B.num(r.get("Earnings"))])
    return rows


def read_bank(client):
    keys, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": BANK + "earn/", "MaxKeys": 1000}
        if tok:
            kw["ContinuationToken"] = tok
        page = client.list_objects_v2(**kw)
        keys += [o["Key"] for o in page.get("Contents", [])]
        if not page.get("IsTruncated"):
            break
        tok = page.get("NextContinuationToken")

    def one(k):
        doc = get_json(client, k)
        if not doc:
            return None, None
        rows = [[x.get("date"), x.get("epsActual"), x.get("epsEstimated"), x.get("revenueActual"), x.get("revenueEstimated")]
                for x in doc.get("rows") or [] if isinstance(x, dict) and x.get("date")]
        return B.norm_ticker(doc.get("t") or urllib.parse.unquote(k.rsplit("/", 1)[-1][:-8])), rows
    earn = {}
    with ThreadPoolExecutor(max_workers=16) as pool:
        for t, rows in pool.map(one, keys):
            if t and rows:
                earn[t] = rows
    return earn, len(keys)


def run(event=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    today = event.get("today") or date.today().isoformat()
    notes = []
    fmp = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    fkey = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))

    earn, nfiles = read_bank(client)
    if len(earn) < 400:
        raise RuntimeError("earnings bank too small: %d companies of %d files" % (len(earn), nfiles))
    sectors_extra = get_json(client, BANK + "sectors.json.gz") or {}
    season = get_json(client, SEASON) or {}
    tiles = {B.norm_ticker(c.get("t")): c for c in season.get("companies") or [] if isinstance(c, dict)}

    members, changes = {}, []
    if fmp:
        try:
            cons = json.loads(http("https://financialmodelingprep.com/stable/sp500-constituent?apikey=" + urllib.parse.quote(fmp)))
            changes = json.loads(http("https://financialmodelingprep.com/stable/historical-sp500-constituent?apikey=" + urllib.parse.quote(fmp)))
            for c in cons if isinstance(cons, list) else []:
                t = B.norm_ticker(c.get("symbol"))
                tl = tiles.get(t) or {}
                members[t] = {"name": c.get("name") or tl.get("name"), "sector": tl.get("sector") or c.get("sector"), "mc": tl.get("mc")}
        except Exception as e:  # noqa: BLE001
            notes.append("S&P 500 list not read from FMP (%s)" % type(e).__name__)
    if len(members) < 450:
        members = {t: {"name": c.get("name"), "sector": c.get("sector"), "mc": c.get("mc")} for t, c in tiles.items()}
        notes.append("members taken from the earnings season desk")
    if len(members) < 450:
        raise RuntimeError("S&P 500 list not available (%d members)" % len(members))
    if not isinstance(changes, list) or len(changes) < 500:
        changes = []
        notes.append("S&P 500 change list not read: past members are today's members (survivorship)")

    try:
        shiller = parse_shiller(http(SHILLER, timeout=40).decode("utf-8", "replace"))
    except Exception as e:  # noqa: BLE001
        shiller = []
        notes.append("Shiller data not read (%s): no S&P 500 aggregate earnings" % type(e).__name__)
    fr = {}
    if fkey:
        with ThreadPoolExecutor(max_workers=4) as pool:
            fr = dict(zip(FRED_IDS, pool.map(lambda s: fred(s, fkey), FRED_IDS)))
        miss = [s for s in FRED_IDS if not fr.get(s) and not (s == "DEXGEUS" and fr.get("EXGEUS"))]
        if miss:
            notes.append("FRED series not read: %s" % ", ".join(miss))
    else:
        notes.append("no FRED key: dollar index, yields and margins left out")
    spxd = get_json(client, SPX) or {}
    spx = list(zip(spxd.get("d") or [], spxd.get("c") or []))
    log("inputs: %d companies, %d members, %d changes, shiller %d, fred %s, spx %d" % (
        len(earn), len(members), len(changes), len(shiller), {k: len(v) for k, v in fr.items()}, len(spx)))

    doc, hist = B.build(earn, members, changes, shiller, fr, spx, today, sectors_extra=sectors_extra)
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "generated_at": generated, "sources": SOURCES, "notes": notes,
                "elapsed_seconds": round(time.time() - t0, 1)})
    hist.update({"engine": ENGINE, "version": VERSION, "as_of": today, "generated_at": generated})
    q = {}
    for t in members:
        rows = B.clean_rows(earn.get(t), today)[-28:]
        if rows:
            q[t] = [[r[0], r[1], r[2], None if r[3] is None else round(r[3] / 1e6, 1)] for r in rows]
    if len(doc["companies"]) < 450 or (doc["counts"]["n"] or 0) < 300:
        raise RuntimeError("too few companies classified: %s" % doc["counts"])
    if event.get("dry"):
        return {"dry": True, "counts": doc["counts"], "spx": doc["spx"], "notes": notes,
                "record": [(g["id"], g.get("p"), g["verdict"]) for g in doc["record"]["gauges"]], "dxy_lead": doc["dxy_lead"]}
    sizes = {"doc": put_json(client, DOC, doc), "hist": put_json(client, HIST, hist, max_age=3600),
             "q": put_json(client, QDOC, {"as_of": today, "unit": "eps $, revenue $M", "q": q}, max_age=3600)}
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "at": generated, "counts": doc["counts"],
                             "coverage": doc["coverage"], "notes": notes, "bytes": sizes, "elapsed_seconds": doc["elapsed_seconds"]},
             gz=False, max_age=300)
    log("published: %s, %s s" % (json.dumps(doc["counts"]), doc["elapsed_seconds"]))
    return {"ok": True, "counts": doc["counts"], "spx": doc["spx"], "bytes": sizes, "elapsed_seconds": doc["elapsed_seconds"]}


def lambda_handler(event, context):
    return run(event)
