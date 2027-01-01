"""justhodl-buyback-heat: buyback and dilution heat maps for Buyback Accounting Research (data/buyback-heat.json).

Khalid, 2026-12-16: "Buyback accounting research needs a heatmap".

Today: the share flows desk's last-twelve-month SEC figures for every S&P 500 member (largest first), the page's own
8-K buyback issuers and the next 300 biggest US companies. History: each company's fiscal years since 1996 from the
site's SEC filings bank (2007 on), with Financial Modeling Prep's yearly statements (already paid for) for the years
before and as a check on share counts; the Fed's Z.1 net issuance of US companies' stock since 1990 from FRED.
Everything is plain arithmetic in bh_build.py. FMP rows are kept in a private bank and read again every 90 days.
"""
from __future__ import annotations
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import bh_build as B
import fundamentals_read
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-buyback-heat"
VERSION = B.VERSION
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/buyback-heat.json"
YEARS_DOC = "data/buyback-heat/years.json"
STATE = "data/buyback-heat/_state.json"
BANK = "buyback-heat-bank/"
MARKET_MAP = "data/market-map.json"
TABLE = "data/share-flows-desk/table.json"
ISSUERS = "data/buyback-engine.json"
Z1 = "BOGZ1FU103164103Q"
UA = "JustHodl-BuybackHeat/1.0"
KEEP_DAYS = 90
SOURCES = [
    {"name": "SEC EDGAR company filings (site bank)", "url": "https://www.sec.gov/edgar/search/"},
    {"name": "Financial Modeling Prep yearly statements", "url": "https://site.financialmodelingprep.com/"},
    {"name": "Federal Reserve Z.1 via FRED, " + Z1, "url": "https://fred.stlouisfed.org/series/" + Z1},
]


def secret(env, ssm):
    from managed_secret import managed_secret
    return managed_secret(env, ssm)


def s3():
    import boto3
    return boto3.client("s3")


def http_json(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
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


def put_json(client, key, obj, gz=False, max_age=300):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


class Fmp:
    def __init__(self, key):
        self.key = key
        self.calls = 0

    def get(self, path, **params):
        params["apikey"] = self.key
        self.calls += 1
        url = "https://financialmodelingprep.com/stable/%s?%s" % (path, urllib.parse.urlencode(params))
        return http_json(url)


CF_KEYS = ("date", "fiscalYear", "commonStockRepurchased", "commonStockIssuance", "stockBasedCompensation",
           "commonDividendsPaid", "dividendsPaid", "netIncome")
INC_KEYS = ("date", "fiscalYear", "netIncome", "weightedAverageShsOut")


def fmp_statements(client, api, t, today, force):
    """Yearly cash flow and income statements, kept in the private bank for KEEP_DAYS."""
    key = "%sfmp/%s.json.gz" % (BANK, urllib.parse.quote(t, safe=""))
    held = get_json(client, key)
    if held and not force:
        age = (date.fromisoformat(today) - date.fromisoformat(held.get("at") or "2000-01-01")).days
        if age < KEEP_DAYS:
            return t, held, "bank"
    if api is None:
        return t, held, "kept the bank (no key)"
    try:
        cf = inc = []
        for sym in dict.fromkeys([t.replace("-", "."), t]):
            cf = api.get("cash-flow-statement", symbol=sym, period="annual", limit=40)
            if isinstance(cf, list) and cf:
                inc = api.get("income-statement", symbol=sym, period="annual", limit=40)
                break
        cf = [{k: r.get(k) for k in CF_KEYS} for r in (cf if isinstance(cf, list) else []) if isinstance(r, dict)]
        inc = [{k: r.get(k) for k in INC_KEYS} for r in (inc if isinstance(inc, list) else []) if isinstance(r, dict)]
    except Exception as e:  # noqa: BLE001
        return t, held, "kept the bank (%s)" % type(e).__name__
    got = {"t": t, "at": today, "cf": cf, "inc": inc}
    put_json(client, key, got, gz=True)
    return t, got, "fmp"


def fred_rows(key, series):
    url = "https://api.stlouisfed.org/fred/series/observations?%s" % urllib.parse.urlencode(
        {"series_id": series, "api_key": key, "file_type": "json", "observation_start": "1980-01-01"})
    out = []
    for o in http_json(url).get("observations") or []:
        try:
            out.append((o["date"], float(o["value"])))
        except (KeyError, ValueError):
            pass
    return out


def run(event=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    today = date.today().isoformat()
    notes = []

    mm = get_json(client, MARKET_MAP) or {}
    members = {B.norm(x.get("t")): {"name": x.get("n") or x.get("name"), "s": x.get("s"), "mc": x.get("mc")}
               for x in mm.get("tiles") or [] if isinstance(x, dict) and x.get("t")}
    if len(members) < 400:
        raise RuntimeError("S&P 500 market map not read (%d members)" % len(members))
    table = get_json(client, TABLE) or {}
    if not table.get("rows"):
        notes.append("share flows desk not read; today's figures left out")
    bdoc = get_json(client, ISSUERS) or {}
    issuers = [r for r in (bdoc.get("tickers") or {}).values() if isinstance(r, dict)]
    if not issuers:
        notes.append("buyback engine issuers not read")

    wanted = sorted(set(members) | {B.norm(r.get("symbol") or r.get("ticker")) for r in issuers} - {""})

    def sec_job(t):
        return t, fundamentals_read.load(client, BUCKET, t)
    with ThreadPoolExecutor(max_workers=24) as pool:
        secdocs = dict(pool.map(sec_job, wanted))

    fkey = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    api = Fmp(fkey) if fkey else None
    if not fkey:
        notes.append("no FMP key; years before the SEC bank come from the FMP bank as kept")
    turn = date.fromisoformat(today).toordinal() % KEEP_DAYS
    how = {}
    fmp = {}

    def fmp_job(t):
        return fmp_statements(client, api, t, today, force=bool(event.get("full")) or sum(map(ord, t)) % KEEP_DAYS == turn)
    with ThreadPoolExecutor(max_workers=8) as pool:
        for t, got, note in pool.map(fmp_job, sorted(members)):
            how[note.split(" ")[0]] = how.get(note.split(" ")[0], 0) + 1
            if got:
                fmp[t] = got

    company_rows, fmp_notes = {}, {}
    for t in wanted:
        sec = B.sec_rows(secdocs.get(t))
        f, fnote = {}, None
        if t in fmp:
            f, fnote = B.fmp_rows(fmp[t].get("cf"), fmp[t].get("inc"), sec)
            if fnote and "do not meet" in fnote:
                fmp_notes[t] = fnote
        if sec or f:
            company_rows[t] = B.merge(sec, f)

    z1q = []
    rkey = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    try:
        z1q = fred_rows(rkey, Z1) if rkey else []
        if not z1q:
            notes.append("Fed Z.1 not read")
    except Exception as e:  # noqa: BLE001
        notes.append("Fed Z.1 not read (%s)" % type(e).__name__)

    stamps = {"share_flows": table.get("generated_at"), "price_day": table.get("price_day"),
              "buyback_engine": bdoc.get("generated_at"), "market_map": mm.get("generated_at") or mm.get("as_of")}
    doc, years_doc = B.build(members, table, issuers, company_rows, z1q, today, stamps=stamps, notes=notes)
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    cov = {"members": len(members), "sec_docs": sum(1 for v in secdocs.values() if v), "companies_with_years": len(company_rows),
           "fmp": len(fmp), "fmp_calls": api.calls if api else 0, "fmp_bank": how,
           "fmp_share_counts_left_out": sorted(fmp_notes)[:60], "z1_quarters": len(z1q)}
    doc.update({"generated_at": generated, "sources": SOURCES, "coverage": cov, "years_doc": YEARS_DOC,
                "elapsed_seconds": round(time.time() - t0, 1)})
    years_doc["generated_at"] = generated
    if event.get("dry"):
        return {"dry": True, "headline": doc["headline"], "coverage": cov}
    put_json(client, YEARS_DOC, years_doc, gz=True)
    put_json(client, DOC, doc)
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "at": generated, "coverage": cov,
                             "elapsed_seconds": doc["elapsed_seconds"]})
    return {"ok": True, "headline": doc["headline"]["text"], "coverage": cov, "elapsed_seconds": doc["elapsed_seconds"]}


def lambda_handler(event, context):
    return run(event)
