"""justhodl-tariffs - US tariff tracker: the effective tariff rate (duty collected as a share of the value imported) overall, by country
and by product, month by month (Bloomberg follows tariffs closely; JustHodl now does too, from the government's own numbers).

Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg". Sources, all US government
public domain:
  Census Bureau international trade API, imports by country and by HS chapter: general imports value and calculated duty, monthly since 2013
  Treasury Daily Treasury Statement: customs deposits each day since 2005 (weeks ahead of the trade figures)
  BEA through FRED: federal customs duties and imports of goods, quarterly since 1947, for the long view
Writes data/tariffs.json when anything changed. Daily, under a minute.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import gzip
import hashlib
import json
import os
import time
import urllib.parse
import urllib.request

import tf_build as B

ENGINE = "justhodl-tariffs"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/tariffs.json"
STATE = "data/tariffs/_state.json"
BANK = "tariffs-bank/v1/bank.json.gz"
CENSUS = "https://api.census.gov/data/timeseries/intltrade/imports/hs?"
DTS = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/dts/deposits_withdrawals_operating_cash?"
FRED = "https://api.stlouisfed.org/fred/series/observations?"
UA = "Mozilla/5.0 (JustHodl tariff tracker)"
FIRST_YEAR = 2013
SOURCE = [{"name": "U.S. Census Bureau, international trade API (imports by country and HS chapter: value and calculated duty)", "url": "https://www.census.gov/foreign-trade/data/index.html"},
          {"name": "U.S. Treasury, Daily Treasury Statement (customs deposits)", "url": "https://fiscaldata.treasury.gov/datasets/daily-treasury-statement/"},
          {"name": "BEA customs duties (B235RC1Q027SBEA) and imports of goods (A255RC1Q027SBEA) through FRED", "url": "https://fred.stlouisfed.org/series/B235RC1Q027SBEA"}]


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
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=True, max_age=3600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def fetch_json(url, tries=3, timeout=90):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout) as r:
                body = r.read()
            return json.loads(body) if body.strip() else None
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(3 * (k + 1))
    raise last


def census_year(y, key, what, log):
    """one year of monthly imports: what='cty' by country, 'hs2' by HS chapter (total of all countries)"""
    q = {"get": "CTY_CODE,CTY_NAME,GEN_VAL_MO,CAL_DUT_MO", "time": "from %d-01 to %d-12" % (y, y)} if what == "cty" else \
        {"get": "I_COMMODITY,I_COMMODITY_SDESC,GEN_VAL_MO,CAL_DUT_MO", "time": "from %d-01 to %d-12" % (y, y), "COMM_LVL": "HS2", "CTY_CODE": "-"}
    if key:
        q["key"] = key
    try:
        rows = B.table_rows(fetch_json(CENSUS + urllib.parse.urlencode(q)))
    except Exception as e:  # noqa: BLE001
        log("census %s %d: %s" % (what, y, str(e)[:100]))
        return None
    return rows


def census_total_year(y, key):
    q = {"get": "GEN_VAL_MO,CAL_DUT_MO", "time": "from %d-01 to %d-12" % (y, y), "CTY_CODE": "-"}
    if key:
        q["key"] = key
    try:
        rows = B.table_rows(fetch_json(CENSUS + urllib.parse.urlencode(q)))
        for r in rows:
            r["CTY_NAME"] = "All countries"
        return rows
    except Exception:  # noqa: BLE001
        return []


def fred(sid, key):
    d = fetch_json(FRED + urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json"}))
    out = {}
    for o in (d or {}).get("observations") or []:
        try:
            out[o["date"]] = float(o["value"])
        except (TypeError, ValueError, KeyError):
            continue
    return out


def dts_since(start):
    out = {}
    for page in range(1, 60):
        q = "fields=record_date,transaction_catg,transaction_type,transaction_today_amt&filter=record_date:gte:%s,transaction_type:eq:Deposits&sort=record_date&page[size]=10000&page[number]=%d" % (start, page)
        d = fetch_json(DTS + q, timeout=120) or {}
        batch = d.get("data") or []
        for x in batch:
            if "customs" in str(x.get("transaction_catg", "")).lower():
                try:
                    out[x["record_date"]] = out.get(x["record_date"], 0.0) + float(x.get("transaction_today_amt"))
                except (TypeError, ValueError):
                    continue
        if len(batch) < 10000:
            break
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    key = secret(("CENSUS_API_KEY", "CENSUS_KEY"), ("/justhodl/census/api-key",))
    fkey = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    bank = get_json(client, BANK) or {"cty": {}, "hs2": {}, "dts": {}}
    full = event.get("full") or not bank["cty"]
    years = list(range(FIRST_YEAR, now.year + 1)) if full else [now.year - 1, now.year]
    for y in years:
        c = census_year(y, key, "cty", log)
        if c:
            c += census_total_year(y, key)
            bank["cty"][str(y)] = c
        h = census_year(y, key, "hs2", log)
        if h:
            bank["hs2"][str(y)] = h
    start = "2005-01-01" if full or not bank["dts"] else (date.fromisoformat(max(bank["dts"])) - timedelta(days=10)).isoformat()
    try:
        bank["dts"].update({d: round(v, 1) for d, v in dts_since(start).items()})
    except Exception as e:  # noqa: BLE001
        log("DTS: %s" % str(e)[:120])
    customs_q, imports_q = {}, {}
    try:
        customs_q, imports_q = fred("B235RC1Q027SBEA", fkey), fred("A255RC1Q027SBEA", fkey)
    except Exception as e:  # noqa: BLE001
        log("FRED: %s" % str(e)[:120])
    client.put_object(Bucket=BUCKET, Key=BANK, Body=gzip.compress(json.dumps(bank, separators=(",", ":")).encode(), 6), ContentType="application/json")
    crow = [r for y in sorted(bank["cty"]) for r in bank["cty"][y]]
    prow = [r for y in sorted(bank["hs2"]) for r in bank["hs2"][y]]
    if len(crow) < 5000:
        raise RuntimeError("too few Census rows: %d" % len(crow))
    stamp = hashlib.sha256(json.dumps([len(crow), len(prow), max(bank["dts"] or {"": 0}), len(customs_q)]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and old.get("version") == VERSION and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    doc = B.build(crow, prow, customs_q, imports_q, bank["dts"], now.date())
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE,
                "note": "The effective tariff rate is the duty Customs worked out on goods entering the US (Census 'calculated duty') divided by their value. Goods that pay no duty count in the value, so a country's rate falls when more of what it sells is duty free. Treasury customs deposits are cash collected each day, refunds aside, and run ahead of the trade figures."})
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "counts": doc["counts"]}
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "newest": doc["newest"], "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
