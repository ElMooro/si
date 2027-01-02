"""justhodl-emissions-book - US greenhouse gas emissions by sector, site and owner, matched to S&P 500 companies (Bloomberg ESG
emissions for JustHodl).

Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop until you
add all of them one by one". Free and public domain: EPA's Greenhouse Gas Reporting Program through Envirofacts
(data.epa.gov/efservice): every large US site (25,000 tonnes a year or more) since 2010, its owners with their shares, and its
emissions by sector. Each year is banked privately once (emissions-book-bank/v1/y/), the two newest years are read again each
week (EPA revises them). Today's S&P 500 members (names, sectors) come from his FMP plan, one call.
Writes data/emissions-book.json.
"""
from __future__ import annotations

try:  # the site's sign-in door (aws/shared/jh_pass)
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import es_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-emissions-book"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/emissions-book.json"
STATE = "emissions-book-bank/v1/_state.json"
YEAR = "emissions-book-bank/v1/y/%d.json.gz"
EPA = "https://data.epa.gov/efservice/"
FMP = "https://financialmodelingprep.com/stable/sp500-constituent?apikey=%s"
FIRST_YEAR = 2010
PAGE = 5000
UA = "JustHodl-EmissionsBook/1.0"
SOURCE = [{"name": "US EPA Greenhouse Gas Reporting Program (FLIGHT data) through Envirofacts, public domain", "url": "https://www.epa.gov/ghgreporting"},
          {"name": "Financial Modeling Prep: today's S&P 500 members (his paid plan, personal use)", "url": "https://site.financialmodelingprep.com/"}]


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


def put_json(client, key, obj, gz=True, max_age=3600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def fetch_json(url, timeout=120, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(4 * (k + 1))
    raise last


def table(name, year):
    """every row of one Envirofacts table for one year, page by page"""
    n = int((fetch_json(EPA + "%s/year/=/%d/count/JSON" % (name, year)) or [{}])[0].get("TOTALQUERYRESULTS") or 0)
    out = []
    for a in range(0, n, PAGE):
        out.extend(fetch_json(EPA + "%s/year/=/%d/rows/%d:%d/JSON" % (name, year, a, min(n, a + PAGE) - 1)) or [])
        time.sleep(0.5)
    return out, n


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    budget = 780.0
    if context is not None and hasattr(context, "get_remaining_time_in_millis"):
        budget = min(budget, context.get_remaining_time_in_millis() / 1000.0 - 60)
    client = s3()
    now = datetime.now(timezone.utc)
    key = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    req = urllib.request.Request(FMP % urllib.parse.quote(key), headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=40) as r:
        cons = json.loads(r.read().decode("utf-8", "replace"))
    members = [(str(c.get("symbol") or "").upper().replace(".", "-"), c.get("name"), c.get("sector")) for c in cons if c.get("symbol")]
    if len(members) < 480:
        raise RuntimeError("S&P 500 list too short: %d" % len(members))
    info = {t: (n, s) for t, n, s in members}
    find = B.matcher(members)
    sectors = {d.get("sector_id"): d.get("sector_name") for d in fetch_json(EPA + "pub_dim_sector/rows/0:200/JSON") or [] if d.get("sector_id") is not None}

    state = get_json(client, STATE) or {}
    have = state.get("years") or {}
    newest = max([int(y) for y in have] or [FIRST_YEAR - 1])
    empty = state.get("empty") or {}
    todo = []
    for y in range(FIRST_YEAR, now.year):
        rec = have.get(str(y))
        if not rec:
            if now.timestamp() - empty.get(str(y), 0) > 6 * 86400:
                todo.append(y)
        elif y >= newest - 1 and (now.timestamp() - rec.get("at", 0)) > 6 * 86400:
            todo.append(y)
    read_now = []
    for y in todo:
        if time.time() - t0 > budget * 0.6:
            break
        try:
            fac, nf = table("pub_dim_facility", y)
            if not nf:
                log("year %d: not published yet" % y)
                empty[str(y)] = now.timestamp()
                continue
            emis, ne = table("pub_facts_sector_ghg_emission", y)
            rows = B.compact(B.facility_rows(fac, emis))
            put_json(client, YEAR % y, {"year": y, "rows": rows})
            have[str(y)] = {"sites": len(rows), "at": now.timestamp()}
            read_now.append(y)
            log("year %d: %d sites, %d emission rows" % (y, len(rows), ne))
        except Exception as e:  # noqa: BLE001
            log("year %d: %s" % (y, str(e)[:160]))
    state.update({"engine": ENGINE, "version": VERSION, "years": have, "empty": empty, "updated_at": now.isoformat(timespec="seconds")})
    put_json(client, STATE, state, gz=False, max_age=0)

    skip = B.supplier_ids(sectors)
    log("supplier sectors left out of every total: %s" % sorted(skip))
    by_sector, by_company, latest_rows, latest = {}, {}, [], None
    for y in sorted(int(k) for k in have):
        d = get_json(client, YEAR % y)
        if not d:
            continue
        rows = d["rows"]
        by_sector[y] = B.sector_totals(rows, skip)
        by_company[y] = B.company_totals(rows, find, skip)
        latest, latest_rows = y, rows
    if latest is None:
        raise RuntimeError("no year banked")
    names = {str(k): v for k, v in sectors.items()}
    sec_ids = sorted({s for v in by_sector.values() for s in v}, key=lambda s: -(by_sector[latest].get(s) or 0))
    sector_hist = [[y] + [by_sector[y].get(s, 0) for s in sec_ids] for y in sorted(by_sector)]
    owners = sorted(B.owner_totals(latest_rows, skip).items(), key=lambda kv: -kv[1])[:40]
    top_sites = sorted(latest_rows, key=lambda r: -B.direct(r, skip))[:40]
    companies = B.company_table(by_company, info, latest)
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "latest_year": latest,
        "history": B.history(by_sector), "history_cols": ["year", "tonnes", "change_pct"],
        "sectors": {"ids": sec_ids, "names": [names.get(str(s), str(s)) for s in sec_ids], "rows": sector_hist},
        "companies": companies, "company_cols": ["t", "name", "sector", "tonnes", "change_pct", "sites", "first_year_tonnes", "change_since_first_pct"],
        "company_years": {t: [[y, (by_company[y].get(t) or [None])[0]] for y in sorted(by_company)] for t in [c[0] for c in companies[:25]]},
        "owners": [[n, round(v)] for n, v in owners],
        "sites": [[r[1], r[2], r[6], round(B.direct(r, skip)), names.get(max((k for k in r[8] if k not in skip), key=lambda s: r[8][s], default=""), "")] for r in top_sites],
        "left_out_sectors": sorted(names.get(k, k) for k in skip),
        "coverage": {"years": sorted(int(k) for k in have), "read_now": read_now, "sites_latest": len(latest_rows),
                     "sp500_matched": len(companies), "members": len(members)},
        "source": SOURCE,
        "method": ["Emissions are each site's own reported greenhouse gases in tonnes of CO2 equivalent, summed over its sectors.",
                   "Suppliers of fuel and CO2 also report what their products would emit when others burn them; those figures are left out of every total here, as in EPA's own totals of direct emitters, so nothing is counted twice.",
                   "A site with several owners is split by the shares EPA lists; an owner is matched to an S&P 500 company by name (legal words dropped).",
                   "Only sites that emit 25,000 tonnes a year or more must report, so this is most of US industrial and power emissions, not every source.",
                   "EPA publishes a year's data in the autumn of the next year."],
        "limitations": ["Names that don't match exactly (an owner listed under a subsidiary's name) are not counted for the parent company.",
                        "Emissions abroad and from vehicles, farms and homes are not in this program."],
    }
    doc["read"] = B.read_line(doc)
    size = put_json(client, DOC, doc, max_age=3600)
    log("wrote %d bytes in %.1f s" % (size, time.time() - t0))
    return {"engine": ENGINE, "version": VERSION, "ok": True, "latest": latest, "years": len(have), "read_now": read_now,
            "left": len([y for y in range(FIRST_YEAR, now.year) if str(y) not in have and str(y) not in empty]), "matched": len(companies), "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}


def lambda_handler(event, context):
    return run(event, context)
