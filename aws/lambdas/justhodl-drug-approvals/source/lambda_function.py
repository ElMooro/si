"""justhodl-drug-approvals - every FDA drug approval since the 1980s: new medicines a year, new uses, generics, and the S&P 500 drug
makers' records (Bloomberg's FDA calendar and pharma pipeline data, for JustHodl).

Khalid, 2026-12-30 05:35 UTC: "Yes keep working non stop and dont stop until my system have all bloomberg features and as much
bloomberg data as possible". Free, official, public-domain source:
  openFDA's Drugs@FDA bulk file (download.open.fda.gov, CC0): every application the FDA's drug center has approved, each
  submission's kind, class, review priority and date; refreshed weekly by the FDA. One file of about 9 MB, read once a day.
  Today's S&P 500 members from the company book (data/company-book.json) and data/sp500.json, read from the bucket.
Writes data/drug-approvals.json. Keeps nothing else.
"""
from __future__ import annotations

try:  # the site's sign-in door (aws/shared/jh_pass)
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass
from datetime import datetime, timezone
import gzip
import io
import json
import os
import time
import urllib.request
import zipfile

import da_build as B

ENGINE = "justhodl-drug-approvals"
VERSION = "1.0.2"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/drug-approvals.json"
INDEX = "https://api.fda.gov/download.json"
UA = "JustHodl-DrugApprovals/1.0"
SOURCE = [{"name": "US Food and Drug Administration, Drugs@FDA through openFDA (public domain, CC0)", "url": "https://open.fda.gov/data/drugsfda/"}]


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


def put_json(client, key, obj, max_age=3600):
    body = gzip.compress(json.dumps(obj, separators=(",", ":"), allow_nan=False).encode(), 6)
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=%d" % max_age)
    return len(body)


def fetch(url, timeout=120, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(4 * (k + 1))
    raise last


def members_of(client):
    out = set()
    sp = get_json(client, "data/sp500.json") or {}
    mem = sp.get("members") or []
    if isinstance(mem, dict):
        out |= {str(t).upper() for t in mem}
    else:
        for m in mem:
            t = (m.get("ticker") or m.get("symbol")) if isinstance(m, dict) else (m[0] if isinstance(m, list) and m else m)
            if t:
                out.add(str(t).upper())
    out |= {str(i.get("t") or "").upper() for i in ((get_json(client, "data/company-book.json") or {}).get("index") or []) if i.get("t")}
    return {t.replace(".", "-") for t in out if t}


def run(event=None, context=None, log=print):
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    today = now.date()
    idx = json.loads(fetch(INDEX))
    dd = idx["results"]["drug"]["drugsfda"]
    url = dd["partitions"][0]["file"]
    if not url.startswith("https://download.open.fda.gov/"):
        raise RuntimeError("unexpected file address")
    z = zipfile.ZipFile(io.BytesIO(fetch(url)))
    apps = json.loads(z.read(z.namelist()[0]))["results"]
    log("Drugs@FDA export %s: %d applications" % (dd.get("export_date"), len(apps)))
    if len(apps) < 20000:
        raise RuntimeError("too few applications: %d" % len(apps))
    members = members_of(client)
    evs = B.events(apps, members)
    del apps
    log("approval events %d, S&P 500 members %d" % (len(evs), len(members)))
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "export_date": dd.get("export_date"),
           "ytd": B.to_date(evs, today), "ytd_uses": B.to_date(evs, today, "new_use"),
           "years": B.years(evs, today), "year_cols": ["year", "novel", "novel_biologics", "priority_pct", "new_uses", "generics", "biosimilars", "novel_change"],
           "months": B.months(evs, today), "month_cols": ["month", "novel", "new_uses", "generics"],
           "companies": B.companies(evs, today, members), "recent": B.recent(evs, today),
           "recent_cols": ["date", "kind", "brand", "ingredient", "sponsor", "ticker", "class", "priority", "application"],
           "classes": B.classes(evs, today), "source": SOURCE,
           "method": ["A new medicine is the first approval of a new molecule (a new drug application of chemical type 1) or of a new biologic (a biologics license application that is not a biosimilar), as the FDA's drug center classes it.",
                      "A new use is an approved efficacy supplement: a new indication or patient group for a medicine already sold.",
                      "Generics count first approvals of abbreviated applications. Companies are matched by the sponsor names the FDA writes, kept with today's owner (Wyeth with Pfizer, Celgene with Bristol-Myers Squibb, Allergan with AbbVie, Janssen with Johnson & Johnson)."],
           "limitations": ["Vaccines, blood products and gene therapies approved by the FDA's biologics center (CBER) are not in this file.",
                           "The FDA updates the file weekly, so the newest approvals can show a few days late."]}
    doc["read"] = B.read_line(doc)
    size = put_json(client, DOC, doc)
    log("wrote %d bytes in %.1f s" % (size, time.time() - t0))
    return {"engine": ENGINE, "version": VERSION, "ok": True, "events": len(evs), "years": len(doc["years"]), "companies": len(doc["companies"]),
            "recent": len(doc["recent"]), "ytd": doc["ytd"], "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}


def lambda_handler(event, context):
    return run(event, context)
