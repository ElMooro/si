"""justhodl-cb-tone - central bank tone: every central banker's speech the BIS has republished since 1996, scored hawkish or dovish,
month by month for each central bank, and tested against what each bank's policy rate did next (Bloomberg has its own central bank
sentiment measures; JustHodl now has one from public speeches).

Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg". Sources:
  BIS central bankers' speeches download (www.bis.org/cbspeeches/download.htm, one file a year since 1996): "Use of the content is
  allowed for noncommercial purposes, and in line with the BIS terms and conditions." JustHodl is personal and non-commercial.
  Speech text is read and counted here and never stored or shown; only counts, the score, date, speaker, title and link are kept.
  BIS central bank policy rates (data.bis.org bulk file WS_CBPOL; BIS statistics: use unrestricted, cite the BIS).
Daily: re-reads this year's speeches file (and last year's until April); the whole archive with event {"years": "all"} or a list.
"""
from __future__ import annotations

from datetime import datetime, timezone
import csv
import gzip
import hashlib
import io
import json
import math
import os
import time
import urllib.request
import zipfile

import ct_build as B

ENGINE = "justhodl-cb-tone"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/cb-tone.json"
STATE = "data/cb-tone/_state.json"
BANK = "cb-tone-bank/v1/speeches.json.gz"
YEAR_URL = "https://www.bis.org/pages/download-central-bankers-speeches/speeches-%d.zip"
CBPOL = "https://data.bis.org/static/bulk/WS_CBPOL_csv_flat.zip"
UA = "Mozilla/5.0 (JustHodl central bank tone)"
FIRST_YEAR = 1996
CREDIT = ("Speeches: Bank for International Settlements, central bankers' speeches (www.bis.org/cbspeeches), used for non-commercial purposes; the views are the speakers'. "
          "Policy rates: BIS central bank policy rates. Scored by JustHodl with its own word lists; no speech text is kept.")
SOURCE = [{"name": "BIS central bankers' speeches, yearly files since 1996", "url": "https://www.bis.org/cbspeeches/download.htm"},
          {"name": "BIS central bank policy rates (WS_CBPOL)", "url": "https://data.bis.org/topics/CBPOL"},
          {"name": "BIS terms and conditions", "url": "https://www.bis.org/terms_conditions.htm"}]
csv.field_size_limit(1 << 30)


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


def fetch(url, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=180) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            if "404" in str(e):
                break
            time.sleep(4 * (k + 1))
    raise last


def year_rows(y):
    z = zipfile.ZipFile(io.BytesIO(fetch(YEAR_URL % y)))
    text = z.read(z.namelist()[0]).decode("utf-8", "replace")
    return list(csv.DictReader(io.StringIO(text)))


def policy_rates():
    """BIS policy rates -> {area: {YYYY-MM: rate at month end}} (monthly where given, else the last daily value of the month)"""
    z = zipfile.ZipFile(io.BytesIO(fetch(CBPOL)))
    text = z.read(z.namelist()[0]).decode("utf-8", "replace").lstrip("\ufeff")
    rd = csv.reader(io.StringIO(text))
    hdr = [h.split(":", 1)[0].strip() for h in next(rd)]
    i_f, i_a, i_t, i_v = hdr.index("FREQ"), hdr.index("REF_AREA"), hdr.index("TIME_PERIOD"), hdr.index("OBS_VALUE")
    mon, day = {}, {}
    for row in rd:
        if len(row) <= i_v:
            continue
        f = row[i_f].split(":", 1)[0].strip()
        a = row[i_a].split(":", 1)[0].strip()
        try:
            v = float(row[i_v])
        except ValueError:
            continue
        if not math.isfinite(v):
            continue
        p = row[i_t].strip()
        if f == "M" and len(p) == 7:
            mon.setdefault(a, {})[p] = v
        elif f == "D" and len(p) == 10:
            m = p[:7]
            cur = day.setdefault(a, {}).get(m)
            if cur is None or p >= cur[0]:
                day[a][m] = (p, v)
    out = {}
    for a in set(mon) | set(day):
        d = {m: pv[1] for m, pv in day.get(a, {}).items()}
        d.update({m: v for m, v in mon.get(a, {}).items() if m not in d})
        out[a] = d
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    years = event.get("years")
    if years == "all":
        years = list(range(FIRST_YEAR, now.year + 1))
    elif not years:
        years = [now.year] + ([now.year - 1] if now.month <= 4 else [])
    bank = get_json(client, BANK) or {"speeches": {}}
    sp = bank["speeches"]
    done = []
    for y in years:
        if time.time() - t0 > 700:
            log("time up before %s" % y)
            break
        try:
            rows = year_rows(int(y))
        except Exception as e:  # noqa: BLE001
            log("year %s: %s" % (y, str(e)[:120]))
            continue
        for s in B.score_rows(rows):
            if s.get("u"):
                sp[s["u"]] = s
        done.append(int(y))
        log("year %s: %d speeches" % (y, len(rows)))
    if done:
        bank["at"] = now.isoformat(timespec="seconds")
        client.put_object(Bucket=BUCKET, Key=BANK, Body=gzip.compress(json.dumps(bank, separators=(",", ":")).encode(), 6), ContentType="application/json")
    speeches = list(sp.values())
    if len(speeches) < 1000:
        raise RuntimeError("only %d speeches banked; run with years=all first" % len(speeches))
    rates = policy_rates()
    stamp = hashlib.sha256(json.dumps([len(speeches), max(s.get("d") or "" for s in speeches), sorted((a, max(r)) for a, r in rates.items() if r)]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and old.get("version") == VERSION and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True, "years": done}
    doc = B.build(speeches, rates, now.date())
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "credit": CREDIT,
                "note": "Each speech is scored by counting phrases about higher rates or inflation pressure (hawkish) and about lower rates, support or weakness (dovish): (hawkish - dovish) / (hawkish + dovish), from -1 to +1. Speeches with fewer than 5 such phrases are not scored. A bank's month is the average of its speeches; the BIS republishes a selection of speeches, often weeks later."})
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "test": doc["test"], "counts": doc["counts"]}
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "years": done, "speeches": len(speeches),
             "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
