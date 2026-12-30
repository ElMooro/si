"""justhodl-lobbying - federal lobbying spend by S&P 500 company, every quarter since 2008: what each company reports spending (its
own report, which includes the outside firms it pays, or the firms' reported income from it when it files no report), the firms it
hired and the issues it lobbied on (Bloomberg Government's lobbying data, for JustHodl).

Khalid, 2026-12-30 05:35 UTC: "Yes keep working non stop and dont stop until my system have all bloomberg features and as much
bloomberg data as possible". Free, official, public source:
  the Lobbying Disclosure Act filings from lda.gov (U.S. Senate Office of Public Records; the Office cannot vouch for the data),
  already kept one file per quarter by justhodl-lobbying-intel in data/lobbying-bank/<year>-Q<n>.json.gz (its daily run keeps the
  last six quarters current; older quarters are loaded by the Lobbying backfill workflow). This engine asks lda.gov for nothing.
  Today's S&P 500 members (symbol, name, sector) from screener/data.json.
Writes data/lobbying.json. Keeps nothing else.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import json
import os
import re
import time

import lb_build as B

ENGINE = "justhodl-lobbying"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/lobbying.json"
BANK = "data/lobbying-bank/"
SOURCE = [{"name": "Lobbying Disclosure Act filings from lda.gov, the U.S. Senate Office of Public Records (the Office cannot vouch for the data)", "url": "https://lda.gov/api/"}]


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


def members(client):
    d = get_json(client, "screener/data.json") or {}
    rows = d.get("stocks") or d.get("rows") or d.get("data") or []
    out = {}
    for r in rows:
        t = r.get("symbol") or r.get("ticker")
        if t and r.get("name"):
            out[t] = {"n": r["name"], "sector": r.get("sector") or ""}
    return out


def quarters(client):
    keys = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=BANK):
        for o in page.get("Contents") or []:
            m = re.search(r"/(\d{4})-Q([1-4])\.json\.gz$", o["Key"])
            if m:
                keys.append((int(m.group(1)), int(m.group(2)), o["Key"]))
    return sorted(keys)


def run(event=None, context=None, log=print):
    t0 = time.time()
    now = datetime.now(timezone.utc)
    client = s3()
    mem = members(client)
    if len(mem) < 400:
        raise RuntimeError("S&P 500 members not read (%d)" % len(mem))
    vs = {t: B.variants(t, m["n"]) for t, m in mem.items()}
    first = {}
    for t, v in vs.items():
        for x in v:
            first.setdefault(x.split()[0] if x else "", []).append(t)
    per, done, partial, complete = {}, {}, [], set()
    for y, q, key in quarters(client):
        d = get_json(client, key) or {}
        recs = d.get("records") or []
        if d.get("complete"):
            done[y] = done.get(y, 0) + 1
            complete.add((y, "Q%d" % q))
        else:
            partial.append("%d-Q%d" % (y, q))
        for r in recs:
            cn = r.get("cn") or ""
            raw = " ".join(B.words(cn))
            parts = B.BEHALF.split(raw)
            heads = {B.clean(p).split()[0] for p in ([parts[-1]] if len(parts) > 1 else []) + [raw] if B.clean(p)}
            heads |= {h.replace(" ", "") for h in heads}
            cands = {t for h in heads for t in first.get(h, [])}
            for t in sorted(cands):
                if B.matches(cn, vs[t]):
                    per.setdefault(t, []).append(B.from_bank(r))
                    break
        log("%d-Q%d: %d records, complete %s" % (y, q, len(recs), bool(d.get("complete"))))
    window, before = B.windows(complete)
    rows = []
    for t, fl in per.items():
        sp = B.spend(fl)
        if sp:
            rows.append(B.company(t, mem[t]["n"], mem[t]["sector"], sp, window, before))
    rows.sort(key=lambda r: -(r["spend"] or 0))
    years_q = {y: done.get(y, 0) for y in sorted(set(done) | {int(p[:4]) for p in partial})}
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "source": SOURCE,
           "members": len(mem), "window": ["%d-%s" % pk for pk in window], "window_before": ["%d-%s" % pk for pk in before] if before else None,
           "totals": B.totals(rows, years_q), "totals_cols": ["year", "usd", "companies_spending", "quarters_read"],
           "top": rows[:60],
           "risers": sorted([r for r in rows if r["chg_pct"] is not None and (r["prev"] or 0) >= 250000], key=lambda r: -r["chg_pct"])[:15],
           "fallers": sorted([r for r in rows if r["chg_pct"] is not None and (r["prev"] or 0) >= 250000], key=lambda r: r["chg_pct"])[:15],
           "companies": rows, "coverage": {"with_spend": len(rows), "quarters_by_year": [[y, years_q[y]] for y in sorted(years_q)], "being_read": partial},
           "method": ["A company's spend each quarter is its own Lobbying Disclosure Act report when it files one (that figure must include what it pays outside firms), otherwise the income the outside firms report from it; the newest report per firm and quarter counts (an amendment replaces what it amends).",
                      "Filings are matched to today's S&P 500 members by the company's own name as the filer wrote it, including units that carry it and firms filing on its behalf, never trade groups or subsidiaries filed under another name.",
                      "Quarters come from the lobbying bank that justhodl-lobbying-intel keeps from lda.gov; older quarters are being loaded, and a year counts in the totals once all four of its quarters are read. Each company's spend is over the last four quarters read in full, beside the four before them."]}
    by_sector = {}
    for r in rows:
        if r["spend"]:
            by_sector.setdefault(r["sector"] or "Other", [0, 0])
            by_sector[r["sector"] or "Other"][0] += r["spend"]
            by_sector[r["sector"] or "Other"][1] += 1
    doc["sectors"] = sorted([[k, v[0], v[1]] for k, v in by_sector.items()], key=lambda x: -x[1])
    doc["read"] = B.read_line(doc)
    size = put_json(client, DOC, doc)
    log("wrote %d bytes: %d companies with spend, years %s in %.1f s" % (size, len(rows), years_q, time.time() - t0))
    return {"engine": ENGINE, "version": VERSION, "ok": True, "companies_with_spend": len(rows), "years": years_q, "being_read": partial,
            "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}


def lambda_handler(event=None, context=None):
    out = run(event, context)
    print(json.dumps(out))
    return out
