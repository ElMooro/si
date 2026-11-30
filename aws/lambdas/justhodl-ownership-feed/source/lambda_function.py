"""justhodl-ownership-feed: who is taking, raising and cutting stakes - Schedule 13D / 13G filings beside insiders' Form 4s.

An engine, not a bank: it asks no provider. It reads
  * data/warm/stakes-harvest/months/<YYYY-MM>.json.gz   the 13D / 13G filings justhodl-stakes-harvest keeps (EDGAR)
  * data/insider-trades-full.json                       insiders' open-market buys and sells (justhodl-insider-trades)
  * FMP's profile file in the bank                      which ticker a company's SEC number is, its price and sector
and writes
  data/ownership-feed.json               the headline: counts, filings a day, the boards
  data/ownership-feed/feed.json          every stake filing and insider trade of the last 45 days, newest first
  data/ownership-feed/stocks.json        every stock with a stake filing or an insider trade: the sums
  data/ownership-feed/t/<TICKER>.json    a stock: its holders above five percent, its stake filings, its insiders

It rebuilds only when the stakes bank or the insider document has been written anew.
Events: {} | {"dry_run": true} (+ "keep": true) | {"force": true}
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import re
import time

import boto3
from botocore.config import Config

import of_build as B

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
STAKES_PREFIX = "data/warm/stakes-harvest/months/"
STAKES_MANIFEST = "data/warm/stakes-harvest/manifest.json"
INSIDERS_KEY = "data/insider-trades-full.json"
OUT = "data/ownership-feed"
HEAD_KEY = OUT + ".json"
FEED_KEY = OUT + "/feed.json"
STOCKS_KEY = OUT + "/stocks.json"
STATE_KEY = "data/warm/ownership-feed/_state/state.json.gz"
US = ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA")
MANY_TICKERS = 4               # a company number with more tickers than this is a fund trust: its filings are named by the filing, not a ticker
STOCK_COLS = ["t", "company", "sector", "stake_filings", "activist", "new_stakes", "raised", "cut", "holders", "held_pct", "buyers", "sellers", "bought", "sold", "net", "newest"]
SAFE = re.compile(r"[^A-Z0-9.\-]")

_S3 = None


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=40))
    return _S3


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_json(key, default=None):
    try:
        body = s3().get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                         # noqa: BLE001
        return default
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    try:
        return json.loads(body)
    except ValueError:
        return default


def put(key, body, cache="max-age=300"):
    extra = {"ContentEncoding": "gzip"} if key.endswith(".gz") else {}
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache, **extra)


def pack(doc):
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    basis = json.dumps({k: v for k, v in doc.items() if k != "generated_at"}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return body, hashlib.sha1(basis).hexdigest()[:14]


def reference():
    """({company's SEC number: ticker}, {ticker: name, price, sector}) from FMP's profile file: a US listing wins, a
    company number shared by many tickers (a fund trust) names none."""
    import fmp_bank
    best, count, meta = {}, Counter(), {}
    for p in fmp_bank.snapshot("profile") or []:
        sym = str(p.get("symbol") or "").upper()
        if not sym:
            continue
        is_us = str(p.get("exchange") or "").upper() in US
        price = B.fnum(p.get("price"))
        if is_us or sym not in meta:
            cap = B.fnum(p.get("marketCap"))
            meta[sym] = {"name": str(p.get("companyName") or "")[:70], "price": price if price and price > 0 else None, "cap": cap if cap and cap > 0 else None, "sector": p.get("sector") or None,
                         "fund": p.get("isEtf") in (True, "true", "True") or p.get("isFund") in (True, "true", "True")}
        try:
            cik = int(str(p.get("cik") or "").strip())
        except ValueError:
            continue
        if not is_us or not cik:
            continue
        count[cik] += 1
        score = (2 if p.get("isActivelyTrading") in (True, "true", "True") else 0, 0 if p.get("isEtf") in (True, "true", "True") or p.get("isFund") in (True, "true", "True") else 1,
                 B.fnum(p.get("volAvg") or p.get("averageVolume")) or 0.0, -len(sym))
        if cik not in best or score > best[cik][0]:
            best[cik] = (score, sym)
    return {cik: sym for cik, (_s, sym) in best.items() if count[cik] <= MANY_TICKERS}, meta


def stake_months(since):
    """The bank's rows for the months from `since` on, and what was read."""
    keys = []
    for page in s3().get_paginator("list_objects_v2").paginate(Bucket=S3_BUCKET, Prefix=STAKES_PREFIX):
        for o in page.get("Contents", []):
            m = re.search(r"(\d{4}-\d{2})\.json\.gz$", o["Key"])
            if m and m.group(1) >= since[:7]:
                keys.append(o["Key"])
    rows = []
    with ThreadPoolExecutor(6) as ex:
        for doc in ex.map(get_json, sorted(keys)):
            rows.extend((doc or {}).get("rows") or [])
    return rows, [k.rsplit("/", 1)[-1][:7] for k in sorted(keys)]


def columnar(rows, cols):
    return [[r.get(c) for c in cols] for r in rows]


def build(stake_raw, months, insider_doc, ref, generated, today):
    cik_ticker, meta = ref
    since = B.days_before(today, B.FEED_DAYS)
    every = B.stakes(stake_raw, cik_ticker, meta)
    ins = B.insiders((insider_doc or {}).get("transactions"), meta, since=since)
    recent = [r for r in every if r["filed"] >= since]
    table = B.per_ticker(recent, ins)                     # the sums of the feed's window
    whole = B.per_ticker(every, ins)                      # a stock's own page reaches as far back as the bank does
    docs = {}
    for t, d in whole.items():
        s = (table.get(t) or {}).get("summary") or d["summary"]
        docs["%s/t/%s.json" % (OUT, SAFE.sub("_", t)[:24])] = {
            "schema": B.SCHEMA, "ticker": t, "generated_at": generated, "summary": s,
            "holder_columns": ["filer", "form", "pct", "shares", "usd", "filed", "what", "filer_type"],
            "holders": [[r["filer"], r["form"], r["pct"], r["shares"], r["usd"], r["filed"], r["what"], r["filer_type"]] for r in d["holders"]],
            "stake_columns": B.STAKE_COLS, "stakes": columnar(sorted(d["stakes"], key=lambda r: (r["filed"], r["accession"]), reverse=True), B.STAKE_COLS),
            "insider_columns": B.INSIDER_COLS, "insiders": columnar(sorted(d["insiders"], key=lambda r: r["filed"], reverse=True), B.INSIDER_COLS),
            "note": "Holders are each filer's newest stake filing on file (five percent or more). Stake filings go back %d days, insiders' trades %d." % (B.STAKE_DAYS, B.FEED_DAYS)}
    summaries = sorted((d["summary"] for d in table.values()), key=lambda s: (s["newest"], s["bought"] + s["sold"]), reverse=True)
    newest_stake = max((r["filed"] for r in every), default=None)
    newest_insider = max((r["filed"] for r in ins), default=None)
    head = {"schema": B.SCHEMA, "engine": "justhodl-ownership-feed", "version": B.VERSION, "generated_at": generated,
            "as_of": {"stakes": newest_stake, "insiders": newest_insider}, "window": {"since": since, "days": B.FEED_DAYS, "stake_history_days": B.STAKE_DAYS},
            "counts": B.counts(every, ins, since), "days": B.by_day(every, ins, since), "boards": B.boards(every, ins, table, since), "stocks": len(summaries),
            "source": {"stakes": "SEC EDGAR Schedule 13D and 13G filings (justhodl-stakes-harvest), months %s" % ", ".join(months), "insiders": INSIDERS_KEY,
                       "insiders_written": (insider_doc or {}).get("generated_at"), "names": "FMP profile file (a company's SEC number to its ticker)"},
            "files": {"feed": FEED_KEY, "stocks": STOCKS_KEY, "stock": OUT + "/t/<TICKER>.json"},
            "notes": ["A 13D is filed by a holder of over five percent who may seek to influence the company; a 13G by a passive one. An amendment is held against the same filer's "
                      "filing before it: raised, cut, or below five percent.",
                      "A stake's dollars are its percent of the company's market value, where the company has a US ticker.",
                      "A stake in a fund - a manager's own funds holding its other funds - is in the whole feed and off the boards.",
                      "Insiders' trades are open-market purchases and sales reported on Form 4, as the insider engine keeps them (it sets aside what its checks refuse). A trade "
                      "reported by several related filers is counted once.",
                      "The filings say who holds and who changed; they give no reason beyond a 13D's own stated purpose."]}
    docs[FEED_KEY] = {"schema": B.SCHEMA, "generated_at": generated, "since": since, "stake_columns": B.STAKE_COLS + ["cik"],
                      "stakes": columnar(sorted(recent, key=lambda r: (r["filed"], r["accession"]), reverse=True), B.STAKE_COLS + ["cik"]),
                      "insider_columns": B.INSIDER_COLS, "insiders": columnar(sorted(ins, key=lambda r: (r["filed"], r["usd"] or 0), reverse=True), B.INSIDER_COLS)}
    docs[STOCKS_KEY] = {"schema": B.SCHEMA, "generated_at": generated, "since": since, "columns": STOCK_COLS, "rows": columnar(summaries, STOCK_COLS)}
    docs[HEAD_KEY] = head
    return docs, head


def run(event, context):
    t0 = time.time()
    dry = bool(event.get("dry_run"))
    log = []
    today = datetime.now(timezone.utc).date().isoformat()
    man = get_json(STAKES_MANIFEST) or {}
    insider_doc = get_json(INSIDERS_KEY)
    state = get_json(STATE_KEY) or {}
    finger = hashlib.sha1(json.dumps([B.VERSION, man.get("generated_at"), man.get("filings"), (insider_doc or {}).get("generated_at"), today]).encode()).hexdigest()[:16]
    if finger == state.get("fingerprint") and not dry and not event.get("force"):
        return {"ok": True, "skipped": "neither the stakes bank nor the insider document has been written anew today", "as_of": state.get("as_of")}
    stake_raw, months = stake_months(B.days_before(today, B.STAKE_DAYS))
    if not stake_raw and not insider_doc:
        return {"ok": False, "reason": "neither the stakes bank nor the insider document is in the warehouse"}
    ref = reference()
    log.append("stake filings read: %d over months %s; insider trades on file: %d (written %s); companies named by SEC number: %d" % (
        len(stake_raw), months, len((insider_doc or {}).get("transactions") or []), (insider_doc or {}).get("generated_at"), len(ref[0])))
    generated = now_iso()
    docs, head = build(stake_raw, months, insider_doc, ref, generated, today)
    head["run_seconds"] = round(time.time() - t0, 1)
    writes = {k: pack(d) for k, d in docs.items()}
    hashes = dict(state.get("hashes") or {})
    changed = [k for k, (_b, mark) in writes.items() if hashes.get(k) != mark or k == HEAD_KEY]
    summary = {"ok": True, "dry_run": dry, "as_of": head["as_of"], "counts": head["counts"], "stocks": head["stocks"], "documents": len(writes), "documents_changed": len(changed),
               "notes": log, "seconds": round(time.time() - t0, 1)}
    if dry:
        if event.get("keep"):
            summary["kept"] = docs
        return summary
    named = (FEED_KEY, STOCKS_KEY, HEAD_KEY)
    with ThreadPoolExecutor(32) as ex:
        list(ex.map(lambda k: put(k, writes[k][0], "max-age=3600"), [k for k in changed if k not in named]))
    if FEED_KEY in changed:
        put(FEED_KEY, writes[FEED_KEY][0])
    if STOCKS_KEY in changed:
        put(STOCKS_KEY, writes[STOCKS_KEY][0])
    put(HEAD_KEY, writes[HEAD_KEY][0])                                    # the headline last: it names the others
    hashes.update({k: writes[k][1] for k in changed})
    put(STATE_KEY, gzip.compress(json.dumps({"fingerprint": finger, "as_of": head["as_of"], "hashes": hashes, "updated_at": generated}, separators=(",", ":")).encode(), 6), "no-cache")
    summary["seconds"] = round(time.time() - t0, 1)
    return summary


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k != "kept"}, default=str)[:6000])
    return out
