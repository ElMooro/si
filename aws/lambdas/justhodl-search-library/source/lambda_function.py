"""justhodl-search-library 1.0.0: one search index over every data series JustHodl holds.

Khalid, 2026-12-14: "I like tradingview search bar. Mine should be like it ... see how you can improve it so that i can
search every single data in my system and pull it in a chart very easily. You should have name suggestions. Make sure you
cover all data in my system: stocks, crypto, macro, bonds, yields, unemployment everything. If you have to create a library
for all the data in my system to make it easier and more efficient do it. If you do it add it to data.html"

Reads, once a day after the data library's daily build (06:30 UTC):
  - the data library (data/library/index.json, every provider head and every page): every series, dataset and symbol,
    already listed most used first with the S&P 500 and the industry leaders on top;
  - headlines.py: the well-known names people type first (US10Y, SPX, gold, EURUSD, BTC). A Yahoo-priced headline is kept
    only when the data proxy answers with price bars for it today; a FRED or official-yields headline only when the
    library holds that series today. Nothing here makes up a value: the index only says where each series lives.

Writes (public, plain JSON; jh-search-lib.js reads them through the data proxy):
  data/search-lib/manifest.json                     the live generation, counts per category, shard split list
  data/search-lib/g/<generation>/d|t|b|top/...      the index files of one generation (see search_core)
A new generation is written only when the index changed; the manifest is written last, so a reader never mixes two
generations. Generations older than the one before are deleted.
"""
from __future__ import annotations
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import time
import urllib.parse
import urllib.request

import headlines as H
import search_core as C

ENGINE = "justhodl-search-library"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
LIB = "data/library/"
PREFIX = "data/search-lib/"
MANIFEST = PREFIX + "manifest.json"
STATE = PREFIX + "_state.json"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "JustHodl-SearchLibrary/1.0"
MIN_DOCS = 1_000_000      # fewer documents means the library is incomplete: the live index is kept
CHECK_THREADS = 3          # headline price checks: a few at a time, once a day (no bursts at the proxy)


def _s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64, retries={"max_attempts": 5}))


def get_json(s3, key):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        if "NoSuchKey" in str(e) or "404" in str(e):
            return None
        raise
    if b[:2] == b"\x1f\x8b":
        b = gzip.decompress(b)
    return json.loads(b)


def compact(obj):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def bars_answer(symbol, timeout=25):
    """True when the data proxy answers with price bars for a Yahoo symbol (reads only the start of the answer)."""
    url = PROXY + "/yf-ohlc?symbol=" + urllib.parse.quote(symbol, safe="") + "&range=1mo&interval=1d"
    for k in range(2):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                head = r.read(4096).decode("utf-8", "replace")
            if '"bars":[{' in head.replace(" ", ""):
                return True
            return False
        except Exception:  # noqa: BLE001
            time.sleep(2 * (k + 1))
    return False


def checked_headlines(log):
    rows = H.HEADLINES
    syms = [h["check"] for h in rows if h.get("check")]
    with ThreadPoolExecutor(CHECK_THREADS) as ex:
        ok = dict(zip(syms, ex.map(bars_answer, syms)))
    failed = [s for s in syms if not ok.get(s)]
    if failed:
        log("headlines without price bars today (left out): %s" % ", ".join(failed))
    return [h for h in rows if not h.get("check") or ok.get(h["check"])], failed


class PageReader:
    """read_page(slug, cat, n) for search_core.collect: a provider's pages are fetched together when its head is read."""

    def __init__(self, s3, ex):
        self.s3, self.ex, self.pending = s3, ex, {}
        self.missing = []

    def __call__(self, slug, cat, n):
        if cat is None:
            head = get_json(self.s3, LIB + "p/%s.json" % slug) or {}
            self.pending = {}
            for c in head.get("categories") or []:
                for k in range(c.get("pages") or 0):
                    key = LIB + "p/%s/%s/%d.json" % (slug, c["id"], k)
                    self.pending[(c["id"], k)] = self.ex.submit(get_json, self.s3, key)
            return head
        fut = self.pending.pop((cat, n), None)
        doc = fut.result() if fut else get_json(self.s3, LIB + "p/%s/%s/%d.json" % (slug, cat, n))
        if doc is None:
            self.missing.append("%s/%s/%d" % (slug, cat, n))
            return []
        return doc.get("rows") or []


def old_generations(s3, keep):
    gens = set()
    token = None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": PREFIX + "g/", "Delimiter": "/"}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        for p in resp.get("CommonPrefixes") or []:
            gens.add(p["Prefix"][len(PREFIX) + 2:].strip("/"))
        token = resp.get("NextContinuationToken")
        if not token:
            break
    return sorted(g for g in gens if g not in keep)


def delete_generation(s3, gen):
    token, n = None, 0
    while True:
        kw = {"Bucket": BUCKET, "Prefix": PREFIX + "g/%s/" % gen}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        keys = [{"Key": o["Key"]} for o in resp.get("Contents") or []]
        for i in range(0, len(keys), 1000):
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": keys[i:i + 1000], "Quiet": True})
            n += len(keys[i:i + 1000])
        token = resp.get("NextContinuationToken")
        if not token:
            return n


def run(event=None, now=None, log=print):
    t0 = time.time()
    now = now or datetime.now(timezone.utc)
    s3 = _s3()
    index = get_json(s3, LIB + "index.json")
    if not index or not index.get("providers"):
        raise RuntimeError("data library index is missing")
    heads, failed = checked_headlines(log)
    with ThreadPoolExecutor(32) as ex:
        reader = PageReader(s3, ex)
        docs, skipped = C.collect(index, reader, heads)
    if reader.missing:
        log("library pages missing: %d (first %s)" % (len(reader.missing), reader.missing[:5]))
    if len(docs) < MIN_DOCS:
        raise RuntimeError("only %d documents: the library looks incomplete, the live index is kept" % len(docs))
    files, stats, split = C.build(docs)
    del docs
    digest = hashlib.md5()
    for k in sorted(files):
        files[k] = compact(files[k])
        digest.update(k.encode())
        digest.update(files[k])
    digest = digest.hexdigest()
    state = get_json(s3, STATE) or {}
    stamp = now.isoformat(timespec="seconds")
    gen = state.get("gen")
    wrote = 0
    if state.get("digest") != digest or not gen:
        gen = now.strftime("%Y%m%dT%H%M%SZ")
        base = PREFIX + "g/%s/" % gen

        def put(key):
            s3.put_object(Bucket=BUCKET, Key=base + key, Body=files[key], ContentType="application/json; charset=utf-8",
                          CacheControl="public, max-age=604800, immutable")
        with ThreadPoolExecutor(64) as ex:
            list(ex.map(put, list(files)))
        wrote = len(files)
    names = {p["slug"]: p.get("name") or p["slug"] for p in index.get("providers") or []}
    manifest = {
        "engine": ENGINE, "version": VERSION, "generated_at": stamp, "gen": gen, "base": PREFIX + "g/%s/" % gen,
        "library_generated_at": index.get("generated_at"),
        "chunk": C.CHUNK, "docs": stats["docs"], "tokens": stats["tokens"], "split": split,
        "categories": [{"id": c, "name": n, "n": stats["categories"].get(c, 0)} for c, n in C.CATS],
        "providers": len(names), "headlines": len(heads),
        "headline_docs": len(heads) - len(skipped.get("headline_not_in_library") or []), "headlines_left_out": failed,
        "headlines_not_in_library": skipped.get("headline_not_in_library") or [],
        "left_out": {"tv_not_chartable": skipped.get("tv_not_chartable", 0), "tv_duplicate": skipped.get("tv_duplicate", 0)},
        "how": "Every row opens on the chart (/chart.html?s=<id>); a dataset opens its page in the data library. "
               "Results come most used first: the S&P 500, then well-known names, then each provider's most used series.",
        "sources": "data/library (every provider JustHodl holds) plus well-known market names checked daily against the data proxy",
    }
    s3.put_object(Bucket=BUCKET, Key=MANIFEST, Body=compact(manifest), ContentType="application/json; charset=utf-8",
                  CacheControl="public, max-age=600")
    keep = {gen, state.get("gen")} - {None}      # the live generation and the one before (a page open since yesterday)
    removed = 0
    for g in old_generations(s3, keep):
        removed += delete_generation(s3, g)
    s3.put_object(Bucket=BUCKET, Key=STATE, Body=compact({"engine": ENGINE, "version": VERSION, "generated_at": stamp,
                                                          "gen": gen, "digest": digest, "files": len(files)}),
                  ContentType="application/json", CacheControl="no-cache")
    summary = {"engine": ENGINE, "version": VERSION, "generated_at": stamp, "gen": gen, "docs": stats["docs"],
               "categories": stats["categories"], "files": len(files), "written": wrote, "old_files_deleted": removed,
               "headlines": len(heads), "headlines_left_out": failed, "seconds": round(time.time() - t0, 1)}
    log(json.dumps(summary)[:2000])
    return summary


def lambda_handler(event, context):
    return run(event)
