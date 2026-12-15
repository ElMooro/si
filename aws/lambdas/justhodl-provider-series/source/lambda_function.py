"""
justhodl-provider-series v1.3.0 -- series one by one for providers whose data the platform keeps only as files.

Why (Khalid, 2026-12-12: "All the data from every provider should be categorized under its own provider ... where I can
easily find it, view it and open it on chart" and "Continue and don't stop until you have finished every single
detail"): the data library (library.html) lists 91 providers whose data exist only as stored files, so none of their
series could be searched or charted.  Each provider gets an adapter (adapters.py) that reads its stored files and
returns named series; this engine writes them in one shared layout (ps_core.py):

  data/library/x/<provider>/s/<k>.json.gz   shards {id: {n, u, f, o [[date, value]]}}
  data/library/x/<provider>/list.json.gz    rows [id, name, 's', unit, freq, first, last, n, category id, category name]
  data/library/x/index.json                 every provider: series, shards, categories, status, built_at, note
  data/library/x/search.json.gz             rows [id, name, unit, freq, first, last, n, category id, provider]

justhodl-symdir (provider_series.py, same ps_core) serves /series?id=lib:<provider>/<id> and the provider's search, and
justhodl-data-library lists every row under its provider.  Series another resolver already serves are listed by their
own id (adapter "ext" rows) and not copied.

Memory (1.3.0, after the Dec 14 run and its retries filled 3008 MB and timed out): the Swiss National Bank adapter hands
its series on one cube at a time instead of building the whole portal as objects, and a provider whose adapter returns
a list has it let go of series by series as each becomes text.

A provider is rebuilt only when its adapter's signature changes.  Schedule: EventBridge Scheduler
justhodl-provider-series-daily cron(45 23 * * ? *) UTC.
"""
from __future__ import annotations

import gzip
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import boto3
from botocore.config import Config

import adapters as A
import chain_guard  # bounded self-continuation (aws/shared)
import ps_core as P

ENGINE = "justhodl-provider-series"
VERSION = "1.3.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
STATE = "data/warm/provider-series/_state.json"
BUDGET_S = int(os.environ.get("PROVIDER_SERIES_BUDGET_S", "800") or 800)

s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48, retries={"max_attempts": 4}))
_t0 = [time.time()]


def _now():
    return datetime.now(timezone.utc)


def left():
    return BUDGET_S - (time.time() - _t0[0])


def _decode(raw):
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


class Ctx:
    def get_bytes(self, key):
        try:
            return s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        except Exception:  # noqa: BLE001
            return None

    def get_json(self, key, default=None):
        raw = self.get_bytes(key)
        if raw is None:
            return default
        try:
            return _decode(raw)
        except Exception:  # noqa: BLE001
            return default

    def get_many(self, keys):
        keys = [k for k in keys if k]
        with ThreadPoolExecutor(32) as ex:
            return dict(zip(keys, ex.map(self.get_json, keys)))

    def head(self, key):
        try:
            h = s3.head_object(Bucket=BUCKET, Key=key)
            return "%s:%s" % (h.get("ETag", "").strip('"'), h.get("ContentLength"))
        except Exception:  # noqa: BLE001
            return None

    def list_keys(self, prefix, limit=200000):
        out, tok = [], None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
            if tok:
                kw["ContinuationToken"] = tok
            r = s3.list_objects_v2(**kw)
            out += [(o["Key"], o["Size"], o["ETag"].strip('"')) for o in r.get("Contents") or []]
            if not r.get("IsTruncated") or len(out) >= limit:
                return out
            tok = r["NextContinuationToken"]


def jput(key, obj, gz=False, public_cache=300):
    body = json.dumps(obj, separators=(",", ":"), ensure_ascii=False, default=str).encode("utf-8")
    kw = {"ContentType": "application/json", "CacheControl": "max-age=%d" % public_cache}
    if gz:
        body = gzip.compress(body, 6)
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, **kw)


def _drain(lst):
    while lst:
        yield lst.pop()


def write_provider(slug, built):
    """Write shards + list for one provider; returns (rows, shards, categories).  Series may come from a generator: each is
    turned into its JSON text at once, so a provider with millions of points (the Fed's Z.1) never holds them as objects."""
    seen, frags, rows, total = set(), [], [], 0
    series = built.pop("series", None) or []
    if isinstance(series, list):
        # a list is let go of series by series as each becomes text, so objects and text are never both held whole
        series.reverse()
        series = _drain(series)
    for s in series:
        o = s.get("obs")
        if not o or s["id"] in seen:
            continue
        seen.add(s["id"])
        sid = P.make_id(slug, s["id"])
        frags.append((sid, json.dumps(sid, ensure_ascii=False) + ":" + json.dumps({"n": s.get("name"), "u": s.get("unit"), "f": s.get("freq"), "o": o},
                                                                               separators=(",", ":"), ensure_ascii=False, default=str)))
        total += len(o)
        rows.append([sid, s.get("name") or s["id"], "s", s.get("unit"), s.get("freq"), o[0][0], o[-1][0], len(o), s.get("cat") or "all", s.get("cat_name") or "All series"])
    for e in built.get("ext") or []:
        if e.get("id") and e["id"] not in seen:
            seen.add(e["id"])
            rows.append([e["id"], e.get("name") or e["id"], "s", e.get("unit"), e.get("freq"), e.get("first"), e.get("last"), e.get("n"),
                         e.get("cat") or "all", e.get("cat_name") or "All series"])
    n = P.shards_for(total) if frags else 0
    if frags:
        parts = [[] for _ in range(n)]
        for sid, text in frags:
            parts[P.shard_of(sid, n)].append(text)
        del frags

        def put(i):
            body = gzip.compress(("{" + ",".join(parts[i]) + "}").encode("utf-8"), 6)
            s3.put_object(Bucket=BUCKET, Key=P.ROOT + "%s/s/%d.json.gz" % (slug, i), Body=body, ContentType="application/json",
                          ContentEncoding="gzip", CacheControl="max-age=3600")
        with ThreadPoolExecutor(16) as ex:
            list(ex.map(put, range(n)))
    jput(P.ROOT + "%s/list.json.gz" % slug, {"provider": slug, "rows": rows}, gz=True)
    cats = {}
    for r in rows:
        c = cats.setdefault(r[8], [r[9], 0])
        c[1] += 1
    return rows, n, [{"id": k, "name": v[0], "n": v[1]} for k, v in cats.items()]


def lambda_handler(event=None, context=None):
    event = event or {}
    _t0[0] = time.time()
    chain_guard.begin(event, context)
    only = set(event.get("providers") or [])
    force = bool(event.get("force"))
    ctx = Ctx()
    state = ctx.get_json(STATE) or {"providers": {}}
    lease = float(state.get("lease_until") or 0)
    if lease > time.time() and not event.get("ignore_lease"):
        return {"engine": ENGINE, "version": VERSION, "skipped": "another run holds the lease until %s" % datetime.fromtimestamp(lease, timezone.utc).isoformat()}
    state["lease_until"] = time.time() + 960
    jput(STATE, state)
    ps = state.setdefault("providers", {})
    built, failed, skipped = [], {}, []
    for slug in sorted(A.ADAPTERS):
        if only and slug not in only:
            continue
        ad = A.ADAPTERS[slug]
        cur = ps.setdefault(slug, {})
        if left() < ad.get("need", 90):
            skipped.append(slug)
            continue
        try:
            sig = ad["sig"](ctx)
        except Exception as e:  # noqa: BLE001
            sig = None
            cur.update(status="error", reason="signature: %s" % str(e)[:200])
        if sig and sig == cur.get("sig") and cur.get("status") == "built" and not force:
            continue
        t1 = time.time()
        try:
            res = ad["build"](ctx)
            rows, n, cats = write_provider(slug, res)
            if not rows:
                cur.update(status="empty", reason="the stored files hold no series this reader could open", checked_at=_now().isoformat(), sig=sig)
                continue
            cur.update(status="built", sig=sig, built_at=_now().isoformat(), series=len(rows), stored=sum(1 for r in rows if r[0].startswith(P.PREFIX)),
                       shards=n, categories=cats, name=ad.get("name"), note=(res.get("note") or "")[:300], seconds=round(time.time() - t1, 1), reason=None)
            built.append(slug)
        except Exception as e:  # noqa: BLE001
            cur.update(status="error", reason=str(e)[:300], checked_at=_now().isoformat())
            failed[slug] = str(e)[:300]
        jput(STATE, state)
    table = {}
    for slug, cur in ps.items():
        if slug not in A.ADAPTERS:
            continue
        table[slug] = {k: cur.get(k) for k in ("name", "status", "reason", "series", "stored", "shards", "categories", "built_at", "note")}
    jput(P.ROOT + "index.json", {"engine": ENGINE, "version": VERSION, "updated_at": _now().isoformat(), "providers": table,
                                 "series": sum(v.get("series") or 0 for v in table.values() if v.get("status") == "built"),
                                 "rule": "series one by one for providers kept only as files; ids lib:<provider>/<id>, or the id another resolver already serves"})
    if built or event.get("search"):
        idx = []
        for slug, v in table.items():
            if v.get("status") != "built":
                continue
            for r in (ctx.get_json(P.ROOT + "%s/list.json.gz" % slug) or {}).get("rows") or []:
                idx.append([r[0], r[1], r[3], r[4], r[5], r[6], r[7], r[8], slug])
        jput(P.ROOT + "search.json.gz", {"updated_at": _now().isoformat(), "rows": idx}, gz=True)
    state["updated_at"] = _now().isoformat()
    state["lease_until"] = 0
    jput(STATE, state)
    chained = None
    if skipped and not event.get("no_chain"):
        # providers left for lack of time: carry on in a fresh run (force is not passed on, so each provider is built once)
        try:
            chained = chain_guard.chain_invoke({"continued": True, **({"providers": sorted(only)} if only else {})}, context=context)
        except Exception as e:  # noqa: BLE001
            chained = {"error": str(e)[:120]}
    return {"chained": chained, "engine": ENGINE, "version": VERSION, "built": built, "failed": failed, "pending": skipped,
            "providers_built": sum(1 for v in table.values() if v.get("status") == "built"),
            "series": sum(v.get("series") or 0 for v in table.values() if v.get("status") == "built"), "left_s": round(left())}
