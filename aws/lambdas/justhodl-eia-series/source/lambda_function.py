"""
justhodl-eia-series v1.2.0 -- every banked EIA v2 series, named and chartable one by one.

Why (Khalid, 2026-12-12: "All the data from every provider should be categorized under its own provider ... where I can
easily find it, view it and open it on chart" and "Continue and don't stop until you have finished every single
detail"): justhodl-eia-bank banks EIA's whole v2 catalog (232 routes, ~220M rows) as raw 5,000-row pages, which no page
or chart could open series by series.  This engine reads those pages and writes every series:

  data/library/eia/s/<route>/<k>.json.gz   shards of series {id: {n name, u unit, f freq, o [[date, value]...], p first projected date}}
  data/library/eia/list/<route>.json.gz    one row per series [id, name, 's', unit, freq, first, last, n] for the data library
  data/library/eia/codes/<xx>.json.gz      EIA series code -> route (eia:RWTC -> petroleum/pri/spt) for the resolver
  data/library/eia/leaves.json             every route: name, category, series, shards, passes, status, built_at
  data/library/eia/search.json.gz          ids + names of every series outside plant / generator / mine level (search)

The symbol directory's eia resolver (justhodl-symdir eia_series.py, same eia_core rules) serves /series?id=eia:... from
these shards, so chart.html?s=eia:RWTC and library.html both open any of them.

Rules
  * a route is built only when its download is complete (rows sorted by period, so a half-downloaded route would show
    every series cut short); hourly grid routes are left as files (the daily grid routes carry the same series).
  * a route is rebuilt only when its banked pages changed (page count + newest page ETag).
  * big routes are built in passes (shard index mod passes) so memory stays bounded; passes resume across runs.
  * memory stays bounded (1.2.0, after the Dec 12-14 runs died at 3008 MB on /aeo/2015 and /seds): a route's pages are
    read through a window of PAGES_AHEAD pages instead of all at once (the old executor map fetched and decoded every page
    of a route before the first was handled, ~2 KB a row), dates are shared strings, and the search index / codes map read
    one list at a time.
  * one run at a time: a run holds a lease in the state file and a second run (schedule retry, hand run) stops at once.
  * the codes map is rewritten once at the end of a run from every built route's list (route order decides the owner
    of a code two routes carry), so overlapping or cut-short runs can never leave a code pointing nowhere.
Schedule: EventBridge Scheduler justhodl-eia-series-daily cron(15 23 * * ? *) UTC, after the eia-bank run (21:31).
"""
from __future__ import annotations

import gzip
import json
import math
import os
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import boto3

import chain_guard  # bounded self-continuation (aws/shared)
from botocore.config import Config

import eia_core as C

ENGINE = "justhodl-eia-series"
VERSION = "1.2.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BANK = "data/warm/eia-bank/"
OUT = "data/library/eia/"
STATE = "data/warm/eia-series/_state.json"
BUDGET_S = int(os.environ.get("EIA_SERIES_BUDGET_S", "820") or 820)
VALUES_PER_PASS = int(os.environ.get("EIA_SERIES_VALUES_PER_PASS", "3500000") or 3500000)
POINTS_PER_SHARD = 250000
PAGES_AHEAD = int(os.environ.get("EIA_SERIES_PAGES_AHEAD", "24") or 24)   # pages fetched ahead of the one being handled
GRANULAR = ("electricity/facility-fuel", "electricity/operating-generator-capacity", "coal/mine-production", "coal/shipments/by-mine-by-plant",
            "coal/shipments/receipts", "coal/shipments/mine-aggregates", "coal/shipments/plant-aggregates", "nuclear-outages/generator-nuclear-outages",
            "densified-biomass/wood-pellet-plants")

s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48, retries={"max_attempts": 4}))
_t0 = [time.time()]


def _now():
    return datetime.now(timezone.utc)


ROUTE_RESERVE_S = 300   # seconds of budget kept for the search index and the hand-off to the next run


def left():
    return BUDGET_S - (time.time() - _t0[0])


def jget(key, default=None):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return default
    try:
        raw = gzip.decompress(raw)
    except OSError:
        pass
    return json.loads(raw)


def jput(key, obj, gz=False, cache="no-cache"):
    body = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    kw = {"ContentType": "application/json", "CacheControl": cache}
    if gz:
        body = gzip.compress(body, 6)
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, **kw)
    return len(body)


def page_keys(route, freq):
    pre = BANK + C.safe(route.strip("/")) + "/" + C.safe(freq) + "/pages/"
    keys, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": pre}
        if tok:
            kw["ContinuationToken"] = tok
        r = s3.list_objects_v2(**kw)
        keys += [(o["Key"], o["ETag"]) for o in r.get("Contents") or [] if o["Key"].endswith(".json.gz")]
        if not r.get("IsTruncated"):
            break
        tok = r["NextContinuationToken"]
    keys.sort()
    return keys


def bounded_map(fn, items, workers=12, ahead=None):
    """fn over items in order, at most `ahead` results held at a time (ThreadPoolExecutor.map submits every item at once and
    keeps every finished result until it is consumed, which held a whole route's decoded pages in memory)."""
    ahead = max(1, int(ahead or PAGES_AHEAD))
    it = iter(items)
    with ThreadPoolExecutor(workers) as ex:
        futs = deque()
        for x in it:
            futs.append(ex.submit(fn, x))
            if len(futs) >= ahead:
                break
        while futs:
            res = futs.popleft().result()
            for x in it:
                futs.append(ex.submit(fn, x))
                break
            yield res


def rows_of(key):
    d = jget(key) or {}
    return ((d.get("response") or d).get("data") or []) if isinstance(d, dict) else []


def plan(route, meta, st_bank):
    f = meta.get("default_frequency")
    fields = meta.get("data_fields") or ["value"]
    total = int(st_bank.get("total") or st_bank.get("offset") or 0)
    values = max(1, total * max(1, len(fields)))
    n = min(4096, max(1, math.ceil(values / POINTS_PER_SHARD)))
    k = max(1, math.ceil(values / VALUES_PER_PASS))
    n = int(math.ceil(n / k) * k)                          # shards split evenly across passes (shard % passes == pass)
    return f, fields, n, k


def build_pass(route, freq, fields, keys, n, k, p, codes, multi_hint):
    """Read every page of the route; keep the series whose shard falls in pass p; return {shard: {id: rec}}, rows, info."""
    first_rows = rows_of(keys[0][0]) if keys else []
    cols = sorted({c for r in first_rows[:500] for c in r})
    nf = C.numeric_fields(fields, first_rows[:500]) or [f for f in fields if f == "value"]
    kcols = C.key_cols(cols, fields)
    multi = len(nf) > 1
    acc = {}
    cache = {}
    dates = {}
    fl = C.FREQ.get(freq, freq[:1].upper())

    def handle(rows):
        for row in rows:
            per = row.get("period")
            d = dates.get(per)
            if d is None:
                d = dates[per] = C.iso(per, freq) or ""
            if not d:
                continue
            kt = tuple(row.get(c) for c in kcols)
            ent = cache.get((kt, row.get("series")))
            if ent is None:
                ent = []
                for fld in nf:
                    sid, name, is_code = C.series_identity(route, row, kcols, fld, multi)
                    if is_code:
                        owner = codes.get(sid.split(":", 1)[1].upper())
                        if owner and owner != route:
                            ent.append(None)
                            continue
                    base = sid.rsplit(":", 1)[0] if (multi and not is_code) else sid
                    sh = C.shard_of(base, n)
                    if sh % k != p:
                        ent.append(None)
                        continue
                    ent.append((sid, name, sh, is_code, fld))
                cache[(kt, row.get("series"))] = ent
            for e in ent:
                if not e:
                    continue
                v = C.num(row.get(e[4]))
                if v is None:
                    continue
                rec = acc.get(e[0])
                if rec is None:
                    rec = acc[e[0]] = {"n": e[1], "u": C.unit_for(row, e[4]), "f": fl, "o": {}, "sh": e[2], "c": e[3]}
                rec["o"][d] = v
                if row.get("history") == "PROJECTION" and (rec.get("p") is None or d < rec["p"]):
                    rec["p"] = d

    for rows in bounded_map(lambda kk: rows_of(kk[0]), keys):
        handle(rows)
        del rows
    return acc, multi, kcols, nf


def write_pass(route, acc, n, k, p):
    shards = {}
    for sid, rec in acc.items():
        shards.setdefault(rec["sh"], {})[sid] = rec
    base = OUT + "s/" + C.safe(route.strip("/")) + "/"
    listing = []
    codes = []

    def put(item):
        sh, recs = item
        out = {}
        for sid, rec in recs.items():
            o = sorted(rec["o"].items())
            out[sid] = {"n": rec["n"], "u": rec["u"], "f": rec["f"], "o": [[a, b] for a, b in o]}
            if rec.get("p"):
                out[sid]["p"] = rec["p"]
        jput(base + "%d.json.gz" % sh, out, gz=True)
        return sh

    with ThreadPoolExecutor(8) as ex:          # 8 shards turned into JSON at a time, not every shard of the pass
        list(ex.map(put, shards.items()))
    # every shard of this pass that got no series is written empty, so an old series never lingers after a rebuild
    empty = [i for i in range(p, n, k) if i not in shards]
    with ThreadPoolExecutor(24) as ex:
        list(ex.map(lambda i: jput(base + "%d.json.gz" % i, {}, gz=True), empty))
    for sid, rec in acc.items():
        o = sorted(rec["o"])
        listing.append([sid, rec["n"], "s", rec["u"], rec["f"], o[0] if o else None, o[-1] if o else None, len(o)])
        if rec["c"]:
            codes.append(sid.split(":", 1)[1].upper())
    return listing, codes


def lambda_handler(event=None, context=None):
    event = event or {}
    _t0[0] = time.time()
    chain_guard.begin(event, context)
    only = set(event.get("routes") or [])
    force = bool(event.get("force"))
    leaves = jget(BANK + "_catalog/leaves.json.gz") or {}
    cat = jget(BANK + "catalog.json") or {}
    lstate = cat.get("leaf_state") or {}
    state = jget(STATE) or {"routes": {}}
    lease = float(state.get("lease_until") or 0)
    if lease > time.time() and not event.get("ignore_lease"):
        return {"engine": ENGINE, "version": VERSION, "skipped": "another run holds the lease until %s" % datetime.fromtimestamp(lease, timezone.utc).isoformat()}
    state["lease_until"] = time.time() + 960
    jput(STATE, state)
    rs = state.setdefault("routes", {})
    codes_cache = {}

    def codes_for(bucket):
        if bucket not in codes_cache:
            codes_cache[bucket] = jget(OUT + "codes/%s.json.gz" % bucket) or {}
        return codes_cache[bucket]

    class Codes:
        def get(self, code):
            return codes_for(C.code_bucket(code)).get(code)

    codes = Codes()
    built, skipped = [], []
    # small routes first so most of the catalog lands in the first run; code routes before their duplicates
    order = sorted(leaves, key=lambda r: (int((lstate.get(r) or {}).get("total") or 0) * max(1, len(leaves[r].get("data_fields") or [1])), r))
    for route in order:
        if only and route not in only:
            continue
        meta = leaves[route]
        stb = lstate.get(route) or {}
        cur = rs.setdefault(route, {})
        f = meta.get("default_frequency")
        if not f:
            cur.update(status="no frequency")
            continue
        if f in C.SKIP_FREQ:
            cur.update(status="files only", reason="hourly grid; the daily grid route lists the same series")
            continue
        if not stb.get("complete"):
            cur.update(status="downloading", reason="EIA download %s of %s rows" % (stb.get("offset"), stb.get("total")))
            continue
        if left() < ROUTE_RESERVE_S:      # leave the search index room to finish inside the run (Dec 12: a run died there)
            skipped.append(route)
            continue
        keys = page_keys(route, f)
        if not keys:
            cur.update(status="no pages")
            continue
        sig = "%d:%s" % (len(keys), keys[-1][1])
        f, fields, n, k = plan(route, meta, stb)
        if cur.get("sig") == sig and cur.get("status") == "built" and not force:
            continue
        if cur.get("work_sig") != sig or cur.get("n") != n or cur.get("k") != k:
            cur.update(work_sig=sig, n=n, k=k, passes_done=[], work_started=_now().isoformat(), work_list=0)
            try:
                s3.delete_object(Bucket=BUCKET, Key=OUT + "_work/" + C.safe(route) + ".json.gz")
            except Exception:  # noqa: BLE001
                pass
        done = set(cur.get("passes_done") or [])
        part = jget(OUT + "_work/" + C.safe(route) + ".json.gz", {"rows": [], "codes": []}) if done else {"rows": [], "codes": []}
        for p in range(k):
            if p in done:
                continue
            if left() < ROUTE_RESERVE_S + 20:
                break
            t1 = time.time()
            acc, multi, kcols, nf = build_pass(route, f, fields, keys, n, k, p, codes, None)
            listing, newcodes = write_pass(route, acc, n, k, p)
            part["rows"] += listing
            part["codes"] += newcodes
            done.add(p)
            cur.update(passes_done=sorted(done), multi=multi, keycols=kcols, fields=nf, last_pass_s=round(time.time() - t1, 1))
            if k > 1:
                jput(OUT + "_work/" + C.safe(route) + ".json.gz", part, gz=True)
            jput(STATE, state)
        if len(done) < k:
            cur.update(status="building", reason="pass %d of %d" % (len(done), k))
            skipped.append(route)
            jput(STATE, state)
            continue
        rows = part["rows"]
        rows.sort(key=lambda r: (r[1] or "", r[0]))
        jput(OUT + "list/" + C.safe(route.strip("/")) + ".json.gz", {"route": route, "rows": rows}, gz=True)
        byb = {}
        for code in part["codes"]:
            byb.setdefault(C.code_bucket(code), []).append(code)
        for b, cs in byb.items():
            m = codes_for(b)
            for code in cs:
                m.setdefault(code, route)
        cid, cname = C.category(route)
        cur.update(status="built", sig=sig, built_at=_now().isoformat(), series=len(rows), name=meta.get("name"), freq=f, category=cid, category_name=cname,
                   granular=route.strip("/") in GRANULAR, reason=None)
        built.append(route)
        jput(STATE, state)
    # public route table + search index
    table = {}
    for route, cur in rs.items():
        m = leaves.get(route) or {}
        cid, cname = C.category(route)
        table[route] = {"name": m.get("name"), "description": m.get("description"), "freq": m.get("default_frequency"), "category": cid, "category_name": cname,
                        "rank": C.cat_rank(cid), "status": cur.get("status"), "reason": cur.get("reason"), "series": cur.get("series") if cur.get("status") == "built" else None,
                        "shards": cur.get("n") if cur.get("status") == "built" else None, "passes": cur.get("k"), "multi": bool(cur.get("multi")),
                        "built_at": cur.get("built_at"), "granular": route.strip("/") in GRANULAR}
    jput(OUT + "leaves.json", {"engine": ENGINE, "version": VERSION, "updated_at": _now().isoformat(), "routes": table,
                              "series": sum(v["series"] or 0 for v in table.values()), "routes_built": sum(1 for v in table.values() if v["status"] == "built"),
                              "routes_total": len(leaves), "rule": "every series of every fully downloaded EIA v2 route; hourly grid routes stay files (daily routes list the same series)"})
    search_due = bool(built or event.get("search") or event.get("codes") or state.get("search_due"))
    if search_due and skipped and left() < 240:
        state["search_due"] = True      # short of time: the next run writes the search index
        search_due = False
    if search_due:
        idx, cmap = [], {}
        done_routes = [r for r in order if table.get(r, {}).get("status") == "built"]
        # one list at a time, in route order (route order decides which route owns a code two routes carry)
        for route, lst in zip(done_routes, bounded_map(lambda r: jget(OUT + "list/" + C.safe(r.strip("/")) + ".json.gz") or {}, done_routes, ahead=16)):
            v = table[route]
            for r in lst.get("rows") or []:
                if not C.route_of(r[0]):
                    cmap.setdefault(C.code_bucket(r[0].split(":", 1)[1]), {}).setdefault(r[0].split(":", 1)[1].upper(), route)
                if not v["granular"]:
                    idx.append([r[0], r[1], r[3], r[4], r[5], r[6], r[7], v["category"]])
        with ThreadPoolExecutor(24) as ex:
            list(ex.map(lambda b: jput(OUT + "codes/%s.json.gz" % b, cmap[b], gz=True), sorted(cmap)))
        jput(OUT + "search.json.gz", {"updated_at": _now().isoformat(), "rows": idx}, gz=True)
        state["search_due"] = False
    state["updated_at"] = _now().isoformat()
    state["lease_until"] = 0
    jput(STATE, state)
    chained = None
    if skipped and not event.get("no_chain") and not only:
        # big routes left: keep going in a fresh run (lease already released); chain_guard parks past its hop cap
        try:
            chained = chain_guard.chain_invoke({"continued": True}, context=context)
        except Exception as e:  # noqa: BLE001
            chained = {"error": str(e)[:120]}
    return {"chained": chained, "engine": ENGINE, "version": VERSION, "built": built, "pending": skipped, "routes_built": sum(1 for v in table.values() if v["status"] == "built"),
            "series": sum(v["series"] or 0 for v in table.values()), "left_s": round(left())}
