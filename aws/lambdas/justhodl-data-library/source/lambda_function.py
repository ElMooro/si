"""justhodl-data-library 1.0.0: every series, dataset and symbol JustHodl holds, filed under its own provider.

Khalid, 2026-12-12: "All the data from every provider should be categorized under its own provider, for ex: ecb engine
and page should have every single data from ecb on it where I can easily find it, view it and open it on chart, fred,
same thing etc."

Reads, once a day after the symbol directory's daily build (05:40 UTC):
  - the symbol directory's documents (data/symdir/manifest.json -> its docs file, checked against its SHA-256): every
    FRED, BLS, Bank of Japan, Census, Treasury, OFR, Bank of England and New York Fed series; every Eurostat, ECB, OECD,
    IMF, BIS, World Bank and Statistics Canada dataset; every stock, ETF and fund symbol;
  - the reviewed series lists the data proxy serves for IMF, Census, OECD, BIS, CFTC, the regional Feds, Cboe and
    DefiLlama (/explorer?provider=..&kind=series);
  - exact series counts inside Eurostat and ECB datasets (data/index/<provider>/flows.json.gz);
  - the provider catalogue (data/provider-catalog.json): every provider's stored files, size and freshness;
  - the ECB's English dataset names (ECB data portal) and Eurostat's theme tree (Eurostat table of contents), kept for
    a week in data/library/_names.json;
  - data/stock-order.json, so stocks list the S&P 500 first, then the industry leaders largest first.

Writes (public, plain JSON):
  data/library/index.json                       every provider with its counts, group and desk pages
  data/library/p/<slug>.json                    one provider: categories with counts, a first view of its rows
  data/library/p/<slug>/<category>/<n>.json     every row, 1,000 to a file, most used first
Only files whose content changed are written (hashes in data/library/_state.json).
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
import io
import json
import os
import pickle
import re
import time
import urllib.parse
import urllib.request

import lib_core as L

ENGINE = "justhodl-data-library"
VERSION = "1.2.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
PREFIX = "data/library/"
STATE = PREFIX + "_state.json"
REVIEWED_KEEP = PREFIX + "_reviewed.json.gz"     # the last full answer of each reviewed directory, used when the proxy can't answer
NAMES = PREFIX + "_names.json"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "JustHodl-DataLibrary/1.0"
NAMES_MAX_AGE_DAYS = 7
REVIEWED = [("imf", "imf", "series"), ("census", "census", "series"), ("oecd", "oecd", "series"), ("bis", "bis", "series"),
            ("regionalfed", "regionalfed", "series"), ("defillama", "defillama", "series"), ("cboe", "cboe", "series"),
            ("cftc", "cftc", None)]
REVIEWED_MAX = 60000
TREASURY_DS = {"rates_of_exchange": "Treasury reporting rates of exchange", "interest_expense": "Interest expense on the public debt",
               "avg_interest_rates": "Average interest rates on Treasury securities",
               "tga_operating_cash": "Treasury General Account (operating cash)", "debt_to_penny": "Debt to the penny",
               "debt_outstanding": "Historical debt outstanding"}
OFR_DS = {"nypd": "Primary dealer statistics (NY Fed)", "repo": "Repo markets", "mmf": "Money market funds"}


class _Safe(pickle.Unpickler):
    """The directory file holds lists, dicts, tuples and arrays only; nothing else may be loaded from it."""
    def find_class(self, module, name):
        if module == "builtins" and name in ("set", "frozenset", "list", "dict", "tuple", "bytearray"):
            return getattr(__import__("builtins"), name)
        if module == "array" and name in ("_array_reconstructor", "array"):
            import array
            return getattr(array, name)
        raise pickle.UnpicklingError("blocked %s.%s" % (module, name))


def _s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=32))


def get_bytes(s3, key):
    try:
        return s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        if "NoSuchKey" in str(e) or "404" in str(e):
            return None
        raise


def get_json(s3, key):
    b = get_bytes(s3, key)
    if b is None:
        return None
    if b[:2] == b"\x1f\x8b":
        b = gzip.decompress(b)
    return json.loads(b)


def http(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def load_docs(s3):
    man = get_json(s3, "data/symdir/manifest.json") or {}
    gen = ((man.get("index_generation") or {}).get("files") or {}).get("docs") or {}
    key = gen.get("key")
    if not key:
        raise RuntimeError("symbol directory manifest names no docs file")
    raw = get_bytes(s3, key)
    if hashlib.sha256(raw).hexdigest() != gen.get("sha256"):
        raise RuntimeError("symbol directory docs file differs from its manifest")
    blob = _Safe(io.BytesIO(gzip.decompress(raw))).load()
    return blob["docs"], {"built_at": man.get("built_at"), "docs": len(blob["docs"]), "generation": (man.get("index_generation") or {}).get("generation")}


def ecb_names_live():
    x = http("https://data-api.ecb.europa.eu/service/dataflow/all?format=sdmx-2.1", timeout=60).decode("utf-8", "replace")
    out = {}
    for m in re.finditer(r'<(?:str:)?Dataflow[^>]*\sid="([^"]+)"[^>]*>(.*?)</(?:str:)?Dataflow>', x, re.S):
        nm = re.search(r'<(?:com:)?Name[^>]*xml:lang="en"[^>]*>([^<]+)<', m.group(2)) or re.search(r'<(?:com:)?Name[^>]*>([^<]+)<', m.group(2))
        if nm:
            out[m.group(1)] = re.sub(r"\s+", " ", nm.group(1)).strip()
    return out


def eurostat_toc_live():
    return parse_eurostat_toc(http("https://ec.europa.eu/eurostat/api/dissemination/catalogue/toc/txt?lang=en", timeout=90).decode("utf-8", "replace"))


def parse_eurostat_toc(text):
    """{dataset code: theme} from Eurostat's table of contents, where a title's leading spaces give its depth."""
    lines = text.split("\n")
    if not lines:
        return {}
    hdr = [h.strip().strip('"').lower() for h in lines[0].split("\t")]
    ti = hdr.index("title") if "title" in hdr else 0
    ci = hdr.index("code") if "code" in hdr else 1
    ty = hdr.index("type") if "type" in hdr else 2
    stack, out = [], {}
    for ln in lines[1:]:
        p = ln.split("\t")
        if len(p) <= max(ti, ci, ty):
            continue
        raw = p[ti].strip('"')
        depth = len(raw) - len(raw.lstrip(" "))
        title = raw.strip()
        while stack and stack[-1][0] >= depth:
            stack.pop()
        kind = p[ty].strip().strip('"').lower()
        if kind == "folder":
            stack.append((depth, title))
            continue
        code = p[ci].strip().strip('"').upper()
        if not code or len(stack) < 2:
            continue
        root = stack[0][1].lower()
        if root.startswith("database by themes"):
            out[code] = stack[1][1]
        elif root.startswith(("tables by themes", "cross cutting")) and code not in out:
            out[code] = stack[1][1]
    return out


def names(s3, now, log):
    cached = get_json(s3, NAMES) or {}
    age = None
    try:
        age = (now - datetime.fromisoformat(cached["fetched_at"])).total_seconds() / 86400
    except Exception:  # noqa: BLE001
        pass
    if age is not None and age < NAMES_MAX_AGE_DAYS and cached.get("ecb") and cached.get("eurostat_toc"):
        return cached, False
    fresh = {"fetched_at": now.isoformat(timespec="seconds"), "ecb": cached.get("ecb") or {}, "eurostat_toc": cached.get("eurostat_toc") or {}}
    for k, fn in (("ecb", ecb_names_live), ("eurostat_toc", eurostat_toc_live)):
        try:
            got = fn()
            if len(got) > 20:
                fresh[k] = got
        except Exception as e:  # noqa: BLE001
            log("names %s: %s" % (k, str(e)[:160]))
    return fresh, True


def reviewed_rows(log, deadline):
    out, counts = {}, {}

    def one(spec):
        slug, prov, kind = spec
        rows, offset, total, complete = [], 0, None, False
        while time.time() < deadline and offset < REVIEWED_MAX:
            q = {"provider": prov, "limit": 500, "offset": offset}
            if kind:
                q["kind"] = kind
            try:
                j = json.loads(http(PROXY + "/explorer?" + urllib.parse.urlencode(q), timeout=90, tries=6))
            except Exception as e:  # noqa: BLE001
                log("reviewed %s @%d: %s" % (prov, offset, str(e)[:160]))
                break
            got = j.get("rows") or []
            total = j.get("total") if isinstance(j.get("total"), int) else total
            for r in got:
                if r.get("kind") in (None, "series") and r.get("chartable", True):
                    rr = L.reviewed_row(slug, r)
                    if rr:
                        rows.append(rr)
            offset += len(got)
            if not got or (total is not None and offset >= total):
                complete = True
                break
        return slug, rows, total, complete

    with ThreadPoolExecutor(2) as ex:      # two at a time: the symbol directory answers "too many requests" under more
        for slug, rows, total, complete in ex.map(one, REVIEWED):
            out[slug] = rows
            counts[slug] = {"rows": len(rows), "total": total, "complete": complete}
    return out, counts


def keep_reviewed(s3, reviewed, rcounts, now, log):
    """A directory that answered in full is saved; one that failed or came back short (the proxy said "too many requests")
    keeps its last full answer, so a provider's page never empties because of one bad hour."""
    kept = {}
    try:
        kept = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=REVIEWED_KEEP)["Body"].read()))
    except Exception as e:  # noqa: BLE001
        log("reviewed keep: none yet (%s)" % str(e)[:80])
    lists = kept.get("lists") or {}
    changed = False
    for slug in list(reviewed):
        rows, c = reviewed[slug], rcounts.get(slug) or {}
        full = bool(rows) and c.get("complete")
        old = lists.get(slug) or {}
        if full:
            if old.get("rows") != rows:
                lists[slug] = {"saved_at": now.isoformat(timespec="seconds"), "rows": rows}
                changed = True
        elif old.get("rows") and len(old["rows"]) > len(rows):
            reviewed[slug] = old["rows"]
            rcounts[slug] = dict(c, rows=len(old["rows"]), kept_from=old.get("saved_at"), live_rows=len(rows))
            log("reviewed %s: proxy gave %d rows, kept %d from %s" % (slug, len(rows), len(old["rows"]), old.get("saved_at")))
    if changed:
        s3.put_object(Bucket=BUCKET, Key=REVIEWED_KEEP, Body=gzip.compress(compact({"lists": lists})),
                      ContentType="application/gzip", CacheControl="no-cache")
    return reviewed, rcounts


def built_eia(s3, log):
    """EIA series written by justhodl-eia-series (data/library/eia/): rows with categories, and the category order."""
    lv = get_json(s3, "data/library/eia/leaves.json") or {}
    routes = {r: t for r, t in (lv.get("routes") or {}).items() if t.get("status") == "built"}
    if not routes:
        return None

    def one(route):
        safe = "".join(c if (c.isalnum() or c in "._=-") else "_" for c in route.strip("/"))
        j = get_json(s3, "data/library/eia/list/%s.json.gz" % safe) or {}
        return route, j.get("rows") or []
    with ThreadPoolExecutor(16) as ex:
        lists = dict(ex.map(one, sorted(routes)))
    rows = L.eia_rows(routes, lists)
    order = []
    for route in sorted(routes, key=lambda r: (routes[r].get("rank", 99), r)):
        cid = L.slugify(routes[route].get("category") or route)
        if cid not in order:
            order.append(cid)
    log("eia: %d routes, %d series" % (len(routes), len(rows)))
    return rows, order


def built_x(s3, log, docs):
    """Series of files-only providers written by justhodl-provider-series (data/library/x/): {provider: rows}.  Rows that
    point at another provider's series (a kept FRED copy) take that series' title from the directory."""
    ix = get_json(s3, "data/library/x/index.json") or {}
    slugs = sorted(k for k, v in (ix.get("providers") or {}).items() if v.get("status") == "built")
    if not slugs:
        return {}
    with ThreadPoolExecutor(16) as ex:
        lists = dict(zip(slugs, ex.map(lambda k: (get_json(s3, "data/library/x/%s/list.json.gz" % k) or {}).get("rows") or [], slugs)))
    titles = {}
    for d in docs:
        if d[L.D_KIND] == "series" and ":" in d[L.D_ID]:
            titles[d[L.D_ID].lower()] = d[L.D_TITLE]
    for rows in lists.values():
        for r in rows:
            if not r[0].startswith("lib:") and r[1] == r[0].split(":", 1)[1] and titles.get(r[0].lower()):
                r[1] = titles[r[0].lower()]
    log("provider series: %s" % ", ".join("%s %d" % (k, len(v)) for k, v in lists.items()))
    return {k: v for k, v in lists.items() if v}


def compact(obj):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False, default=str).encode("utf-8")


def run(event=None, now=None, dry=False, inputs=None, log=print):
    t0 = time.time()
    now = now or datetime.now(timezone.utc)
    s3 = None if dry else _s3()
    if inputs is None:
        docs, dmeta = load_docs(s3)
        catalog = get_json(s3, "data/provider-catalog.json") or {}
        tier0 = {}
        for prov in ("eurostat", "ecb"):
            t = get_json(s3, "data/index/%s/flows.json.gz" % prov) or {}
            tier0[prov] = {k.upper(): v for k, v in (t.get("flows") or {}).items()}
        nm, names_changed = names(s3, now, log)
        reviewed, rcounts = reviewed_rows(log, t0 + 420)
        reviewed, rcounts = keep_reviewed(s3, reviewed, rcounts, now, log)
        stock_order = get_json(s3, "data/stock-order.json") or {}
        eia = built_eia(s3, log)
        if eia:
            reviewed["eia"], eia_pri = eia
            rcounts["eia"] = {"rows": len(reviewed["eia"]), "total": len(reviewed["eia"])}
        for slug, rows in built_x(s3, log, docs).items():
            reviewed[slug] = rows
            rcounts[slug] = {"rows": len(rows), "total": len(rows)}
    else:
        docs, dmeta = inputs["docs"], inputs.get("dmeta", {})
        catalog, tier0, nm = inputs["catalog"], inputs["tier0"], inputs.get("names") or {}
        reviewed, rcounts, stock_order, names_changed = inputs.get("reviewed") or {}, {}, inputs.get("stock_order") or {}, False
    ds_names = {"treasury": dict(TREASURY_DS), "ofr": dict(OFR_DS), "census": {}}
    for d in docs:
        if d[L.D_PROV] == "census" and d[L.D_KIND] == "dataset" and not d[L.D_ID].startswith("provider:"):
            ds_names["census"][d[L.D_ID].split(":", 1)[1]] = d[L.D_TITLE]
    tier0_totals = {p: sum((v.get("series") or 0) for v in tier0.get(p, {}).values()) for p in tier0}
    ctx = {"priority": {"eia": eia_pri} if inputs is None and "eia" in reviewed else (inputs or {}).get("priority") or {},
           "tier0": tier0, "tier0_totals": tier0_totals, "ecb_names": nm.get("ecb") or {},
           "eurostat_toc": nm.get("eurostat_toc") or {}, "ds_names": ds_names}
    index, providers = L.build(docs, catalog, ctx, reviewed, stock_order)
    stamp = now.isoformat(timespec="seconds")
    index.update({"engine": ENGINE, "version": VERSION, "generated_at": stamp,
                  "directory": dmeta, "reviewed": rcounts,
                  "how": "Every row opens: a series on the chart (/chart.html?s=<id>), a dataset's series through the data "
                         "proxy (/browse?ds=<id>), a stock or fund on the chart (/chart.html?symbol=<ticker>). Providers whose "
                         "data JustHodl keeps as files, not as series, list those files.",
                  "rule": "S&P 500 first where the provider has it; stocks list the industry leaders largest first; "
                          "series inside a category are listed most used first."})
    files = {PREFIX + "index.json": index}
    for slug, P in providers.items():
        head = dict(P["head"], generated_at=stamp, engine=ENGINE)
        files[PREFIX + "p/%s.json" % slug] = head
        for cid, rows in P["shards"].items():
            for pg, doc in L.shard_docs(slug, cid, rows):
                files[PREFIX + "p/%s/%s/%d.json" % (slug, cid, pg)] = doc
    if dry:
        return index, files
    if names_changed:
        s3.put_object(Bucket=BUCKET, Key=NAMES, Body=compact(nm), ContentType="application/json", CacheControl="no-cache")
    state = get_json(s3, STATE) or {}
    hashes = state.get("hashes") or {}
    todo = []
    new_hashes = {}
    for key, obj in files.items():
        if key.endswith("index.json") or key.count("/") == 3:     # index and provider heads carry the date: compare without it
            probe = dict(obj)
            probe.pop("generated_at", None)
            h = hashlib.md5(compact(probe)).hexdigest()
        else:
            h = hashlib.md5(compact(obj)).hexdigest()
        new_hashes[key] = h
        if hashes.get(key) != h:
            todo.append(key)

    def put(key):
        s3.put_object(Bucket=BUCKET, Key=key, Body=compact(files[key]), ContentType="application/json; charset=utf-8",
                      CacheControl="public, max-age=1800")
        return key
    with ThreadPoolExecutor(24) as ex:
        list(ex.map(put, todo))
    s3.put_object(Bucket=BUCKET, Key=STATE, Body=compact({"engine": ENGINE, "version": VERSION, "generated_at": stamp,
                                                          "written": len(todo), "files": len(files), "hashes": new_hashes}),
                  ContentType="application/json", CacheControl="no-cache")
    summary = {"engine": ENGINE, "version": VERSION, "generated_at": stamp, "providers": index["totals"]["providers"],
               "totals": index["totals"], "files": len(files), "written": len(todo), "seconds": round(time.time() - t0, 1),
               "reviewed": rcounts}
    log(json.dumps(summary)[:2000])
    return index, summary


def lambda_handler(event, context):
    _, summary = run(event)
    return summary
