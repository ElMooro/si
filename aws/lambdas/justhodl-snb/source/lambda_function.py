"""justhodl-snb 1.1.1 (2026-12-13) - the Swiss National Bank's data portal, every table (cube) it publishes.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. The platform held
no SNB data (the "snb" provider only matched other engines' files). data.snb.ch answers without a key:

  LIST     the portal's own JSON, called the way its pages call it (every call carries pageViewTime from
           json/application/properties, ops 7675): json/topic/getTopicsWithRootSubTopics gives the publication topics and the
           data warehouse topics; json/structure/getNavigationTree for each topic (isWarehouse false/true) gives every cube id
           and its topic. Ids found are kept (a cube once listed is never dropped because one listing call failed); new ids
           wait in "pending" and are checked through /api/cube/<id>/dimensions/en (warehouse: /api/warehouse/cube/...) a few
           hundred per run before they are kept
  FETCH    /api/cube/<id>/lastUpdate (its edition date) and, when the edition is new, /api/cube/<id>/data/json/en: every
           series of the cube, whole history, with the SNB's own names, units and frequencies
  BANK     data/warm/snb/cubes/<id>.json.gz   {"cube","title","topic","edition","series":[{"key","name","unit","freq","d","v"}]}
           data/warm/snb/catalog.json.gz      every cube: title, topic, edition, series count, first, last, error
           data/warm/snb/_state.json          lease, listing date
  CHAIN    one run at a time (lease); continues itself while cubes are left; the daily schedule fetches only new editions.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

import chain_guard  # bounded self-continuation (aws/shared)

ENGINE = "justhodl-snb"
VERSION = "1.2.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/snb/"
STATE = ROOT + "_state.json"
CATALOG = ROOT + "catalog.json.gz"
CUBES = ROOT + "cubes/%s.json.gz"
BASE = "https://data.snb.ch"
UA = {"User-Agent": "JustHodl-SNB/1.0 (personal research; non-commercial)", "Accept": "application/json, text/plain, */*"}
BUDGET_S = int(os.environ.get("SNB_BUDGET_S", "780") or 780)
WORKERS = 4
LIST_DAYS = 6
ID_RE = re.compile(r"^[a-z][a-z0-9@_]{2,40}$")
WH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9@_.\-]{2,80}$")
CHECK_PER_RUN = 400
# cubes named on the portal's own pages; each is checked like any listed id
SEEDS = ["snbbipo", "rendoblid", "zimoma", "devkum", "devkua", "snbmonagg", "snbgwdzid", "snboffzisa", "plkopr", "bakredinausbm",
         "gdpap", "snbimfra", "rendopar", "zikrepro", "zirepo", "frsekbe", "capcollch"]
_t0 = [time.time()]
_s3 = [None]


def s3():
    if _s3[0] is None:
        import boto3
        _s3[0] = boto3.client("s3", region_name="us-east-1")
    return _s3[0]


def left():
    return BUDGET_S - (time.time() - _t0[0])


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def jget(key):
    try:
        b = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if key.endswith(".gz"):
        b = gzip.decompress(b)
    return json.loads(b)


def jput(key, obj):
    b = json.dumps(obj, separators=(",", ":"), default=str).encode()
    if key.endswith(".gz"):
        s3().put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(b, 6), ContentType="application/gzip")
    else:
        s3().put_object(Bucket=BUCKET, Key=key, Body=b, ContentType="application/json")


def http(path, timeout=60):
    url = path if path.startswith("http") else BASE + path
    for attempt in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < 2:
                time.sleep(3 * (attempt + 1))
                continue
            return e.code, b""
        except Exception:  # noqa: BLE001
            if attempt < 2:
                time.sleep(2)
                continue
            return 0, b""
    return 0, b""


def as_json(b):
    try:
        return json.loads(b)
    except Exception:  # noqa: BLE001
        return None


def walk_listing(doc, id_re=ID_RE):
    """Every cube id in a listing document, with the nearest topic name above it. -> {id: {"title", "topic"}}"""
    out = {}

    def name_of(o):
        for k in ("title", "name", "label", "text", "displayName"):
            v = o.get(k)
            if isinstance(v, str) and v.strip():
                return v.strip()
            if isinstance(v, dict):
                v = v.get("en") or next(iter(v.values()), None)
                if isinstance(v, str) and v.strip():
                    return v.strip()
        return None

    def rec(o, topic):
        if isinstance(o, dict):
            nm = name_of(o)
            cid = None
            for k in ("cubeId", "cubeID", "cube_id", "cube"):
                v = o.get(k)
                if isinstance(v, str) and id_re.match(v):
                    cid = v
                    break
            if not cid:
                for k in ("url", "link", "href", "path", "target"):
                    v = o.get(k)
                    if isinstance(v, str):
                        m = re.search(r"/cube/([a-z][a-z0-9@_]{2,40})", v)
                        if m:
                            cid = m.group(1)
                            break
            if cid:
                cur = out.setdefault(cid, {"title": None, "topic": None})
                cur["title"] = cur["title"] or nm
                cur["topic"] = cur["topic"] or topic
            sub = nm if not cid and nm else topic
            for v in o.values():
                rec(v, sub)
        elif isinstance(o, list):
            for v in o:
                rec(v, topic)
        elif isinstance(o, str):
            for m in re.finditer(r"/cube/([a-z][a-z0-9@_]{2,40})", o):
                out.setdefault(m.group(1), {"title": None, "topic": topic})
    rec(doc, None)
    return out


def freq_code(f):
    f = str(f or "").upper()
    return {"P1D": "D", "P1W": "W", "P1M": "M", "P3M": "Q", "P6M": "S", "P1Y": "A"}.get(f.split("_")[0], f[:3] or None)


def iso(d):
    s = str(d or "").strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return s
    if re.fullmatch(r"\d{4}-\d{2}", s):
        return s + "-01"
    m = re.fullmatch(r"(\d{4})-?Q([1-4])", s, re.I)
    if m:
        return "%s-%02d-01" % (m.group(1), 3 * int(m.group(2)) - 2)
    m = re.fullmatch(r"(\d{4})-?H([12])", s, re.I)
    if m:
        return "%s-%s-01" % (m.group(1), "01" if m.group(2) == "1" else "07")
    if re.fullmatch(r"\d{4}", s):
        return s + "-01-01"
    return None


def parse_cube(cid, doc):
    """data/json document -> series list."""
    out = []
    for ts in (doc or {}).get("timeseries") or []:
        md = ts.get("metadata") or {}
        hdr = [h.get("dimItem") for h in ts.get("header") or [] if h.get("dimItem")]
        d, v = [], []
        for p in ts.get("values") or []:
            day = iso(p.get("date"))
            val = p.get("value")
            if day and isinstance(val, (int, float)) and not isinstance(val, bool):
                d.append(day)
                v.append(val)
        if not d:
            continue
        unit = (md.get("unit") or "").strip()
        sc = (md.get("scale") or "").strip()
        sc = SCALE_WORDS.get(sc, sc)
        if sc and sc.lower() not in unit.lower():
            unit = ("%s (%s)" % (unit, sc)).strip()
        key = md.get("key") or "%s{%d}" % (cid, len(out))
        sid = series_id(cid, key)
        if any(o["id"] == sid for o in out):
            sid = "%s.%d" % (sid, len(out))
        out.append({"id": sid, "key": key, "name": " - ".join(hdr) or md.get("key") or cid, "unit": unit or None,
                    "freq": freq_code(md.get("frequency")), "d": d, "v": v})
    return out


def series_id(cid, key):
    m = re.search(r"\{([^}]*)\}", key or "")
    inner = m.group(1) if m else (key or "")
    return "%s.%s" % (cid, re.sub(r"[^A-Za-z0-9_.-]+", "-", inner.replace(",", ".")).strip("-") or "x")


def api_base(meta_or_wh):
    wh = meta_or_wh.get("wh") if isinstance(meta_or_wh, dict) else bool(meta_or_wh)
    return "/api/warehouse/cube/" if wh else "/api/cube/"


def api_id(cid, meta_or_wh):
    """Warehouse cubes answer under the id with "@" written as "." (BSTA@SNB.X -> BSTA.SNB.X); the raw id gets
    400 "illegal characters" (ops 7690/7692)."""
    wh = meta_or_wh.get("wh") if isinstance(meta_or_wh, dict) else bool(meta_or_wh)
    return cid.replace("@", ".") if wh else cid


SCALE_WORDS = {"0": "", "1": "tens", "2": "hundreds", "3": "thousands", "6": "millions", "9": "billions", "12": "trillions"}


def page_view_time():
    st, b = http("/json/application/properties", 30)
    doc = as_json(b) if st == 200 else None
    v = doc.get("pageViewTime") if isinstance(doc, dict) else None
    return v if isinstance(v, str) and v else datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def discover(cat):
    """Portal listing calls -> ids not yet kept go to cat["pending"]; returns how many were new."""
    found, tried = {}, []
    pvt = page_view_time()

    def call(path, params, wh=False):
        q = dict(params, pageViewTime=pvt)
        st, b = http("%s?%s" % (path, urllib.parse.urlencode(q)), 90)
        doc = as_json(b) if st == 200 else None
        got = walk_listing(doc, WH_RE if wh else ID_RE) if doc is not None else {}
        tried.append([path.rsplit("/", 1)[-1], params.get("topicId"), st, len(b), len(got)])
        for k, v in got.items():
            cur = found.setdefault(k, {"title": None, "topic": None, "wh": wh})
            cur["title"] = cur["title"] or v.get("title")
            cur["topic"] = cur["topic"] or v.get("topic")
        return doc

    tops = call("/json/topic/getTopicsWithRootSubTopics", {"lang": "en", "cache": "true"}) or {}
    groups = [(t, False) for t in tops.get("publicationTopics") or []] + [(t, True) for t in tops.get("warehouseTopics") or []]
    for t, wh in groups:
        tid = t.get("topicId") if isinstance(t, dict) else None
        if not tid or left() < BUDGET_S * 0.5:
            continue
        call("/json/structure/getNavigationTree", {"lang": "en", "cache": "true", "isWarehouse": "true" if wh else "false", "topicId": tid}, wh)
    for sd in SEEDS:
        found.setdefault(sd, {"title": None, "topic": None, "wh": False})
    cubes = cat.setdefault("cubes", {})
    pending = cat.setdefault("pending", {})
    rejected = cat.setdefault("rejected", {})
    new = 0
    for cid, v in found.items():
        if cid in cubes:                              # better titles/topics for ids already kept
            if v.get("title") and not cubes[cid].get("title_from_listing"):
                cubes[cid]["title"], cubes[cid]["title_from_listing"] = v["title"], True
            if v.get("topic") and not cubes[cid].get("topic"):
                cubes[cid]["topic"] = v["topic"]
        elif cid not in pending:
            pending[cid] = v
            rejected.pop(cid, None)
            new += 1
    cat["listing"] = {"at": now(), "page_view_time": pvt, "tried": tried, "found": len(found), "new": new,
                      "warehouse_found": sum(1 for v in found.values() if v.get("wh"))}
    return new


def check_pending(cat):
    """Check up to CHECK_PER_RUN pending ids; kept ones join cat["cubes"]. -> (kept, rejected)"""
    cubes, pending, rejected = cat.setdefault("cubes", {}), cat.setdefault("pending", {}), cat.setdefault("rejected", {})
    # publication cubes first: 1.1.0 checked the warehouse ids first (upper case sorts first), all 400, and stopped (ops 7673)
    ids = sorted(pending, key=lambda c: (bool((pending[c] or {}).get("wh")), c))[:CHECK_PER_RUN]
    if not ids:
        return 0, 0

    def check(cid):
        aid = api_id(cid, pending[cid])
        st, b = http("%s%s/dimensions/en" % (api_base(pending[cid]), urllib.parse.quote(aid, safe="@")), 40)
        doc = as_json(b) if st == 200 else None
        return cid, st, isinstance(doc, dict) and doc.get("cubeId") in (cid, aid) and bool(doc.get("dimensions")), doc

    kept = rej = 0
    with ThreadPoolExecutor(WORKERS) as ex:
        for cid, st, ok, doc in ex.map(check, ids):
            v = pending.pop(cid)
            if ok:
                title = v.get("title")
                if not title:
                    try:
                        title = doc["dimensions"][0]["dimensionItems"][0]["name"]
                    except Exception:  # noqa: BLE001
                        title = cid
                cubes[cid] = {"title": title, "topic": v.get("topic"), "listed_at": now(), "title_from_listing": bool(v.get("title"))}
                if v.get("wh"):
                    cubes[cid]["wh"] = True
                kept += 1
            elif st in (0, 429) or st >= 500:
                pending[cid] = v                       # portal busy: try again next run
            else:
                rejected[cid] = st
                rej += 1
    return kept, rej


def busy(err):
    """True for errors that say the portal was busy, not that the cube is bad."""
    import re
    m = re.search(r"HTTP (\d+)", str(err or ""))
    return bool(m) and (int(m.group(1)) in (0, 408, 429) or int(m.group(1)) >= 500)


def fetch_cube(cid, meta):
    path = api_base(meta) + urllib.parse.quote(api_id(cid, meta), safe="@")
    st, b = http(path + "/lastUpdate", 30)
    ed = None
    lu = as_json(b) if st == 200 else None
    if isinstance(lu, dict):
        ed = lu.get("editionDate") or lu.get("lastUpdate") or lu.get("date")
    if ed and ed == meta.get("edition") and meta.get("series"):
        return cid, None, ed, "same edition"
    st, b = http(path + "/data/json/en", 120)
    if st != 200:
        return cid, None, ed, "data HTTP %s" % st
    rows = parse_cube(cid, as_json(b))
    if not rows:
        return cid, None, ed, "no series"
    return cid, rows, ed, None


def lambda_handler(event=None, context=None):
    event = event or {}
    _t0[0] = time.time()
    chain_guard.begin(event, context)
    state = jget(STATE) or {}
    if float(state.get("lease_until") or 0) > time.time() and not event.get("ignore_lease"):
        return {"engine": ENGINE, "version": VERSION, "skipped": "another run holds the lease"}
    state["lease_until"] = time.time() + BUDGET_S + 90
    jput(STATE, state)
    cat = jget(CATALOG) or {"cubes": {}}
    listed_new = None
    last = (cat.get("listing") or {}).get("at")
    if event.get("relist") or not cat.get("cubes") or not last or \
            (time.time() - datetime.fromisoformat(last).timestamp()) > LIST_DAYS * 86400:
        listed_new = discover(cat)
        jput(CATALOG, cat)
    checked_new = check_pending(cat) if cat.get("pending") else (0, 0)
    if checked_new != (0, 0):
        jput(CATALOG, cat)
    cubes = cat["cubes"]
    today = now()[:10]
    todo = [c for c, m in sorted(cubes.items()) if (m.get("checked") or "")[:10] != today and (m.get("tries") or 0) < 3]
    done, fetched, errs = 0, 0, {}
    i = 0
    while i < len(todo) and left() > 120:
        batch = todo[i:i + WORKERS * 2]
        i += len(batch)
        with ThreadPoolExecutor(WORKERS) as ex:
            res = list(ex.map(lambda c: fetch_cube(c, cubes[c]), batch))
        for cid, rows, ed, err in res:
            m = cubes[cid]
            m["checked"] = now()
            if rows:
                jput(CUBES % cid, {"cube": cid, "title": m.get("title"), "topic": m.get("topic"), "edition": ed, "at": now(), "series": rows})
                m.update({"edition": ed, "series": len(rows), "first": min(r["d"][0] for r in rows), "last": max(r["d"][-1] for r in rows),
                          "err": None, "tries": 0})
                fetched += 1
            elif err == "same edition":
                pass
            else:
                m["err"] = err
                if not busy(err):                      # a busy portal (503/429/timeout) is tried again next run, uncounted
                    m["tries"] = (m.get("tries") or 0) + 1
                errs[cid] = err
            done += 1
        jput(CATALOG, cat)
    cat["updated_at"] = now()
    cat["cubes_held"] = sum(1 for m in cubes.values() if m.get("series"))
    cat["series_held"] = sum(m.get("series") or 0 for m in cubes.values())
    jput(CATALOG, cat)
    left_n = sum(1 for c, m in cubes.items() if (m.get("checked") or "")[:10] != today and (m.get("tries") or 0) < 3)
    state.update({"lease_until": 0, "updated_at": now(), "left": left_n})
    jput(STATE, state)
    chained = None
    left_n += len(cat.get("pending") or {})
    if left_n and (done or checked_new[0] or checked_new[1]) and not event.get("no_chain"):
        try:
            chained = chain_guard.chain_invoke({"continued": True}, context=context)
        except Exception as e:  # noqa: BLE001
            chained = {"error": str(e)[:120]}
    return {"engine": ENGINE, "version": VERSION, "cubes": len(cubes), "listed_new": listed_new, "kept_rejected": list(checked_new),
            "pending": len(cat.get("pending") or {}), "checked": done, "fetched": fetched,
            "left": left_n, "errors": dict(list(errs.items())[:20]), "chained": chained, "left_s": round(left())}
