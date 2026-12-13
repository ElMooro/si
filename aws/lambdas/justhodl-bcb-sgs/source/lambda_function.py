"""justhodl-bcb-sgs 1.0.0 (2026-12-13) - Banco Central do Brasil's time series system (SGS), every listed series.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. The platform held
no BCB data (ops 7666: the bank's open data portal lists 4,261 packages carrying 3,577 SGS codes; api.bcb.gov.br answers
without a key).

  CATALOG  dadosabertos.bcb.gov.br (CKAN) package_search, 500 a page: each package's SGS codes (bcdata.sgs.<code> in its
           resource links), title, description, organisation, groups and tags.  Refreshed weekly.
  FETCH    api.bcb.gov.br/dados/serie/bcdata.sgs.<code>/dados?formato=json, the whole history.  Daily series answer 406
           over more than 10 years, so they are read in 10-year windows.  After the first fill a daily run reads the last
           two years of each daily series and the whole of the others (they are small); a series whose newest value is
           over two years old is read once a week.
  BANK     data/warm/bcb/series/<bucket>.json.gz   {code: {"d": [ISO dates], "v": [values]}}, 256 buckets by code
           data/warm/bcb/catalog.json.gz           every code: title, group, unit, frequency, first, last, count, error
           data/warm/bcb/_state.json               lease, catalogue date, per-code fetch record
  CHAIN    one run at a time (lease); the first fill continues itself through chain_guard and parks at its hop cap; the
           daily schedule picks up anything left.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

import chain_guard  # bounded self-continuation (aws/shared)

ENGINE = "justhodl-bcb-sgs"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/bcb/"
STATE = ROOT + "_state.json"
CATALOG = ROOT + "catalog.json.gz"
CKAN = "https://dadosabertos.bcb.gov.br/api/3/action/package_search"
SGS = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.%s/dados"
UA = {"User-Agent": "JustHodl-BCB/1.0 (personal research; non-commercial)", "Accept": "application/json"}
BUDGET_S = int(os.environ.get("BCB_BUDGET_S", "780") or 780)
NB = 256
WORKERS = int(os.environ.get("BCB_WORKERS", "4") or 4)
CATALOG_DAYS = 6
REFRESH_H = 20
STALE_DAYS = 730
FIRST_YEAR = 1950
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
    return datetime.now(timezone.utc)


def jget(key, default=None):
    try:
        b = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if b[:2] == b"\x1f\x8b":
            b = gzip.decompress(b)
        return json.loads(b)
    except Exception:  # noqa: BLE001
        return default


def jput(key, obj, gz=False):
    body = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if gz:
        s3().put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(body, 6), ContentType="application/gzip", CacheControl="no-cache")
    else:
        s3().put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl="no-cache")


def http(url, timeout=60, tries=4):
    """-> (status, bytes).  429 and 5xx are asked again with a growing pause; other answers come back as they are."""
    last = (0, b"")
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            last = (e.code, e.read()[:400])
            if e.code not in (429, 500, 502, 503, 504):
                return last
        except Exception as e:  # noqa: BLE001
            last = (0, str(e).encode()[:200])
        time.sleep(4.0 * (k + 1))
    return last


def bucket(code):
    return int(code) % NB


def bucket_key(b):
    return ROOT + "series/%03d.json.gz" % b


# ---------------------------------------------------------------- catalogue

def catalog_from_ckan(fetch=http):
    """Every SGS code the open data portal lists -> {code: meta}.  A code in several packages keeps the first."""
    out, start, total = {}, 0, None
    while True:
        st, b = fetch(CKAN + "?" + urllib.parse.urlencode({"rows": 500, "start": start}), timeout=90)
        if st != 200:
            raise RuntimeError("open data portal answered %s at %d" % (st, start))
        res = (json.loads(b) or {}).get("result") or {}
        total = res.get("count") if isinstance(res.get("count"), int) else total
        rows = res.get("results") or []
        for p in rows:
            codes = []
            for rs in p.get("resources") or []:
                codes += re.findall(r"bcdata\.sgs\.(\d+)", rs.get("url") or "")
            if not codes:
                continue
            extras = {str(e.get("key"))[:40]: str(e.get("value"))[:120] for e in (p.get("extras") or [])[:12] if e.get("key")}
            meta = {"title": re.sub(r"\s+", " ", p.get("title") or p.get("name") or "").strip()[:240],
                    "about": re.sub(r"\s+", " ", p.get("notes") or "").strip()[:400] or None,
                    "org": ((p.get("organization") or {}).get("title") or "")[:120] or None,
                    "groups": [g.get("title") or g.get("name") for g in (p.get("groups") or [])][:4],
                    "tags": [t.get("display_name") or t.get("name") for t in (p.get("tags") or [])][:8],
                    "extras": extras or None, "package": p.get("name")}
            for c in dict.fromkeys(codes):
                out.setdefault(c, dict(meta))
        start += len(rows)
        if not rows or (total is not None and start >= total):
            break
    return out, total


# ---------------------------------------------------------------- one series

def parse(raw):
    """SGS rows [{"data": "dd/mm/yyyy", "valor": "1.23"}, ...] -> [[ISO date, float], ...] ascending, unique dates."""
    try:
        rows = json.loads(raw)
    except Exception:  # noqa: BLE001
        return None
    if not isinstance(rows, list):
        return None
    out = {}
    for r in rows:
        m = re.fullmatch(r"(\d{2})/(\d{2})/(\d{4})", str((r or {}).get("data") or ""))
        v = (r or {}).get("valor")
        if not m or v in (None, "", "-"):
            continue
        try:
            out["%s-%s-%s" % (m.group(3), m.group(2), m.group(1))] = float(str(v).replace(",", "."))
        except ValueError:
            continue
    return [[d, out[d]] for d in sorted(out)]


def fetch_series(code, since=None, fetch=http, today=None):
    """-> (obs, note).  Whole history unless `since` (ISO date) is given; 10-year windows when SGS refuses a long daily read."""
    today = today or date.today()

    def window(a, b):
        q = {"formato": "json", "dataInicial": a.strftime("%d/%m/%Y"), "dataFinal": b.strftime("%d/%m/%Y")}
        st, raw = fetch(SGS % code + "?" + urllib.parse.urlencode(q), timeout=90)
        if st == 404:
            return []
        if st != 200:
            raise RuntimeError("SGS %s answered %s for %s..%s" % (code, st, a, b))
        got = parse(raw)
        if got is None:
            raise RuntimeError("SGS %s sent something that is not a series" % code)
        return got

    if since:
        a = date.fromisoformat(since)
        obs = []
        while a <= today:
            b = min(today, date(a.year + 10, a.month, 1) - timedelta(days=1))
            obs += window(a, b)
            a = b + timedelta(days=1)
        return obs, "recent"
    st, raw = fetch(SGS % code + "?formato=json", timeout=90)
    if st == 200:
        got = parse(raw)
        if got is None:
            raise RuntimeError("SGS %s sent something that is not a series" % code)
        return got, "whole"
    if st == 404:
        return [], "none"
    if st != 406:
        raise RuntimeError("SGS %s answered %s" % (code, st))
    obs, y = [], FIRST_YEAR
    while y <= today.year:
        obs += window(date(y, 1, 1), min(today, date(y + 9, 12, 31)))
        y += 10
    return obs, "windows"


def freq_of(dates):
    if len(dates) < 3:
        return None
    tail = dates[-40:]
    gaps = sorted((date.fromisoformat(b) - date.fromisoformat(a)).days for a, b in zip(tail, tail[1:]))
    g = gaps[len(gaps) // 2]
    return "D" if g <= 4 else "W" if g <= 9 else "M" if g <= 35 else "Q" if g <= 100 else "S" if g <= 200 else "A"


def merge(old, new):
    m = dict(zip(old.get("d") or [], old.get("v") or [])) if old else {}
    for d, v in new:
        m[d] = v
    ds = sorted(m)
    return {"d": ds, "v": [m[d] for d in ds]}


TRANSIENT_RE = re.compile(r"answered (0|429|5\d\d)\b|timed out|timeout|reset|refused|temporar", re.I)


def plan(rec, t, today):
    """None when the series needs no read now; else ('whole', None) or ('recent', since).

    A busy answer (429, 5xx, a timeout) is not counted against the series: it is asked again two hours later; only a real
    refusal or a reply that is not a series counts toward the three tries that park a series for a week."""
    busy = rec.get("soft") or TRANSIENT_RE.search(rec.get("err") or "")     # also records from 1.0.0, which counted busy answers as tries
    if busy and rec.get("tried_at") and (t - datetime.fromisoformat(rec["tried_at"])).total_seconds() < 2 * 3600:
        return None
    if not rec.get("n"):
        if rec.get("tries", 0) >= 3 and not busy and rec.get("tried_at") and (t - datetime.fromisoformat(rec["tried_at"])).days < 7:
            return None
        return ("whole", None)
    fetched = datetime.fromisoformat(rec["fetched_at"]) if rec.get("fetched_at") else None
    last = rec.get("last")
    if last and (today - date.fromisoformat(last)).days > STALE_DAYS:
        return None if fetched and (t - fetched).days < 7 else ("whole", None)
    if fetched and (t - fetched).total_seconds() < REFRESH_H * 3600:
        return None
    if rec.get("freq") in ("D", "W"):
        return ("recent", (today - timedelta(days=730)).isoformat())
    return ("whole", None)


# ---------------------------------------------------------------- handler

def lambda_handler(event=None, context=None, fetch=http):
    event = event or {}
    _t0[0] = time.time()
    chain_guard.begin(event, context)
    t, today = now(), date.today()
    state = jget(STATE) or {}
    if float(state.get("lease_until") or 0) > time.time() and not event.get("ignore_lease"):
        return {"engine": ENGINE, "version": VERSION, "skipped": "another run holds the lease"}
    state["lease_until"] = time.time() + BUDGET_S + 90
    jput(STATE, state)
    recs = state.setdefault("series", {})
    meta = (jget(CATALOG) or {}).get("codes") or {}
    note = None
    cat_at = state.get("catalog_at")
    if not meta or event.get("catalog") or not cat_at or (t - datetime.fromisoformat(cat_at)).days >= CATALOG_DAYS:
        try:
            fresh, total = catalog_from_ckan(fetch)
            if len(fresh) > 0.8 * len(meta):
                for c, m in fresh.items():
                    meta[c] = dict(meta.get(c) or {}, **m)
                state["catalog_at"], state["packages"] = t.isoformat(timespec="seconds"), total
        except Exception as e:  # noqa: BLE001
            note = "catalogue: %s" % str(e)[:160]
    only = [str(c) for c in event.get("codes") or []]
    todo = {}
    for c in sorted(meta, key=int):
        if only and c not in only:
            continue
        p = plan(recs.get(c) or {}, t, today)
        if p:
            todo.setdefault(bucket(c), []).append((c, p))
    done, failed, left_codes = 0, 0, 0
    order = sorted(todo, key=lambda b: (-sum(1 for c, p in todo[b] if p[0] == "whole" and not (recs.get(c) or {}).get("n")), b))
    for b in order:
        if left() < 90:
            left_codes += len(todo[b])
            continue
        doc = jget(bucket_key(b)) or {}

        def one(item):
            c, (how, since) = item
            try:
                obs, how2 = fetch_series(c, since if how == "recent" else None, fetch=fetch, today=today)
                return c, obs, how2, None
            except Exception as e:  # noqa: BLE001
                return c, None, how, str(e)[:160]
        with ThreadPoolExecutor(WORKERS) as ex:
            results = list(ex.map(one, todo[b]))
        for c, obs, how, err in results:
            rec = recs.setdefault(c, {})
            rec["tried_at"] = t.isoformat(timespec="seconds")
            if err:
                if TRANSIENT_RE.search(err):
                    rec["soft"] = rec.get("soft", 0) + 1
                else:
                    rec["tries"] = rec.get("tries", 0) + 1
                rec["err"] = err
                failed += 1
                continue
            cur = merge(doc.get(c) if how == "recent" else None, obs)     # a recent read adds to what is held; a whole read replaces it
            doc[c] = cur
            rec.update(fetched_at=t.isoformat(timespec="seconds"), n=len(cur["d"]), first=cur["d"][0] if cur["d"] else None,
                       last=cur["d"][-1] if cur["d"] else None, freq=freq_of(cur["d"]), err=None, tries=0, soft=0, read=how)
            done += 1
        jput(bucket_key(b), doc, gz=True)
        jput(STATE, state)
    codes_out = {}
    for c, m in meta.items():
        r = recs.get(c) or {}
        codes_out[c] = dict(m, n=r.get("n"), first=r.get("first"), last=r.get("last"), freq=r.get("freq"), fetched_at=r.get("fetched_at"),
                            err=r.get("err"))
    held = sum(1 for v in codes_out.values() if v.get("n"))
    jput(CATALOG, {"engine": ENGINE, "version": VERSION, "updated_at": t.isoformat(timespec="seconds"), "source": "Banco Central do Brasil, SGS",
                   "link": "https://www3.bcb.gov.br/sgspub/", "portal": "https://dadosabertos.bcb.gov.br/", "packages": state.get("packages"),
                   "codes_listed": len(codes_out), "codes_held": held, "note": note, "codes": codes_out}, gz=True)
    state["lease_until"] = 0
    state["updated_at"] = t.isoformat(timespec="seconds")
    jput(STATE, state)
    chained = None
    if left_codes and not event.get("no_chain") and not only:
        try:
            chained = chain_guard.chain_invoke({"continued": True}, context=context)
        except Exception as e:  # noqa: BLE001
            chained = {"error": str(e)[:120]}
    return {"engine": ENGINE, "version": VERSION, "listed": len(codes_out), "held": held, "read": done, "failed": failed,
            "left": left_codes, "chained": chained, "note": note, "left_s": round(left())}
