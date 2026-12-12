"""eia_series - serves EIA series built by justhodl-eia-series (data/library/eia/) to /series and /search.

Ids: eia:<code> (EIA series code, e.g. eia:RWTC), eia:STEO.<id>, eia:MER.<msn>, eia:SEDS.<id>.<state>, or
eia:<route>:<facet codes>[:<field>].  The shard rule is eia_core.shard_of, shared with the engine.
"""
import gzip
import json
import time

import eia_core as C

ROOT = "data/library/eia/"
_C = {}


def _get(s3, bucket, key, ttl=3600):
    hit = _C.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    try:
        raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        try:
            raw = gzip.decompress(raw)
        except OSError:
            pass
        val = json.loads(raw)
    except Exception:  # noqa: BLE001
        val = None
    if len(_C) > 400:
        _C.clear()
    _C[key] = (time.time(), val)
    return val


def locate(sid, s3, bucket):
    """(route, shard key, base id) for an id, or raises ValueError."""
    rest = sid.split(":", 1)[1]
    route = C.route_of(sid)
    if not route:
        code = rest.split(":", 1)[0]
        cm = _get(s3, bucket, ROOT + "codes/%s.json.gz" % C.code_bucket(code)) or {}
        route = cm.get(code.upper())
        if not route:
            raise ValueError("EIA series %s is not in the EIA library (yet)" % rest)
        sid = "eia:" + rest.upper()
    table = (_get(s3, bucket, ROOT + "leaves.json", ttl=900) or {}).get("routes") or {}
    t = table.get(route) or table.get("/" + route.strip("/")) or {}
    if t.get("status") != "built" or not t.get("shards"):
        raise ValueError("EIA route %s is not built yet (%s)" % (route, t.get("status") or "unknown"))
    base = sid.rsplit(":", 1)[0] if (t.get("multi") and C.route_of(sid)) else sid
    return route, ROOT + "s/" + C.safe(route.strip("/")) + "/%d.json.gz" % C.shard_of(base, t["shards"]), t


def fetch(sid, s3, bucket, result):
    """result is the directory's _result(sid, prov, obs, name, unit, freq, source, extra)."""
    route, key, t = locate(sid, s3, bucket)
    if not C.route_of(sid):
        sid = "eia:" + sid.split(":", 1)[1].upper()
    shard = _get(s3, bucket, key, ttl=6 * 3600) or {}
    rec = shard.get(sid)
    if rec is None:
        raise ValueError("EIA series %s not found in route %s" % (sid, route))
    extra = {"route": route, "category": t.get("category_name")}
    if rec.get("p"):
        extra["projection_from"] = rec["p"]
    return result(sid, "eia", rec.get("o") or [], name=rec.get("n"), unit=rec.get("u"), freq=rec.get("f"), source="warehouse:eia-bank " + route, extra=extra)


def directory(q, limit, s3, bucket):
    idx = (_get(s3, bucket, ROOT + "search.json.gz", ttl=1800) or {}).get("rows") or []
    terms = str(q or "").lower().replace("eia:", " ").split()
    rows = []
    for r in idx:
        hay = (r[0] + " " + (r[1] or "")).lower()
        if all(t in hay for t in terms):
            rows.append(r)
            if len(rows) >= 4000:
                break
    exact = [r for r in rows if r[0].lower() == str(q or "").lower().strip()]
    rows = exact + [r for r in rows if r not in exact]
    rows.sort(key=lambda r: (r[0].lower() != str(q or "").lower().strip(), -(r[6] or 0) if r[5] and r[5] >= "2024" else 0))
    out = [dict(id=r[0], provider="eia", provider_name="EIA", kind="series", chartable=True, name=r[1], unit=r[2], freq=r[3], first=r[4], last=r[5], n=r[6])
           for r in rows[:limit]]
    return dict(provider="eia", rows=out, total=len(rows), q=q)
