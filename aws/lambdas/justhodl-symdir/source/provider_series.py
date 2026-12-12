"""provider_series - serves series built by justhodl-provider-series (data/library/x/) to /series and /search.

Ids: lib:<provider>/<series id>, e.g. lib:fhfa-hpi/US_SA.  The shard rule is ps_core.shard_of, shared with the engine.
"""
import gzip
import json
import time

import ps_core as P

_C = {}


def _get(s3, bucket, key, ttl=3600):
    hit = _C.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    try:
        raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        val = json.loads(raw)
    except Exception:  # noqa: BLE001
        val = None
    if len(_C) > 300:
        _C.clear()
    _C[key] = (time.time(), val)
    return val


def providers(s3, bucket):
    """{provider: index entry} for providers with built series."""
    ix = _get(s3, bucket, P.ROOT + "index.json", ttl=900) or {}
    return {k: v for k, v in (ix.get("providers") or {}).items() if v.get("status") == "built"}


def fetch(sid, s3, bucket, result):
    """result is the directory's _result(sid, prov, obs, name, unit, freq, source, extra)."""
    prov, local = P.parse_id(sid)
    sid = P.make_id(prov, local)
    t = providers(s3, bucket).get(prov)
    if not t or not t.get("shards"):
        raise ValueError("provider %s has no stored series in the library (yet)" % prov)
    shard = _get(s3, bucket, P.ROOT + "%s/s/%d.json.gz" % (prov, P.shard_of(sid, t["shards"])), ttl=6 * 3600) or {}
    rec = shard.get(sid)
    if rec is None:
        raise ValueError("series %s not found for provider %s" % (local, prov))
    return result(sid, "lib", rec.get("o") or [], name=rec.get("n"), unit=rec.get("u"), freq=rec.get("f"),
                  source="warehouse:%s (stored files)" % prov, extra={"library_provider": prov, "library_provider_name": t.get("name")})


def directory(q, limit, s3, bucket, prov=None):
    idx = (_get(s3, bucket, P.ROOT + "search.json.gz", ttl=1800) or {}).get("rows") or []
    ql = str(q or "").lower().strip()
    terms = ql.replace("lib:", " ").split()
    rows = []
    for r in idx:
        if prov and r[8] != prov:
            continue
        hay = (r[0] + " " + (r[1] or "")).lower()
        if all(t in hay for t in terms):
            rows.append(r)
            if len(rows) >= 4000:
                break
    rows.sort(key=lambda r: (r[0].lower() != ql, not (r[5] or "") >= "2024", r[1] or ""))
    names = {k: v.get("name") for k, v in providers(s3, bucket).items()}
    out = [dict(id=r[0], provider=r[8], provider_name=names.get(r[8]) or r[8], kind="series", chartable=True, name=r[1], unit=r[2], freq=r[3],
                first=r[4], last=r[5], n=r[6], category=r[7]) for r in rows[:limit]]
    return dict(provider=prov or "lib", rows=out, total=len(rows), q=q)
