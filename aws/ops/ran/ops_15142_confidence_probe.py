"""Read only: what the cycle feature store holds for consumer and business confidence by country (grid span, countries, newest months,
sources). Counts and dates only; nothing is written."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

with report("ops_15142_confidence_probe") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/cycle/features.json.gz")["Body"].read()
    d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    g0 = d.get("grid")
    r.log("top keys %s; grid type %s %s" % (list(d.keys())[:10], type(g0).__name__, (list(g0.keys())[:10] if isinstance(g0, dict) else str(g0)[:200])))
    g = g0 if isinstance(g0, list) else (g0.get("months") or g0.get("dates") or g0.get("grid") or [])
    if isinstance(g0, dict) and not g:
        r.log("grid sample %s" % json.dumps(g0)[:400])
    r.log("grid %d from %s to %s" % (len(g), g[:2], g[-2:]))
    cs = d.get("countries") or {}
    r.log("countries %d: %s" % (len(cs), sorted(cs)))
    for name in ("cci", "bci", "cons_conf_eu", "ind_conf_eu"):
        have = []
        for c, x in sorted(cs.items()):
            f = (x.get("features") or {}).get(name)
            if not f:
                continue
            vals = f.get("values") or []
            idx = [i for i, v in enumerate(vals) if v is not None]
            if idx:
                have.append("%s %s..%s n=%d" % (c, g[idx[0]] if idx[0] < len(g) else idx[0], g[idx[-1]] if idx[-1] < len(g) else idx[-1], len(idx)))
        r.log("%s in %d countries: %s" % (name, len(have), have))
    us = ((cs.get("USA") or {}).get("features") or {}).get("cci") or {}
    r.log("USA cci keys %s last values %s" % ([k for k in us if k != "values"], (us.get("values") or [])[-6:]))
    try:
        m = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/cycle/features-manifest.json")["Body"].read())
        r.log("manifest keys %s generated %s" % (list(m.keys())[:12], m.get("generated_at") or m.get("generated")))
    except Exception as e:  # noqa: BLE001
        r.log("manifest %s" % e)
    r.ok("probe done")
