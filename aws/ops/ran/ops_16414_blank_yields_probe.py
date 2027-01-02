#!/usr/bin/env python3
"""ops 16414 - what the banks already hold for the yields still blank in his lists, and the central banks' own doors (read only)."""
from pathlib import Path
import gzip
import json
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
UA = {"User-Agent": "Mozilla/5.0 (compatible; data reader)"}


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")

    def load(k):
        try:
            b = s3.get_object(Bucket=B, Key=k)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception as e:
            return {"_": type(e).__name__}

    def keys(p, n=400):
        return [o["Key"] for z in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=p, PaginationConfig={"MaxItems": n}) for o in z.get("Contents") or []]

    def get(u):
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=25) as x:
                return x.status, x.read()
        except urllib.error.HTTPError as e:
            return e.code, b""
        except Exception as e:
            return 0, repr(e).encode()
    with report("ops_16414_blank_yields_probe") as r:
        r.log("te-yields: %s" % [k.rsplit("/", 1)[1] for k in keys("data/warm/te-yields/")])
        for c in ("TW", "PH", "VN", "PE", "IS", "TR"):
            ks = keys("data/warm/tv-bars/universe/TVC__%s" % c)
            r.log("%s tv bars: %s" % (c, [(k.rsplit("/", 1)[1], len((load(k).get("ohlc") or load(k).get("bars") or []))) for k in ks][:12]))
            for k in keys("data/warm/official-yields/%s-" % c.lower()):
                o = load(k)
                o = o.get("observations") or o.get("points") or []
                r.log("  %s %d %s..%s" % (k.rsplit("/", 1)[1], len(o), o[:1], o[-1:]))
        for slug, w in (("ns-iceland", "yield"), ("ns-peru", "bono"), ("ns-philippines", "treasury"), ("ns-turkey", "bond"), ("ns-vietnam", "bond"), ("ns-imf-rates", "TUR")):
            d = load("data/warm/natstats/%s/series.json.gz" % slug)
            q = [(x["id"], x.get("title") or x.get("name"), len(x["obs"]), x["obs"][-1]) for x in d.get("series") or [] if w.lower() in json.dumps([x.get("title"), x.get("name"), x["id"]]).lower()]
            r.log("%s: %d series, %s" % (slug, len(d.get("series") or []), q[:12]))
        r.log("natstats slugs: %s" % sorted({k.split("/")[3] for k in keys("data/warm/natstats/", 300)}))
        # Peru's central bank data service (open, no key): the metadata list names its government bond yields
        for u in ("https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PD31895DD/json", "https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PD31894DD/json", "https://estadisticas.bcrp.gob.pe/estadisticas/series/metadata"):
            c, raw = get(u)
            r.log("%s -> %s %d %s" % (u, c, len(raw), raw[:300].decode("utf-8", "replace")))
            if u.endswith("metadata") and c == 200:
                t = raw.decode("latin-1", "replace")
                r.log("\n".join(x[:260] for x in t.splitlines() if "bono" in x.lower() and ("rendim" in x.lower() or "tasa" in x.lower()) and "diari" in x.lower())[:5000])


main()
