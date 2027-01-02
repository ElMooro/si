#!/usr/bin/env python3
"""ops 18027 - look only: which numbers still reach the system through DBnomics or the paused Trading Economics feed, how old
they are, and what the original publishers' own libraries hold for them (Khalid, 2026-12-25). Writes only the report."""
from collections import Counter
from pathlib import Path
import gzip
import json
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import boto3

B = "justhodl-dashboard-live"
s3 = boto3.client("s3", region_name="us-east-1")


def doc(k):
    b = s3.get_object(Bucket=B, Key=k)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def main():
    from ops_report import report
    with report("ops_18027_other_middlemen") as r:
        L = r.lines
        r.section("chart symbols wired by hand, by kind")
        m = doc("data/warm/free-lanes/alias-map.json")
        rows = m.get("ids") or m.get("aliases") or m.get("map") or m
        c = Counter(str((v or {}).get("kind")) for v in rows.values() if isinstance(v, dict))
        L.append("- %s; top keys %s" % (dict(c), list(m)[:8]))
        L += ["- %s %s" % (k, json.dumps(v)[:260]) for k, v in rows.items() if isinstance(v, dict) and v.get("kind") == "dbnomics"]
        r.section("canary grid")
        for k in ("data/canary-grid.json",):
            t = json.dumps(doc(k))
            for w in ("swiss_reserves", "ea_reserves"):
                for g in list(re.finditer(w, t))[:3]:
                    L.append("- %s" % t[max(0, g.start() - 60):g.start() + 420])
        r.section("DBnomics today")
        for u in ("IMF/IFS/M.CH.RAFA_USD", "IMF/IRFCL/M.CH.RAFA_USD", "IMF/IFS/M.U2.RAFA_USD", "IMF/IRFCL/M.U2.RAFA_USD", "NBS/A_A0L08?limit=2"):
            try:
                q = "https://api.db.nomics.world/v22/series/" + u + ("&" if "?" in u else "?") + "observations=1"
                d = json.loads(urllib.request.urlopen(urllib.request.Request(q, headers={"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}), timeout=60).read())["series"]["docs"]
                L += ["- %s: %s %s %s" % (u, x.get("series_code"), x["period"][-3:], x["value"][-3:]) for x in d[:2]]
            except Exception as e:  # noqa: BLE001
                L.append("- %s: %s" % (u, str(e)[:120]))
        r.section("reserve assets in our own libraries")
        for pre in ("data/library/snb/", "data/library/ecb/", "data/library/imf/", "data/library/x/"):
            p = s3.list_objects_v2(Bucket=B, Prefix=pre, Delimiter="/")
            L.append("- %s: %s %s" % (pre, [x["Prefix"].split("/")[-2] for x in p.get("CommonPrefixes", [])][:90], [x["Key"].split("/")[-1] for x in p.get("Contents", [])][:12]))
        for slug in ("snb", "ns-imf-money", "ecb", "imf"):
            n = 0
            for pre in ("data/library/%s/" % slug, "data/library/x/%s/" % slug):
                for o in (x for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=pre) for x in pg.get("Contents", [])):
                    if "/s/" in o["Key"] or o["Size"] > 60_000_000 or n >= 14:
                        continue
                    try:
                        t = json.dumps(doc(o["Key"]))
                    except Exception:  # noqa: BLE001
                        continue
                    for g in re.finditer(r"(?i)reserve assets|official reserve|foreign currency reserves|currency reserves", t):
                        n += 1
                        if n < 14:
                            L.append("- %s: %s" % (o["Key"], t[max(0, g.start() - 160):g.start() + 160].replace("\n", " ")))
        r.section("Trading Economics readers")
        for k in ("data/te-feed.json",):
            try:
                d = doc(k)
                L.append("- %s %s" % (k, json.dumps({a: (b if not isinstance(b, (dict, list)) else len(b)) for a, b in d.items()})[:500]))
            except Exception as e:  # noqa: BLE001
                L.append("- %s: %s" % (k, str(e)[:100]))


if __name__ == "__main__":
    main()
