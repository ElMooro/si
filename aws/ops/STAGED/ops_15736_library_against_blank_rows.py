#!/usr/bin/env python3
"""ops 15736 (second use) - READ-ONLY: crude oil output of each country in the EIA library JustHodl already banks, against the crude production rows still
blank on the watchlist (values in barrels a day)."""
import gzip
import json
import pathlib
import re
import sys
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
R = "data/library/eia/"
WANT = {"AECOP": ("emirates", 4008000), "BRCOP": ("brazil", 4614856.674), "CACOP": ("canada", 5142275.903), "CNCOP": ("china", 4340000), "IQCOP": ("iraq", 4888000), "IRCOP": ("iran", 1914000), "RUCOP": ("russia", 9281830.484),
        "SACOP": ("saudi", 10563000), "USCOP": ("u.s.|united states", 13991000)}


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=20))

    def get(k):
        b = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report("ops_15736_library_against_blank_rows") as r:
        routes = get(R + "leaves.json")["routes"]
        pick = [k for k in routes if re.search(r"international|steo|petroleum/crd|petroleum/sum|total-energy", k)]
        r.log("routes %s" % [(k, routes[k].get("status"), routes[k].get("shards"), routes[k].get("series")) for k in pick][:40])
        keys = []
        for k in pick:
            p = R + "s/" + re.sub(r"[^A-Za-z0-9._-]+", "_", k.strip("/")) + "/"
            got = [o["Key"] for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=p) for o in pg.get("Contents", [])]
            r.log("%s %d files" % (p, len(got)))
            keys += got

        def one(key):
            out = []
            for sid, s in get(key).items():
                n = (s.get("n") or "").lower()
                if "crude" not in n and "petroleum" not in n or "produc" not in n and "supply" not in n:
                    continue
                o = [x for x in s.get("o") or [] if isinstance(x[1], (int, float)) and str(x[0]) <= "2026-12-31"][-14:]
                for tk, (rx, t) in WANT.items():
                    if re.search(rx, n):
                        for d, v in o:
                            if v and any(abs(v * m - t) <= t * 1e-3 for m in (1, 1e3, 1e6)):
                                out.append((tk, "%s | %s | %s %s | %s %s | last %s" % (sid, s.get("n"), s.get("u"), s.get("f"), d, v, o[-1])))
                                break
            return out
        with ThreadPoolExecutor(12) as ex:
            hits = sorted(h for x in ex.map(one, keys) for h in x)
        C = {"AE": "ARE", "BR": "BRA", "CA": "CAN", "CN": "CHN", "IQ": "IRQ", "IR": "IRN", "RU": "RUS", "SA": "SAU"}
        for key in [k for k in keys if "/international/" in k]:
            for sid, s in get(key).items():
                for cc, iso in C.items():
                    if sid == "eia:international:1.%s.c.57" % iso:
                        r.log("%sCOP TradingView %s | %s | %s %s | from %s | %s" % (cc, WANT[cc + "COP"][1] / 1000, s.get("n"), s.get("u"), s.get("f"), (s.get("o") or [["?"]])[0][0], (s.get("o") or [])[-8:]))
        for h in hits[:120]:
            r.log("%s %s" % h)
        r.ok("%d hits" % len(hits))


if __name__ == "__main__":
    main()
