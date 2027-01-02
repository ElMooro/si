#!/usr/bin/env python3
"""ops 15611 - the library list and the search files rebuilt once so today's new crypto series can be found now (Khalid, 2026-12-22).
Both run by themselves at 06:30 and 07:10 UTC; this is one extra run of each. Then the live search files are asked for four new series. Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    bad = 0
    with report("ops_15611_alts_search_list") as r:
        s3, lam = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1")

        def g(k):
            b = s3.get_object(Bucket=B, Key=k)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)

        def fresh(fn, key):
            t = datetime.now(timezone.utc)
            lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
            end = time.time() + 840
            while time.time() < end:
                time.sleep(8)
                if s3.head_object(Bucket=B, Key=key)["LastModified"] > t:
                    r.ok("%s wrote %s in %d s" % (fn, key, (datetime.now(timezone.utc) - t).total_seconds()))
                    return True
            r.fail("%s did not write %s" % (fn, key))
            return False
        ok = fresh("justhodl-data-library", "data/library/index.json") and fresh("justhodl-search-library", "data/search-lib/manifest.json")
        m = g("data/search-lib/manifest.json")
        base, split = m["base"], set(m["split"])

        def term(q):
            k = q[:3]
            while k in split and len(q) > len(k):
                k = q[:len(k) + 1]
            v = g(base + "t/%s.json" % k).get(q)
            v = g(base + "b/%s.json" % q) if v == 1 else v
            out, p = set(), -1
            for a in re.findall(r"(\d+)[a-z]", v or ""):
                p += int(a) + 1
                out.add(p)
            return out
        for q in ("altcoins beating bitcoin", "altcoin risk gauge", "dex volume solana", "liquidated gate"):
            hit = sorted(set.intersection(*[term(w) for w in q.split()]))
            rows = []
            for n in hit[:3]:
                rows.append(str(g(base + "d/%d.json" % (n // m["chunk"]))["r"][n % m["chunk"]])[:140])
            good = any("lib:" in x for x in rows)
            bad += not good
            (r.ok if good else r.fail)("search '%s': %d found, %s" % (q, len(hit), rows))
        bad += not ok
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
