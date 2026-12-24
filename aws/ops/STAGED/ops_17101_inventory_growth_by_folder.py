"""ops 17101 - READ-ONLY: the exact growth of the live bucket by folder, from S3's own daily inventory (every version and
delete marker), newest inventories compared with the ones before. ops 17100 (access log sample) points at the search
library: every rebuild writes a whole new folder and deletes the one before, and on a versioned bucket a delete keeps
the old file AND adds a marker, so each rebuild stays as about three rows. This counts it instead of estimating.
Folder names and counts only. Nothing is written but this report.
"""
from collections import Counter
from datetime import datetime, timezone
from multiprocessing import Pool
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PRIVATE = "justhodl-ops-private-857687956942"
GEN = re.compile(r"/g/\d{8}T\d{6}Z/")
_s3 = None


def s3c():
    global _s3
    if _s3 is None:
        import boto3
        from botocore.config import Config
        _s3 = boto3.client("s3", region_name="us-east-1", config=Config(retries={"max_attempts": 8, "mode": "standard"}, read_timeout=120))
    return _s3


def fam(key):
    p = key.split("%2F") if "%2F" in key else key.split("/")
    if len(p) == 1:
        return "(root)"
    return "/".join(p[:min(3 if p[0] != "audit-private" else 3, len(p) - 1)]) + "/"


def read(job):
    key, ik, il, im, iz, idt = job
    out, days, gens = Counter(), Counter(), Counter()
    raw = gzip.decompress(s3c().get_object(Bucket=PRIVATE, Key=key)["Body"].read()).decode("utf-8")
    cache = {}
    for line in raw.splitlines():
        c = line[1:-1].split('","')
        k = c[ik]
        d = k.rsplit("/", 1)[0] if "/" in k else k
        f = cache.get(d)
        if f is None:
            f = cache[d] = fam(k)
        st = "marker" if c[im] == "true" else "current" if c[il] == "true" else "old"
        out[(f, st)] += 1
        out[(f, "bytes")] += int(c[iz] or 0) if len(c) > iz and c[iz] else 0
        days[(c[idt][:10], st)] += 1
        if k.startswith("data/search-lib/g/"):
            gens[(k.split("/")[3], st)] += 1
    return out, days, gens


def main():
    from ops_report import report
    s3 = s3c()
    with report("ops_17101_inventory_growth_by_folder") as r:
        r.heading("ops 17101 - bucket growth by folder from S3 Inventory (read-only), %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        mans = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=PRIVATE, Prefix="inventory/justhodl-dashboard-live/"):
            mans += [o["Key"] for o in page.get("Contents", []) if o["Key"].endswith("/manifest.json")]
        by = {}
        for m in sorted(mans):
            by.setdefault(m.split("/")[-3], []).append(m)
        r.log("inventories: %s" % json.dumps({k: [x.split("/")[-2] for x in v[-5:]] for k, v in by.items()}))
        best = max(by.values(), key=len)[-4:]
        res = {}
        with Pool(4) as pool:
            for m in best:
                man = json.loads(s3.get_object(Bucket=PRIVATE, Key=m)["Body"].read())
                sch = [x.strip() for x in man["fileSchema"].split(",")]
                i = [sch.index(x) for x in ("Key", "IsLatest", "IsDeleteMarker", "Size", "LastModifiedDate")]
                tot, days, gens = Counter(), Counter(), Counter()
                for a, b, g in pool.imap_unordered(read, [(f["key"], *i) for f in man["files"]]):
                    tot.update(a)
                    days.update(b)
                    gens.update(g)
                stamp = m.split("/")[-2]
                res[stamp] = tot
                kinds = Counter()
                for (f, st), n in tot.items():
                    kinds[st] += n
                r.log("%s: current %s, old copies %s, delete markers %s, %.1f GB" % (stamp, *("{:,}".format(kinds[x]) for x in ("current", "old", "marker")), kinds["bytes"] / 2 ** 30))
        r.section("Search library in the newest inventory")
        sl = Counter()
        for (g, st), n in gens.items():
            sl[(g[:8], st)] += n
        for d in sorted({k[0] for k in sl}):
            r.log("%s: %d rebuilds, current %d, old copies %d, markers %d" % (d, len({g for g, _ in gens if g[:8] == d}), sl[(d, "current")], sl[(d, "old")], sl[(d, "marker")]))
        r.log("whole folder: %s rows" % "{:,}".format(sum(gens.values())))
        r.section("What the newest inventory holds by the day it was written")
        for d in sorted({k[0] for k in days})[-14:]:
            r.log("%s: current %s, old %s, markers %s" % (d, *("{:,}".format(days[(d, x)]) for x in ("current", "old", "marker"))))
        st = sorted(res)
        for a, b in zip(st, st[1:]):
            r.section("Growth %s -> %s" % (a, b))
            diff = Counter()
            for key in set(res[a]) | set(res[b]):
                if key[1] != "bytes":
                    diff[key[0]] += res[b][key] - res[a][key]
            r.log("all folders: %+d" % sum(diff.values()))
            for f, n in sorted(diff.items(), key=lambda t: -abs(t[1]))[:16]:
                r.log("%-58s %+9d  (current %+d, old %+d, markers %+d, %+.2f GB)" % (f, n, *(res[b][(f, x)] - res[a][(f, x)] for x in ("current", "old", "marker")), (res[b][(f, "bytes")] - res[a][(f, "bytes")]) / 2 ** 30))
        r.ok("read-only; nothing changed")
    sys.exit(0)


if __name__ == "__main__":
    main()
