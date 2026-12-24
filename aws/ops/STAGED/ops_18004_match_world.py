#!/usr/bin/env python3
"""ops 18004 - the same comparison against (a) every series the platform already banks from publishers directly (the data
library) and (b) the OECD, World Bank, BIS, ECB, Eurostat and EIA public files. Writes one private working file."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts" / "direct_sources"))
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-provider-series/source"))      # the bundled xlrd
import boto3
from botocore.config import Config
import match as M

B, X = "justhodl-dashboard-live", "data/library/x/"
s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=32))


def main():
    from ops_report import report
    with report("ops_18004_match_world") as r:
        t0 = time.time()
        fred = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key="data/warm/fred-direct/_fred_now.json.gz")["Body"].read()))
        fred = {k: v for k, v in fred.items() if len(v) >= 5}
        d, files = tempfile.mkdtemp(), {}
        r.section("files")
        keys, tok = [], None
        while True:
            q = s3.list_objects_v2(Bucket=B, Prefix=X, **({"ContinuationToken": tok} if tok else {}))
            keys += [(o["Key"], o["Size"]) for o in q.get("Contents") or [] if "/s/" in o["Key"] and o["Key"][len(X):].split("/")[0] not in M.LIB_SKIP]
            tok = q.get("NextContinuationToken")
            if not tok:
                break
        r.log("library: %d files, %d MB" % (len(keys), sum(k[1] for k in keys) // 1000000))

        def down(k):
            slug, n = k[len(X):].split("/")[0], k.rsplit("/", 1)[-1].split(".")[0]
            p = "%s/lib_%s_%s" % (d, slug, n)
            Path(p).write_bytes(s3.get_object(Bucket=B, Key=k)["Body"].read())
            return "lib:%s#%s" % (slug, n), p
        with ThreadPoolExecutor(24) as ex:
            files.update(ex.map(down, [k for k, _ in keys]))
        with ThreadPoolExecutor(5) as ex:
            for k, p, n in ex.map(M.fetch, [(k, u, d) for k, u in M.WORLD.items()]):
                if p:
                    files[k] = p
                    r.lines.append("%s %d kB" % (k, n // 1000))
                else:
                    r.warn("%s: %s" % (k, n))
        r.log("%d files, %d s" % (len(files), time.time() - t0))
        errs = []
        out = M.run(fred, files, log=lambda s: errs.append(s) if not s.startswith("lib:") or "rror" in s else None)
        r.lines += errs
        s3.put_object(Bucket=B, Key="data/warm/fred-direct/_match_world.json.gz", Body=gzip.compress(json.dumps(out).encode()), ContentType="application/gzip")
        good = {x for x, c in out.items() if c[0]["eq"] / c[0]["n"] >= 0.98}
        r.section("matches: fred | file | id | scale | shared | equal | gap | fred first last | direct first last | bad | name")
        r.log("%d FRED series, %d with a candidate, %d equal on 98%% or more; %d s" % (len(fred), len(out), len(good), time.time() - t0))
        for x, c in sorted(out.items(), key=lambda t: (t[0] not in good, t[1][0]["file"].split("#")[0], t[0])):
            b = c[0]
            r.lines.append("|".join(map(str, (x, b["file"], b["id"], b["scale"], b["n"], b["eq"], b["gap"], b["f"][0], b["f"][1], b["d"][0], b["d"][1], ",".join(b["bad"][-1:]), b["name"][:60]))))
        r.section("no candidate")
        r.lines.append(" ".join("%s:%s" % (x, o[-1][0][:7]) for x, o in sorted(fred.items()) if x not in out))


if __name__ == "__main__":
    main()
