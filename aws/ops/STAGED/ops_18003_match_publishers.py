#!/usr/bin/env python3
"""ops 18003 - which publisher series carries the same numbers as each FRED series the platform uses (reads the publishers'
own public files; writes one private working file, data/warm/fred-direct/_match_us.json.gz)."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts" / "direct_sources"))
import boto3
import match as M

B = "justhodl-dashboard-live"
s3 = boto3.client("s3", region_name="us-east-1")


def main():
    from ops_report import report
    with report("ops_18003_match_publishers") as r:
        t0 = time.time()
        fred = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key="data/warm/fred-direct/_fred_now.json.gz")["Body"].read()))
        fred = {k: v for k, v in fred.items() if len(v) >= 5}
        d = tempfile.mkdtemp()
        jobs = dict(M.FILES)
        jobs.update(M.bls_files())
        files = {}
        r.section("files")
        with ThreadPoolExecutor(8) as ex:
            for k, p, n in ex.map(M.fetch, [(k, u, d) for k, u in jobs.items()]):
                if p:
                    files[k] = p
                else:
                    r.warn("%s: %s" % (k, n))
        r.log("%d of %d files, %d MB, %d s" % (len(files), len(jobs), sum(Path(p).stat().st_size for p in files.values()) // 1000000, time.time() - t0))
        out = M.run(fred, files, log=lambda s: r.lines.append(s))
        s3.put_object(Bucket=B, Key="data/warm/fred-direct/_match_us.json.gz", Body=gzip.compress(json.dumps(out).encode()), ContentType="application/gzip")
        r.section("result")
        good = {x for x, c in out.items() if c[0]["eq"] / c[0]["n"] >= 0.98}
        r.log("%d FRED series, %d with a candidate, %d equal on 98%% of shared dates or more; %d s" % (len(fred), len(out), len(good), time.time() - t0))
        r.section("matches: fred | file | id | scale | shared | equal | gap | fred first last | direct first last | bad | name")
        for x, c in sorted(out.items(), key=lambda t: (t[0] not in good, t[1][0]["file"], t[0])):
            b = c[0]
            r.lines.append("|".join(map(str, (x, b["file"], b["id"], b["scale"], b["n"], b["eq"], b["gap"], b["f"][0], b["f"][1], b["d"][0], b["d"][1], ",".join(b["bad"][-1:]), b["name"][:60]))))
        r.section("no candidate")
        r.lines.append(" ".join("%s:%s" % (x, o[-1][0][:7]) for x, o in sorted(fred.items()) if x not in out))


if __name__ == "__main__":
    main()
