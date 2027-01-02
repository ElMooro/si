#!/usr/bin/env python3
"""ops 18011 - fifth pass over what is still open, with the Treasury, IMF, BIS, Bank of Japan and Eurostat files added: which publisher series carries the same numbers as each FRED series the platform uses (reads the publishers'
own public files; writes one private working file, data/warm/fred-direct/_match_us5.json.gz)."""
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
    with report("ops_18011_match_publishers_5") as r:
        t0 = time.time()
        fred = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key="data/warm/fred-direct/_fred_now.json.gz")["Body"].read()))
        fred = {k: v for k, v in fred.items() if len(v) >= 5}
        import build_map
        L = ROOT / "aws/ops/reports/latest"
        left = set(build_map.main([L / "ops_18006_match_publishers_2.md", L / "ops_18008_match_publishers_3.md", L / "ops_18009_match_publishers_4.md", L / "ops_18004_match_world.md"]))
        fred = {k: v for k, v in fred.items() if k in left}
        d = tempfile.mkdtemp()
        jobs = {}
        jobs.update({k: v[1] for k, v in M.EXTRA.items()})
        jobs["frb:G19"] = M.FILES["frb:G19"]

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
        s3.put_object(Bucket=B, Key="data/warm/fred-direct/_match_us5.json.gz", Body=gzip.compress(json.dumps(out).encode()), ContentType="application/gzip")
        r.section("result")
        good = {x for x, c in out.items() if c[0]["eq"] / c[0]["n"] >= 0.98}
        r.log("%d FRED series, %d with a candidate, %d equal on 98%% of shared dates or more; %d s" % (len(fred), len(out), len(good), time.time() - t0))
        r.section("matches: fred | file | id | scale | shared | equal | gap | fred first last | direct first last | bad | name")
        for x, c in sorted(out.items(), key=lambda t: (t[0] not in good, t[1][0]["file"], t[0])):
            b = c[0]
            r.lines.append("|".join(map(str, (x, b["file"], b["id"], b["scale"], b["n"], b["eq"], b["gap"], b["f"][0], b["f"][1], b["d"][0], b["d"][1], ",".join(b["bad"][-1:]), b["name"][:60]))))
        r.section("no candidate")
        r.lines.append(" ".join("%s:%s" % (x, o[-1][0][:7]) for x, o in sorted(fred.items()) if x not in out))
        r.section("a first look")
        import urllib.request
        for k in M.EXTRA:
            if k in files and k.split(":")[0] in ("dfa", "indeed", "zillow", "pwt", "partners", "h10", "dallas"):
                try:
                    x = {a: b for a, b in M.read(k, files[k])}
                    r.lines.append("- %s: %d series; %s" % (k, len(x), [(a, len(b), b[-2:]) for a, b in list(x.items())[:14]]))
                except Exception as e:  # noqa: BLE001
                    r.lines.append("- %s: %r" % (k, e))
        r.lines.append("FRED IGREA %s" % fred.get("IGREA", [])[-4:])
        for u in ("https://www.federalreserve.gov/releases/housedebt/default.htm", M.FD + "v1/accounting/tb/ofs2_estimated_ownership_treasury_securities?page[size]=30&sort=-record_date",
                  M.FD + "v1/accounting/tb/ofs1_distribution_federal_securities_class_investors_type_issues?page[size]=12&sort=-record_date", "https://download.bls.gov/pub/time.series/sm/", "https://www.census.gov/foreign-trade/balance/c5700.html"):
            try:
                with urllib.request.urlopen(urllib.request.Request(u, headers=M.UA), timeout=60) as x:
                    b = x.read().decode("latin-1")
                j = max(b.find("<table"), 0)
                r.lines.append("- %s: %d: %s" % (u[:90], len(b), " ".join(b[j:j + 3500].split())))
            except Exception as e:  # noqa: BLE001
                r.lines.append("- %s: %r" % (u[:90], e))


if __name__ == "__main__":
    main()
