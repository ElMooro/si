#!/usr/bin/env python3
"""ops 18008 - third pass over what is still open, with the Treasury, IMF, BIS, Bank of Japan and Eurostat files added: which publisher series carries the same numbers as each FRED series the platform uses (reads the publishers'
own public files; writes one private working file, data/warm/fred-direct/_match_us3.json.gz)."""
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
    with report("ops_18008_match_publishers_3") as r:
        t0 = time.time()
        fred = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key="data/warm/fred-direct/_fred_now.json.gz")["Body"].read()))
        fred = {k: v for k, v in fred.items() if len(v) >= 5}
        import build_map
        L = ROOT / "aws/ops/reports/latest"
        left = set(build_map.main([L / "ops_18006_match_publishers_2.md", L / "ops_18004_match_world.md"]))
        fred = {k: v for k, v in fred.items() if k in left}
        d = tempfile.mkdtemp()
        jobs = dict(M.FILES)
        jobs.update(M.bls_files())
        jobs.update({k: v[1] for k, v in M.EXTRA.items()})
        jobs.update({k: v for k, v in M.WORLD.items() if k.startswith(("oecd", "ecb"))})
        files = {}
        r.section("files")
        import re as _re
        from urllib.parse import urljoin
        for u in ("https://www.clevelandfed.org/indicators-and-data/median-cpi", "https://www.clevelandfed.org/indicators-and-data/inflation-expectations", "https://www.atlantafed.org/research/inflationproject/stickyprice",
                  "https://www.dallasfed.org/research/pce", "https://www.dallasfed.org/research/econdata/govdebt", "https://data.bts.gov/api/views/bw6n-ddqk.json", "https://www.policyuncertainty.com/global_monthly.html",
                  "https://www.policyuncertainty.com/equity_uncert.html", "https://www.atlantafed.org/chcs/wage-growth-tracker", "https://www.bea.gov/data/gdp/gross-domestic-product", "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/prc_hicp_minr"):
            try:
                p = str(Path(d) / "page")
                k, got, n = M.fetch(("page", u, d))
                t = open(got, encoding="utf-8", errors="replace").read() if got else ""
                ln = sorted({urljoin(u, x) for x in _re.findall(r'["\\'(]([^"\\'()\s]+\.(?:csv|xlsx?|zip)[^"\\'()\s]*)', t, _re.I)})
                r.lines.append("- page %s: %s bytes: %s" % (u, n, " ; ".join(ln)[:1500] or t[:600].replace("\n", " ")))
            except Exception as e:  # noqa: BLE001
                r.lines.append("- page %s: %r" % (u, e))
        with ThreadPoolExecutor(8) as ex:
            for k, p, n in ex.map(M.fetch, [(k, u, d) for k, u in jobs.items()]):
                if p:
                    files[k] = p
                else:
                    r.warn("%s: %s" % (k, n))
        r.log("%d of %d files, %d MB, %d s" % (len(files), len(jobs), sum(Path(p).stat().st_size for p in files.values()) // 1000000, time.time() - t0))
        out = M.run(fred, files, log=lambda s: r.lines.append(s))
        s3.put_object(Bucket=B, Key="data/warm/fred-direct/_match_us3.json.gz", Body=gzip.compress(json.dumps(out).encode()), ContentType="application/gzip")
        r.section("a first look at the workbooks and at the releases that gave nothing")
        for k in sorted(files):
            raw = open(files[k], "rb").read() if k in M.EXTRA or k.startswith("census") or k == "frb:H10" else b""
            if k in M.EXTRA and M.EXTRA[k][0] in ("book", "hqm"):
                try:
                    for nm, rows in list(M.R.sheets(raw).items())[:8]:
                        r.lines.append("- %s / %s: %s" % (k, nm, " // ".join(str([str(c)[:18] for c in x[:9]]) for x in rows[:9])))
                except Exception as e:  # noqa: BLE001
                    r.lines.append("- %s: %r" % (k, e))
            elif k in M.EXTRA:
                r.lines.append("- %s: %r" % (k, raw[:400]))
            elif raw[:2] == b"PK":
                import io
                import zipfile
                z = zipfile.ZipFile(io.BytesIO(raw))
                n = z.namelist()
                if k == "frb:H10":
                    nm = {}
                    list(M.R.frb(raw, set(), nm)) or list(M.R.frb(raw, None, nm))
                    r.lines.append("- H10 names: %s" % " ; ".join("%s %s" % (a, b[2][:60]) for a, b in sorted(nm.items()) if "JRX" in a))
                if k in ("census:M3", "census:FTD", "census:BFS", "census:FTDADV"):
                    t = z.read(next(x for x in n if x.lower().endswith(".csv"))).decode("utf-8", "replace")
                    i = t.find("DATA\n") if "DATA\n" in t else t.find("DATA\r")
                    r.lines.append("- %s %s: %r ... %r" % (k, n[:4], t[:900], t[i:i + 200]))
            else:
                if raw:
                    r.lines.append("- %s: %r" % (k, raw[:200]))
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
