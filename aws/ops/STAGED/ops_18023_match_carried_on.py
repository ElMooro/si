#!/usr/bin/env python3
"""ops 18023 - for the numbers that still come only from FRED: which series of the newly found publisher files carries the same
numbers, and which continues a FRED copy that has stopped (same country, same movements). Reads public files; writes one
private working file, data/warm/fred-direct/_match_more.json.gz, and the report."""
from pathlib import Path
import gzip
import io
import json
import re
import statistics as st
import sys
import tempfile
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts" / "direct_sources"))
import boto3
import match as M
R = M.R
B = "justhodl-dashboard-live"
s3 = boto3.client("s3", region_name="us-east-1")
O = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.%s?format=csvfile"
OECD = {"oecd:KEI": M.WORLD["oecd:KEI"], "oecd:CLI": M.WORLD["oecd:CLI"], "oecd:BTS": M.WORLD["oecd:BTS"], "oecd:INDSERV": M.WORLD["oecd:INDSERV"], "oecd:UNE": M.WORLD["oecd:UNE"],
        "oecd:CS": O % "STES,DSD_STES@DF_CS,4.0/all", "oecd:MONAGG": O % "STES,DSD_STES@DF_MONAGG,4.0/all", "oecd:IMTS": O % "TPS,DSD_IMTS@DF_IMTS,1.0/all",
        "oecd:REGUN": O % "TPS,DSD_OLAB@DF_OIALAB_INDIC,1.1/all", "oecd:LFS": O % "TPS,DSD_LFS@DF_IALFS_INDIC,1.0/all", "oecd:CPIM": O % "TPS,DSD_PRICES@DF_PRICES_ALL,1.0/.M+Q.N.CPI.PA._T+_TXCP01_NRG.N.G1",
        "oecd:CPIY": M.WORLD["oecd:CPI"], "oecd:FINMARK": M.WORLD["oecd:FINMARK"], "oecd:BOP": O % "TPS,DSD_BOP@DF_BOP,1.1/.......Q...?startPeriod=2000".replace("?startPeriod=2000", "")}
PAGES = {"fdic:qbp": ("https://www.fdic.gov/quarterly-banking-profile/quarterly-banking-profile-q4-2025", r'href="([^"]*time-series[^"]*\.xlsx)"'),
         "kcfed:lmci": ("https://www.kansascityfed.org/data-and-trends/labor-market-conditions-indicators/", r'href="([^"]*lmcicharts[^"]*\.xlsx)"')}
BOOKS = {"dallas:twvd": "https://www.dallasfed.org/~/media/documents/research/econdata/twvd/rtwvd-web.xlsx", "census:price": "https://www.census.gov/construction/nrs/xls/price_cust.xlsx",
         "dallas:pce": M.EXTRA["dallas:pce"][1]}
ISO2 = dict(zip("AT AU BE BR CA CH CL CN CZ DE DK EE ES EZ FI FR GB GR HU ID IN IT JP KR LU MX NL NO NZ PL PT SE SI SK US ZA RU TR IE IL LV LT IS CO CR".split(),
                "AUT AUS BEL BRA CAN CHE CHL CHN CZE DEU DNK EST ESP EA FIN FRA GBR GRC HUN IDN IND ITA JPN KOR LUX MEX NLD NOR NZL POL PRT SWE SVN SVK USA ZAF RUS TUR IRL ISR LVA LTU ISL COL CRI".split()))
ISO3 = set(ISO2.values())


def country(s):
    for rx in (r"^([A-Z]{3})(?:LOLI|PROIN|PRMN|PRIN|SLRT|LORS|GDPN|GFCF|PFCE|BCAB|SARTM)", r"\d\d([A-Z]{2})[MQA]\d", r"TT([A-Z]{2})[MQA]\d", r"TI([A-Z]{2})[MQA]\d", r"GG(?:GDTA|GDTP)([A-Z]{2})A"):
        g = re.search(rx, s)
        if g:
            c = g.group(1)
            c = ISO2.get(c, c)
            return "EA" if c.startswith("EA") else c
    return None


def get(u):
    with urllib.request.urlopen(urllib.request.Request(u, headers=M.UA), timeout=400) as r:
        return r.read()


def like(f, d):
    """how alike two series are on their shared days: level ratio, its spread, and the correlation of levels."""
    y = dict(map(tuple, d))
    x = [(a, b, y[a]) for a, b in f if a in y][-240:]
    if len(x) < 24:
        return None
    a, b = [i[1] for i in x], [i[2] for i in x]
    if st.pstdev(a) == 0 or st.pstdev(b) == 0:
        return None
    q = [p / z for p, z in zip(a, b) if z]
    ratio = st.median(q) if q else 0
    if not ratio:
        return None
    gap = st.median(abs(p - ratio * z) for p, z in zip(a, b)) / (st.pstdev(a) or 1)
    raw = st.median(abs(p - z) for p, z in zip(a, b)) / (st.pstdev(a) or 1)
    return {"corr": round(st.correlation(a, b), 5), "ratio": round(ratio, 6), "gap": round(gap, 4), "raw": round(raw, 4), "n": len(x), "d0": d[0][0], "d1": d[-1][0], "last": d[-1][1]}


def main():
    from ops_report import report
    with report("ops_18023_match_carried_on") as r:
        say, t0 = r.lines.append, time.time()
        fred = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key="data/warm/fred-direct/_fred_now.json.gz")["Body"].read()))
        m = json.loads((ROOT / "aws/lambdas/justhodl-direct-sources/source/ds_map.json").read_text())
        have = set(m["series"]) | set(m["calc"]) | {s for g in m["refused"] + m["none"] for s in g["ids"]}
        left = {k: v for k, v in fred.items() if k not in have and len(v) >= 5}
        r.log("%d series still only on FRED" % len(left))
        d, files = tempfile.mkdtemp(), {}
        jobs = dict(OECD, **BOOKS)
        jobs["pwt:data"] = M.EXTRA["pwt:data"][1]
        for k, (u, rx) in PAGES.items():
            try:
                g = re.search(rx, get(u).decode("utf-8", "replace"))
                jobs[k] = urllib.parse.urljoin(u, g.group(1))
            except Exception as e:  # noqa: BLE001
                say("- %s: %r" % (k, e))
        r.section("files")
        for k, u in jobs.items():
            try:
                b = get(u)
                p = "%s/%s" % (d, k.replace(":", "_"))
                open(p, "wb").write(b)
                files[k] = p
                say("- %s: %d KB, %d s" % (k, len(b) // 1000, time.time() - t0))
            except Exception as e:  # noqa: BLE001
                say("- %s: %r" % (k, e))
            if k.startswith("oecd"):
                time.sleep(2)
        for k in list(BOOKS) + list(PAGES):
            M.EXTRA[k] = ("book", "", {}, None)
        r.section("equal")
        out = M.run(left, files, log=say)
        for x, c in sorted(out.items(), key=lambda t: (-t[1][0]["eq"] / t[1][0]["n"], t[0])):
            b = c[0]
            say("|".join(map(str, (x, b["file"], b["id"], b["scale"], b["n"], b["eq"], b["gap"], b["f"][0], b["f"][1], b["d"][0], b["d"][1], ",".join(b["bad"][-1:]), b["name"][:60]))))
        ok = {x for x, c in out.items() if c[0]["eq"] >= 0.98 * c[0]["n"]}
        r.section("carried on: fred | first last | then the closest of the same country")
        by = {}
        for x in left:
            c = country(x)
            if c and x not in ok:
                by.setdefault((c, M.freq(left[x])), []).append(x)
        best = {}
        for k in files:
            if not k.startswith("oecd"):
                continue
            n = 0
            for sid, o in M.read(k, files[k]):
                n += 1
                c = re.search(r"(?:^|\.)([A-Z]{3}|EA20|EA21|EA19)(?=\.)", sid + ".")
                c = "EA" if c and c.group(1).startswith("EA") else c and c.group(1)
                for x in by.get((c, M.freq(o)), ()):
                    z = like(left[x], o)
                    if z and z["corr"] > 0.97:
                        best.setdefault(x, []).append((min(z["gap"], z["raw"]), k, sid, z))
            say("- %s: %d series" % (k, n))
        for x in sorted(left):
            if x in ok or not country(x):
                continue
            v = sorted(best.get(x, []), key=lambda q: (q[0], q[2]))[:4]
            say("%s|%s %s|%s" % (x, left[x][0][0], left[x][-1][0], " || ".join("%s %s c%s r%s g%s w%s n%s %s..%s" % (k, s, z["corr"], z["ratio"], z["gap"], z["raw"], z["n"], z["d0"][:7], z["d1"][:7]) for _, k, s, z in v)))
        r.section("no country in the name")
        say(" ".join("%s:%s" % (x, left[x][-1][0][:7]) for x in sorted(left) if x not in ok and not country(x)))
        r.section("workbooks")
        for k in list(BOOKS) + list(PAGES):
            if k in files:
                try:
                    say("- %s: %s" % (k, [(n, len(v), [c for c in (v[0] if v else [])[:6]], [c for c in (v[6] if len(v) > 6 else [])[:8]]) for n, v in R.sheets(open(files[k], "rb").read()).items()][:12]))
                except Exception as e:  # noqa: BLE001
                    say("- %s: %r" % (k, e))
        s3.put_object(Bucket=B, Key="data/warm/fred-direct/_match_more.json.gz", Body=gzip.compress(json.dumps({"equal": out, "like": {x: sorted(v, key=lambda q: q[0])[:6] for x, v in best.items()}}).encode()), ContentType="application/gzip")
        r.log("%d s" % (time.time() - t0))


if __name__ == "__main__":
    main()
