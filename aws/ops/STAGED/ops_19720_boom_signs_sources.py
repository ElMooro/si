#!/usr/bin/env python3
"""ops 19720 - industry booms and busts (Khalid, Dec 30 2026 20:27 UTC: "We need to build engines and pages that would give us and edge and
intel to predict which stocks would.boom"): which free sources answer, how far back each goes, and what the system's own physical-economy
documents hold today.  Reads public files and our own documents; keeps the public files in the private boom-signs-bank/v1/in/."""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402
import store as S  # noqa: E402

FF = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/"
G17 = "https://www.federalreserve.gov/releases/g17/ipdisk/%s.txt"
BEA = "https://apps.bea.gov/industry/xls/io-annual/"
DOCS = """industry-cycle manufacturing port-cargo portwatch freight-pulse physical-economy boom-stage industry-boom bottleneck-boom trade-nowcast import-canary
korea-trade taiwan-revenue scarcity-radar supply-inflection commodity-monitor grid-queue backlog forward-orders peru-copper metals-miners theme-heat
opportunity-finder stock-order pick-models best-trades combined-score futures-curves energy-map readthrough supply-chain-graph""".split()


def shape(x, d=0):
    if isinstance(x, dict):
        return "{" + ", ".join("%s: %s" % (k, shape(v, d + 1)) if d < 1 else k for k, v in list(x.items())[:22]) + "}"
    if isinstance(x, list):
        return "[%d x %s]" % (len(x), shape(x[0], d + 1) if x and d < 2 else "")
    return str(x)[:40]


with report("ops_19720_boom_signs_sources") as r:
    r.heading("Industry booms and busts: sources")

    def part(name, f):
        try:
            r.log("%s: %s" % (name, f()))
        except Exception as ex:  # noqa: BLE001
            r.log("%s: NO (%s %s)" % (name, type(ex).__name__, str(ex)[:120]))

    for n in ("49_Industry_Portfolios_CSV.zip", "F-F_Research_Data_Factors_CSV.zip", "Siccodes49.zip"):
        part("french " + n, lambda: S.keep("in/" + n, S.web(FF + n)))
    for n in ("ip_sa", "utl_sa", "cap_sa"):
        part("g17 " + n, lambda: S.keep("in/g17_%s.txt" % n, S.web(G17 % n)))

    def pink():
        page = S.web("https://www.worldbank.org/en/research/commodity-markets").decode("utf8", "replace")
        return S.keep("in/pink.xlsx", S.web(re.search(r'https?://[^"\']*CMO-Historical-Data-Monthly\.xlsx', page).group(0)))
    part("world bank pink sheet", pink)

    def bea():
        page = S.web("https://www.bea.gov/industry/input-output-accounts-data").decode("utf8", "replace")
        return sorted(set(re.findall(r'href="([^"]+\.(?:xlsx|zip))"', page)))[:50]
    part("bea links", bea)
    for n in ("IOUse_Before_Redefinitions_PRO_DET.xlsx", "IOUse_After_Redefinitions_PRO_DET.xlsx", "CxI_TR_DET.xlsx"):
        part("bea " + n, lambda: S.keep("in/" + n, S.web(BEA + n, 240, tries=1)))
    for i, name in ((13, "g17"), (95, "m3"), (351, "philly"), (321, "empire"), (229, "construction spending"), (27, "housing starts")):
        def rel():
            out, off = [], 0
            while True:
                d = S.fred("release/series", release_id=i, limit=1000, offset=off)
                out += [[x[k] for k in ("id", "title", "frequency_short", "seasonal_adjustment_short", "observation_start", "observation_end")] for x in d["seriess"]]
                off += 1000
                if off >= d["count"]:
                    break
            S.keep("in/fred_release_%d.json" % i, out)
            return "%d series, e.g. %s" % (len(out), out[:3])
        part("fred release %s" % name, rel)
    for s in ("IPMAN", "A31SNO", "A33SUO", "IPG331S", "CAPUTLG331S", "CAPG331S", "PCU331331", "TRUCKD11", "NOCDFSA066MSFRBPHI", "CES3133100001"):
        def vint():
            v = S.fred("series/vintagedates", series_id=s, limit=10000)["vintage_dates"]
            return "%d versions from %s to %s" % (len(v), v[0], v[-1])
        part("versions kept of " + s, vint)
    for k in DOCS:
        def d():
            o = S.s3().head_object(Bucket=S.BUCKET, Key="data/%s.json" % k)
            x = S.doc("data/%s.json" % k)
            return "%s %s" % (str(o["LastModified"])[:16], shape(x)[:900])
        part("doc " + k, d)

    def tick():
        t = S.doc("sharadar-bank/tickers.json.gz")
        c = {n: i for i, n in enumerate(t["columns"])}
        rows = [x for x in t["rows"] if x[c["table"]] == "SEP" and str(x[c["category"]]).startswith(("Domestic Common", "ADR Common", "Canadian Common"))]
        n = {}
        for x in rows:
            a = n.setdefault(x[c["industry"]], [0, 0])
            a[0] += 1
            a[1] += x[c["isdelisted"]] in ("Y", True, "true")
        return "%d stocks; industry (ever, gone): %s" % (len(rows), "; ".join("%s %d/%d" % (k, *v) for k, v in sorted(n.items(), key=lambda z: str(z[0]))))
    part("stocks by industry", tick)
    for p in ("sharadar-bank/", "sharadar-bank/sf1/", "data/warm/", "data/warm/real-economy/"):
        part("list " + p, lambda: [x["Prefix"][len(p):] for x in S.s3().list_objects_v2(Bucket=S.BUCKET, Prefix=p, Delimiter="/").get("CommonPrefixes", [])])
