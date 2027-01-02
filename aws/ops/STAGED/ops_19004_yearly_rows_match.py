#!/usr/bin/env python3
"""ops 19004 - read only: for every yearly change row of the metric vault, what the banked official series give (newest reading, and the same
month as the row's old reading, so that the measure can be proven equal), before any row is switched. Reads our own bucket only."""
from pathlib import Path
import gzip
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-national-stats" / "source"))
NAME, BUCKET = "ops_19004_yearly_rows_match", "justhodl-dashboard-live"


def main():
    import boto3
    import ns_places
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    a3 = next(v for k, v in vars(ns_places).items() if isinstance(v, dict) and "AFG" in v)
    two = json.loads((ROOT / "aws/lambdas/justhodl-unemployment/source/iso3_names.json").read_text())
    print("maps", type(a3), str(list(a3.items())[:2])[:200], str(two)[:200])

    def doc(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b), len(b)
    with report(NAME) as rep:
        S = {}
        for slug in ("ns-imf-prices", "ns-imf-gdp", "ns-imf-trade", "ns-japan"):
            t = time.time()
            d, n = doc("data/warm/natstats/%s/series.json.gz" % slug)
            for s in d["series"]:
                S[slug + "/" + s["id"]] = s
            print("bank", slug, n, len(d["series"]), round(time.time() - t, 1), json.dumps(d["series"][0])[:260])
        K = {}
        for k in S:
            m = re.match(r"ns-imf-(?:prices|gdp|trade)/([A-Z]{3})\.(CPI_T_YOY_PCH_PA_PT|PPI_YOY_PCH_PT|WPI_YOY_PCH_PT|IND_YOY_PCH_PT|C_YOY_PCH_PT|B1GQ_Q_NSA_XDC|B1GQ_Q_SA_XDC|MET00_TXG_FOB_XDC|XG_FOB_USD|IND00_AIP_IX)\.([MQ])$", k)
            if m:
                K.setdefault(m[2] + "." + m[3], {})[m[1]] = S[k]["obs"][-26:]
        print("K", json.dumps(K))
        for k in ("0703040400000030010.M", "0703010601010030000.M", "0703010601010090000.M", "0703010501010030000.M"):
            print("JPN", k, S["ns-japan/" + k]["name"], S["ns-japan/" + k]["obs"][-30:])
        for r in (doc("data/tradingview.json")[0].get("symbols") or []):
            if re.match(r"^[A-Z]{2}(IRYY|MPRYY|PPIYY|IPYY|GDPYY|EXPYY|RSYY)$", str(r.get("symbol"))):
                print("v", json.dumps([r["symbol"], r.get("status"), r.get("value"), r.get("observation_date") or r.get("asof"), r.get("source")]))
        lib, _ = doc("data/library/x/search.json.gz")
        lib = lib if isinstance(lib, list) else lib.get("rows") or []
        for r in lib:
            t = str(r[1]).lower()
            if re.search(r"retail (sales|trade|turnover)|turnover.*retail|sales.*retail", t) and str(r[5]) >= "2026-06" and r[3] in ("M", "Q") and len(t) < 130:
                print("retail", json.dumps(r, ensure_ascii=False)[:260])
            if re.search(r"switz|swiss", t) and re.search(r"industrial production|production index|secondary sector", t):
                print("swiss", json.dumps(r, ensure_ascii=False)[:260])
        cb, _ = doc("data/central-banks.json")
        print("cb", json.dumps({r.get("area"): [r.get("iso3"), r.get("cpi"), r.get("cpi_month")] for r in cb.get("rows") or []}))
        rep.kv(series=len(S))
    print("GREEN")


if __name__ == "__main__":
    main()
