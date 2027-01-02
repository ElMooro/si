#!/usr/bin/env python3
"""ops 18029 - look only: for each number that still comes through DBnomics, the same number at its publisher or in our copy of
the publisher's file, compared reading by reading (Khalid, 2026-12-25). Writes only the report."""
from pathlib import Path
import csv
import gzip
import io
import json
import re
import statistics as st
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import boto3

B, UA = "justhodl-dashboard-live", {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}
s3 = boto3.client("s3", region_name="us-east-1")
OLD = {"NZUP": ("OECD/DSD_LFS@DF_IALFS_UNE_Q/NZL.UNE.PS._Z.N._T.Y15T64._Z.Q", 1000), "JPUP": ("OECD/DF_TEST_MEI/JPN.LFUN74TT.STSA.Q", 1000), "EULTUR": ("OECD/DSD_REG_LABOUR@DF_LAB/A.CTRY.EA21._Z.UNE_LT_RATE.Y_GT15._T.PT_LF_SUB", 1),
       "LUBR": ("OECD/DSD_SMEE_FINANCING@DF_SMEE_SCOREBOARD/LUX.BANKRUPTCIES._Z.T.NEW.ENT._Z", 1), "ALRSYY": ("Eurostat/sts_trtu_m/M.NETTUR.G47.CA.PCH_SM.AL", 1), "FIWM": ("Eurostat/STS_INLB_Q/Q.WAGE.C.NSA.I21.FI", 1),
       "BNINTR": ("IMF/MFS/M.BN.FILR_PA", 1), "NAINTR": ("IMF/MFS/M.NA.FIBFR_PA", 1), "MTCU": ("BUBA/BBXS1/Q.MT.S.EUBUCS.MANU.MAN013.TT.PCT.I00", 1), "KWCOP": ("EIA/STEO/COPR_KU.Q", 1),
       "swiss_reserves": ("IMF/IFS/M.CH.RAFA_USD", 1), "ea_reserves": ("IMF/IFS/M.U2.RAFA_USD", 1)}
O = "https://sdmx.oecd.org/public/rest/data/"
E = "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/%s?format=SDMX-CSV"
WEB = {"NZUP": [O + "OECD.SDD.TPS,DSD_LFS@DF_IALFS_INDIC,1.0/NZL.UNE.PS._Z.N._T.Y15T64._Z.Q?format=csvfile"],
       "JPUP": [O + "OECD.SDD.TPS,DSD_LFS@DF_IALFS_INDIC,1.0/JPN.UNE.PS._Z.Y._T.Y_GE15._Z.Q?format=csvfile", O + "OECD.SDD.TPS,DSD_LFS@DF_IALFS_INDIC,1.0/JPN.UNE.PS._Z.Y._T.Y15T74._Z.Q?format=csvfile"],
       "EULTUR": [O + "OECD.CFE.EDS,DSD_REG_LABOUR@DF_LAB,/A.CTRY.EA21._Z.UNE_LT_RATE.Y_GT15._T.PT_LF_SUB?format=csvfile", E % "une_ltu_a/A.Y15-74.LTU.PC_ACT.T.EA20", E % "une_ltu_a/A.Y15-74.LTU.PC_ACT.T.EA21"],
       "LUBR": [O + "OECD.CFE.SMES,DSD_SMEE_FINANCING@DF_SMEE_SCOREBOARD,/LUX.BANKRUPTCIES._Z.T.NEW.ENT._Z?format=csvfile"],
       "ALRSYY": [E % "sts_trtu_m/M.NETTUR.G47.CA.PCH_SM.AL", E % "sts_trtu_m/M.VOL_SLS.G47.CA.PCH_SM.AL"], "FIWM": [E % "sts_inlb_q/Q.WAGE.C.NSA.I21.FI"],
       "MTCU": [E % "ei_bsin_q_r2/Q.BS-ICU-PC.SA.MT", E % "ei_bsin_q_r2/Q.SA.BS-ICU-PC.MT"]}


def get(u):
    with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=90) as r:
        return r.read()


def period(p):
    g = re.fullmatch(r"(\d{4})-?M?(\d{2})", p)
    if g:
        return "%s-%s-01" % g.groups()
    g = re.fullmatch(r"(\d{4})-?Q([1-4])", p)
    return "%s-%02d-01" % (g.group(1), 3 * int(g.group(2)) - 2) if g else p[:4] + "-01-01"


def doc(k):
    b = s3.get_object(Bucket=B, Key=k)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def main():
    from ops_report import report
    with report("ops_18029_direct_instead_of_dbnomics") as r:
        L, old = r.lines, {}
        for k, (sid, _) in OLD.items():
            try:
                d = json.loads(get("https://api.db.nomics.world/v22/series/%s?observations=1" % urllib.parse.quote(sid, safe="/@.-_")))["series"]["docs"][0]
                old[k] = {period(p): float(v) for p, v in zip(d["period"], d["value"]) if isinstance(v, (int, float))}
                L.append("- old %s: %d readings, last %s %s" % (k, len(old[k]), max(old[k]), old[k][max(old[k])]))
            except Exception as e:  # noqa: BLE001
                L.append("- old %s: %s" % (k, str(e)[:100]))

        def side(k, name, new):
            if k not in old or not new:
                return
            both = [(old[k][d], v) for d, v in new.items() if d in old[k]]
            eq = sum(1 for a, b in both if abs(a - b) <= 0.002 * abs(a) + 1e-9)
            co = round(st.correlation([a for a, _ in both], [b for _, b in both]), 4) if len(both) > 4 and len({a for a, _ in both}) > 1 and len({b for _, b in both}) > 1 else None
            L.append("%s|%s|shared %d|equal %d|corr %s|from %s|last %s %s|old then %s" % (k, name, len(both), eq, co, min(new), max(new), new[max(new)], both[-1] if both else None))
        r.section("at the publisher")
        for k, us in WEB.items():
            for u in us:
                try:
                    rows = list(csv.DictReader(io.StringIO(get(u).decode("utf-8-sig", "replace"))))
                    side(k, u.split("/data/")[1][:150], {period(x["TIME_PERIOD"]): float(x["OBS_VALUE"]) for x in rows if x.get("OBS_VALUE") not in (None, "", "NaN")})
                except Exception as e:  # noqa: BLE001
                    L.append("- %s %s: %s" % (k, u.split("/data/")[1][:90], str(e)[:90]))
        r.section("our own copy of the IMF's file")
        want = {}
        rows = doc("data/library/x/ns-imf-money/list.json.gz")
        rows = rows if isinstance(rows, list) else rows.get("rows") or rows.get("series") or next(v for v in rows.values() if isinstance(v, list))
        for x in rows:
            n = str(x[1])
            for k, rx in (("BNINTR", r"^Brunei.*rate"), ("NAINTR", r"^Namibia.*rate"), ("swiss_reserves", r"^Switzerland.*(reserve|gold)"), ("ea_reserves", r"^Euro [Aa]rea.*(reserve|gold)")):
                if re.search(rx, n, re.I) and str(x[0]).endswith(".M"):
                    want[x[0]] = (k, n)
        L.append("- %d candidates" % len(want))
        for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix="data/library/x/ns-imf-money/s/"):
            for o in pg.get("Contents", []):
                d = doc(o["Key"])
                for i in want:
                    if i in d:
                        k, n = want[i]
                        side(k, i + " " + n, {a[0]: a[1] for a in d[i]["o"] if a[1] is not None})


if __name__ == "__main__":
    main()
