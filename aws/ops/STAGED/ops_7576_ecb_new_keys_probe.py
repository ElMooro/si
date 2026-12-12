#!/usr/bin/env python3
"""ops 7576 - read only: confirm the series keys that replace the euro-area series that stopped in late 2025.

Khalid, 2026-12-12: "On my favorites: Improve what needs to be improved and add whatever data needed to enrich the
engines ...". ops 7575 found the new HICP and INW dataflows (adjustment code 4D0 / 4F0). This lists HICP special
aggregates, the STBS (short-term business statistics) production/turnover keys for the euro area, ILM liability items,
TARGET balances, checks full history of each candidate (first and last period, unit, scale) and the Eurostat tables
with geo EA21. Writes only this report.
"""
from pathlib import Path
import csv
import io
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7576_ecb_new_keys_probe"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0 Safari/537.36"
API = "https://data-api.ecb.europa.eu/service/"


def get(url, accept="*/*", timeout=90):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def rows(key, extra="lastNObservations=1"):
    return list(csv.DictReader(io.StringIO(get(API + "data/%s?%s&format=csvdata" % (key, extra), "text/csv"))))


def ndims(flow):
    xml = get(API + "dataflow/ECB/%s?references=datastructure" % flow, "application/vnd.sdmx.structure+xml;version=2.1")
    dims = re.findall(r'<str:Dimension [^>]*id="([^"]+)"', xml)
    return dims


def full(r, key):
    try:
        rs = rows(key, "startPeriod=1990-01-01")
        rs = [x for x in rs if x.get("OBS_VALUE")]
        if not rs:
            r.log("%s: no rows" % key); return
        a, b = rs[0], rs[-1]
        r.log("%s: %d obs %s..%s last=%s unit=%s mult=%s | %s" % (key, len(rs), a["TIME_PERIOD"], b["TIME_PERIOD"], b["OBS_VALUE"],
              b.get("UNIT"), b.get("UNIT_MULT"), (b.get("TITLE") or "")[:70]))
    except Exception as e:  # noqa: BLE001
        r.log("%s: %s" % (key, str(e)[:100]))
    time.sleep(0.3)


def listing(r, key, pat=None, limit=60):
    try:
        rs = rows(key)
    except Exception as e:  # noqa: BLE001
        r.log("%s: %s" % (key, str(e)[:100])); return
    r.log("%s: %d series" % (key, len(rs)))
    n = 0
    for x in rs:
        k = x.get("KEY", "")
        if pat and not re.search(pat, k):
            continue
        r.log("    %s %s=%s %s" % (k, x.get("TIME_PERIOD"), x.get("OBS_VALUE"), (x.get("TITLE") or "")[:80]))
        n += 1
        if n >= limit:
            break


def eurostat(r, table, q):
    url = "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/%s?format=JSON&lang=EN&%s" % (table, q)
    try:
        j = json.loads(get(url, "application/json"))
        idx = j["dimension"]["time"]["category"]["index"]; vals = j["value"]
        inv = {p: per for per, p in idx.items()}
        pts = [(inv[int(k)], v) for k, v in sorted(vals.items(), key=lambda kv: int(kv[0]))]
        sizes = dict(zip(j["id"], j["size"]))
        r.log("%s %s: %d obs %s..%s last=%s sizes=%s" % (table, q, len(pts), pts[0][0] if pts else "-", pts[-1][0] if pts else "-",
              pts[-1][1] if pts else "-", sizes))
    except Exception as e:  # noqa: BLE001
        r.log("%s %s: %s" % (table, q, str(e)[:100]))
    time.sleep(0.3)


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7576 - ECB replacement keys")
        r.section("HICP special aggregates (letters in item code)")
        listing(r, "HICP/M.U2.N..4D0.ANR", r"\.N\.[A-Z]")
        for item in ("000000", "XEF000", "SERV00", "NRGY00", "FOOD00", "IGOODS", "XE0000", "GOODS0"):
            full(r, "HICP/M.U2.N.%s.4D0.ANR" % item)
        r.section("Negotiated wages")
        full(r, "INW/M.U2.N.INWR.000000.4F0.GY.IX")
        full(r, "INW/Q.U2.N.INWR.000000.4F0.GY.IX")
        r.section("STBS")
        try:
            dims = ndims("STBS"); r.log("STBS dims: %s" % dims)
            for area in ("I10", "U2", "I9"):
                key = ".".join(["M", area] + [""] * (len(dims) - 2))
                listing(r, "STBS/" + key, r"PROD|TOV", 40)
        except Exception as e:  # noqa: BLE001
            r.log("STBS: %s" % str(e)[:120])
        r.section("STS dims and euro-area listing")
        try:
            dims = ndims("STS"); r.log("STS dims: %s" % dims)
            listing(r, "STS/M.I10.Y..." , r"PROD|TOV", 40)
        except Exception as e:  # noqa: BLE001
            r.log("STS: %s" % str(e)[:120])
        r.section("ILM liabilities")
        listing(r, "ILM/W.U2.C..U2.EUR", None, 40)
        listing(r, "ILM/W.U2.C..Z5.Z01", None, 20)
        r.section("TARGET balances")
        listing(r, "TGB/M.DE....", None, 15)
        listing(r, "TGB/M.IT....", None, 15)
        r.section("Live replacements for legacy archives (full history)")
        for k in ("FM/D.U2.EUR.4F.KR.DFR.LEV", "EST/B.EU000A2X2A25.WT", "FM/M.U2.EUR.RT.MM.EURIBOR3MD_.HSTA",
                  "BSI/M.U2.Y.V.M30.X.I.U2.2300.Z01.A", "BSI/M.U2.Y.U.A20.A.I.U2.2250.Z01.A", "BSI/M.U2.Y.U.A20.A.I.U2.2240.Z01.A",
                  "YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_1Y", "YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_2Y", "YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_10Y",
                  "IRS/M.DE.L.L40.CI.0000.EUR.N.Z", "IRS/M.IT.L.L40.CI.0000.EUR.N.Z", "SPF/Q.U2.HICP.POINT.LT.Q.AVG",
                  "ILM/W.U2.C.L020200.U2.EUR", "ILM/W.U2.C.L020100.U2.EUR", "MNA/Q.Y.I10.W2.S1.S1.B.B1GQ._Z._Z._Z.EUR.LR.GY",
                  "MNA/Q.Y.I10.W2.S1.S1.B.B1GQ._Z._Z._Z.EUR.LR.GQ", "LFSI/M.I9.S.UNEHRT.TOTAL0.15_74.T", "LFSI/M.I10.S.UNEHRT.TOTAL0.15_74.T"):
            full(r, k)
        r.section("Eurostat EA21")
        eurostat(r, "ei_bssi_m_r2", "geo=EA21&indic=BS-ESI-I&s_adj=SA")
        for nace in ("B-D", "C", "MIG_ING", "MIG_CAG", "MIG_DCOG", "MIG_NDCOG", "MIG_NRG"):
            eurostat(r, "sts_inpr_m", "geo=EA21&nace_r2=%s&s_adj=SCA&unit=I21" % nace)
        eurostat(r, "sts_copr_m", "geo=EA21&nace_r2=F&s_adj=SCA&unit=I21&indic_bt=PRD")
        eurostat(r, "sts_trtu_m", "geo=EA21&nace_r2=G47&s_adj=SCA&unit=I21&indic_bt=VOL_SLS")
        eurostat(r, "sts_intv_m", "geo=EA21&nace_r2=B-D&s_adj=SCA&unit=I21&indic_bt=TOVT")
        eurostat(r, "sts_intv_m", "geo=EA21&nace_r2=C&s_adj=SCA&unit=I21")
        r.ok("probed")


if __name__ == "__main__":
    main()
