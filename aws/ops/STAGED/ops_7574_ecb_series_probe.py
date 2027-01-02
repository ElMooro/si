#!/usr/bin/env python3
"""ops 7574 - read only: why the euro-area series behind ecb.html stopped (industrial production since 2025-09, HICP
and Eurostat confidence since 2025-12, GDP failing), and which official keys carry them now.

Khalid, 2026-12-12: "On my favorites: Improve what needs to be improved and add whatever data needed to enrich the
engines ...". ops 7570 showed data/ecb-hist/gdp_yoy.json last written 2026-09-12; data/ecb-hist/_manifest.json
lists the stale series. Asks the ECB data API (wildcard keys, last observation only) and Eurostat. Also tries
official keys for series the page only has from a frozen archive (deposit rate, euro short-term rate, Euribor,
M3, core/energy/services HICP, yield curve, 10-year yields). Writes only this report.
"""
from pathlib import Path
import csv
import io
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7574_ecb_series_probe"
ECB = "https://data-api.ecb.europa.eu/service/data/"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0 Safari/537.36",
      "Accept": "text/csv"}
WILD = [
    "ICP/M..N.000000.4.ANR",
    "STS/M..Y.PROD.NS0020.4.000",
    "STS/M.I9+I10+U2.Y.PROD..4.000",
    "STS/M.I9+I10+U2.Y.TOVT..4.000",
    "STS/M.I9+I10+U2.Y.TOVV..4.000",
    "MNA/Q.Y..W2.S1.S1.B.B1GQ._Z._Z._Z.EUR.LR.GY",
    "MNA/Q.Y.I9+I10+U2.W2.S1.S1.B.B1GQ._Z._Z._Z.EUR.LR.",
]
TRY = [
    "FM/B.U2.EUR.4F.KR.DFR.LEV", "FM/D.U2.EUR.4F.KR.DFR.LEV", "EST/B.EU000A2X2A25.WT",
    "FM/M.U2.EUR.RT.MM.EURIBOR3MD_.HSTA", "BSI/M.U2.Y.V.M30.X.I.U2.2300.Z01.A",
    "ICP/M.U2.N.XEF000.4.ANR", "ICP/M.U2.N.NRGY00.4.ANR", "ICP/M.U2.N.SERV00.4.ANR",
    "YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_1Y", "YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_10Y", "YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_2Y",
    "IRS/M.DE.L.L40.CI.0000.EUR.N.Z", "IRS/M.IT.L.L40.CI.0000.EUR.N.Z", "IRS/M.FR.L.L40.CI.0000.EUR.N.Z",
    "IRS/M.ES.L.L40.CI.0000.EUR.N.Z", "IRS/M.GR.L.L40.CI.0000.EUR.N.Z", "IRS/M.PT.L.L40.CI.0000.EUR.N.Z",
    "BSI/M.U2.Y.U.A20.A.I.U2.2250.Z01.A", "BSI/M.U2.Y.U.A20.A.I.U2.2240.Z01.A",
    "ILM/W.U2.C.L020200.U2.EUR", "ILM/W.U2.C.T000000.Z5.Z01",
    "STS/Q.U2.N.INWR.000000.3.ANR", "STS/Q.I9.N.INWR.000000.3.ANR",
    "SPF/Q.U2.HICP.POINT.LT.Q.AVG", "SPF/Q.U2.HICP.POINT.P60M.Q.AVG",
    "CBD2/Q.U2.W0.67._Z._Z.A.F.I3632._Z._Z._Z._Z._Z._Z.PC",
]


def get(url, timeout=40):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7574 - ECB / Eurostat series probe")
        r.section("Wildcard keys, last observation")
        for k in WILD:
            try:
                rows = list(csv.DictReader(io.StringIO(get(ECB + k + "?lastNObservations=1&format=csvdata"))))
                r.log("%s: %d series" % (k, len(rows)))
                for row in rows[:40]:
                    r.log("   %s  %s = %s  %s" % (row.get("KEY"), row.get("TIME_PERIOD"), row.get("OBS_VALUE"), (row.get("TITLE") or "")[:70]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (k, str(e)[:160]))
            time.sleep(0.5)
        r.section("Candidate keys, last 2 observations")
        for k in TRY:
            try:
                rows = list(csv.DictReader(io.StringIO(get(ECB + k + "?lastNObservations=2&format=csvdata"))))
                first = rows[0] if rows else {}
                r.log("%s: %s  last %s = %s  first-row title %s, unit %s mult %s" % (
                    k, len(rows), rows[-1].get("TIME_PERIOD") if rows else None, rows[-1].get("OBS_VALUE") if rows else None,
                    (first.get("TITLE") or "")[:60], first.get("UNIT"), first.get("UNIT_MULT")))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (k, str(e)[:160]))
            time.sleep(0.4)
        r.section("Eurostat ei_bssi_m_r2 (sentiment), by euro-area code")
        for geo in ("EA20", "EA21", "EA", "EU27_2020"):
            try:
                j = json.loads(get("https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/ei_bssi_m_r2?format=JSON&lang=EN&geo=%s&indic=BS-ESI-I&s_adj=SA&lastTimePeriod=2" % geo))
                idx = j["dimension"]["time"]["category"]["index"]
                inv = {v: k for k, v in idx.items()}
                r.log("%s: %s" % (geo, {inv[int(p)]: v for p, v in j.get("value", {}).items()}))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (geo, str(e)[:160]))
        r.section("Eurostat sts_inpr_m (industrial production) by euro-area code")
        for geo in ("EA20", "EA21", "EA"):
            try:
                j = json.loads(get("https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/sts_inpr_m?format=JSON&lang=EN&geo=%s&nace_r2=B-D&s_adj=SCA&unit=I21&lastTimePeriod=2" % geo))
                idx = j["dimension"]["time"]["category"]["index"]; inv = {v: k for k, v in idx.items()}
                r.log("%s B-D I21: %s" % (geo, {inv[int(p)]: v for p, v in j.get("value", {}).items()}))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (geo, str(e)[:160]))
        r.ok("probed")


if __name__ == "__main__":
    main()
