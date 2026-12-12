#!/usr/bin/env python3
"""ops 7575 - read only: where euro-area HICP, industrial production/turnover and negotiated wages went after the
ECB's ICP and STS series stopped (2025-12 and 2025-09; ops 7574), and the Eurostat sentiment/production tables.

Khalid, 2026-12-12: "On my favorites: Improve what needs to be improved ...". Lists ECB dataflows whose name mentions
prices, production, turnover, wages or short-term statistics, tries likely keys in each, and reads Eurostat
ei_bssi_m_r2, sts_inpr_m, sts_trtu_m and prc_hicp_manr for EA20/EA21/EA. Writes only this report.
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
NAME = "ops_7575_ecb_dataflows_probe"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0 Safari/537.36"


def get(url, accept="*/*", timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def last(key, n=1):
    rows = list(csv.DictReader(io.StringIO(get("https://data-api.ecb.europa.eu/service/data/%s?lastNObservations=%d&format=csvdata" % (key, n), "text/csv"))))
    return rows


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7575 - ECB dataflows and Eurostat tables")
        r.section("ECB dataflows")
        xml = get("https://data-api.ecb.europa.eu/service/dataflow/ECB", "application/vnd.sdmx.structure+xml;version=2.1")
        flows = re.findall(r'<str:Dataflow[^>]*id="([^"]+)"[^>]*>.*?<com:Name[^>]*>([^<]+)</com:Name>', xml, re.S)
        r.log("%d dataflows" % len(flows))
        for fid, name in flows:
            if re.search(r"price|HICP|inflation|production|turnover|wage|short.term|STS|ICP|labour cost", name + " " + fid, re.I):
                r.log("  %s: %s" % (fid, name[:110]))
        r.section("Likely keys")
        tries = ["ICP/M.U2.N.000000.4.ANR", "ICP/M.I10.N.000000.4.ANR", "HICP/M.U2.N.000000.4.ANR", "HICP/M.I10.N.000000.4.ANR",
                 "ICP/M.U2.N.TOT000.4.ANR", "ICP/M.U2.N.CP0000.4.ANR", "STS/M.I10.Y.PROD.NS0020.4.000", "STS/M.U2.Y.PROD.NS0020.4.000",
                 "STS/M.I10.Y.PROD.2B_C00.4.000", "STS/M.I9.Y.PROD.2B_C00.4.000", "STS/Q.I10.N.INWR.000000.3.ANR"]
        for k in tries:
            try:
                rows = last(k)
                r.log("%s: %s" % (k, [(x.get("TIME_PERIOD"), x.get("OBS_VALUE"), (x.get("TITLE") or "")[:50]) for x in rows]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (k, str(e)[:120]))
            time.sleep(0.4)
        for fid, name in flows:
            if fid in ("ICP", "STS", "MNA", "FM", "BSI", "YC", "IRS", "EST", "ILM", "SPF", "MIR", "CISS", "EXR", "LFSI"):
                continue
            if re.search(r"HICP|consumer price|industrial production|turnover|short.term statistic|negotiated wage", name, re.I):
                for area in ("U2", "I10", "I9"):
                    try:
                        rows = list(csv.DictReader(io.StringIO(get("https://data-api.ecb.europa.eu/service/data/%s/M.%s?lastNObservations=1&format=csvdata" % (fid, area), "text/csv", 90))))
                    except Exception as e:  # noqa: BLE001
                        try:
                            rows = list(csv.DictReader(io.StringIO(get("https://data-api.ecb.europa.eu/service/data/%s?lastNObservations=1&format=csvdata&detail=dataonly" % fid, "text/csv", 120))))
                            rows = [x for x in rows if (".%s." % area) in (x.get("KEY") or "")]
                        except Exception as e2:  # noqa: BLE001
                            r.log("%s %s: %s / %s" % (fid, area, str(e)[:60], str(e2)[:60])); continue
                    r.log("%s area %s: %d series; newest periods %s" % (fid, area, len(rows), sorted({x.get("TIME_PERIOD") for x in rows})[-3:]))
                    for x in rows[:12]:
                        r.log("    %s %s = %s %s" % (x.get("KEY"), x.get("TIME_PERIOD"), x.get("OBS_VALUE"), (x.get("TITLE") or "")[:60]))
                    time.sleep(0.5)
        r.section("Eurostat")
        base = "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/"
        q = {"ei_bssi_m_r2": "indic=BS-ESI-I&s_adj=SA", "sts_inpr_m": "nace_r2=B-D&s_adj=SCA&unit=I21",
             "sts_trtu_m": "nace_r2=G47&s_adj=SCA&unit=I21&indic_bt=VOL_SLS", "prc_hicp_manr": "coicop=CP00",
             "prc_hicp_minr": "coicop18=TOTAL"}
        for ds, extra in q.items():
            for geo in ("EA20", "EA21", "EA"):
                try:
                    j = json.loads(get(base + ds + "?format=JSON&lang=EN&geo=%s&%s&lastTimePeriod=2" % (geo, extra), "application/json"))
                    idx = j["dimension"]["time"]["category"]["index"]; inv = {v: k for k, v in idx.items()}
                    r.log("%s %s: %s  (dims %s)" % (ds, geo, {inv[int(p)]: v for p, v in j.get("value", {}).items()}, dict(zip(j["id"], j["size"]))))
                except Exception as e:  # noqa: BLE001
                    body = ""
                    if hasattr(e, "read"):
                        try:
                            body = e.read().decode()[:160]
                        except Exception:  # noqa: BLE001
                            pass
                    r.log("%s %s: %s %s" % (ds, geo, str(e)[:80], body))
                time.sleep(0.3)
        r.ok("probed")


if __name__ == "__main__":
    main()
