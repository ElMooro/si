"""ops 10324 - wire the reviewed free economic matches from ops 10320 into the watchlist's free lanes.

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones."  ops 10320 found 34 blank ECONOMICS rows whose
TradingView value equals a free series' value.  A review in the thread kept 12 and rejected 22 (a tax rate, a debt
security amount, forestry output, aluminium scrap trade, total reserves read as gold tonnes, a production capacity,
an ECB projection vintage, a "core inflation differential", new export orders for new orders ...).  Kept:

  ALRSYY  Albania retail sales yoy      Eurostat sts_trtu_m (net turnover, % change on a year)
  BNINTR  Brunei interest rate          IMF MFS lending rate (Brunei has no policy rate)
  EULTUR  euro area long-term unemp.    OECD regional labour, EA21
  FIWM    Finland wages manufacturing   Eurostat STS_INLB_Q index 2021=100
  ILUP    Israel unemployed persons     OECD MEI, thousands x1,000
  JPUP    Japan unemployed persons      OECD MEI, thousands x1,000
  NZUP    New Zealand unemployed        OECD LFS, thousands x1,000
  KWCOP   Kuwait crude production       EIA STEO, million b/d x1,000,000
  LUBR    Luxembourg bankruptcies       OECD SME scoreboard
  MTCU    Malta capacity utilisation    European Commission survey via Bundesbank
  NAINTR  Namibia interest rate         IMF MFS central bank borrowing facility rate
  SOIRYY  Somalia inflation yoy         IMF CPI, YoY % (IMF's own SDMX service)

Needs free_lanes 2.2 (unit factor "scale", OECD dataset names with "@").  Backs up the alias map first, waits for
2.2 to answer, then warms and reads every id back through /series and the watchlist's /quote.
"""
import importlib.util
import json
import pathlib
import re
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))

WHY = "same measure for the same country; latest value equal to TradingView's (ops 10320, reviewed)"
NEW = {
    "ECONOMICS:ALRSYY": {"kind": "dbnomics", "provider": "Eurostat", "dataset": "sts_trtu_m", "series": "M.NETTUR.G47.CA.PCH_SM.AL",
                         "name": "Albania retail trade turnover, % change on a year (Eurostat)"},
    "ECONOMICS:BNINTR": {"kind": "dbnomics", "provider": "IMF", "dataset": "MFS", "series": "M.BN.FILR_PA",
                         "name": "Brunei lending rate (IMF; Brunei has no policy rate)"},
    "ECONOMICS:EULTUR": {"kind": "dbnomics", "provider": "OECD", "dataset": "DSD_REG_LABOUR@DF_LAB",
                         "series": "A.CTRY.EA21._Z.UNE_LT_RATE.Y_GT15._T.PT_LF_SUB", "name": "Euro area long-term unemployment rate (OECD)"},
    "ECONOMICS:FIWM": {"kind": "dbnomics", "provider": "Eurostat", "dataset": "STS_INLB_Q", "series": "Q.WAGE.C.NSA.I21.FI",
                       "name": "Finland wages and salaries in manufacturing, index 2021=100 (Eurostat)"},
    "ECONOMICS:ILUP": {"kind": "dbnomics", "provider": "OECD", "dataset": "DF_TEST_MEI", "series": "ISR.LFUN74TT.ST.Q", "scale": 1000,
                       "name": "Israel unemployed persons (OECD)"},
    "ECONOMICS:JPUP": {"kind": "dbnomics", "provider": "OECD", "dataset": "DF_TEST_MEI", "series": "JPN.LFUN74TT.STSA.Q", "scale": 1000,
                       "name": "Japan unemployed persons, seasonally adjusted (OECD)"},
    "ECONOMICS:NZUP": {"kind": "dbnomics", "provider": "OECD", "dataset": "DSD_LFS@DF_IALFS_UNE_Q",
                       "series": "NZL.UNE.PS._Z.N._T.Y15T64._Z.Q", "scale": 1000, "name": "New Zealand unemployed persons (OECD)"},
    "ECONOMICS:KWCOP": {"kind": "dbnomics", "provider": "EIA", "dataset": "STEO", "series": "COPR_KU.Q", "scale": 1000000,
                        "name": "Kuwait crude oil production, barrels a day (EIA)"},
    "ECONOMICS:LUBR": {"kind": "dbnomics", "provider": "OECD", "dataset": "DSD_SMEE_FINANCING@DF_SMEE_SCOREBOARD",
                       "series": "LUX.BANKRUPTCIES._Z.T.NEW.ENT._Z", "name": "Luxembourg bankruptcies (OECD)"},
    "ECONOMICS:MTCU": {"kind": "dbnomics", "provider": "BUBA", "dataset": "BBXS1", "series": "Q.MT.S.EUBUCS.MANU.MAN013.TT.PCT.I00",
                       "name": "Malta manufacturing capacity utilisation (European Commission survey)"},
    "ECONOMICS:NAINTR": {"kind": "dbnomics", "provider": "IMF", "dataset": "MFS", "series": "M.NA.FIBFR_PA",
                         "name": "Namibia central bank borrowing facility rate (IMF)"},
}


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3")

    def quote(ids):
        out = {}
        for b in range(0, len(ids), 20):
            part = ids[b:b + 20]
            try:
                d = json.loads(P.http(P.PROXY + "/quote?ids=" + urllib.parse.quote(",".join(part), safe=""), timeout=60))
                out.update(d.get("quotes") or {})
            except Exception as e:  # noqa: BLE001
                for i in part:
                    out[i] = {"ok": False, "error": "fetch %s" % type(e).__name__}
        return out

    with report("ops_10324_econ_free_wire") as r:
        new = {k: dict(v, why=WHY) for k, v in NEW.items()}
        # IMF CPI flow version for Somalia's YoY series
        try:
            raw = P.http("https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/CPI", timeout=90).decode("utf-8", "replace")
            m = re.search(r'id="CPI"[^>]*version="([0-9.]+)"', raw) or re.search(r'version="([0-9.]+)"[^>]*id="CPI"', raw)
            ver = m.group(1) if m else None
        except Exception as e:  # noqa: BLE001
            ver = None
            r.warn("IMF CPI version lookup failed: %s" % str(e)[:120])
        r.kv(imf_cpi_version=ver)
        if ver:
            new["ECONOMICS:SOIRYY"] = {"kind": "imfsdmx", "flow": "CPI", "ver": ver, "key": "SOM.CPI._T.YOY_PCH_PA_PT.M",
                                       "name": "Somalia consumer prices, % change on a year (IMF)", "why": WHY}

        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10324-%s.json" % stamp,
                      Body=json.dumps(cur).encode(), ContentType="application/json")
        mp = cur.setdefault("map", {})
        have = {k.upper() for k in mp}
        added = {k: v for k, v in new.items() if k.upper() not in have}
        mp.update(added)
        cur["built_by"] = (cur.get("built_by") or "") + " + 10324"
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(alias_added=len(added), alias_already=len(new) - len(added), alias_size=len(mp))

        r.section("wait for free_lanes 2.2 and the map reread")
        t0 = time.time()
        live = False
        while time.time() - t0 < 30 * 60:
            try:
                out = lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                                 Payload=json.dumps({"mode": "fmp-warm", "ids": ["ECONOMICS:ILUP"], "nocache": True, "budget_s": 120}).encode())
                out["Payload"].read()
            except Exception:  # noqa: BLE001
                pass
            q = quote(["ECONOMICS:ILUP"]).get("ECONOMICS:ILUP") or {}
            if q.get("ok") and float(q.get("last") or 0) > 10000:
                live = True
                break
            time.sleep(60)
        r.kv(free_lanes_22_live=live, waited_s=int(time.time() - t0))

        ids = sorted(new)

        def warm(tid):
            try:
                lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                           Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 240}).encode())
            except Exception:  # noqa: BLE001
                pass
        with ThreadPoolExecutor(max_workers=3) as ex:
            list(ex.map(warm, ids))
        ok, bad = {}, {}
        with ThreadPoolExecutor(max_workers=3) as ex:
            for tid, res in zip(ids, ex.map(P.chart_accepts, ids)):
                (ok if res[0] else bad)[tid] = res[1]
        qs = quote(ids)
        qok = {i for i in ids if (qs.get(i) or {}).get("ok")}
        for tid in ids:
            q = qs.get(tid) or {}
            r.log("%s %s %-20s last=%s date=%s %s" % ("chart" if tid in ok else "NOCHT", "quote" if tid in qok else "NOQTE",
                  tid, q.get("last"), q.get("date") or q.get("asof"), ok.get(tid) or bad.get(tid)))
        r.kv(ids=len(ids), chart_ok=len(ok), quote_ok=len(qok))
        A.embed(r, "wired", {"added": added, "chart_ok": ok, "chart_bad": bad, "quotes": {i: qs.get(i) for i in ids}})
        if len(ok) >= 0.7 * max(1, len(ids)):
            r.ok("%d economic ids wired; %d chart, %d quote" % (len(ids), len(ok), len(qok)))
        else:
            r.fail("only %d of %d ids chart" % (len(ok), len(ids)))


if __name__ == "__main__":
    main()
