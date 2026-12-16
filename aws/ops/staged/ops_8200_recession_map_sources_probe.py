"""ops 8200 - read-only probe for the global recession map's new countries (Khalid, 2026-12-16: "add more countries
to the map especially peru, chile, finland, Morocco").
Records, for each candidate economy, what the free sources the cycle-features engine could read actually hold now:
OECD KEI / BTS / CS (filtered pulls, as the engine makes them), BIS EER + policy rates, the World Bank's Global
Economic Monitor (monthly), the IMF's trade dataflows and the Peruvian central bank's (BCRP) series.
Read-only; exits 1 only if the probe itself cannot run.
"""
import csv
import io
import json
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8200_recession_map_sources_probe"
UA = {"User-Agent": "JustHodl.AI cycle-features/1.0 (+https://justhodl.ai)"}
NEW3 = ["PER", "MAR", "COL", "CRI", "ARG", "SAU", "EST", "LVA", "LTU", "SVK", "SVN", "LUX", "ISL", "BGR", "HRV", "ROU"]
NEW2 = ["PE", "MA", "CO", "CR", "AR", "SA", "EE", "LV", "LT", "SK", "SI", "LU", "IS", "BG", "HR", "RO",
        "TH", "MY", "PH", "TW", "HK", "SG", "AE", "VN", "EG", "QA", "KW"]
OECD = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,"


def get(u, timeout=120, headers=None):
    t0 = time.time()
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers=headers or UA), timeout=timeout)
        return resp.status, resp.read(), int((time.time() - t0) * 1000)
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:2000], int((time.time() - t0) * 1000)
    except Exception as e:  # noqa: BLE001
        return None, ("%s: %s" % (type(e).__name__, str(e)[:200])).encode(), int((time.time() - t0) * 1000)


def csv_summary(body, area_col, measure_cols):
    out = defaultdict(lambda: defaultdict(lambda: [0, ""]))
    rows = csv.DictReader(io.StringIO(body.decode("utf-8", "replace")))
    for row in rows:
        a = row.get(area_col)
        m = "|".join(str(row.get(c, "")) for c in measure_cols)
        p = row.get("TIME_PERIOD", "")
        cell = out[a][m]
        cell[0] += 1
        if p > cell[1]:
            cell[1] = p
    return {a: {m: v for m, v in ms.items()} for a, ms in out.items()}


def main():
    with report(NAME) as r:
        r.heading("Recession map: what the free sources hold for new countries")
        res = {}
        areas = "+".join(NEW3)
        for flow, start, cols in (("DSD_KEI@DF_KEI,", "2023-01", ["MEASURE", "ADJUSTMENT", "TRANSFORMATION"]),
                                  ("DSD_STES@DF_BTS,", "2024-01", ["MEASURE", "ACTIVITY"]),
                                  ("DSD_STES@DF_CS,", "2024-01", ["MEASURE"])):
            u = OECD + flow + "/" + areas + ".M." + ("........" if "KEI" in flow else ".........") + "?startPeriod=" + start + "&format=csvfile"
            st, body, ms = get(u, timeout=180)
            r.log("OECD %s -> %s in %d ms, %d bytes" % (flow, st, ms, len(body)))
            if st == 200:
                summ = csv_summary(body, "REF_AREA", cols)
                res["oecd_" + flow.split("@")[1].strip(",")] = summ
                for a in NEW3:
                    r.log("  %s: %s" % (a, "; ".join("%s n=%d last=%s" % (m, v[0], v[1]) for m, v in sorted((summ.get(a) or {}).items()))[:900] or "none"))
            else:
                r.log("  body: %s" % body[:300])
            time.sleep(4)
        iso2 = "+".join(NEW2)
        for name, u in (("BIS_EER", "https://stats.bis.org/api/v2/data/dataflow/BIS/WS_EER/1.0/M.R.B.%s?startPeriod=2024-01&format=csv" % iso2),
                        ("BIS_CBPOL", "https://stats.bis.org/api/v2/data/dataflow/BIS/WS_CBPOL/1.0/M.%s?startPeriod=2024-01&format=csv" % iso2)):
            st, body, ms = get(u)
            r.log("%s -> %s in %d ms" % (name, st, ms))
            if st == 200:
                summ = csv_summary(body, "REF_AREA", ["FREQ"])
                res[name] = summ
                r.log("  " + ", ".join("%s:%s" % (a, list(v.values())[0][1]) for a, v in sorted(summ.items())))
                r.log("  missing: " + ", ".join(a for a in NEW2 if a not in summ))
        # World Bank Global Economic Monitor (source 15), monthly
        gem = {}
        ccs = "PER;MAR;COL;CRI;ARG;SAU;THA;MYS;PHL;VNM;EGY;HKG;SGP;TWN;ARE;QAT;KWT;CHL;FIN;ROU;BGR"
        for ind in ("IPTOTSAKD", "DXGSRMRCHSACD", "DMGSRMRCHSACD", "DSTKMKTXD", "UNEMPSA_", "RETSALESSA", "CPTOTSAXNZGY"):
            u = "https://api.worldbank.org/v2/country/%s/indicator/%s?source=15&format=json&frequency=M&per_page=20000&date=2022M01:2026M12" % (ccs, ind)
            st, body, ms = get(u)
            last = {}
            try:
                js = json.loads(body)
                for o in (js[1] if len(js) > 1 and js[1] else []):
                    if o.get("value") is not None:
                        c = o["countryiso3code"] or o["country"]["id"]
                        if o["date"] > last.get(c, ""):
                            last[c] = o["date"]
                meta = js[0] if js else {}
            except Exception as e:  # noqa: BLE001
                meta = {"error": str(e)[:100], "body": body[:300].decode("utf-8", "replace")}
            gem[ind] = last
            r.log("WB GEM %s -> %s %d ms; latest by country: %s; meta %s" % (ind, st, ms, json.dumps(last, sort_keys=True), json.dumps(meta)[:200]))
        res["wb_gem"] = gem
        # IMF: dataflows that look like trade / industrial production
        st, body, ms = get("https://api.imf.org/external/sdmx/2.1/dataflow", timeout=120)
        r.log("IMF dataflow list -> %s %d ms %d bytes" % (st, ms, len(body)))
        txt = body.decode("utf-8", "replace")
        import re
        flows = re.findall(r'<str:Dataflow[^>]*id="([^"]+)"[^>]*agencyID="([^"]+)"[^>]*version="([^"]+)".*?<com:Name[^>]*>([^<]*)<', txt, re.S)
        keep = [f for f in flows if any(k in (f[0] + f[3]).upper() for k in ("IMTS", "TRADE", "ITG", "DOT", "INDUSTR", "PRODUCTION", "IFS", "MFS_IR", "PCTOT", "ANEA", "QNEA"))]
        for f in keep[:40]:
            r.log("  IMF flow %s (%s %s): %s" % f)
        res["imf_flows"] = keep[:40]
        for fid, agency, ver, _ in keep:
            if fid in ("IMTS", "ITG", "DOT"):
                st2, b2, ms2 = get("https://api.imf.org/external/sdmx/2.1/datastructure/%s/DSD_%s/%s?references=none" % (agency, fid, ver), timeout=120)
                dims = re.findall(r'<str:Dimension[^>]*id="([^"]+)"[^>]*position="(\d+)"', b2.decode("utf-8", "replace"))
                r.log("  IMF %s structure -> %s dims %s" % (fid, st2, dims))
                res["imf_dims_" + fid] = dims
        for u in ("https://api.imf.org/external/sdmx/2.1/data/IMF.STA,IMTS/MAR+PER.XG_FOB_USD.W00.M?startPeriod=2025-01",
                  "https://api.imf.org/external/sdmx/2.1/data/IMTS/MAR+PER.XG_FOB_USD.W00.M?startPeriod=2025-01",
                  "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,ITG/MAR+PER...M?startPeriod=2025-01"):
            st, body, ms = get(u, timeout=120, headers={"User-Agent": UA["User-Agent"], "Accept": "application/vnd.sdmx.data+csv;version=1.0.0"})
            r.log("IMF try %s -> %s %d ms: %s" % (u, st, ms, body[:500].decode("utf-8", "replace").replace("\n", " | ")))
        # BCRP candidates (Peru): names + last observation
        bc = {}
        for code in ("PN01770AM", "PN01728AM", "PN01731AM", "PN01773AM", "PN01716AM", "PD37981AM", "PD37982AM", "PD37983AM",
                     "PD38045AM", "PD12912AM", "PD12913AM", "PN38714BM", "PN38715BM", "PN38718BM", "PN38719BM", "PN38063GM",
                     "PD04722MM", "PN01207PM", "PN00027MM", "PN38976BM", "PN38923BM", "PN01142MM", "PD39793AM", "PD37984AM"):
            st, body, ms = get("https://estadisticas.bcrp.gob.pe/estadisticas/series/api/%s/json/2024-1/2026-12/ing" % code, timeout=60)
            try:
                js = json.loads(body.decode("utf-8", "replace").strip() or "{}")
                nm = (js.get("config", {}).get("series") or [{}])[0].get("name")
                per = [p for p in js.get("periods", []) if p.get("values") and p["values"][0] not in ("n.d.", "")]
                bc[code] = {"name": nm, "n": len(per), "last": per[-1] if per else None}
            except Exception as e:  # noqa: BLE001
                bc[code] = {"status": st, "error": str(e)[:80], "body": body[:120].decode("utf-8", "replace")}
            r.log("BCRP %s -> %s %s" % (code, st, json.dumps(bc[code])[:300]))
            time.sleep(0.5)
        res["bcrp"] = bc
        out = ROOT / "aws" / "ops" / "reports" / "latest" / "8200_recession_map_sources.json"
        out.write_text(json.dumps(res, indent=1, sort_keys=True, default=str)[:900000])
        r.log("wrote " + str(out.relative_to(ROOT)))
    sys.exit(0)


if __name__ == "__main__":
    main()
