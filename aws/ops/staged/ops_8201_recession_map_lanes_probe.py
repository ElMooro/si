"""ops 8201 - read-only follow-up for the recession map's new countries: IMF monthly trade (IMTS) for the economies
the OECD does not publish, full-history BCRP series for Peru, and the cycle-features lanes as they will be called with
the longer country list (OECD KEI/BTS/CS/FINMARK, BIS EER/CBPOL). Read-only; exits 1 only if the probe cannot run.
"""
import csv
import io
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-cycle-features" / "source"))
from ops_report import report  # noqa: E402

NAME = "ops_8201_recession_map_lanes_probe"
UA = {"User-Agent": "JustHodl.AI cycle-features/1.0 (+https://justhodl.ai)"}
IMF_AREAS = ["PER", "MAR", "ARG", "SAU", "THA", "MYS", "PHL", "VNM", "EGY", "HKG", "SGP", "TWN", "ARE", "QAT", "KWT", "BGR", "ROU", "CRI", "COL"]


def get(u, timeout=150):
    t0 = time.time()
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout)
        return resp.status, resp.read(), int((time.time() - t0) * 1000)
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:2000], int((time.time() - t0) * 1000)
    except Exception as e:  # noqa: BLE001
        return None, ("%s: %s" % (type(e).__name__, str(e)[:200])).encode(), int((time.time() - t0) * 1000)


def summarise(body, keys):
    out = defaultdict(lambda: [0, "9999", ""])
    for row in csv.DictReader(io.StringIO(body.decode("utf-8", "replace"))):
        k = "|".join(str(row.get(c, "")) for c in keys)
        c = out[k]
        c[0] += 1
        p = row.get("TIME_PERIOD", "")
        c[1] = min(c[1], p)
        c[2] = max(c[2], p)
    return out


def main():
    with report(NAME) as r:
        r.heading("Recession map: lanes for the longer country list")
        # 1. IMF IMTS: list indicators available for one country, then the full pull
        st, body, ms = get("https://api.imf.org/external/sdmx/2.1/data/IMF.STA,IMTS/MAR..W00.M?startPeriod=2024-01")
        r.log("IMF IMTS MAR all indicators -> %s %d ms %d bytes" % (st, ms, len(body)))
        if st == 200:
            for k, v in sorted(summarise(body, ["INDICATOR", "UNIT", "SCALE"]).items()):
                r.log("  %s n=%d %s..%s" % (k, v[0], v[1], v[2]))
        for ind in ("XG_FOB_USD", "MG_CIF_USD", "XM_CIF_USD", "MG_FOB_USD"):
            u = ("https://api.imf.org/external/sdmx/2.1/data/IMF.STA,IMTS/%s.%s.W00.M?startPeriod=1995-01"
                 % ("+".join(IMF_AREAS), ind))
            st, body, ms = get(u)
            r.log("IMF IMTS %s -> %s %d ms %d bytes" % (ind, st, ms, len(body)))
            if st == 200:
                for k, v in sorted(summarise(body, ["COUNTRY", "SCALE"]).items()):
                    r.log("  %s n=%d %s..%s" % (k, v[0], v[1], v[2]))
            else:
                r.log("  body: %s" % body[:300].decode("utf-8", "replace"))
        # 2. BCRP full history (Peru)
        for code in ("PD37981AM", "PD38045AM", "PN01773AM", "PN01770AM", "PN38714BM", "PN38718BM"):
            st, body, ms = get("https://estadisticas.bcrp.gob.pe/estadisticas/series/api/%s/json/1995-1/2027-12/ing" % code)
            txt = body.decode("utf-8", "replace")
            ok = txt.lstrip().startswith("{")
            n = txt.count('"name"') - 2 if ok else -1
            first = txt[txt.find('"periods"'):txt.find('"periods"') + 80] if ok else txt[:120]
            last = txt[-120:] if ok else ""
            r.log("BCRP %s -> %s %d ms json=%s periods~%d first=%s last=%s" % (code, st, ms, ok, n, first, last))
            time.sleep(1.5)
        # 3. the engine's own lanes with the longer list
        iso3 = ("USA CHN JPN DEU IND GBR FRA ITA CAN BRA KOR AUS ESP MEX IDN NLD TUR CHE POL BEL SWE IRL AUT NOR ZAF DNK FIN "
                "CZE HUN CHL PRT GRC NZL ISR PER MAR COL CRI ARG SAU THA MYS PHL VNM EGY HKG SGP TWN ARE QAT KWT EST LVA LTU "
                "SVK SVN LUX ISL BGR HRV ROU").split()
        iso2 = ("US CN JP DE IN GB FR IT CA BR KR AU ES MX ID NL TR CH PL BE SE IE AT NO ZA DK FI CZ HU CL PT GR NZ IL PE MA CO "
                "CR AR SA TH MY PH VN EG HK SG TW AE QA KW EE LV LT SK SI LU IS BG HR RO").split()
        A, B = "+".join(iso3), "+".join(iso2)
        base = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,"
        lanes = {
            "KEI": (base + "DSD_KEI@DF_KEI,/%s.M........?startPeriod=1995-01&format=csvfile" % A,),
            "BTS": (base + "DSD_STES@DF_BTS,/%s.M.........?startPeriod=1995-01&format=csvfile" % A,),
            "CS": (base + "DSD_STES@DF_CS,/%s.M.........?startPeriod=1995-01&format=csvfile" % A,),
            "FINMARK": (base + "DSD_STES@DF_FINMARK,/%s.M.IRLT+IR3TIB+IRSTCI......?startPeriod=1995-01&format=csvfile" % A,),
            "BIS_EER": ("https://stats.bis.org/api/v2/data/dataflow/BIS/WS_EER/1.0/M.R.B.%s?startPeriod=1995-01&format=csv" % B,),
            "BIS_CBPOL": ("https://stats.bis.org/api/v2/data/dataflow/BIS/WS_CBPOL/1.0/M.%s?startPeriod=1995-01&format=csv" % B,),
        }
        r.log("engine countries: %d" % len(iso3))
        for name, v in lanes.items():
            st, body, ms = get(v[0])
            r.log("lane %s -> %s %d ms %d bytes" % (name, st, ms, len(body)))
            if st == 200:
                area_col = "REF_AREA"
                seen = sorted({row.get(area_col) for row in csv.DictReader(io.StringIO(body.decode("utf-8", "replace")))})
                r.log("  areas %d: %s" % (len(seen), " ".join(x for x in seen if x)))
            else:
                r.log("  body: %s" % body[:300].decode("utf-8", "replace"))
            time.sleep(2)
    sys.exit(0)


if __name__ == "__main__":
    main()
