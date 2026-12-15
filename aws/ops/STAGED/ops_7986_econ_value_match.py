"""ops 7986 - read-only probe: which still-blank ECONOMICS: watchlist ids are the SAME series as a free
World Bank or IMF (DataMapper / World Economic Outlook) indicator?

Khalid 2026-12-15: "There has to be either free of cheap sources to get those or maybe they are just under
a different name".  TradingView's ECONOMICS: values come from its economic-data vendor, which for most
small economies republishes World Bank and IMF yearly figures.  For each blank ECONOMICS id that the
TradingView scanner priced (ops 7985 pack "tv") this probe:

 1. takes the country from TradingView's own description ("Afghanistan Unemployment Rate") and the measure
    from the code's suffix (UR, IRYY, GDG, ...);
 2. reads the matching World Bank indicators (one call per indicator, every country, last 5 years) and the
    IMF DataMapper indicators (one call each, every country, every year);
 3. counts a pair as the same series only when the source's value, rounded to the significant digits
    TradingView shows, equals TradingView's value for that country, measure and one of the latest years.
    One-digit values are never accepted (too easy to hit by chance).

Writes nothing anywhere but its report.
"""
from pathlib import Path
from collections import Counter, defaultdict
import base64
import gzip
import importlib.util
import json
import math
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

UA = "Mozilla/5.0 (JustHodl personal research)"
WB = "https://api.worldbank.org/v2"
DM = "https://www.imf.org/external/datamapper/api/v1"

# suffix -> [("wb", indicator) | ("dm", indicator)] tried in order
MEASURES = {
    "UR": [("wb", "SL.UEM.TOTL.NE.ZS"), ("wb", "SL.UEM.TOTL.ZS"), ("dm", "LUR")],
    "YUR": [("wb", "SL.UEM.1524.NE.ZS"), ("wb", "SL.UEM.1524.ZS")],
    "IRYY": [("wb", "FP.CPI.TOTL.ZG"), ("dm", "PCPIPCH"), ("dm", "PCPIEPCH")],
    "GDG": [("dm", "GGXWDG_NGDP"), ("wb", "GC.DOD.TOTL.GD.ZS"), ("dm", "CG_DEBT_GDP"), ("dm", "GG_DEBT_GDP")],
    "GDPYY": [("wb", "NY.GDP.MKTP.KD.ZG"), ("dm", "NGDP_RPCH")],
    "GDPGR": [("wb", "NY.GDP.MKTP.KD.ZG"), ("dm", "NGDP_RPCH")],
    "CAG": [("wb", "BN.CAB.XOKA.GD.ZS"), ("dm", "BCA_NGDPD")],
    "CA": [("wb", "BN.CAB.XOKA.CD")],
    "DIR": [("wb", "FR.INR.DPST")],
    "LR": [("wb", "FR.INR.LEND")], "BLR": [("wb", "FR.INR.LEND")], "PLR": [("wb", "FR.INR.LEND")],
    "RIR": [("wb", "FR.INR.RINR")],
    "FER": [("wb", "FI.RES.TOTL.CD"), ("wb", "FI.RES.XGLD.CD")],
    "GDP": [("wb", "NY.GDP.MKTP.CD"), ("dm", "NGDPD")],
    "GDPPC": [("wb", "NY.GDP.PCAP.KD"), ("wb", "NY.GDP.PCAP.CD")],
    "GDPPCP": [("wb", "NY.GDP.PCAP.PP.KD"), ("wb", "NY.GDP.PCAP.PP.CD")],
    "GBG": [("wb", "GC.NLD.TOTL.GD.ZS"), ("dm", "GGXCNL_NGDP")],
    "GSG": [("wb", "NE.CON.GOVT.ZS"), ("dm", "exp")],
    "FDI": [("wb", "BX.KLT.DINV.CD.WD")],
    "TOT": [("wb", "TT.PRI.MRCH.XD.WD")],
    "IPRI": [("wb", "TM.UVI.MRCH.XD.WD")],
    "EP": [("wb", "TX.UVI.MRCH.XD.WD")],
    "BOT": [("wb", "BN.GSR.MRCH.CD"), ("wb", "NE.RSB.GNFS.CD"), ("wb", "NE.RSB.GNFS.CN")],
    "EXP": [("wb", "TX.VAL.MRCH.CD.WT"), ("wb", "NE.EXP.GNFS.CD")],
    "IMP": [("wb", "TM.VAL.MRCH.CD.WT"), ("wb", "NE.IMP.GNFS.CD")],
    "POP": [("wb", "SP.POP.TOTL")],
    "M2": [("wb", "FM.LBL.BMNY.CN")],
    "CS": [("wb", "NE.CON.PRVT.CN"), ("wb", "NE.CON.PRVT.KN"), ("wb", "NE.CON.PRVT.CD")],
    "GFCF": [("wb", "NE.GDI.FTOT.CN"), ("wb", "NE.GDI.FTOT.KN")],
    "IC": [("wb", "NE.GDI.STKB.CN")],
    "LFPR": [("wb", "SL.TLF.CACT.NE.ZS"), ("wb", "SL.TLF.CACT.ZS")],
    "EMPR": [("wb", "SL.EMP.TOTL.SP.NE.ZS"), ("wb", "SL.EMP.TOTL.SP.ZS")],
    "GDEBT": [("dm", "GGXWDG_NGDP")],
    "GD": [("wb", "GC.DOD.TOTL.CN")],
    "GREV": [("wb", "GC.REV.XGRT.CN")],
    "GSP": [("wb", "GC.XPN.TOTL.CN")],
    "ED": [("wb", "DT.DOD.DECT.CD")],
    "REM": [("wb", "BX.TRF.PWKR.CD.DT")],
    "TOUR": [("wb", "ST.INT.ARVL")],
    "TOURR": [("wb", "ST.INT.RCPT.CD")],
    "CORP": [("wb", "IC.TAX.TOTL.CP.ZS")],
    "CBBS": [],
}

# TradingView country words -> World Bank ISO3 (names the World Bank spells differently)
ALIASES = {
    "Euro Area": "EMU", "European Union": "EUU", "South Korea": "KOR", "North Korea": "PRK", "Russia": "RUS",
    "Iran": "IRN", "Egypt": "EGY", "Turkey": "TUR", "Vietnam": "VNM", "Ivory Coast": "CIV", "Gambia": "GMB",
    "Bahamas": "BHS", "Republic of the Congo": "COG", "Congo": "COG", "Democratic Republic of the Congo": "COD",
    "Dr Congo": "COD", "Yemen": "YEM", "Venezuela": "VEN", "Hong Kong": "HKG", "Macau": "MAC", "Macao": "MAC",
    "Kyrgyzstan": "KGZ", "Slovakia": "SVK", "Laos": "LAO", "Micronesia": "FSM", "Saint Lucia": "LCA",
    "St Lucia": "LCA", "Brunei": "BRN", "Syria": "SYR", "Palestine": "PSE", "Czech Republic": "CZE",
    "Macedonia": "MKD", "North Macedonia": "MKD", "Swaziland": "SWZ", "Eswatini": "SWZ", "Cape Verde": "CPV",
    "Sao Tome And Principe": "STP", "Sao Tome and Principe": "STP", "East Timor": "TLS", "Timor Leste": "TLS",
    "St Kitts and Nevis": "KNA", "Saint Kitts and Nevis": "KNA", "St Vincent and the Grenadines": "VCT",
    "Saint Vincent and the Grenadines": "VCT", "Antigua and Barbuda": "ATG", "Bosnia and Herzegovina": "BIH",
    "Trinidad and Tobago": "TTO", "United States": "USA", "United Kingdom": "GBR", "Kosovo": "XKX",
    "Taiwan": "TWN", "Curacao": "CUW", "Cote d'Ivoire": "CIV", "Moldova": "MDA", "Tanzania": "TZA",
    "Bolivia": "BOL", "Somalia": "SOM", "Faroe Islands": "FRO", "Cayman Islands": "CYM", "Bermuda": "BMU",
    "Aruba": "ABW", "Guinea Bissau": "GNB", "Guinea-Bissau": "GNB", "Central African Republic": "CAF",
    "Equatorial Guinea": "GNQ", "Papua New Guinea": "PNG", "Solomon Islands": "SLB", "Marshall Islands": "MHL",
}


def http(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    for i in range(3):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as h:
                return h.read()
        except Exception:  # noqa: BLE001
            if i == 2:
                raise
            time.sleep(3 * (i + 1))


def unpack(md, name):
    t = md.read_text()
    m = re.search(r"FEED-PACK-GZ-B64-BEGIN %s\n(.*?)FEED-PACK-GZ-B64-END" % re.escape(name), t, re.S)
    return json.loads(gzip.decompress(base64.b64decode(m.group(1).replace("\n", ""))))


def sig_digits(v):
    """Significant digits TradingView shows for this value (trailing zeros of a whole number don't count)."""
    s = repr(float(v))
    if "e" in s or "E" in s:
        mant = s.lower().split("e")[0].replace("-", "").replace(".", "").strip("0")
        return max(1, len(mant))
    s = s.lstrip("-")
    if s.endswith(".0"):
        s = s[:-2]
        return max(1, len(s.lstrip("0").rstrip("0")))
    whole, frac = s.split(".")
    digits = (whole.lstrip("0") + frac) if whole.strip("0") else frac.lstrip("0")
    return max(1, len(digits))


def round_sig(x, n):
    if x == 0:
        return 0.0
    return round(x, -int(math.floor(math.log10(abs(x)))) + (n - 1))


def same(src, tvv):
    n = sig_digits(tvv)
    if n < 2:
        return abs(src - tvv) < 1e-9 * max(1.0, abs(tvv)) and abs(tvv) >= 10
    return math.isclose(round_sig(src, n), round_sig(tvv, n), rel_tol=1e-9, abs_tol=1e-12)


def main():
    with report("ops_7986_econ_value_match") as r:
        spec = importlib.util.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
        A = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(A)

        tv = unpack(ROOT / "aws/ops/reports/latest/ops_7985_free_equivalents_probe.md", "pack")["tv"]
        ids = {k: v for k, v in tv.items() if k.startswith("ECONOMICS:") and isinstance(v, list) and v and v[0] is not None}
        r.kv(econ_with_tv_value=len(ids))

        # World Bank countries
        raw = json.loads(http(WB + "/country?format=json&per_page=400"))
        names = {}
        for c in raw[1]:
            names[c["name"]] = c["id"]
            nm = re.sub(r",.*$", "", c["name"])
            names.setdefault(nm, c["id"])
        names.update(ALIASES)
        by_len = sorted(names, key=len, reverse=True)

        def country(desc):
            for n in by_len:
                if desc.lower().startswith(n.lower() + " "):
                    return n, names[n]
            return None, None

        plan, no_country, no_measure = {}, Counter(), Counter()
        for tid, v in ids.items():
            bare = tid.split(":", 1)[1]
            desc = v[1] or ""
            cname, iso3 = country(desc)
            if not iso3:
                no_country[desc.split(" ")[0]] += 1
                continue
            suf = None
            for k in sorted(MEASURES, key=len, reverse=True):
                if bare.endswith(k) and len(bare) - len(k) == 2:
                    suf = k
                    break
            if not suf or not MEASURES[suf]:
                no_measure[bare[2:]] += 1
                continue
            plan[tid] = (iso3, suf, float(v[0]), desc)
        r.kv(planned=len(plan), no_country=sum(no_country.values()), no_measure=sum(no_measure.values()))
        r.log("no country (first word): %s" % no_country.most_common(30))
        r.log("no measure table: %s" % no_measure.most_common(40))

        needed = sorted({src for (_, suf, _, _) in plan.values() for src in MEASURES[suf]})
        data = {}
        for kind, ind in needed:
            try:
                if kind == "wb":
                    pts = defaultdict(dict)
                    page, pages = 1, 1
                    while page <= pages:
                        j = json.loads(http("%s/country/all/indicator/%s?format=json&per_page=20000&date=2018:2026&page=%d" % (WB, ind, page)))
                        pages = int((j[0] or {}).get("pages") or 1)
                        for row in j[1] or []:
                            if row.get("value") is not None:
                                pts[row["countryiso3code"]][row["date"]] = float(row["value"])
                        page += 1
                    data[(kind, ind)] = pts
                else:
                    j = json.loads(http("%s/%s" % (DM, ind)))
                    vals = (j.get("values") or {}).get(ind) or {}
                    data[(kind, ind)] = {c: {y: float(x) for y, x in ys.items() if x is not None} for c, ys in vals.items()}
                r.log("%s %s: %d countries" % (kind, ind, len(data[(kind, ind)])))
            except Exception as e:  # noqa: BLE001
                r.log("%s %s failed: %s" % (kind, ind, str(e)[:120]))
                data[(kind, ind)] = {}
            time.sleep(0.5)

        this_year = time.gmtime().tm_year
        matches, misses = {}, {}
        per_suffix = defaultdict(Counter)
        for tid, (iso3, suf, tvv, desc) in plan.items():
            hit = None
            near = []
            for kind, ind in MEASURES[suf]:
                ys = (data.get((kind, ind)) or {}).get(iso3) or {}
                # actual years only (DataMapper carries forecasts): latest 4 years up to last year
                years = sorted((y for y in ys if y.isdigit() and int(y) <= this_year), reverse=True)[:4]
                for y in years:
                    if same(ys[y], tvv):
                        hit = {"src": kind, "ind": ind, "iso3": iso3, "year": y, "value": ys[y], "tv": tvv,
                               "latest_year": years[0], "desc": desc}
                        break
                    near.append([kind, ind, y, ys[y]])
                if hit:
                    break
            per_suffix[suf]["tried"] += 1
            if hit:
                per_suffix[suf]["matched"] += 1
                matches[tid] = hit
            else:
                misses[tid] = {"tv": tvv, "desc": desc, "near": near[:4]}
        r.kv(matched=len(matches), not_matched=len(misses))
        for suf, c in sorted(per_suffix.items(), key=lambda x: -x[1]["tried"]):
            r.log("%-6s tried %4d matched %4d" % (suf, c["tried"], c["matched"]))
        src = Counter((m["src"], m["ind"]) for m in matches.values())
        r.log("matched by source: %s" % src.most_common())
        stale = Counter(m["year"] == m["latest_year"] for m in matches.values())
        r.kv(matched_on_latest_year=stale.get(True, 0), matched_on_older_year=stale.get(False, 0))
        for tid in list(misses)[:40]:
            r.log("miss %s %s" % (tid, json.dumps(misses[tid])[:220]))
        A.embed(r, "econ", {"matches": matches, "misses": misses, "no_measure": dict(no_measure), "no_country": dict(no_country)})
        r.ok("econ value match done")


if __name__ == "__main__":
    main()
