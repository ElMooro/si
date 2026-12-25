#!/usr/bin/env python3
"""build_map - writes the daily reader's list (aws/lambdas/justhodl-direct-sources/source/ds_map.json) from the comparisons.

usage: build_map.py <match report> [<match report> ...] [--families <ops 18025 report>]
A series goes in when its publisher's readings equal FRED's on 98% of the shared days and reach FRED's last day.  When several
files carry it, the agency that makes the number goes before one that passes it on.  What is left without a free publisher is
listed with its owner (OWNERS)."""
import json
import re
import sys
from datetime import date
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import check_families as CF
import match as M

OUT = HERE.parents[1] / "aws/lambdas/justhodl-direct-sources/source/ds_map.json"
PUBLISHER = {"frb": "Federal Reserve Board", "bea": "Bureau of Economic Analysis", "bls": "Bureau of Labor Statistics", "census": "Census Bureau", "oecd": "OECD", "bis": "Bank for International Settlements",
             "ecb": "European Central Bank", "estat": "Eurostat", "wb": "World Bank", "eia": "Energy Information Administration", "eialib": "Energy Information Administration",
             "csv:nfci": "Chicago Fed", "csv:cfnai": "Chicago Fed", "csv:pmms": "Freddie Mac", "csv:epu": "Economic Policy Uncertainty (Baker, Bloom, Davis)", "csv:mbos": "Philadelphia Fed", "csv:empire": "New York Fed",
             "csv:kimw": "Federal Reserve Board (Kim and Wright)", "csv:realtor": "Realtor.com", "csv:sca": "University of Michigan", "csv:scapx": "University of Michigan"}
# the publisher serves these a few years at a time: the older pieces are read once and kept
FIRST = {"claims:us": [{"form": {"strtdate": "1967", "enddate": "1996"}}, {"form": {"strtdate": "1996", "enddate": "2020"}}],
         "ust:hqm": [{"url": "https://home.treasury.gov/system/files/226/hqm_%s.xls" % x} for x in "84_88 89_93 94_98 99_03 04_08 09_13 14_18 19_23".split()],
         "ust:hqmeom": [{"url": "https://home.treasury.gov/system/files/226/hqmeom_%s.xls" % x} for x in "84_88_0 89_93 94_98 99_03 04_08 09_13 14_18 19_23".split()]}
LIB = {"ns-imf-money": "IMF", "ns-imf-gdp": "IMF", "ns-imf-prices": "IMF", "ns-imf-trade": "IMF", "snb": "Swiss National Bank", "atlantafed": "Atlanta Fed", "china-money": "People's Bank of China",
       "ns-denmark": "Statistics Denmark", "ns-germany-bundesbank": "Deutsche Bundesbank", "ns-japan": "Japan's statistics portal", "ofr": "Office of Financial Research", "nyfed": "New York Fed", "dol": "Department of Labor", "fiscaldata": "US Treasury"}
PUBLISHER_X = {"claims": "Department of Labor", "nyfed": "New York Fed", "bts": "Bureau of Transportation Statistics", "kcfed": "Kansas City Fed", "dallas": "Dallas Fed", "atlanta": "Atlanta Fed", "philly": "Philadelphia Fed",
               "fhfa": "Federal Housing Finance Agency", "boe": "Bank of England", "ust": "US Treasury", "imf": "IMF", "boj": "Bank of Japan", "indeed": "Indeed", "epu": "Economic Policy Uncertainty (Baker, Bloom, Davis)", "zillow": "Zillow", "cleveland": "Cleveland Fed", "vehicles": "Bureau of Economic Analysis", "h10": "Federal Reserve Board", "dfa": "Federal Reserve Board", "housedebt": "Federal Reserve Board", "indeed": "Indeed Hiring Lab", "zillow": "Zillow", "pwt": "Penn World Table", "partners": "Census Bureau", "nber": "NBER", "bea_api": "Bureau of Economic Analysis"}
# two of a publisher's series can carry the same numbers for years; these are the ones FRED itself names as its source
_YR = "-- seasonally adjusted at annual rates (Millions)"
_IX = "indeed_job_postings_index_"
SOFT = {"MEDCPIM159SFRBCLE": 2e-4, "TRMMEANCPIM159SFRBCLE": 2e-4, "IHLIDXUS": 3e-4, "IHLIDXNSAUS": 3e-4, "IHLIDXNEWUS": 3e-4}       # the publisher's file is rounded, FRED's copy is not
STARTS = {"FDHBFIN": ("", "1970-01-01"), "FDHBPIN": ("", "1970-01-01"), "WTISPLC": ("2013-08-01", "1946-01-01"), "MEDCPIM159SFRBCLE": ("2017-01-01", "1983-12-01"), "TRMMEANCPIM159SFRBCLE": ("2017-01-01", "1983-12-01")}
SAME = {"MEDCPIM159SFRBCLE": ("cleveland:mchart", "mediancpi", 0), "TRMMEANCPIM159SFRBCLE": ("cleveland:mchart", "trimmedmeancpi", 0), "IHLIDXUS": ("indeed:us", "total postings|" + _IX + "SA", 0),
        "IHLIDXNSAUS": ("indeed:us", "total postings|" + _IX + "NSA", 0), "IHLIDXNEWUS": ("indeed:us", "new postings|" + _IX + "SA", 0), "TOTALSA": ("vehicles:bea", "Table 6|Total " + _YR, 0), "ALTSALES": ("vehicles:bea", "Table 6|Light Total " + _YR, 0), "HTRUCKSSA": ("vehicles:bea", "Table 5|Seasonally adjusted  (Thousands)", 0),
        "RBUSBIS": ("bis:eer", "M.R.B.US", 0), "NBUSBIS": ("bis:eer", "M.N.B.US", 0), "RNUSBIS": ("bis:eer", "M.R.N.US", 0), "NNUSBIS": ("bis:eer", "M.N.N.US", 0), "RBCHBIS": ("bis:eer", "M.R.B.CH", 0), "RBCNBIS": ("bis:eer", "M.R.B.CN", 0),
        "CRDQCNAPABIS": ("bis:credit", "Q.CN.P.A.M.XDC.A", 0), "CRDQCNBPABIS": ("bis:credit", "Q.CN.P.B.M.XDC.A", 0), "QCNPAM770A": ("bis:credit", "Q.CN.P.A.M.770.A", 0), "QUSPAM770A": ("bis:credit", "Q.US.P.A.M.770.A", 0),
        "GASREGW": ("eialib:gnd", "eia:EMM_EPMR_PTE_NUS_DPG", 0), "GASDESW": ("eialib:gnd", "eia:EMD_EPD2D_PTE_NUS_DPG", 0), "FDHBFIN": ("ust:owners", "Foreign And International", 0), "FDHBPIN": ("ust:owners", "Total Privately Held", 0),
        "LTOTALNSA": ("vehicles:bea", "Table 6|Light Total  --not seasonally adjusted (Thousands)", 0), "RTWEXBGS": ("h10:broad", "value", 0), "RTWEXAFEGS": ("h10:advanced", "value", 0), "RTWEXEMEGS": ("h10:emerging", "value", 0),
        "IEABC": ("bea_api:CA", "TSI_ItaBalCurrAcct_QSA", 0), "IIPUSNETIQ": ("bea_api:IIP", "TSI_IipNetPos_QNSA", 0),
        "TDSP": ("frb:DSR", "DSR_RATIO", 0), "MDSP": ("frb:DSR", "MORTGAGE_DSR_RATIO", 0), "CDSP": ("frb:DSR", "CONSUMER_DSR_RATIO", 0),
        "TRUCKD11": ("bts:tsi", "truck_d11", 0), "TSIFRGHT": ("bts:tsi", "tsi_freight", 0), "RAILFRTCARLOADSD11": ("bts:tsi", "rail_frt_carloads_d11", 0), "RAILFRTINTERMODALD11": ("bts:tsi", "rail_frt_intermodal_d11", 0),
        "NATURALGAS": ("bts:tsi", "natural_gas", 0), "AIRRPMTSID11": ("bts:tsi", "air_rpm_tsi_d11", 0), "WTISPLC": ("eia:RWTCm", "RWTC", 0), "USREC": ("nber:dates", "USREC", 0), "USRECM": ("nber:dates", "USRECM", 0), "DFEDTARU": ("nyfed:rates", "EFFR.targetRateTo", 0), "DFEDTARL": ("nyfed:rates", "EFFR.targetRateFrom", 0)}
# the publisher works these out again with every release, so FRED's copy is a little behind it: the same line, judged as one
REVISED = set("""TRUCKD11 RAILFRTCARLOADSD11 RAILFRTINTERMODALD11 NATURALGAS TSIFRGHT AIRRPMTSID11 ASM RTWEXBGS RTWEXAFEGS RTWEXEMEGS XTEXVA01KRM667N XTEXVA01KRM664S CANSLRTTO01GYSAM CPALTT01AUQ659N
CPALTT01KRM657N DNKPRINTO01GYSAM DNKPRMNTO01GYSAM NLDPRINTO01GYSAM NLDPRMNTO01GYSAM PRINTO01DKQ659S PRINTO01USQ659S XTNTVA01CHM664S XTNTVA01CHM667S XTNTVA01NOM664S XTNTVA01NOM667S""".split())
NOT_READ = {"FRBKCLMCIM"}                                       # the Kansas City Fed's page does not answer the system's servers
SECOND_HAND = ("wb", "lib")                                     # they pass on what others make: taken only when nobody closer carries it
# worked out by FRED from published parts: id -> (rule, parts, rule's own words)
CALC = {"T10Y2Y": ("minus", ["DGS10", "DGS2"], {}), "T10Y3M": ("minus", ["DGS10", "DGS3MO"], {}), "T10YFF": ("minus", ["DGS10", "DFF"], {}), "T5YFF": ("minus", ["DGS5", "DFF"], {}), "T1YFF": ("minus", ["DGS1", "DFF"], {}), "T3MFF": ("minus", ["DGS3MO", "DFF"], {}),
        "T6MFF": ("minus", ["DGS6MO", "DFF"], {}), "T5YIE": ("minus", ["DGS5", "DFII5"], {}), "T7YIE": ("minus", ["DGS7", "DFII7"], {}), "T10YIE": ("minus", ["DGS10", "DFII10"], {}), "T7YIEM": ("gap_mean", ["DGS7", "DFII7"], {}), "T20YIEM": ("gap_mean", ["DGS20", "DFII20"], {}), "T30YIEM": ("gap_mean", ["DGS30", "DFII30"], {}), "PRIME": ("changes", ["DPRIME"], {}),
        "T5YIFR": ("forward5", ["DGS10", "DFII10", "DGS5", "DFII5"], {}), "T10Y2YM": ("month_mean", ["T10Y2Y"], {}), "T10Y3MM": ("month_mean", ["T10Y3M"], {}), "T10YIEM": ("month_mean", ["T10YIE"], {}), "T5YIEM": ("month_mean", ["T5YIE"], {}), "T5YIFRM": ("month_mean", ["T5YIFR"], {}),
        "CPFF": ("minus", ["DCPF3M", "DFF"], {}), "TB3SMFFM": ("minus", ["TB3MS", "FEDFUNDS"], {}), "T10YFFM": ("minus", ["GS10", "FEDFUNDS"], {}), "IC4WSA": ("average4", ["ICSA"], {}), "CC4WSA": ("average4", ["CCSA"], {}), "IC4WNSA": ("average4", ["ICNSA"], {}), "SAHMCURRENT": ("sahm", ["UNRATE"], {}),
        "M2V": ("ratio_q", ["GDP", "M2SL"], {}), "M1V": ("ratio_q", ["GDP", "M1SL"], {}), "M2REAL": ("over", ["M2SL", "CPIAUCSL"], {"k": 100, "r": 1}), "RRSFS": ("over", ["RSAFS", "CPIAUCSL"], {"k": 100, "r": 0}), "GFDEGDQ188S": ("over", ["GFDEBTN", "GDP"], {"k": 0.1, "r": 5}), "TEMPHELPN": None}
CALC = {k: v for k, v in CALC.items() if v}
OWNERS = [("ICE Data Indices (the ICE BofA bond indexes)", "sold under licence; the index pages show only a rolling window", r"^BAML"),
          ("S&P Dow Jones Indices", "sold under licence (the S&P 500, the Dow Jones averages, Case-Shiller home prices)", r"^(SP500|DJIA|DJTA|DJUA|DJCA|CSUSHP|SPCS|[A-Z]{2,4}XR[N]?SA$|[A-Z]{2,4}XR.*SA$|SFXRSA|LXXRSA)"),
          ("Moody's", "sold under licence (the Aaa and Baa company bond yields)", r"^(D?AAA|D?BAA)"),
          ("Cboe", "free to look at, but its terms want approval for any use", r"^(VIX|VXV|VXN|VXD|VXO|RVX|GVZ|OVX|VXEEM|VXEFA|VXEW|VXFX|VXGD|VXSL|VXXL|VXAZ|VXAP|VXGO|VXIB|VXGS|EVZ|VXV|VXT)[A-Z]*$"),
          ("Nasdaq", "sold under licence", r"^(NASDAQ|NDX|NQ)"), ("Nikkei Inc.", "sold under licence", r"^NIKKEI"),
          ("National Association of Realtors", "free releases carry only the latest months; history is for members or sold", r"^(EXHO|EXSF|HSFINV|HOSINV|HOSSUP|HOSMED|MEDDAY|FIXHAI|COMPHAI|HSFMED)"),
          ("The Conference Board", "sold under licence", r"^(CONCCONF|USALOLIT?CB|HELPW)"),
          ("ICE Benchmark Administration", "Libor and the swap rates have ended or are sold under licence", r"^(USD\dMTD|USDONTD|USD1WKD|USD12MD|USD\d+MD|GBP\dMTD|EUR\dMTD|JPY\dMTD|CHF\dMTD|ICERATES|TEDRATE)"),
          ("Cass Information Systems", "its own site gives only the newest months", r"^FRG(SHP|EXP)US"), ("American Financial Exchange (AMERIBOR)", "sold under licence", r"^(AMERIBOR|AMBOR)"),
          ("ADP", "free to look at, not to store or pass on", r"^ADP"), ("Coinbase", "his system reads crypto prices directly already", r"^CB(BTC|ETH|LTC|BCH)USD"),
          ("St. Louis Fed itself", "FRED is the original source: the bank works these out or keeps them itself", r"^(STLFSI\d?|STLPPM|STLPPMDEF|STLENI|SAHMREALTIME|RECPROUSM156N|JHDUSRGDPBR|JHGDPBRINDX|BASE|MZM|MZMSL|MZMNS|MULT|M2MSL|MYAGM\dCNM189N|OILPRICE|RETAIL|USARECDM?|[A-Z]{3}RECDM?)$")]
# free at the publisher, but the figures there are not the ones FRED carries, or could not be read
# free at the publisher, but its site answers this system's reader with "access denied": taken at its word, FRED carries them
WAITING = [{"owner": "Department of Labor", "secret": "/justhodl/dol/api-key", "catalog": "https://apiprod.dol.gov/v4/datasets/10305", "note": "Equal to FRED on every week, but the Department's service runs weeks behind its own release: FRED is used until it catches up",       # its open data service asks for a free key of the owner's: the engine takes these in on the first run that finds it
            "files": {"dol_api:claims": {"kind": "dol_api", "url": "https://apiprod.dol.gov/v4/get/ETA/ui_national_weekly_claims/json", "secret": "/justhodl/dol/api-key"}},
            "take": {"ICSA": "c5", "ICNSA": "c4", "IC4WSA": "c8", "CCSA": "c7", "CC4WSA": "c9", "IURSA": "IUR"}}]
REFUSED = [("Department of Labor", "free to read, but its site turns the system's servers away; the numbers keep coming through FRED", r"^claims:"),
           ("Energy Information Administration", "daily and monthly oil, gas and gasoline prices: free, but its data service turns the system's servers away; the weekly retail prices do arrive directly", r"^eia:")]
APART = [("OECD", "the OECD has since revised, renamed or ended these; its own figures no longer equal FRED's", r"(LOLITOA?A?S?T?S?A?M?|LOLITONOSTSAM|LOLITOAASTSAM|PROINDMISMEI|IXOBM|GYSAM|LORSGPNOSTSAM|^XT(EX|NT|IM)VA|^LR|^LFEM|^LMUN|^NAEXKP|^MA[BN]MM|^[BC]S[A-Z]{3,4}\d\d|^IR(STCB|3TIB|LTLT)|^CPALTT|^CPGRLE|^PITGCG|QDSMEI$|BCABP6USD$)"),
         ("University of Groningen (Penn World Table)", "a yearly study that ends in 2023; nothing newer to fetch until its next edition", r"^(RGDPNA|RKNANP)"),
         ("NBER (its closed historical archive)", "tables that ended decades ago; nothing newer exists", r"(NNBR|SNBR)$|^RAGSO"),
         ("Dallas Fed", "the whole index is worked out again every month, so FRED's copy never equals it", r"^IGREA$")]


def rows(paths):
    out = {}
    for p in paths:
        on = False
        for ln in Path(p).read_text(encoding="utf-8").splitlines():
            if ln.startswith("## "):
                on = ln.startswith("## matches") or ln.startswith("## equal")
                continue
            g = re.match(r"([^|]+)\|([^|]+)\|(.+?)\|(-?\d+)\|(\d+)\|(\d+)\|([\d.e-]+)\|(\d{4}-.*)$", ln) if on else None      # a workbook's own column name can hold a bar
            if not g:
                continue
            c = list(g.groups()[:7]) + g.group(8).split("|")
            out.setdefault(c[0], []).append({"f": c[1], "s": c[2], "k": int(c[3]), "n": int(c[4]), "eq": int(c[5]), "gap": float(c[6]), "f0": c[7], "f1": c[8], "d0": c[9], "d1": c[10], "bad": c[11], "name": "|".join(c[12:])})
    return out


def families(path):
    """the comparisons of check_families.py that passed: equal, or carried on by the publisher after FRED's copy stopped or lags."""
    import families as FA
    out = {}
    for ln in Path(path).read_text(encoding="utf-8").splitlines():
        c = ln.split("|")
        if len(c) < 13 or c[0] in ("missing", "fred"):
            continue
        h, t = c[:2], c[-10:]
        r = {"f": h[1], "s": "|".join(c[2:-10]), "k": int(t[0]), "n": int(t[1]), "eq": int(t[2]), "corr": float(t[3]), "raw": float(t[4]), "f0": t[5], "f1": t[6], "d0": t[7], "d1": t[8]}
        v = FA.verdict(r)
        if v:
            out[h[0]] = dict(r, rev=v == "carried on")
    return out


def good(r):
    if r["f"].startswith(("lib:", "bls:")) and r["n"] < 60 and r["f0"][:4] < r["d0"][:4]:
        return False                                            # a few shared readings can agree by chance
    if r["d1"] < r["f1"] and not (r["f1"][8:] != "01" and (date.fromisoformat(r["f1"]) - date.fromisoformat(r["d1"])).days <= (40 if r["f"] in FIRST else 7)):
        return False                                            # FRED carries a daily target through weekends; a month must be there
    return r["n"] >= 8 and (r["eq"] >= 0.98 * r["n"] or bool(since(r)))


def since(r):
    """equal for years up to now but not further back (a history one side did not redo): used from the month after the last difference."""
    if r["eq"] < 0.98 * r["n"] and r["n"] >= 100 and r["eq"] >= 0.5 * r["n"] and re.fullmatch(r"\d{4}-\d\d-\d\d", r["bad"]) and int(r["f1"][:4]) - int(r["bad"][:4]) >= 5:
        b = date.fromisoformat(r["bad"])
        return date(b.year + (b.month == 12), b.month % 12 + 1, 1).isoformat()
    return None


def who(f):
    kind = f.split(":")[0]
    if kind == "lib":
        s = f.split(":")[1].split("#")[0]
        return LIB.get(s, s)
    return PUBLISHER.get(f) or PUBLISHER.get(kind) or PUBLISHER_X[kind]


def file_of(f):
    kind, rest = f.split(":", 1)
    if kind == "lib":
        slug, n = rest.split("#")
        return {"kind": "lib", "url": "data/library/x/%s/s/%s.json.gz" % (slug, n)}
    if kind in ("frb", "bea", "census"):
        x = {"kind": kind, "url": M.FILES.get(f) or M.FRB % rest}
        if kind == "frb":
            x["stamp"] = False
            if rest == "Z1":
                x["every"] = 7
        return x
    if kind == "bls":
        return {"kind": "bls", "bank": 1, "url": "data/warm/bls-full/src/" + rest[:2] + "/" + rest}        # justhodl-bls-full mirrors every BLS file, once a day
    if kind == "csv":
        x = {"kind": "after_notes" if f == "csv:kimw" else "table_csv", "url": M.FILES[f]}
        if f in M.TABLE_KW:
            x["kw"] = {k: list(v) for k, v in M.TABLE_KW[f].items()}
        return x
    if kind == "bea_api":                                       # the balance of payments: BEA's own data service, with the system's key
        return {"kind": "bea_api", "url": "https://apps.bea.gov/api/data", "ask": {a: b for a, b in CF.BEA[f].items() if a != "Year"}}
    if f == "kcfed:lmci":                                       # the workbook's name changes every month: its page links to it
        return {"kind": "book", "url": "https://www.kansascityfed.org/data-and-trends/labor-market-conditions-indicators/", "find": r'href="([^"]*lmcicharts[^"]*\.xlsx)"'}
    if f == "dallas:twvd":
        return {"kind": "book", "url": "https://www.dallasfed.org/~/media/documents/research/econdata/twvd/rtwvd-web.xlsx", "every": 7}
    if f == "pwt:data":                                         # a yearly study
        return {"kind": "panel", "url": M.EXTRA[f][1], "kw": M.EXTRA[f][2], "every": 30}
    if f in CF.OECD or f.startswith("wb:"):
        return {"kind": "worldbank" if kind == "wb" else "sdmx", "url": CF.address(f), **({"every": 7} if kind == "wb" and f not in M.WORLD else {})}
    if f in M.EXTRA:
        rd, url, kw, form = M.EXTRA[f]
        if f == "claims:us":
            form = dict(form, strtdate="{year-6}")
        return {"kind": rd, "url": url, **({"always": 1} if f == "nber:dates" else {}), **({"kw": kw} if kw else {}), **({"form": form} if form else {}), **({"first": FIRST[f]} if f in FIRST else {})}
    if kind == "eialib":                                        # weekly retail prices: the system's own EIA library
        return {"kind": "lib", "url": "data/library/eia/s/petroleum_pri_gnd/0.json.gz"}
    if kind == "eia":                                           # its own data service; the workbooks behind its pages are closed to AWS
        s = rest[:-1]
        return {"kind": "eia_api", "ids": [s], "fq": {"d": "daily", "w": "weekly", "m": "monthly"}[rest[-1]],
                "url": "https://api.eia.gov/v2/%s/data/" % ("natural-gas/pri/fut" if s == "RNGWHHD" else "petroleum/pri/gnd" if s.startswith("EM") else "petroleum/pri/spt")}
    return {"kind": {"wb": "worldbank"}.get(kind, "sdmx"), "url": M.WORLD[f]}


def main(paths, fam=None):
    used = {ln.split("|")[0]: ln.rstrip("\n").split("|") for ln in open(HERE / "names.txt", encoding="utf-8")}
    m, left = {"files": {}, "series": {}, "calc": {}, "none": []}, {}
    for sid, c in sorted(rows(paths).items()):
        if sid == "DFEDTAR":                                    # the single target ended in December 2008; the New York Fed's column goes on as the range's lower end
            continue
        c = [r for r in c if good(r)]
        if not c or sid in NOT_READ:
            continue
        c.sort(key=lambda r: (r["f"].split(":")[0] in SECOND_HAND, -r["eq"] / r["n"], r["d0"]))
        r = c[0]
        u = used.get(sid) or [sid, "0", "0"] + [""] * 9
        x = {"f": r["f"], "s": r["s"], "p": who(r["f"]), "n": (u[-1] or r["name"])[:90], "u": int(u[1] or 0) + int(u[2] or 0)}
        if r["k"]:
            x["k"] = r["k"]
        if r["f"] in FIRST:
            x["join"] = 1
        if since(r):
            x["since"] = since(r)
        if x.get("since") or (r["d0"][:4] > r["f0"][:4] and r["f"] not in FIRST):
            x["short"] = r["f0"]                                # FRED's own history starts here, the publisher's file later
        m["series"][sid] = x
        m["files"].setdefault(r["f"], file_of(r["f"]))
    for sid, r in sorted((families(fam) if fam else {}).items()):
        if sid in m["series"] or sid not in used or sid in NOT_READ:
            continue
        u = used[sid]
        m["series"][sid] = {"f": r["f"], "s": r["s"], "p": who(r["f"]), "n": u[-1][:90], "u": int(u[1] or 0) + int(u[2] or 0), **({"k": r["k"]} if r["k"] else {}), **({"rev": 1} if r["rev"] else {}),
                            **({"short": r["f0"]} if r["d0"][:4] > r["f0"][:4] else {})}
        m["files"].setdefault(r["f"], file_of(r["f"]))
    for sid, (f, s, k) in SAME.items():
        if sid not in used:
            continue
        m["files"].setdefault(f, file_of(f))
        m["series"][sid] = {"f": f, "s": s, "p": who(f), "n": used[sid][-1][:90], "u": int(used[sid][1]) + int(used[sid][2]), **({"k": k} if k else {}), **({"since": STARTS[sid][0], "short": STARTS[sid][1]} if sid in STARTS else {}), **({"soft": SOFT[sid]} if sid in SOFT else {})}
    for sid in REVISED & set(m["series"]):
        m["series"][sid]["rev"] = 1
    m["refused"] = [{"owner": o, "why": w, "ids": sorted(s for s, x in m["series"].items() if re.match(p, x["f"]))} for o, w, p in REFUSED]
    shut = {s for g in m["refused"] for s in g["ids"]}
    m["waiting"] = [{**{k: v for k, v in w.items() if k not in ("take", "note")}, "series": {s: {"f": next(iter(w["files"])), "s": c, "p": w["owner"], "n": used[s][-1][:90], "u": int(used[s][1] or 0) + int(used[s][2] or 0), "x": w["note"]} for s, c in w["take"].items() if s in used}} for w in WAITING]
    m["series"] = {s: x for s, x in m["series"].items() if s not in shut}
    m["files"] = {f: v for f, v in m["files"].items() if any(x["f"] == f for x in m["series"].values())}
    for f in m["files"]:                                        # the OECD answers a narrower question much faster: only the wanted keys
        if f.startswith("oecd:") and f != "oecd:CPI":
            ks = [x["s"].split(".") for x in m["series"].values() if x["f"] == f]
            u = m["files"][f]["url"]
            m["files"][f]["url"] = u.rsplit("/", 1)[0] + "/" + ".".join("+".join(sorted({k[i] for k in ks})) for i in range(len(ks[0]))) + "?format=csvfile"
    for sid, (fn, of, kw) in CALC.items():
        if sid in used and sid not in m["series"] and all(p in m["series"] or p in m["calc"] for p in of):
            u = used[sid]
            m["calc"][sid] = {"fn": fn, "of": of, "p": m["series"].get(of[0], m["calc"].get(of[0]))["p"], "n": u[-1][:90], "u": int(u[1] or 0) + int(u[2] or 0), **({"kw": kw} if kw else {})}
    have = set(m["series"]) | set(m["calc"]) | shut
    for sid in used:
        if sid in have:
            continue
        g = next((i for i, o in enumerate(OWNERS) if re.search(o[2], sid)), None)
        left.setdefault(g, []).append(sid)
    m["none"] = [{"owner": o[0], "why": o[1], "ids": sorted(left[i])} for i, o in enumerate(OWNERS) if left.get(i)]
    rest, apart = [], {}
    for sid in left.get(None, []):
        g = next((i for i, o in enumerate(APART) if re.search(o[2], sid)), None)
        (rest if g is None else apart.setdefault(g, [])).append(sid)
    m["apart"] = [{"owner": APART[i][0], "why": APART[i][1], "ids": sorted(v)} for i, v in sorted(apart.items())]
    ends = {}                                                   # FRED's newest day of each series no publisher file matched
    for p in paths:
        for a, b in re.findall(r"\b([A-Z0-9]+):(\d{4}-\d\d)\b", Path(p).read_text(encoding="utf-8").split("## no candidate")[-1]):
            ends[a] = b
    m["ended"] = sorted(s for s in rest if ends.get(s, "9") < "2026-01")
    m["open"] = sorted(s for s in rest if "2026-01" <= ends.get(s, "") < "9")          # the others are tickers or words, not FRED series
    left[None] = m["open"]
    OUT.write_text(json.dumps(m, indent=0, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    print("%d series, %d worked out, %d files, %d without a free publisher, %d still open" % (len(m["series"]), len(m["calc"]), len(m["files"]), sum(len(g["ids"]) for g in m["none"]), len(left.get(None, []))))
    return left.get(None, [])


if __name__ == "__main__":
    a = sys.argv[1:]
    i = a.index("--families") if "--families" in a else len(a)
    print(" ".join(main(a[:i], a[i + 1] if i < len(a) else None)))
