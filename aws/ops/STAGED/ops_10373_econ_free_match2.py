"""ops 10373 - READ-ONLY.  Second pass of ops 10369 over the rows ops 10370 did not wire, with more sources
(ILO labour force, IMF central bank total assets and monetary base under any currency code, IMF International
Liquidity gold, ECB liquidity statistics for euro area central banks) and one more test: a series from the row's own
country and measure that equals the Trading Economics value for its exact period, and runs at least that far, counts
even when TradingView already shows a newer figure than the source has published.

First pass text:  Map the 935 blank ECONOMICS watchlist rows to free official series by what each row
really measures (Khalid Dec 20: "The economic figures fred and ecb should have").

For every row: TradingView's own current value and title (scanner), and the last value the system's Trading
Economics feed holds (data/te-feed.json).  Candidates:
  structured  IMF SDMX (central bank survey monetary base and total assets, policy / deposit / lending / interbank
              rates, labour force, production and retail indexes, producer prices, gold in International Liquidity),
              OECD SDMX (production, retail volume, business and consumer confidence, capacity use, leading index),
              BIS (policy rates), Eurostat (unemployed persons, production, retail, core HICP, business confidence,
              capacity use) and the ECB (euro area core HICP) for the row's own country;
  search      the system's own universal series directory (FRED, ECB, Eurostat, OECD, IMF, BIS, World Bank ...)
              searched by TradingView's title.
A candidate matches when one of its last three values (as the level, or as % change on a year / on the previous
period when the title says YoY / MoM, times a reviewed unit factor) equals TradingView's current value, and, where
the feed holds one, also equals the Trading Economics value for that period.  Nothing is written; the matches are
embedded for review and wiring by a later op."""
import gzip
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = "Mozilla/5.0 (JustHodl research; +https://justhodl.ai)"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
IMF = "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,%s,%s/%s?startPeriod=2018"
OECD = "https://sdmx.oecd.org/public/rest/data/%s/%s?startPeriod=2018&dimensionAtObservation=AllDimensions"
ISO = dict(US="USA",EU="EA",CN="CHN",TW="TWN",JP="JPN",FI="FIN",DE="DEU",CL="CHL",MA="MAR",GB="GBR",HK="HKG",SG="SGP",KZ="KAZ",NG="NGA",PE="PER",SA="SAU",AU="AUS",ES="ESP",FR="FRA",LK="LKA",MY="MYS",PH="PHL",TH="THA",BR="BRA",CA="CAN",EG="EGY",IT="ITA",RU="RUS",VN="VNM",AE="ARE",AM="ARM",GE="GEO",MO="MAC",MT="MLT",QA="QAT",BY="BLR",CU="CUB",GR="GRC",IN="IND",MD="MDA",NL="NLD",TT="TTO",UA="UKR",AL="ALB",AO="AGO",AR="ARG",AZ="AZE",BD="BGD",BI="BDI",CO="COL",DK="DNK",HR="HRV",ID="IDN",KG="KGZ",KP="PRK",LT="LTU",LV="LVA",MX="MEX",MZ="MOZ",PK="PAK",RO="ROU",SE="SWE",SN="SEN",BB="BRB",BF="BFA",BG="BGR",BJ="BEN",BO="BOL",BW="BWA",CH="CHE",CI="CIV",DZ="DZA",FO="FRO",GW="GNB",IQ="IRQ",IS="ISL",KR="KOR",MK="MKD",MN="MNG",NE="NER",NO="NOR",NZ="NZL",PS="PSE",RW="RWA",TG="TGO",TJ="TJK",TN="TUN",XK="XKX",ZA="ZAF",ZM="ZMB",BA="BIH",BE="BEL",BH="BHR",BM="BMU",CM="CMR",CV="CPV",EC="ECU",GN="GIN",IE="IRL",IL="ISR",IR="IRN",JO="JOR",LB="LBN",ML="MLI",MM="MMR",MU="MUS",MV="MDV",NC="NCL",OM="OMN",PA="PAN",PR="PRI",PT="PRT",PY="PRY",RS="SRB",SI="SVN",SV="SLV",TR="TUR",UY="URY",VE="VEN",AT="AUT",BN="BRN",BZ="BLZ",CD="COD",CY="CYP",CZ="CZE",DJ="DJI",DO="DOM",ER="ERI",ET="ETH",FJ="FJI",GM="GMB",HN="HND",HU="HUN",JM="JAM",KY="CYM",LA="LAO",LI="LIE",LR="LBR",LS="LSO",LU="LUX",LY="LBY",MR="MRT",NA="NAM",PL="POL",SC="SYC",SD="SDN",SK="SVK",SY="SYR",TD="TCD",TZ="TZA",UG="UGA",UZ="UZB",YE="YEM",BS="BHS",BT="BTN",CR="CRI",EE="EST",GA="GAB",GH="GHA",GQ="GNQ",GT="GTM",HT="HTI",KE="KEN",KH="KHM",KM="COM",KW="KWT",MC="MCO",ME="MNE",MG="MDG",MW="MWI",NP="NPL",PG="PNG",SL="SLE",ST="STP",TM="TKM",ZW="ZWE",WW="WLD")
EU_GEO = {"AT", "BE", "BG", "CY", "CZ", "DE", "DK", "EE", "ES", "FI", "FR", "GR", "HR", "HU", "IE", "IT", "LT", "LU", "LV", "MT",
          "NL", "PL", "PT", "RO", "SE", "SI", "SK", "EU", "IS", "NO", "CH", "MK", "RS", "TR", "ME", "AL", "BA", "XK"}
SCALES = (1, 1000, 1000000, 1000000000, 0.001, 0.000001, 3.11034768e-05, 31.1034768)
# IMF: TradingView code suffix -> [(flow, version, key with {C}, transforms to try)]
IMF_SPEC = {
    "M0": [("MFS_CBS", "S121_L_MB_CBS..M"), ("MFS_MA", "NDMBM_MAI..M"), ("MFS_CBS", "S121_L_MB_XDC_CBS..M")],
    "CBBS": [("MFS_CBS", "S121_A_TA_ASEC_CB1SR..M"), ("MFS_CBS", "S121_A_TA_ASEC_CBS..M")],
    "INTR": [("MFS_IR", "MFS166_RT_PT_A_PT.M"), ("MFS_IR", "MFS171_RT_PT_A_PT.M"), ("MFS_IR", "MFS161_RT_PT_A_PT.M"), ("MFS_IR", "DISR_RT_PT_A_PT.M")],
    "DIR": [("MFS_IR", "MFS135_RT_PT_A_PT.M")], "BLR": [("MFS_IR", "MFS162_RT_PT_A_PT.M")],
    "INBR": [("MFS_IR", "IBRT_S3M_RT_PT_A_PT.M"), ("MFS_IR", "MMRT_RT_PT_A_PT.M")], "IR": [("MFS_IR", "MMRT_RT_PT_A_PT.M")],
    "UP": [("LS", "UP..M"), ("LS", "UP..Q")], "EP": [("LS", "E..M"), ("LS", "E..Q")], "UR": [("LS", "U..M"), ("LS", "U..Q")],
    "IPYY": [("PI", "IND.YOY_PCH_PT.M"), ("PI", "IND.SA_YOY_PCH_PT.M"), ("PI", "IND.IX.M")],
    "IPMM": [("PI", "IND.POP_PCH_PT.M"), ("PI", "IND.SA_POP_PCH_PT.M"), ("PI", "IND.SA_IX.M")],
    "MPRYY": [("PI", "C.YOY_PCH_PT.M"), ("PI", "C.IX.M")], "RSYY": [("PI", "G47.YOY_PCH_PT.M"), ("PI", "G47.IX.M")],
    "RSMM": [("PI", "G47.POP_PCH_PT.M"), ("PI", "G47.SA_POP_PCH_PT.M")],
    "PPIYY": [("PPI", "PPI.YOY_PCH_PT.M")], "PPIMM": [("PPI", "PPI.POP_PCH_PT.M")],
}
IMF_VER = {"MFS_CBS": "24.0.0", "MFS_MA": "10.0.1", "MFS_IR": "9.0.0", "LS": "9.0.0", "PI": "2.0.0", "PPI": "3.0.0", "IL": "13.0.1"}
OECD_INDSERV = "OECD.SDD.STES,DSD_STES@DF_INDSERV,4.3"
OECD_BTS = "OECD.SDD.STES,DSD_STES@DF_BTS,4.0"
OECD_CLI = "OECD.SDD.STES,DSD_STES@DF_CLI,4.1"
OECD_SPEC = {
    "IPYY": [(OECD_INDSERV, "M.PRVM.IX.BTE.Y._Z._Z.N"), (OECD_INDSERV, "M.PRVM.IX.BTE.N._Z._Z.N")],
    "IPMM": [(OECD_INDSERV, "M.PRVM.IX.BTE.Y._Z._Z.N")],
    "MPRYY": [(OECD_INDSERV, "M.PRVM.IX.C.Y._Z._Z.N"), (OECD_INDSERV, "M.PRVM.IX.C.N._Z._Z.N")],
    "RSYY": [(OECD_INDSERV, "M.TOVM.IX.G47.Y._Z._Z.N"), (OECD_INDSERV, "M.TOVM.IX.G47.N._Z._Z.N")],
    "RSMM": [(OECD_INDSERV, "M.TOVM.IX.G47.Y._Z._Z.N")],
    "BCOI": [(OECD_BTS, "M.BCICP.PB.C.Y._Z._Z.N"), (OECD_CLI, "M.BCICP.IX._Z.AA.IX._Z.H")],
    "CCI": [(OECD_CLI, "M.CCICP.IX._Z.AA.IX._Z.H")], "CU": [(OECD_BTS, "Q.CURT.PB.C.Y._Z.C.N")],
    "LEI": [(OECD_CLI, "M.LI.IX._Z.AA.IX._Z.H")],
}
# Eurostat (route eurostat:FLOW:KEY): suffix -> [(flow, key with {G}, scale)]
ESTAT_SPEC = {
    "UP": [("UNE_RT_M", "M.SA.TOTAL.THS_PER.T.{G}", 1000), ("UNE_RT_M", "M.NSA.TOTAL.THS_PER.T.{G}", 1000)],
    "IPYY": [("STS_INPR_M", "M.PRD.B-D.CA.PCH_SM.{G}", 1), ("STS_INPR_M", "M.PRD.B-D.SCA.PCH_SM.{G}", 1)],
    "IPMM": [("STS_INPR_M", "M.PRD.B-D.SCA.PCH_PRE.{G}", 1)],
    "MPRYY": [("STS_INPR_M", "M.PRD.C.CA.PCH_SM.{G}", 1)],
    "RSYY": [("STS_TRTU_M", "M.VOL_SLS.G47.CA.PCH_SM.{G}", 1), ("STS_TRTU_M", "M.VOL_SLS.G47.SCA.PCH_SM.{G}", 1)],
    "RSMM": [("STS_TRTU_M", "M.VOL_SLS.G47.SCA.PCH_PRE.{G}", 1)],
    "CIR": [("PRC_HICP_MANR", "M.RCH_A.TOT_X_NRG_FOOD.{G}", 1), ("PRC_HICP_MANR", "M.RCH_A.TOT_X_NRG_FOOD_NP.{G}", 1)],
    "BCOI": [("EI_BSSI_M_R2", "M.BS-ICI-BAL.SA.{G}", 1)], "CCI": [("EI_BSSI_M_R2", "M.BS-CSMCI-BAL.SA.{G}", 1)],
    "CU": [("EI_BSIN_Q_R2", "Q.BS-ICU-PC.SA.{G}", 1)],
}
PROVS = ("fred", "ecb", "eurostat", "oecd", "imf", "bis", "worldbank", "boe", "boj", "statcan", "census", "bls", "eia", "nyfed", "lib")


def get(url, data=None, headers=None, timeout=60):
    req = urllib.request.Request(url, data=data, headers=dict({"User-Agent": UA}, **(headers or {})))
    with urllib.request.urlopen(req, timeout=timeout) as h:
        raw = h.read()
    return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw


def period(p):
    p = str(p or "").strip()
    m = re.match(r"^(\d{4})-?M(\d{1,2})$", p) or re.match(r"^(\d{4})-(\d{2})$", p)
    if m:
        return "%s-%02d-01" % (m.group(1), int(m.group(2)))
    m = re.match(r"^(\d{4})-?Q([1-4])$", p)
    if m:
        return "%s-%02d-01" % (m.group(1), int(m.group(2)) * 3 - 2)
    if re.match(r"^\d{4}$", p):
        return p + "-01-01"
    return p[:10] if re.match(r"^\d{4}-\d{2}-\d{2}", p) else ""


def transform(pts, how):
    if not how:
        return pts
    import bisect
    ds = [d for d, _ in pts]
    out = []
    for i, (d, v) in enumerate(pts):
        base = None
        if how == "mom":
            base = pts[i - 1][1] if i else None
        else:
            y, m = int(d[:4]) - 1, int(d[5:7])
            ref = "%04d-%02d-%s" % (y, m, d[8:10])
            j = bisect.bisect_right(ds, ref) - 1
            if j >= 0 and ds[j][:7] == ref[:7]:
                base = pts[j][1]
        if base not in (None, 0):
            out.append((d, (v / base - 1) * 100))
    return out


def imf_parse(raw, dims):
    """{key: [(date, value)]} from IMF structure-specific data."""
    out = {}
    for m in re.finditer(rb"<Series\b([^>]*)>(.*?)</Series>", raw, re.S):
        pairs = [(k.decode(), v.decode()) for k, v in re.findall(rb'(\w+)="([^"]*)"', m.group(1))]
        names = [k for k, _ in pairs]
        upto = names.index("FREQUENCY") + 1 if "FREQUENCY" in names else len(dims)
        key = ".".join(v for _, v in pairs[:upto])
        pts = []
        for o in re.finditer(rb"<Obs\b[^>]*>", m.group(2)):
            t = re.search(rb'TIME_PERIOD="([^"]+)"', o.group(0))
            v = re.search(rb'OBS_VALUE="([-0-9.Ee+]+)"', o.group(0))
            if t and v:
                d = period(t.group(1).decode())
                if d:
                    pts.append((d, float(v.group(1))))
        out[key] = sorted(pts)
    return out


def csv_series(raw, dims):
    import csv
    import io
    out = {}
    for row in csv.DictReader(io.StringIO(raw.decode("utf-8-sig", "replace"))):
        key = ".".join(row.get(d, "") for d in dims)
        d = period(row.get("TIME_PERIOD"))
        try:
            v = float(row.get("OBS_VALUE") or "")
        except ValueError:
            continue
        if d:
            out.setdefault(key, []).append((d, v))
    return {k: sorted(v) for k, v in out.items()}


def te_full(te):
    if not te or te.get("value") is None:
        return None
    u = str(te.get("unit") or "")
    mult = 1e12 if re.search(r"trillion", u, re.I) else 1e9 if re.search(r"billion", u, re.I) else \
        1e6 if re.search(r"million", u, re.I) else 1e3 if re.search(r"thousand|/1K\b", u, re.I) else 1
    return float(te["value"]) * mult


def close(a, b):
    if a is None or b is None:
        return False
    if abs(b) < 1000:
        return abs(a - b) <= max(0.051, 0.006 * abs(b))
    return abs(a - b) <= 0.006 * abs(b)


def judge(pts, tvv, te, tev, gold=False, structured=False):
    """Best (score, scale, last_date, last_value, note) for one transformed series."""
    if not pts or str(pts[-1][0]) < "2024-06":
        return None
    best = None
    tail = pts[-3:]
    pct = (tvv is not None and abs(tvv) < 1000) or (tvv is None and tev is not None and abs(tev) < 1000)
    for s in SCALES:
        if s in (3.11034768e-05, 31.1034768) and not gold:
            continue
        if pct and s != 1 and not gold:
            continue
        sc = 0
        note = []
        if tvv is not None:
            for k, (d, v) in enumerate(reversed(tail)):
                if close(v * s, tvv):
                    sc += 3 if k == 0 else 2
                    note.append("tv@%s" % d)
                    break
            if not sc and not (structured and tev is not None):
                continue
        if tev is not None and te.get("asof"):
            ym = str(te["asof"])[:7]
            qs = "%s-%02d" % (ym[:4], (int(ym[5:7]) - 1) // 3 * 3 + 1)
            for d, v in pts[-24:]:
                if (d[:7] == ym or d[:7] == qs or (d[:4] == ym[:4] and d[5:7] == "01" and ym[5:7] == "12")) and close(v * s, tev):
                    sc += 2
                    note.append("te@%s" % d)
                    break
        if structured and tev is not None and "te@" in " ".join(note) and not any(n.startswith("tv@") for n in note):
            sc = 4 if (str(pts[-1][0])[:7] >= str(te.get("asof"))[:7]) else 0   # the source lags TradingView
        elif sc and not any(n.startswith("tv@") for n in note):
            sc = 0
        if sc and (best is None or sc > best[0]):
            best = (sc, s, pts[-1][0], pts[-1][1] * s, " ".join(note))
    return best


def wants(desc):
    d = (desc or "").lower()
    if re.search(r"\byoy\b|year over year|annual growth", d):
        return (None, "yoy")
    if re.search(r"\bmom\b|month over month", d):
        return (None, "mom")
    if re.search(r"\bqoq\b", d):
        return (None, "qoq")
    return (None,)


def main():
    import boto3
    import importlib.util as iu
    from ops_report import report
    spec = iu.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(spec)
    spec.loader.exec_module(A)
    done = set(json.loads((ROOT / "aws/ops/STAGED/ops_10370_econ_picks.json").read_text()))
    ids = [i for i in json.loads((ROOT / "aws/ops/STAGED/ops_10367_econ_rows.json").read_text()) if i not in done]
    s3 = boto3.client("s3")
    t0 = time.time()
    with report("ops_10373_econ_free_match2") as r:
        prices = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/te-feed.json")["Body"].read()).get("prices") or {}
        tv = {}
        for i in range(0, len(ids), 200):
            body = json.dumps({"symbols": {"tickers": ids[i:i + 200], "query": {"types": []}}, "columns": ["close", "description"]}).encode()
            for mk in ("economics2", "global"):
                try:
                    d = json.loads(get("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                        "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
                    for row in d.get("data") or []:
                        tv.setdefault(row["s"], row["d"])
                except Exception:  # noqa: BLE001
                    pass
        r.kv(rows=len(ids), tv_values=len(tv), te_values=sum(1 for i in ids if i.split(":")[1] in prices))
        rows = {}
        for i in ids:
            c = i.split(":")[1]
            t = tv.get(i) or [None, None]
            rows[i] = {"cc": c[:2], "ind": c[2:], "tvv": t[0], "desc": t[1], "te": prices.get(c)}
        need_imf = {(f, k) for i, x in rows.items() for f, k in IMF_SPEC.get(x["ind"], [])}
        need_oecd = {(f, k) for i, x in rows.items() for f, k in OECD_SPEC.get(x["ind"], [])}
        bulk, errs = {}, {}

        def imf_one(fk):
            f, k = fk
            dims = ["COUNTRY"] + (["INDICATOR", "TYPE_OF_TRANSFORMATION", "FREQUENCY"] if f in ("MFS_CBS", "LS") else
                                  ["INDICATOR", "UNIT", "FREQUENCY"] if f == "MFS_MA" else ["INDICATOR", "FREQUENCY"] if f == "MFS_IR" else
                                  ["PRODUCTION_INDEX", "TYPE_OF_TRANSFORMATION", "FREQUENCY"] if f == "PI" else
                                  ["INDICATOR", "TYPE_OF_TRANSFORMATION", "FREQUENCY"])
            try:
                raw = get(IMF % (f, IMF_VER[f], "." + k), headers={"Accept": "application/vnd.sdmx.structurespecificdata+xml;version=2.1"}, timeout=120)
                return fk, imf_parse(raw, dims), None
            except Exception as ex:  # noqa: BLE001
                return fk, {}, repr(ex)[:160]

        def oecd_one(fk):
            f, k = fk
            dims = ["REF_AREA", "FREQ", "MEASURE", "UNIT_MEASURE", "ACTIVITY", "ADJUSTMENT", "TRANSFORMATION", "TIME_HORIZ", "METHODOLOGY"]
            try:
                raw = get(OECD % (f, "." + k), headers={"Accept": "application/vnd.sdmx.data+csv; charset=utf-8"}, timeout=120)
                return fk, csv_series(raw, dims), None
            except Exception as ex:  # noqa: BLE001
                return fk, {}, repr(ex)[:160]
        with ThreadPoolExecutor(max_workers=4) as ex:
            for fk, got, er in ex.map(imf_one, sorted(need_imf)):
                bulk[("imf",) + fk] = got
                if er:
                    errs["imf %s %s" % fk] = er
        for fk in sorted(need_oecd):                              # OECD asks for few calls a minute: one at a time
            fk, got, er = oecd_one(fk)
            bulk[("oecd",) + fk] = got
            if er:
                errs["oecd %s %s" % fk] = er
            time.sleep(4)
        # gold reserves: find the International Liquidity indicator for gold in fine troy ounces, then all countries
        gold = {}
        try:
            raw = get(IMF % ("IL", IMF_VER["IL"], "USA...M"), headers={"Accept": "application/vnd.sdmx.structurespecificdata+xml;version=2.1"}, timeout=120)
            inds = sorted({a for a in re.findall(rb'INDICATOR="([^"]+)"', raw)})
            r.log("IL indicators for USA: %s" % b" ".join(inds)[:1500].decode())
            gi = [x.decode() for x in inds if re.search(rb"GOLD|_G_|GLD", x, re.I)]
            r.log("IL gold-like: %s" % gi[:30])
            for g in gi[:6]:
                r.log("IL %s USA last: %s" % (g, [v[-1] for k2, v in imf_parse(get(IMF % ("IL", IMF_VER["IL"], "USA." + g + "..M"), headers={"Accept": "application/vnd.sdmx.structurespecificdata+xml;version=2.1"}, timeout=60), []).items() if v][:3]))
                try:
                    rawg = get(IMF % ("IL", IMF_VER["IL"], "." + g + "..M"), headers={"Accept": "application/vnd.sdmx.structurespecificdata+xml;version=2.1"}, timeout=120)
                    gold.update(imf_parse(rawg, ["COUNTRY", "INDICATOR", "TYPE_OF_TRANSFORMATION", "FREQUENCY"]))
                except Exception as ex2:  # noqa: BLE001
                    errs["il " + g] = repr(ex2)[:160]
        except Exception as ex:  # noqa: BLE001
            errs["il"] = repr(ex)[:160]
        r.kv(imf_bulk=len(need_imf), oecd_bulk=len(need_oecd), gold_series=len(gold), errors=len(errs), bulk_s=int(time.time() - t0))
        r.log("errors: %s" % json.dumps(errs)[:2500])

        def structured(i, x):
            iso = ISO.get(x["cc"])
            cands = []
            for f, k in IMF_SPEC.get(x["ind"], []):
                for key, pts in (bulk.get(("imf", f, k)) or {}).items():
                    if key.split(".")[0] == iso or (iso == "EA" and key.split(".")[0] in ("EA", "G163", "U2")):
                        cands.append(({"kind": "imfsdmx", "flow": f, "ver": IMF_VER[f], "key": key}, pts))
            for f, k in OECD_SPEC.get(x["ind"], []):
                for key, pts in (bulk.get(("oecd", f, k)) or {}).items():
                    if key.split(".")[0] == iso or (iso == "EA" and key.split(".")[0] in ("EA20", "EA19", "EA")):
                        cands.append(({"kind": "oecdsdmx", "flow": f, "key": key}, pts))
            if x["ind"] == "GRES":
                for key, pts in gold.items():
                    if key.split(".")[0] == iso:
                        cands.append(({"kind": "imfsdmx", "flow": "IL", "ver": IMF_VER["IL"], "key": key}, pts))
            if x["ind"] == "INTR" and x["cc"] not in ("WW",):
                cc = "XM" if x["cc"] == "EU" else x["cc"]
                cands.append(({"kind": "bissdmx", "flow": "WS_CBPOL", "key": "M." + cc}, None))
                cands.append(({"kind": "bissdmx", "flow": "WS_CBPOL", "key": "D." + cc}, None))
            if x["cc"] in EU_GEO:
                g = {"EU": "EA20", "GR": "EL"}.get(x["cc"], x["cc"])
                for f, k, sc in ESTAT_SPEC.get(x["ind"], []):
                    cands.append(({"kind": "route", "target": "eurostat:%s:%s" % (f, k.format(G=g)), "scale": sc}, None))
            if x["ind"] in ("UP", "EP") and iso and len(iso) == 3:
                ind = "UNE_TUNE_SEX_AGE_NB" if x["ind"] == "UP" else "EMP_TEMP_SEX_AGE_NB"
                for fq in ("M", "Q"):
                    cands.append(({"kind": "ilo", "indicator": "%s_%s" % (ind, fq), "ref_area": iso, "sex": "SEX_T",
                                   "classif1": "AGE_YTHADULT_YGE15", "scale": 1000}, None))
            if x["ind"] == "CBBS" and x["cc"] in EU_GEO and x["cc"] != "EU":
                cands.append(({"kind": "route", "target": "ecb:ILM:M.%s.N.T000.Z5.Z01" % x["cc"]}, None))
                cands.append(({"kind": "route", "target": "ecb:ILM:W.%s.N.T000.Z5.Z01" % x["cc"]}, None))
            if x["cc"] == "EU" and x["ind"] == "CIR":
                cands.append(({"kind": "route", "target": "ecb:ICP:M.U2.N.XEF000.4.ANR"}, None))
            return cands

        def fetch_pts(e):
            k = e["kind"]
            if k == "route":
                d = json.loads(get(PROXY + "/series?id=" + urllib.parse.quote(e["target"], safe=""), timeout=70))
                pts = []
                for row in d.get("ohlc") or []:
                    try:
                        pts.append((str(row[0])[:10], float(row[4])))
                    except (IndexError, TypeError, ValueError):
                        continue
                if not pts:
                    for o in d.get("obs") or []:
                        try:
                            pts.append((str(o[0])[:10], float(o[1])))
                        except (IndexError, TypeError, ValueError):
                            continue
                return sorted(pts), (d.get("name") or d.get("title") or "")
            if k == "ilo":
                import csv
                import io
                raw = get("https://rplumber.ilo.org/data/indicator/?" + urllib.parse.urlencode(
                    {"id": e["indicator"], "ref_area": e["ref_area"], "sex": "SEX_T", "classif1": e["classif1"], "timefrom": "2018",
                     "type": "code", "format": ".csv"}), timeout=60)
                pts = []
                for row in csv.DictReader(io.StringIO(raw.decode("utf-8-sig", "replace"))):
                    d = period(row.get("time") or "")
                    try:
                        pts.append((d, float(row.get("obs_value") or "")))
                    except ValueError:
                        continue
                return sorted(p for p in pts if p[0]), "ILO"
            if k == "bissdmx":
                raw = get("https://stats.bis.org/api/v2/data/dataflow/BIS/%s/1.0/%s?startPeriod=2018&format=csv" % (e["flow"], e["key"]), timeout=60)
                s = csv_series(raw, ["TIME_PERIOD"])
                pts = sorted(p for v in s.values() for p in v)
                return [(d, v) for d, v in pts], "BIS policy rate"
            return [], ""

        def search(desc):
            try:
                d = json.loads(get(PROXY + "/symsearch?" + urllib.parse.urlencode({"q": desc, "limit": 12}), timeout=40))
            except Exception:  # noqa: BLE001
                return []
            out = []
            for row in d.get("rows") or []:
                sid = str(row.get("id") or "")
                if sid.split(":")[0].lower() in PROVS and not sid.upper().startswith("ECONOMICS:"):
                    out.append((sid, str(row.get("title") or row.get("name") or row.get("t") or "")))
            return out[:5]

        def one(i):
            try:
                return one_(i)
            except Exception as ex:  # noqa: BLE001
                return i, None, "error %s" % repr(ex)[:80]

        def one_(i):
            x = rows[i]
            tvv, te = x["tvv"], x["te"]
            tev = te_full(te)
            if tvv is None and tev is None:
                return i, None, "no value to check"
            hows = wants(x["desc"] or (te or {}).get("cat"))
            tried, best = 0, None
            word = ((x["desc"] or "").split() or [""])[0].lower()
            cands = structured(i, x)
            for e, pts in cands:
                try:
                    if pts is None:
                        pts, _ = fetch_pts(e)
                except Exception:  # noqa: BLE001
                    continue
                if "scale" in e:
                    pts = [(d, v * e["scale"]) for d, v in pts]
                for how in hows:
                    tried += 1
                    j = judge(transform(pts, how), tvv, te or {}, tev, gold=x["ind"] == "GRES", structured=True)
                    if j and (best is None or j[0] > best[0]):
                        best = (j[0], dict(e, **({"transform": how} if how else {})), j, "structured")
            if (best is None or best[0] < 5) and x["desc"]:
                for sid, title in search(x["desc"]):
                    if word and word not in title.lower() and x["cc"] != "US":
                        continue
                    try:
                        pts, _ = fetch_pts({"kind": "route", "target": sid})
                    except Exception:  # noqa: BLE001
                        continue
                    for how in hows:
                        tried += 1
                        j = judge(transform(pts, how), tvv, te or {}, tev)
                        if j and (best is None or j[0] > best[0]):
                            best = (j[0], dict({"kind": "route", "target": sid, "title": title[:120]}, **({"transform": how} if how else {})), j, "search")
            return i, best, "tried %d" % tried
        res = {}
        with ThreadPoolExecutor(max_workers=12) as ex:
            for i, best, note in ex.map(one, ids):
                if time.time() - t0 > 3000:
                    break
                res[i] = {"best": best, "note": note, "tvv": rows[i]["tvv"], "desc": rows[i]["desc"], "te": rows[i]["te"]}
        strong = {i: v for i, v in res.items() if v["best"] and (v["best"][0] >= 5 or (v["best"][0] >= 4 and v["best"][3] == "structured"))}
        tv_only = {i: v for i, v in res.items() if v["best"] and i not in strong and v["best"][0] >= 3}
        r.kv(checked=len(res), strong_matches=len(strong), tv_or_te_only=len(tv_only),
             via_structured=sum(1 for v in strong.values() if v["best"][3] == "structured"), elapsed_s=int(time.time() - t0))
        for i in sorted(strong)[:60]:
            b = strong[i]["best"]
            r.log("%s %s | %s | %s" % (i, strong[i]["desc"], json.dumps(b[1])[:160], b[2]))
        A.embed(r, "m73", res)
        r.ok("%d strong matches, %d with one check only, of %d rows" % (len(strong), len(tv_only), len(ids)))


if __name__ == "__main__":
    main()
