"""match - finds, for every FRED series the platform uses, the publisher's own series that carries the same numbers.

Nothing is guessed from names: a publisher series is a twin only when its values equal FRED's on the dates both have.
Two passes over the publishers' files: the first notes which series share the newest values of a FRED series (any power of
ten apart), the second reads those candidates whole and compares the full history."""
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
import csv
import gzip
import io
import json
import math
import os
import statistics as st
import sys
import urllib.parse
import urllib.request
from datetime import date

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "aws", "lambdas", "justhodl-direct-sources", "source"))
import ds_read as R

UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)", "Accept": "*/*"}
FRB = "https://www.federalreserve.gov/datadownload/Output.aspx?rel=%s&filetype=zip"
BLS = "https://download.bls.gov/pub/time.series/"
CEN = "https://www.census.gov/econ_getzippedfile/?programCode=%s"
FILES = {}
for _r in "H15 H41 H8 H10 H6 H3 G17 G19 G20 CP PRATES CHGDEL SLOOS SCOOS FOR E2 Z1".split():
    FILES["frb:" + _r] = FRB % _r
for _f in "MQA":
    FILES["bea:" + _f] = "https://apps.bea.gov/national/Release/TXT/NipaData%s.txt" % _f
for _p in "MARTS MRTS MRTSADV M3 M3ADV MTIS MWTS RESCONST RESSALES VIP HV FTD FTDADV QFR BFS QSS".split():
    FILES["census:" + _p] = CEN % _p
_T = "https://"
for _k, _u in {
        "nfci": "api.data.chicagofed.org/NFCI/nfci-data-series-csv.csv", "cfnai": "api.data.chicagofed.org/CFNAI/cfnai-data-series-csv.csv",
        "pmms": "www.freddiemac.com/pmms/docs/PMMS_history.csv", "epu": "www.policyuncertainty.com/media/All_Daily_Policy_Data.csv",
        "mbos": "www.philadelphiafed.org/-/media/FRBP/Assets/Surveys-And-Data/MBOS/Historical-Data/Data-Series/bos_history.csv?sc_lang=en",
        "empire": "www.newyorkfed.org/medialibrary/media/survey/empire/data/esms_seasonallyadjusted_allseries.csv",
        "kimw": "www.federalreserve.gov/data/yield-curve-tables/feds200533.csv",
        "realtor": "econdata.s3-us-west-2.amazonaws.com/Reports/Core/RDC_Inventory_Core_Metrics_Country_History.csv"}.items():
    FILES["csv:" + _k] = _T + _u
FILES["csv:sca"] = "http://www.sca.isr.umich.edu/files/tbmics.csv"
FILES["csv:scapx"] = "http://www.sca.isr.umich.edu/files/tbmpx1px5.csv"
BLS_SURVEYS = {"cu": None, "ce": ("ce.data.0.AllCESSeries",), "ln": ("ln.data.1.AllData",), "jt": ("jt.data.1.AllItems",), "wp": None, "pc": None,
               "pr": ("pr.data.1.AllData",), "ei": None, "ci": ("ci.data.1.AllData",), "la": ("la.data.3.AllStatesS", "la.data.2.AllStatesU"), "ap": None}
TABLE_KW = {"csv:sca": {"dates": ("Month", "YYYY")}, "csv:scapx": {"dates": ("Month", "YYYY")}, "csv:epu": {"dates": ("day", "month", "year")}}


def dated(u):
    return u.replace("{year}", str(date.today().year)).replace("{ym}", date.today().strftime("%Y%m")).replace("{today}", date.today().isoformat())


def fetch(job):
    k, u, d = job
    form = None
    if k in EXTRA:
        u, form = dated(u), EXTRA[k][3] and urllib.parse.urlencode({a: dated(b) for a, b in EXTRA[k][3].items()}).encode()
    p = os.path.join(d, k.replace(":", "_").replace("/", "_"))
    for i in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers=UA, data=form), timeout=300) as r, open(p, "wb") as f:
                while True:
                    b = r.read(1 << 20)
                    if not b:
                        break
                    f.write(b)
            return k, p, os.path.getsize(p)
        except Exception as e:  # noqa: BLE001
            err = "%s %s" % (type(e).__name__, str(e)[:80])
    return k, None, err


OECD = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.%s?format=csvfile"
WB = "https://api.worldbank.org/v2/country/all/indicator/%s?format=json&per_page=25000"
EIA = "https://www.eia.gov/dnav/%s/hist_xls/%s.xls"
WORLD = {"oecd:FINMARK": OECD % "STES,DSD_STES@DF_FINMARK,4.0/all", "oecd:INDSERV": OECD % "STES,DSD_STES@DF_INDSERV,4.3/all", "oecd:CLI": OECD % "STES,DSD_STES@DF_CLI,4.1/all",
         "oecd:BTS": OECD % "STES,DSD_STES@DF_BTS,4.0/all", "oecd:UNE": OECD % "TPS,DSD_LFS@DF_IALFS_UNE_M,1.0/all", "oecd:KEI": OECD % "STES,DSD_KEI@DF_KEI,4.0/all",
         "oecd:CPI": OECD % "TPS,DSD_PRICES@DF_PRICES_ALL,1.0/.M+Q.N.CPI.PA._T+_TXCP01_NRG.N.GY",
         "bis:EER": "https://stats.bis.org/api/v1/data/WS_EER/M.N+R.B+N./all?format=csv", "bis:TC": "https://stats.bis.org/api/v1/data/WS_TC/Q./all?format=csv",
         "ecb:FM": "https://data-api.ecb.europa.eu/service/data/FM/D.U2.EUR.4F.KR..LEV?format=csvdata", "ecb:EST": "https://data-api.ecb.europa.eu/service/data/EST?format=csvdata",
         "ecb:ILM": "https://data-api.ecb.europa.eu/service/data/ILM/W.U2.C.T000000.Z5.Z01?format=csvdata",
         "estat:HICP": "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/prc_hicp_midx/M.I15+I25.CP00+TOT_X_NRG_FOOD+NRG+FOOD.?format=SDMX-CSV",
         "estat:GDP": "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/namq_10_gdp/Q.CLV10_MNAC+CLV10_MEUR+CLV15_MEUR+CLV20_MEUR+CLV20_MNAC+CP_MNAC+CP_MEUR.SCA.B1GQ.?format=SDMX-CSV"}
for _i in "FP.CPI.TOTL.ZG SP.POP.TOTL NY.GDP.MKTP.CD NY.GDP.PCAP.KD NY.GDP.MKTP.KD SL.UEM.TOTL.ZS SL.UEM.1524.ZS CM.MKT.LCAP.GD.ZS".split():
    WORLD["wb:" + _i] = WB % _i
for _g, _s in [("pet", x) for x in "RWTCd RWTCm RWTCw RBRTEd RBRTEm EMM_EPMR_PTE_NUS_DPGw EMM_EPM0_PTE_NUS_DPGw EMD_EPD2D_PTE_NUS_DPGw EER_EPMRU_PF4_RGC_DPGd EER_EPD2F_PF4_Y35NY_DPGd EER_EPJK_PF4_RGC_DPGd EER_EPLLPA_PF4_Y44MB_DPGd WCESTUS1w WCSSTUS1w WGTSTUS1w WDISTUS1w".split()] + \
             [("ng", x) for x in "RNGWHHDd RNGWHHDw RNGWHHDm N9140US2m".split()]:
    WORLD["eia:" + _s] = EIA % (_g, _s)
BOE = "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/1997&Dateto=now&SeriesCodes=IUDSOIA&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N"
NYF, FRBP = "https://markets.newyorkfed.org/api/", "https://www.philadelphiafed.org/-/media/FRBP/Assets/Surveys-And-Data/"
# key: (reader, address, words for the reader, form)
CLE, ATL = "https://www.clevelandfed.org/-/media/files/webcharts/", "https://www.atlantafed.org/-/media/Project/Atlanta/FRBA/Documents/research-and-data/data/"
FD, BISV = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/", "https://stats.bis.org/api/v2/data/dataflow/BIS/"
EXTRA = {"claims:us": ("claims", "https://oui.doleta.gov/unemploy/wkclaims/report.asp", {}, {"level": "us", "final_yr": "{year}", "strtdate": "1967", "enddate": "{year}", "filetype": "xml", "submit": "Submit"}),
         "nyfed:rates": ("nyfed_rates", NYF + "rates/all/search.json?startDate=2000-07-03&endDate={today}&type=rate", {}, None), "nyfed:volumes": ("nyfed_rates", NYF + "rates/all/search.json?startDate=2016-03-01&endDate={today}&type=volume", {}, None),
         "nyfed:averages": ("nyfed_rates", NYF + "rates/secured/sofrai/search.json?startDate=2020-03-02&endDate={today}", {}, None),
         "nyfed:rrp": ("desk", NYF + "rp/reverserepo/propositions/search.json?startDate=2003-01-01", {}, None), "nyfed:ops": ("desk", NYF + "rp/results/search.json?startDate=2000-07-01", {}, None),
         "bts:tsi": ("table_csv", "https://data.bts.gov/resource/bw6n-ddqk.csv?$limit=5000&$order=obs_date", {"dates": ["obs_date"]}, None),
         "kcfed:fsi": ("table_csv", "https://kcresearch-share.kansascityfed.org/kc-fsi/kcfsi.csv", {}, None), "kcfed:fsih": ("table_csv", "https://kcresearch-share.kansascityfed.org/kc-fsi/KCFSI_History.csv", {}, None),
         "dallas:igrea": ("book", "https://www.dallasfed.org/-/media/Documents/research/igrea/igrea.xlsx", {}, None), "dallas:wei": ("book", "https://www.dallasfed.org/-/media/documents/research/wei/weekly-economic-index.xlsx", {}, None),
         "dallas:tmos": ("book", "https://www.dallasfed.org/~/media/Documents/research/surveys/tmos/documents/index_sa.xls", {}, None),
         "atlanta:gdpnow": ("book", "https://www.atlantafed.org/-/media/Project/Atlanta/FRBA/Documents/research-and-data/data/gdpnow/GDPTrackingModelDataAndForecasts.xlsx", {}, None),
         "philly:coin": ("book", FRBP + "coincident/coincident-revised.xls", {}, None), "fhfa:hpi": ("fhfa", "https://www.fhfa.gov/hpi/download/monthly/hpi_master.csv", {}, None),
         "boe:sonia": ("table_csv", BOE, {}, None), "ust:hqm": ("hqm", "https://home.treasury.gov/system/files/226/hqm_24_28.xls", {}, None), "ust:hqmeom": ("hqm", "https://home.treasury.gov/system/files/226/hqmeom_24_28.xls", {}, None),
         "ust:tic": ("cslt", "https://ticdata.treasury.gov/resource-center/data-chart-center/tic/Documents/cslt.zip", {}, None),
         "ust:debt": ("fiscal", FD + "v2/accounting/od/debt_to_penny?fields=record_date,debt_held_public_amt,intragov_hold_amt,tot_pub_debt_out_amt&page[size]=10000&sort=record_date", {"last": "Q"}, None),
         "ust:mts": ("fiscal", FD + "v1/accounting/mts/mts_table_1?page[size]=10000&sort=record_date", {"by": "month"}, None),
         "imf:PCPS": ("sdmx_xml", "https://api.imf.org/external/sdmx/2.1/data/PCPS", {}, None),
         "boj:assets": ("boj", "https://www.stat-search.boj.or.jp/api/v1/getDataCode?format=json&lang=en&db=BS01&startDate=199001&endDate={ym}&code=MABJMTA", {}, None),
         "bis:eer": ("bis_wide", "https://data.bis.org/static/bulk/WS_EER_csv_col.zip", {"dims": ["FREQ", "EER_TYPE", "EER_BASKET", "REF_AREA"]}, None),
         "bis:credit": ("bis_wide", "https://data.bis.org/static/bulk/WS_TC_csv_col.zip", {"dims": ["FREQ", "BORROWERS_CTY", "TC_BORROWERS", "TC_LENDERS", "VALUATION", "UNIT_TYPE", "TC_ADJUST"]}, None),
         "ust:owners": ("fiscal", FD + "v1/accounting/tb/ofs2_estimated_ownership_treasury_securities?page[size]=10000&sort=record_date", {"by": "owner"}, None),
         "estat:HICP2": ("sdmx", "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/prc_hicp_midx/M.I15.CP00.EA+EA19+EA20+DE+FR+IT+ES?format=SDMX-CSV", {}, None),
         "estat:HICP3": ("sdmx", "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/prc_hicp_minr/M..TOTAL.EA+EA19+EA20+DE+FR+IT+ES?format=SDMX-CSV", {}, None),
         "vehicles:bea": ("book", "https://apps.bea.gov/national/xls/gap_hist.xlsx", {}, None),
         "indeed:us": ("table_csv", "https://raw.githubusercontent.com/hiring-lab/job_postings_tracker/master/US/aggregate_job_postings_US.csv", {}, None),
         "epu:equity": ("table_csv", "https://www.policyuncertainty.com/media/All_Infectious_EMV_Data.csv", {"dates": ["day", "month", "year"]}, None),
         "epu:global": ("book", "https://www.policyuncertainty.com/media/Global_Policy_Uncertainty_Data.xlsx", {}, None),
         "zillow:us": ("table_csv", "https://files.zillowstatic.com/research/public_csvs/zhvi/Metro_zhvi_uc_sfrcondo_tier_0.33_0.67_sm_sa_month.csv", {}, None),
         "cleveland:median": ("table_csv", CLE + "mediancpi/mcpi_revised.csv?sc_lang=en", {}, None), "cleveland:trim": ("table_csv", CLE + "mediancpi/trim_revised.csv?sc_lang=en", {}, None),
         "cleveland:mchart": ("table_csv", CLE + "mediancpi/mediancpi_chartdata.csv?sc_lang=en", {}, None), "cleveland:exp": ("book", CLE + "inflationexpectations/inflation-expectations.xlsx?sc_lang=en", {}, None),
         "atlanta:sticky": ("book", ATL + "sticky-price/sticky-price.xlsx", {}, None), "atlanta:wages": ("book", ATL + "wage-growth-tracker/wage-growth-data.xlsx", {}, None),
         "dallas:pce": ("book", "https://www.dallasfed.org/-/media/documents/research/pce/pcedata.xlsx", {}, None), "dallas:debt": ("book", "https://www.dallasfed.org/~/media/documents/research/govdebt.xlsx", {}, None),
         "epu:equityd": ("table_csv", "https://www.policyuncertainty.com/media/All_Daily_Equity_Data.csv", {"dates": ["day", "month", "year"]}, None),
         "nber:dates": ("recessions", "https://www.nber.org/sites/default/files/2023-03/BCDC_spreadsheet_for_website.xlsx", {}, None),
         "dfa:board": ("dfa", "https://www.federalreserve.gov/releases/z1/dataviz/download/zips/dfa.zip", {}, None),
         "indeed:us": ("long_csv", "https://raw.githubusercontent.com/hiring-lab/job_postings_tracker/master/US/aggregate_job_postings_US.csv", {"by": ["variable"], "cols": ["indeed_job_postings_index_SA", "indeed_job_postings_index_NSA"]}, None),
         "zillow:us": ("wide_csv", "https://files.zillowstatic.com/research/public_csvs/zhvi/Metro_zhvi_uc_sfrcondo_tier_0.33_0.67_sm_sa_month.csv", {"only": "United States"}, None),
         "pwt:data": ("panel", "https://dataverse.nl/api/access/datafile/554105", {"cols": ["rgdpna", "rkna"]}, None), "partners:census": ("partners", "https://www.census.gov/foreign-trade/balance/country.xlsx", {}, None),
         "h10:broad": ("html_table", "https://www.federalreserve.gov/releases/h10/summary/jrxwtfbc_nm.htm", {}, None), "h10:advanced": ("html_table", "https://www.federalreserve.gov/releases/h10/summary/jrxwtfnc_nm.htm", {}, None),
         "h10:emerging": ("html_table", "https://www.federalreserve.gov/releases/h10/summary/jrxwtfoc_nm.htm", {}, None),
         "ust:hqmpar": ("book", "https://home.treasury.gov/system/files/226/hqm_qh_pars.xls", {}, None)}
LIB_SKIP = {"fed-board", "bea", "census-us", "cftc", "finra", "te-mirror", "coinmetrics", "cmc", "cryptoquant", "cryptovenues", "bitview", "cryptodesk", "defillama", "deribit", "coinbase", "altsbtc", "occ", "sec-midas", "dtcc",
            "taiwan-revenue", "ici-flows", "nasa", "embaskets"}


def bls_files():
    import re
    out = {}
    for sv, only in BLS_SURVEYS.items():
        with urllib.request.urlopen(urllib.request.Request(BLS + sv + "/", headers=UA), timeout=60) as r:
            fs = sorted(set(re.findall(r">(%s\.data\.[A-Za-z0-9.\-_]+)<" % sv, r.read().decode("latin-1"), re.I)))
        for f in only or fs:
            out["bls:" + f] = BLS + sv + "/" + f
    return out


def read(k, p, wanted=None, names=None):
    kind = k.split(":")[0]
    if kind == "frb":
        return R.frb(open(p, "rb").read(), wanted, names)
    if kind == "bea":
        return R.bea(open(p, encoding="latin-1"), wanted)
    if kind == "bls":
        return R.bls(open(p, encoding="latin-1"), wanted)
    if kind == "census":
        return R.census(open(p, "rb").read(), wanted, names)
    raw = open(p, "rb").read()
    if k in EXTRA:
        return R.READERS[EXTRA[k][0]](raw, wanted=wanted, **EXTRA[k][2])
    if kind == "lib":
        d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        if names is not None:
            names.update({i: (x.get("u"), "1", x.get("n") or "") for i, x in d.items()})
        return ((i, [o for o in x["o"] if o[1] is not None]) for i, x in d.items() if wanted is None or i in wanted)
    if kind in ("oecd", "bis", "ecb", "estat"):
        return R.sdmx_csv(raw, wanted)
    if kind == "wb":
        return R.worldbank(raw, wanted)
    if kind == "eia":
        return R.eia_xls(raw, wanted)
    if k == "csv:kimw":
        t = raw.decode("latin-1").splitlines()
        i = next(i for i, x in enumerate(t) if x.lower().startswith(("date", '"date')))
        return R.table(csv.reader(t[i:]), wanted=wanted)
    return R.table_csv(raw, wanted=wanted, **TABLE_KW.get(k, {}))


def freq(obs):
    if len(obs) < 3:
        return "?"
    o = [date.fromisoformat(x[0]).toordinal() for x in obs[-30:]]
    g = st.median(b - a for a, b in zip(o, o[1:]))
    return "D" if g <= 4 else "W" if g <= 10 else "BW" if g <= 20 else "M" if g <= 40 else "Q" if g <= 100 else "S" if g <= 200 else "A"


def mant(v):
    if not v:
        return None
    s = "%.3e" % v
    return s.split("e")[0]


def anchors(fred, n=14):
    """{(freq, day, mantissa): [ids]} over the newest n readings, and how many each id has."""
    ix, cnt = defaultdict(list), {}
    for sid, obs in fred.items():
        f = freq(obs)
        a = [(d, mant(v)) for d, v in obs[-1500:] if mant(v)][-n:]          # days with a zero say nothing about which series it is
        cnt[sid] = len(a)
        for d, m in a:
            ix[(f, d, m)].append(sid)
    return ix, cnt


_IX = _DAYS = None


def _init(ix):
    global _IX, _DAYS
    _IX, _DAYS = ix, {(f, d) for f, d, _ in ix}


def pass1(job):
    k, p = job
    votes, n = defaultdict(int), 0
    try:
        for sid, obs in read(k, p):
            n += 1
            f = freq(obs)
            for d, v in obs:
                if (f, d) in _DAYS:
                    for x in _IX.get((f, d, mant(v)), ()):
                        votes[(x, sid)] += 1
    except Exception as e:  # noqa: BLE001
        return k, n, {}, "%s %s" % (type(e).__name__, str(e)[:120])
    return k, n, dict(votes), None


def pass2(job):
    k, p, want = job
    names = {}
    return k, {s: o for s, o in read(k, p, want, names)}, names


def compare(f, d):
    """FRED's readings against the publisher's: scale, days shared, days equal, the largest gap, first and last days."""
    fd, dd = dict(map(tuple, f)), dict(map(tuple, d))
    both = [x for x in fd if x in dd]
    r = [fd[x] / dd[x] for x in both if dd[x] and fd[x] and fd[x] / dd[x] > 0]
    if len(both) < 3 or not r:
        return None
    k = round(math.log10(st.median(r)))
    sc = 10.0 ** k
    dec = max([len(repr(v).split(".")[1]) if "." in repr(v) and "e" not in repr(v) else 0 for v in list(fd.values())[-40:]] + [0])
    tol = 0.5001 * 10.0 ** -min(dec, 6)
    bad = [(x, fd[x], dd[x] * sc) for x in both if abs(fd[x] - dd[x] * sc) > max(tol, 2e-6 * abs(fd[x]))]
    gap = max([abs(a - b) / (abs(a) or 1) for _, a, b in bad] + [0])
    return {"scale": k, "n": len(both), "eq": len(both) - len(bad), "gap": round(gap, 6), "bad": [b[0] for b in bad[-3:]],
            "f": [f[0][0], f[-1][0], len(f)], "d": [d[0][0], d[-1][0], len(d)]}


def run(fred, files, workers=4, log=print):
    """files = {key: path}. -> {fred id: [candidates, best first]}"""
    ix, cnt = anchors(fred)
    votes, order = defaultdict(list), sorted(files, key=lambda k: -os.path.getsize(files[k]))
    with ProcessPoolExecutor(workers, initializer=_init, initargs=(dict(ix),)) as ex:
        for k, n, v, err in ex.map(pass1, [(k, files[k]) for k in order]):
            log("%s: %d series%s" % (k, n, " " + err if err else ""))
            for (x, s), c in v.items():
                if c >= max(3, 0.5 * cnt[x]):
                    votes[x].append((c, k, s))
    want = defaultdict(set)
    for x, v in votes.items():
        v.sort(reverse=True)
        same = [t for t in v if t[2] == x]
        votes[x] = (same + [t for t in v if t[2] != x])[:14]
        for _, k, s in votes[x]:
            want[k].add(s)
    full, names = {}, {}
    with ProcessPoolExecutor(workers) as ex:
        for k, got, nm in ex.map(pass2, [(k, files[k], w) for k, w in want.items()]):
            for s, o in got.items():
                full[(k, s)] = o
            for s, n in nm.items():
                names[(k, s)] = n
    out = {}
    for x, v in votes.items():
        c = []
        for _, k, s in v:
            if (k, s) in full:
                r = compare(fred[x], full[(k, s)])
                if r:
                    r.update(file=k, id=s, name=(names.get((k, s)) or ("", "", ""))[2][:90])
                    c.append(r)
        c.sort(key=lambda r: (-round(r["eq"] / r["n"], 3), r["d"][1] < r["f"][1], -r["n"], r["id"] != x))
        if c:
            out[x] = c[:3]
    return out
