"""yearly_rows - the yearly change rows of the vault, read from the official series the platform already banks (2026-12-27: his saved word
"any free source, or a source already in his system, that fills a gap or improves anything should be wired in").

Why: about 640 rows are a country and a measure (GDP, inflation, industry, retail trade, producer prices, exports). Many stood on copies
that stopped in 2021 to 2023, on a feed that ended in July 2026, or on a series of LEVELS, so growth read 600,405,700.

One rule a measure, in PLANS. A row takes the newest reading among its candidates, always with the period it is for, never a guess:
  - a published yearly change is taken as published; a change we work out needs the same period a year before, from one series;
  - GDP and inflation from the IMF count only when the series' own full year equals the World Bank's year for that country (GAP), so a
    rebased or broken series (China's constant prices jump in 2026 with the new base year) does not pass;
  - a reading older than LIMIT for its kind is not used, and the row keeps what it had.
Pure functions; the engine hands in `read(kind, name)`."""
from datetime import date

ISO3 = {x[:2]: x[2:] for x in (
    "AEARE AFAFG AGATG AIAIA ALALB AMARM AOAGO ARARG ATAUT AUAUS AZAZE BABIH BBBRB BDBGD BEBEL BFBFA BGBGR BHBHR BIBDI BJBEN BNBRN BOBOL BRBRA BSBHS "
    "BTBTN BWBWA BYBLR BZBLZ CACAN CFCAF CGCOG CHCHE CICIV CLCHL CMCMR CNCHN COCOL CRCRI CVCPV CYCYP CZCZE DEDEU DJDJI DKDNK DMDMA DODOM DZDZA ECECU "
    "EEEST EGEGY ESESP ETETH FIFIN FJFJI FRFRA GAGAB GBGBR GDGRD GEGEO GHGHA GMGMB GNGIN GQGNQ GRGRC GTGTM GWGNB GYGUY HKHKG HNHND HRHRV HTHTI HUHUN "
    "IDIDN IEIRL ILISR ININD IQIRQ IRIRN ISISL ITITA JMJAM JOJOR JPJPN KEKEN KGKGZ KHKHM KIKIR KMCOM KNKNA KRKOR KWKWT KZKAZ LALAO LBLBN LCLCA LKLKA "
    "LRLBR LSLSO LTLTU LULUX LVLVA LYLBY MAMAR MDMDA MEMNE MGMDG MKMKD MLMLI MNMNG MOMAC MRMRT MSMSR MTMLT MUMUS MVMDV MWMWI MXMEX MYMYS MZMOZ NANAM "
    "NENER NGNGA NINIC NLNLD NONOR NPNPL NZNZL OMOMN PAPAN PEPER PGPNG PHPHL PKPAK PLPOL PTPRT PWPLW PYPRY QAQAT ROROU RSSRB RURUS RWRWA SASAU SBSLB "
    "SCSYC SESWE SGSGP SISVN SKSVK SLSLE SMSMR SNSEN SOSOM SRSUR SSSSD STSTP SVSLV TDTCD TGTGO THTHA TJTJK TLTLS TNTUN TOTON TRTUR TTTTO TWTWN TZTZA "
    "UAUKR UGUGA USUSA UYURY UZUZB VCVCT VEVEN VNVNM VUVUT WSWSM XKKOS ZAZAF ZMZMB ").split()}
EU = set("AT BE BG HR CY CZ DK EE FI FR DE GR HU IE IT LV LT LU MT NL PL PT RO SK SI ES SE".split())
SEASONAL = (EU - {"PL"}) | set("GB CH NO AU CA NZ US IS IL".split())      # headline growth is on the adjusted figures; elsewhere on the original ones
LIMIT = {"M": 215, "Q": 290}
STEP = {"M": 12, "Q": 4}
JUMP, APART = 4.0, 1.5                                                     # points: a break in a growth series; adjusted against original figures of one quarter
KEI_INDUSTRY = set("AT BE BR CA CH CL CO CZ DE DK EE ES FI FR GB GR HU IE IL IN IT JP KR LT LU LV NL NO PL PT SE SI SK TR".split())
KEI_RETAIL = set("AT BE CA CH CO CZ DK EE ES FI GB GR HU IE IL IT KR LT LU LV NL NO NZ PL PT SI SK TR ZA".split())   # DE and FR stand in NATIONAL with a note; MX and BR: the OECD's volume was not the row's measure
IMF_INDUSTRY = set("BA CY ME MK MN RS UA UZ".split())                      # no OECD series; equal to the row's old source for the same month (within 1 point)
FISCAL = set("AU IN".split())                                              # the World Bank's year for them is not the calendar year, so the year check can't be made
IMF_PRODUCER = set("AT CR CY DE".split())
NAMES = {"GDPYY": "Real GDP", "IRYY": "Consumer prices", "IPYY": "Industrial production", "RSYY": "Retail trade", "MPRYY": "Producer prices", "PPIYY": "Producer prices", "EXPYY": "Exports of goods"}
SPECIAL = {
    "JPIRYY": [("ns-japan", "0703010601010030000.M", "asis", "Statistics Bureau of Japan, all items, 2025 base")],
    "JPPPIYY": [("ns-japan", "0703040400000030010.M", "asis", "Bank of Japan producer price index, all commodities, 2020 base")],
    "JPMPRYY": [("ns-japan", "0703040400000030010.M", "asis", "Bank of Japan producer price index, all commodities, 2020 base")],
    "JPRSYY": [("ns-japan", "0601010201010010000.M", "calc", "Ministry of Economy, Trade and Industry, retail sales value")],
    "JPEXPYY": [("direct", "XTEXVA01JPM664N", "calc", "Japan Customs, value in yen, not adjusted")],
    "CNEXPYY": [("direct", "XTEXVA01CNM667N", "calc", "OECD from China Customs, US dollars, not adjusted")],
    "CHIPYY": [("direct", "PRINTO01CHQ659S", "asis", "OECD from the Swiss statistics office, industry without construction, seasonally adjusted")],
    "CNGDPYY": [("oecd_g20", "CHN", "asis", "OECD G20 growth table, as published by China's statistics office")],
    "CLGDPYY": [("ns-imf-gdp", "CHL.B1GQ_Q_NSA_XDC.Q", "calc", "IMF from the Central Bank of Chile, constant prices")],
}
NATIONAL = {      # one series of a national bank each, equal to the row's last known figure for the same month when it was wired (ops 19011, 2026-12-28)
    "BRIPYY": ("ns-brazil", "8888.11602.129314", "asis", "IBGE, all industry, not adjusted"),
    "BRMPRYY": ("ns-brazil", "6903.1394.46608", "asis", "IBGE, all industry"),
    "BRRSYY": ("ns-brazil", "8880.11709.56734", "asis", "IBGE, volume of retail sales, not adjusted"),
    "CLMPRYY": ("ns-latin-america", "CHL.544.M", "calc", "Chile's producer price index, from the UN commission for Latin America"),
    "CYRSYY": ("ns-cyprus", "0810037E.1.47", "asis", "Statistical Service of Cyprus, volume"),
    "DERSYY": ("direct", "DEUSLRTTO01GYSAM", "asis", "Destatis through the OECD, volume, adjusted for calendar and season"),
    "FRRSYY": ("direct", "FRASLRTTO01GYSAM", "asis", "INSEE through the OECD, volume without cars, adjusted for calendar and season"),
    "FIMPRYY": ("ns-finland", "118m.SSS.1", "calc", "Statistics Finland, manufactured products, all"),
    "IERSYY": ("ns-ireland", "RSM08.RSM08C04.X1320", "calc", "Central Statistics Office, volume, without motor trades, adjusted"),
    "KZIPYY": ("ns-kazakhstan", "701625.2695732", "asis", "Bureau of National Statistics of Kazakhstan, volume"),
    "KZMPRYY": ("ns-kazakhstan", "703039.18716910.M", "asis", "Bureau of National Statistics of Kazakhstan"),
    "MORSYY": ("ns-macau", "7011", "calc", "Statistics and Census Service of Macau, value"),
    "MYIPYY": ("ns-malaysia", "ipi.index.growth_yoy", "asis", "Department of Statistics Malaysia"),
    "MYMPRYY": ("ns-malaysia", "ppi.index.growth_yoy", "asis", "Department of Statistics Malaysia"),
    "PHIPYY": ("ns-philippines", "0032G4CMPO2.0.1", "asis", "Philippine Statistics Authority, volume of manufacturing"),
    "SAIPYY": ("ns-saudi", "IPY.Industrial_Production_Index.Industrial_Production_Index", "calc", "General Authority for Statistics, all industry"),
    "SAMPRYY": ("ns-saudi", "PPI.General.Producer_Price_Index_Growth_Rate_YoY", "asis", "General Authority for Statistics, all"),
    "SGIPYY": ("ns-singapore", "M355411.1", "asis", "Singapore Department of Statistics, manufacturing"),
    "SOIRYY": ("ns-africa", "alhlnpg.PCPI_IX-2022.M", "calc", "Somalia's statistics office, all items"),
    "TWIRYY": ("ns-taiwan-stats", "A030101015.1", "calc", "Taiwan's statistics office (DGBAS), all items"),
    "UARSYY": ("ns-ukraine", "activity.ea_trade_rte.YOY", "asis", "National Bank of Ukraine from the statistics service, retail turnover of enterprises"),
    "UZRSYY": ("ns-uzbekistan", "2700.T", "asis", "National Statistics Committee of Uzbekistan, volume since January"),
}
NOTES = {         # where a row's older numbers came from another edition or definition: said on the row itself
    "DERSYY": "older numbers were Destatis's first estimates, revised since (June 2026: -0.2 first, 1.0 now)",
    "FRRSYY": "older numbers of this row came from another retail series; this is INSEE's volume of retail trade, so the two do not join",
    "INMPRYY": "this is the producer price index India began in 2026, not the wholesale price index, which stands slightly higher",
}
OFFICE = {        # read from the office itself (yearly_web)
    "CNPPIYY": ("CN.producer", "National Bureau of Statistics of China, monthly release"), "CNMPRYY": ("CN.producer", "National Bureau of Statistics of China, monthly release"),
    "CNIPYY": ("CN.industry", "National Bureau of Statistics of China, value added of larger firms, real"), "CNRSYY": ("CN.retail", "National Bureau of Statistics of China, value of consumer goods sold"),
    "HKEXPYY": ("HK.exports", "Census and Statistics Department, value of all exports"), "HKGDPYY": ("HK.gdp", "Census and Statistics Department, real"),
    "HKIPYY": ("HK.industry", "Census and Statistics Department, manufacturing"), "HKMPRYY": ("HK.producer", "Census and Statistics Department, manufacturing"),
    "HKRSYY": ("HK.retail", "Census and Statistics Department, value"),
    "KRMPRYY": ("KR.ppi", "Bank of Korea, all items, first estimate"),
    "TWGDPYY": ("TW.gdp", "Taiwan's statistics office (DGBAS), real"),
    "AUIPYY": ("OECD.AUS", "OECD from the Australian Bureau of Statistics, seasonally adjusted"), "NZIPYY": ("OECD.NZL", "OECD from Stats NZ, seasonally adjusted"),
}
WORKED = {
    "GBMPRYY": ("GB.ppi", "Office for National Statistics, output prices of manufactured products at home, without duty"),
    "CAMPRYY": ("CA.ppi", "Statistics Canada, industrial product price index, total"),
    "INMPRYY": ("IN.ppi", "Office of the Economic Adviser of India, output producer price index, all commodities, 2022-23 = 100"),
    "TWIPYY": ("TW.industry", "Taiwan's statistics office (DGBAS), all industry"), "TWMPRYY": ("TW.producer", "Taiwan's statistics office (DGBAS), all")}
# Eurostat's own yearly change, wired where it stood within half a point of the row's last known figure for the same month
EUROSTAT = {"IPYY": ("ip", "Eurostat, industry without construction, adjusted for working days", "BG HR MT RO"),
            "RSYY": ("rs", "Eurostat, volume, adjusted for working days", "AL BG HR MK RO RS SE"),
            "MPRYY": ("pd", "Eurostat, sold at home", "FR ME TR")}
EUROSTAT_ALL = {"MPRYY": ("pt", "Eurostat, sold at home and abroad", "IT PL")}
CURATED = ("JPIRYY", "JPPPIYY", "JPEXPYY", "CHIPYY", "CNGDPYY", "CLGDPYY", "BRIPYY")   # rows the strict check of macro_observations covers


def split(symbol):
    s = str(symbol or "")
    for f in sorted(NAMES, key=len, reverse=True):
        if s.endswith(f) and len(s) == len(f) + 2 and s[:2] in ISO3:
            return s[:2], f
    return None, None


def plans(symbol):
    """[(kind, name, how, words, guard)] for a symbol, () when this module has nothing for it."""
    if symbol in SPECIAL:
        return [p + (None,) for p in SPECIAL[symbol]]
    a2, fam = split(symbol)
    if not a2:
        return []
    if symbol in NATIONAL:
        return [NATIONAL[symbol] + (None,)]
    for table, how in ((OFFICE, "asis"), (WORKED, "calc")):
        if symbol in table:
            return [("web", table[symbol][0], how, table[symbol][1], None)]
    for table in (EUROSTAT, EUROSTAT_ALL):
        if fam in table and a2 in table[fam][2].split():
            return [("web", "ES.%s.%s" % (table[fam][0], a2), "asis", table[fam][1], None)]
    a3 = ISO3[a2]
    if fam == "GDPYY":
        sa = ("ns-imf-gdp", a3 + ".B1GQ_Q_SA_XDC.Q", "calc", "IMF from the national accounts, constant prices, seasonally adjusted", "year")
        nsa = ("ns-imf-gdp", a3 + ".B1GQ_Q_NSA_XDC.Q", "calc", "IMF from the national accounts, constant prices", "year")
        return [sa, nsa] if a2 in SEASONAL else [nsa, sa]
    if fam == "IRYY":
        return [("ns-imf-prices", a3 + ".CPI_T_YOY_PCH_PA_PT.M", "asis", "IMF from the national statistics office, all items", "year"),
                ("central_banks", a3, "asis", "Bank for International Settlements, all items", None)]
    if fam == "IPYY":
        out = [] if a2 not in KEI_INDUSTRY else [("direct", a3 + "PRINTO01GYSAM", "asis", "OECD, industry without construction, seasonally adjusted", None),
               ("direct", a3 + "PROINDMISMEI", "calc", "OECD, industry without construction, seasonally adjusted", None)]
        return out + ([("ns-imf-gdp", a3 + ".IND_YOY_PCH_PT.M", "asis", "IMF from the national statistics office", None)] if a2 in IMF_INDUSTRY else [])
    if fam == "RSYY" and a2 in KEI_RETAIL:
        return [("direct", a3 + "SLRTTO01GYSAM", "asis", "OECD, volume, seasonally adjusted", None), ("direct", "SLRTTO01%sQ659S" % a2, "asis", "OECD, volume, seasonally adjusted", None)]
    if fam == "MPRYY" and a2 in IMF_PRODUCER:
        return [("ns-imf-prices", a3 + ".PPI_YOY_PCH_PT.M", "asis", "IMF from the national statistics office", None)]
    return []


def spacing(obs):
    """M or Q from the last two dates."""
    if len(obs) < 2:
        return "M"
    a, b = date.fromisoformat(obs[-2][0]), date.fromisoformat(obs[-1][0])
    return "Q" if (b - a).days > 45 else "M"


def changes(obs, how):
    """[[day, change]]: as published, or worked out against the same period a year before."""
    if how == "asis":
        return [[d, float(v)] for d, v in obs]
    d = {k: float(v) for k, v in obs}
    out = []
    for k, v in obs:
        base = d.get(str(int(k[:4]) - 1) + k[4:])
        if base and base > 0:
            out.append([k, (float(v) / base - 1) * 100])
    return out


def same_year(ch, freq, year, value):
    """Does the mean of the year's own readings equal the World Bank's figure for that year?"""
    got = [v for d, v in ch if d[:4] == str(year)]
    if len(got) != STEP[freq]:
        return False
    gap = max(0.5, 0.1 * abs(value))
    return abs(sum(got) / len(got) - value) <= gap


def jumped(ch):
    """Growth that moves more than JUMP points between two quarters of the last year and a half: a new base year or a redefinition, not the economy."""
    last = [v for _, v in ch[-6:]]
    return any(abs(b - a) > JUMP for a, b in zip(last, last[1:]))


def pick(symbol, read, bank_year, today):
    """The newest reading that passes, or None. read(kind, name) -> [[day, value]]; bank_year(family, a2) -> (value, year) or None."""
    best, seen = None, {}
    a2, fam = split(symbol)
    for kind, name, how, words, guard in plans(symbol):
        obs = read(kind, name)
        obs = [o for o in obs or [] if o[0] <= today.isoformat()]
        if not obs:
            continue
        freq = spacing(obs)
        ch = changes(obs, how)
        if not ch or ch[-1][0] != obs[-1][0]:
            continue                                                        # the newest period has no year-ago period: an older one is not passed off as new
        day, value = ch[-1]
        if (today - date.fromisoformat(day)).days > LIMIT[freq] or abs(value) > 500:
            continue
        if fam == "GDPYY":
            seen.setdefault(day, []).append(value)
        if guard == "year" and not (fam == "GDPYY" and a2 in FISCAL):
            ref = bank_year(fam, a2)
            if not ref or not same_year(ch, freq, ref[1], ref[0]):
                continue
            if fam == "GDPYY" and a2 != "IE" and jumped(ch):               # Ireland's growth really moves like that (foreign companies' patents)
                continue
        if best is None or day > best["day"]:
            prev = ch[-2][1] if len(ch) > 1 else None
            best = {"day": day, "value": round(value, 2), "prev": None if prev is None else round(prev, 2), "freq": freq, "kind": kind, "name": name, "how": how, "words": words,
                    "tail": obs[-(STEP[freq] + 2):]}
    if best and max(seen.get(best["day"]) or [0]) - min(seen.get(best["day"]) or [0]) > APART and symbol not in SPECIAL:
        return None                                                         # the two official versions of one quarter disagree: neither is shown as the growth rate
    return best


def current(row, today):
    """Is a row of ours still within the limit for its kind?"""
    try:
        return 0 <= (today - date.fromisoformat(row["observation_date"])).days <= LIMIT[row["frequency"]] and isinstance(row.get("value"), (int, float))
    except (KeyError, TypeError, ValueError):
        return False


def next_after(old, row):
    """Is an earlier row the period right before this one, from the same series?"""
    try:
        gap = (date.fromisoformat(row["observation_date"]) - date.fromisoformat(old["observation_date"])).days
        return old["resolved_via"] == row["resolved_via"] and isinstance(old.get("value"), (int, float)) and ((28 <= gap <= 31) if row["frequency"] == "M" else 89 <= gap <= 93)
    except (KeyError, TypeError, ValueError):
        return False


def row_of(symbol, hit):
    """The fields of a vault row for a reading picked above."""
    fam = split(symbol)[1]
    src = "customs-japan:" if symbol == "JPEXPYY" else {"direct": "oecd:", "oecd_g20": "oecd:", "central_banks": "bis:", "web": "office:"}.get(hit["kind"], hit["kind"] + ":")
    return {"value": hit["value"], "prev": hit["prev"], "chg_pct": None, "unit": "% YoY", "asof": hit["day"], "observation_date": hit["day"], "status": "LIVE", "frequency": hit["freq"],
            "source": src + hit["name"], "resolved_via": "yearly:" + src + hit["name"], "definition": "%s, change on a year earlier (%s)" % (NAMES[fam], hit["words"]),
            "resolution_note": ("Published yearly change, with the period it is for" if hit["how"] == "asis" else "Worked out against the same period a year earlier, one series") + ("; " + NOTES[symbol] if symbol in NOTES else "")}
