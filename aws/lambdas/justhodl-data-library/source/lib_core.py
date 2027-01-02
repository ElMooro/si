"""lib_core: sort every series, dataset and symbol JustHodl holds under its own provider, in categories.

Pure functions (no network, no S3) so the tests can run them on a recorded copy of the symbol directory.

A row is a compact list: [id, title, kind, unit, freq, first, last, n]
  kind "s" = a series that opens on the chart (/chart.html?s=<id>)
  kind "d" = a dataset whose series are listed by the data proxy's /browse?ds=<id>
  kind "i" = a stock, fund or other market symbol (/chart.html?symbol=<id>)
"""
from __future__ import annotations

from collections import defaultdict
import re

SHARD = 1000          # rows per shard file
FEATURED = 30         # rows on a provider's first view

D_ID, D_PROV, D_TITLE, D_KIND, D_POP, D_UNIT, D_FREQ, D_FIRST, D_LAST, D_KEY, D_N, D_EXTRA = range(12)

# ---------------------------------------------------------------- provider groups and names
GROUPS = [
    ("central-banks", "Central banks"),
    ("us-official", "US government statistics"),
    ("international", "International and other countries' statistics"),
    ("markets", "Markets, prices and crypto"),
    ("companies", "Companies, filings and funds"),
    ("alternative", "News, surveys and alternative data"),
    ("aggregators", "Data aggregators and JustHodl stores"),
]
GROUP_OF = {}
for _g, _slugs in {
    "central-banks": "fed-board nyfed nyfed-research nyfed-hhdc nyfed-cmdi ecb boj boe snb bcb banxico china-money kr-ecos "
                     "atlantafed chicagofed clevelandfed regionalfed official-yields "
                     "ns-belgium ns-israel ns-norges-bank ns-peru ns-argentina ns-rba ns-riksbank "
                     "ns-ukraine ns-russia ns-taiwan "
                     # round three
                     "ns-south-africa ns-nigeria ns-dominican-republic ns-indonesia ns-hong-kong-hkma ns-germany-bundesbank",
    "us-official": "fred bls census census-us bea treasury tic eia eia-bank dol usaspending fdic-bankfind occ ofr ofr-hfm ofr-bsrm "
                   "ofr-fsi ofr-site fhfa-hpi cftc finra regsho uspto-patents nasa",
    "international": "eurostat oecd imf worldbank worldbank-wgi bis statcan eiopa eba-risk-dashboard esma-ratings hk-data taiwan-moea "
                     "taiwan-revenue korea-trade cl-datos peru-copper fao-food-price-index fragile-states-index "
                     "world-uncertainty-index epu "
                     "ns-norway ns-sweden ns-finland ns-denmark ns-iceland ns-greenland ns-ireland ns-netherlands ns-estonia "
                     "ns-latvia ns-slovenia ns-croatia ns-cyprus ns-north-macedonia ns-moldova ns-armenia ns-georgia ns-philippines "
                     "ns-kosovo ns-australia ns-chile ns-pacific ns-france ns-uk-ons ns-japan ns-singapore ns-malaysia ns-brazil "
                     "ns-india ns-world-gem ns-pink-sheet ns-taiwan-stats "
                     # round three
                     "ns-imf-prices ns-imf-money ns-imf-trade ns-imf-gdp ns-un-accounts ns-ilo ns-tax-foundation ns-africa "
                     "ns-latin-america ns-saudi ns-qatar ns-bahrain ns-new-zealand ns-mongolia ns-luxembourg ns-azerbaijan "
                     "ns-morocco ns-canada-cfib ns-eu-oil-bulletin ns-uzbekistan ns-kazakhstan ns-macau ns-uk-nationwide ns-germany-ifo ns-uk-insolvency ns-poland-nbp ns-uk-boe ns-hong-kong-csd ns-bceao",
    "markets": "instrument tv polygon polygon-bank polygon-eod fmp fmp-bank fmp-walker yahoo tradingview tradingview-vault-live cboe "
               "cboeindex deribit coinbase coingecko cmc cryptoquant coinmetrics bitview cryptodesk defillama alphavantage nasdaq-datalink "
               "borrow-cost prediction-markets embaskets worldcurves",
    "companies": "sec-edgar sec-bulk sec-dera sec-midas gleif openfigi fundamentals-history earnings-transcripts "
                 "equity-research-tickers quiver benzinga ipo-calendar biotech-catalysts activist-radar factor-book ici-flows dtcc",
    "alternative": "gdelt newsapi perplexity retail-attention sentiment-surveys rents-housing te-feed te-mirror risk",
    "aggregators": "dbnomics provider-bank indicator-bus other",
}.items():
    for _s in _slugs.split():
        GROUP_OF[_s] = _g

NAMES = {
    "fred": "FRED (St. Louis Fed)", "bls": "BLS (US Bureau of Labor Statistics)", "boj": "Bank of Japan",
    "census": "US Census Bureau (series)", "census-us": "US Census Bureau (files)", "ecb": "European Central Bank",
    "eurostat": "Eurostat", "oecd": "OECD", "imf": "IMF", "bis": "BIS (Bank for International Settlements)",
    "worldbank": "World Bank", "statcan": "Statistics Canada", "treasury": "US Treasury (FiscalData)",
    "boe": "Bank of England", "ofr": "OFR (Office of Financial Research)", "ofr-hfm": "OFR Hedge Fund Monitor",
    "ofr-bsrm": "OFR Bank Systemic Risk Monitor", "ofr-fsi": "OFR Financial Stress Index", "nyfed": "New York Fed",
    "instrument": "Stocks, ETFs and funds", "tv": "TradingView symbols", "regionalfed": "Regional Federal Reserve Banks",
    "defillama": "DefiLlama", "altsbtc": "Altcoins against Bitcoin", "embaskets": "Emerging and frontier market baskets", "worldcurves": "World yield curves", "cryptovenues": "Crypto exchanges", "bitview": "Bitcoin on-chain (Bitview)", "cryptodesk": "Crypto desk (JustHodl)", "cboeindex": "Cboe indexes", "cboe": "Cboe", "cftc": "CFTC (Commitments of Traders)",
    "ns-norway": "Statistics Norway",
    "ns-sweden": "Statistics Sweden",
    "ns-finland": "Statistics Finland",
    "ns-denmark": "Statistics Denmark",
    "ns-iceland": "Statistics Iceland",
    "ns-greenland": "Statistics Greenland",
    "ns-ireland": "Central Statistics Office Ireland",
    "ns-netherlands": "Statistics Netherlands (CBS)",
    "ns-estonia": "Statistics Estonia",
    "ns-latvia": "Official statistics of Latvia",
    "ns-slovenia": "Statistical Office of Slovenia",
    "ns-croatia": "Croatian Bureau of Statistics",
    "ns-cyprus": "Statistical Service of Cyprus",
    "ns-north-macedonia": "State Statistical Office of North Macedonia",
    "ns-moldova": "National Bureau of Statistics of Moldova",
    "ns-armenia": "Statistical Committee of Armenia",
    "ns-georgia": "National Statistics Office of Georgia",
    "ns-philippines": "Philippine Statistics Authority",
    "ns-kosovo": "Kosovo Agency of Statistics",
    "ns-australia": "Australian Bureau of Statistics",
    "ns-belgium": "National Bank of Belgium",
    "ns-israel": "Bank of Israel",
    "ns-norges-bank": "Norges Bank (more series)",
    "ns-chile": "INE Chile",
    "ns-pacific": "Pacific Community (SPC)",
    "ns-france": "INSEE France",
    "ns-uk-ons": "UK Office for National Statistics",
    "ns-japan": "Japan Statistics Dashboard (Statistics Bureau)",
    "ns-singapore": "Singapore Department of Statistics",
    "ns-malaysia": "OpenDOSM, Department of Statistics Malaysia",
    "ns-peru": "Central Reserve Bank of Peru",
    "ns-argentina": "Central Bank of Argentina and open time series",
    "ns-brazil": "IBGE and Ipeadata Brazil",
    "ns-rba": "Reserve Bank of Australia",
    "ns-riksbank": "Sveriges Riksbank",
    "ns-india": "MOSPI India",
    "ns-world-gem": "World Bank Global Economic Monitor",
    "ns-pink-sheet": "World Bank commodity prices (Pink Sheet)",
    "ns-ukraine": "National Bank of Ukraine",
    "ns-russia": "Bank of Russia",
    "ns-taiwan": "Central Bank of the Republic of China (Taiwan)",
    "ns-taiwan-stats": "Statistics office of Taiwan (DGBAS)",
    "ns-imf-prices": "IMF consumer and producer prices, every country",
    "ns-imf-money": "IMF money, credit, reserves and rates, every country",
    "ns-imf-trade": "IMF trade and balance of payments, every country",
    "ns-imf-gdp": "IMF GDP, government accounts and activity, every country",
    "ns-un-accounts": "United Nations national accounts",
    "ns-ilo": "International Labour Organization, jobs and pay",
    "ns-tax-foundation": "Tax Foundation corporate tax rates",
    "ns-africa": "African national data pages (21 countries)",
    "ns-latin-america": "CEPALSTAT, UN commission for Latin America and the Caribbean",
    "ns-saudi": "Saudi Arabia, DataSaudi (statistics authority and central bank)",
    "ns-qatar": "Qatar open data (planning council and central bank)",
    "ns-bahrain": "Bahrain open data (statistics authority and central bank)",
    "ns-new-zealand": "Stats NZ",
    "ns-mongolia": "National Statistics Office of Mongolia",
    "ns-luxembourg": "STATEC Luxembourg",
    "ns-south-africa": "South African Reserve Bank",
    "ns-nigeria": "Central Bank of Nigeria",
    "ns-dominican-republic": "Central Bank of the Dominican Republic",
    "ns-azerbaijan": "State Statistical Committee of Azerbaijan",
    "ns-indonesia": "Bank Indonesia",
    "ns-morocco": "High Commission for Planning, Morocco",
    "ns-canada-cfib": "CFIB small business survey",
    "ns-eu-oil-bulletin": "European Commission weekly oil bulletin",
    "ns-hong-kong-hkma": "Hong Kong Monetary Authority",
    "ns-uzbekistan": "National Statistics Committee of Uzbekistan",
    "ns-kazakhstan": "Bureau of National Statistics of Kazakhstan",
    "ns-macau": "Statistics and Census Service of Macau",
    "ns-germany-bundesbank": "Deutsche Bundesbank",
    "ns-uk-nationwide": "Nationwide house price index, United Kingdom",
    "ns-germany-ifo": "ifo Institute, Munich",
    "ns-uk-insolvency": "The Insolvency Service (UK)",
    "ns-poland-nbp": "National Bank of Poland",
    "ns-uk-boe": "Bank of England statistical database",
    "ns-hong-kong-csd": "Census and Statistics Department, Hong Kong",
    "ns-bceao": "Central Bank of West African States (BCEAO)",
}

# pages on the site built around one provider: shown as "Desk page" on that provider's library page
DESKS = {
    "fred": [["/fred.html", "FRED desk"]], "ecb": [["/ecb.html", "ECB desk"], ["/ecb-history.html", "ECB history"]],
    "bls": [["/bls.html", "BLS desk"]], "census": [["/census.html", "Census desk"]], "census-us": [["/census.html", "Census desk"]],
    "eia": [["/eia.html", "EIA desk"]], "eia-bank": [["/eia.html", "EIA desk"]], "cftc": [["/cftc.html", "CFTC desk"]],
    "ofr": [["/ofr.html", "OFR desk"]], "ofr-hfm": [["/ofr.html", "OFR desk"]], "ofr-bsrm": [["/ofr.html", "OFR desk"]],
    "ofr-fsi": [["/ofr.html", "OFR desk"]], "boj": [["/boj-detail.html", "Bank of Japan desk"]],
    "snb": [["/snb-detail.html", "SNB desk"]], "treasury": [["/treasury-desk.html", "Treasury desk"], ["/treasury-auctions.html", "Auctions"]],
    "nyfed-cmdi": [["/nyfed-cmdi.html", "NY Fed corporate bond market distress"]], "nyfed-hhdc": [["/nyfed-hhdc.html", "NY Fed household debt"]],
    "worldbank-wgi": [["/worldbank-wgi.html", "Governance indicators"]], "bis": [["/bis-crossborder.html", "BIS cross-border banking"]],
    "taiwan-revenue": [["/taiwan-revenue.html", "Taiwan monthly sales"]], "korea-trade": [["/korea-trade.html", "Korea chips"]],
}

# ---------------------------------------------------------------- category names
FRED_CATS = [
    ("prices", "Prices and inflation"), ("rates", "Interest rates and yields"), ("money", "Money, banking and credit"),
    ("labor", "Population, jobs and labor"), ("nipa", "National accounts, income and government"),
    ("production", "Production, trade and business"), ("fx", "Exchange rates"), ("intl", "Other countries"),
    ("regional", "US states, counties and cities"), ("academic", "Academic and historical data"), ("other", "Other series"),
]
FRED_KEY_CAT = {
    "U.S._Regional_Data": "regional", "International_Data": "intl", "National_Accounts": "nipa",
    "Population,_Employment,_&_Labor_Markets": "labor", "Production_&_Business_Activity": "production",
    "Financial_Indicators": "money", "Prices": "prices", "Banking": "money", "Academic_Data": "academic",
    "Interest_Rates": "rates", "Monetary_Data": "money", "FRED_Repo_Complex": "money", "Business_Lending": "money",
    "Exchange_Rates": "fx", "ICE_BofA_OAS": "rates", "Foreign_Exchange_Intervention": "fx", "Dollar_TradeWeighted": "fx",
    "Plumbing_L0": "money",
}
US_STATES = ("Alabama|Alaska|Arizona|Arkansas|California|Colorado|Connecticut|Delaware|District of Columbia|Florida|Hawaii|"
             "Idaho|Illinois|Indiana|Iowa|Kansas|Kentucky|Louisiana|Maine|Maryland|Massachusetts|Michigan|Minnesota|"
             "Mississippi|Missouri|Montana|Nebraska|Nevada|New Hampshire|New Jersey|New Mexico|New York State|North Carolina|"
             "North Dakota|Ohio|Oklahoma|Oregon|Pennsylvania|Rhode Island|South Carolina|South Dakota|Tennessee|Texas|Utah|"
             "Vermont|Virginia|Washington State|West Virginia|Wisconsin|Wyoming|Puerto Rico")
RE_REGIONAL = re.compile(r"\b(County|Parish|Borough|Census Area|Municipio|Metropolitan|Micropolitan|MSA|CBSA|CSA|MSAD)\b|"
                         r", [A-Z]{2}(?:-[A-Z]{2})*(?:\b| \()|\b(?:in|for|from) (?:the State of )?(?:%s)\b" % US_STATES)
RE_INTL = re.compile(r"\b(?:for|in) (?:the )?(?:Euro Area|European Union|OECD|G7|Group of Seven|G20|World|Afghanistan|Albania|"
                     r"Algeria|Argentina|Armenia|Australia|Austria|Azerbaijan|Bangladesh|Belarus|Belgium|Bolivia|Bosnia|Botswana|"
                     r"Brazil|Bulgaria|Cambodia|Cameroon|Canada|Chile|China|Colombia|Costa Rica|Croatia|Cyprus|Czech|Denmark|"
                     r"Dominican|Ecuador|Egypt|El Salvador|Estonia|Ethiopia|Finland|France|Georgia|Germany|Ghana|Greece|Guatemala|"
                     r"Honduras|Hong Kong|Hungary|Iceland|India|Indonesia|Iran|Iraq|Ireland|Israel|Italy|Jamaica|Japan|Jordan|"
                     r"Kazakhstan|Kenya|Korea|Kuwait|Latvia|Lebanon|Lithuania|Luxembourg|Malaysia|Malta|Mexico|Moldova|Mongolia|"
                     r"Morocco|Mozambique|Nepal|Netherlands|New Zealand|Nicaragua|Nigeria|North Macedonia|Norway|Pakistan|Panama|"
                     r"Paraguay|Peru|Philippines|Poland|Portugal|Qatar|Romania|Russia|Rwanda|Saudi Arabia|Senegal|Serbia|"
                     r"Singapore|Slovak|Slovenia|South Africa|Spain|Sri Lanka|Sweden|Switzerland|Taiwan|Tanzania|Thailand|"
                     r"Tunisia|Turkey|Türkiye|Uganda|Ukraine|United Arab Emirates|United Kingdom|Uruguay|Uzbekistan|Venezuela|"
                     r"Viet Nam|Vietnam|Zambia|Zimbabwe)\b")
FRED_TOPICS = [
    ("prices", re.compile(r"price|inflation|deflator|\bCPI|\bPPI|\bPCE\b|parit", re.I)),
    ("rates", re.compile(r"yield|interest rate|\brate on\b|treasury (?:bill|bond|note)|mortgage rate|spread|\bLIBOR|\bSOFR", re.I)),
    ("fx", re.compile(r"exchange rate|currency|\bdollar index", re.I)),
    ("money", re.compile(r"\bloans?\b|deposit|\bbank|monetary|money|credit|reserve|\bM[123]\b|assets|liabilit|repo", re.I)),
    ("labor", re.compile(r"employ|earnings|payroll|labor|labour|hours|wage|jobless|claims|workers|population|poverty|"
                         r"household|births|deaths|\bage\b|education|school", re.I)),
    ("nipa", re.compile(r"gross domestic|\bGDP|personal income|consumption|saving|national income|government|\btax|debt|"
                        r"deficit|expenditure|outlays|receipts", re.I)),
    ("production", re.compile(r"production|output|orders|shipments|inventor|sales|revenue|capacity|construction|housing|"
                              r"permits|establishments|business|export|import|trade|manufactur|energy|oil|gas", re.I)),
]

BLS_SURVEYS = {
    "cu": "Consumer prices (CPI, all urban consumers)", "cw": "Consumer prices (CPI, wage earners)", "su": "Chained CPI",
    "ap": "Average prices", "wp": "Producer prices by commodity", "pc": "Producer prices by industry",
    "wd": "Producer prices by commodity (discontinued)", "nd": "Producer prices by industry (discontinued)",
    "ei": "Import and export prices", "ce": "Jobs, hours and earnings (payroll survey)",
    "ln": "Labor force, employment and unemployment (household survey)", "la": "Unemployment by state, county and city",
    "le": "Weekly and hourly earnings (household survey)", "lu": "Union membership", "fm": "Families and employment",
    "kv": "Veterans", "bd": "Job gains and losses (business employment dynamics)", "ci": "Employment cost index",
    "cm": "Employer costs for employee compensation", "ip": "Productivity by industry", "mp": "Productivity, major sectors",
    "ep": "Employment projections", "or": "Occupational requirements", "ws": "Work stoppages",
}

BOJ_PREFIX = {"IR": "Interest rates", "FM": "Financial markets", "MD": "Money and deposits", "LA": "Loans", "BS": "Balance sheets",
              "FF": "Flow of funds", "CO": "Tankan survey", "PR": "Prices", "PF": "Public finance", "BP": "Balance of payments",
              "PS": "Payments and settlement", "OT": "Other", "BI": "Other"}
BOJ_DB = {"PR01": "Corporate goods price index", "PR02": "Services producer price index",
          "PR03": "Input-output price index of manufacturing", "PR04": "Final demand-intermediate demand price indexes",
          "BP01": "Balance of payments", "MD01": "Monetary base", "MD02": "Money stock", "MD11": "Deposits, vault cash and loans",
          "MD12": "Deposits, vault cash and loans by prefecture", "BS01": "Bank of Japan accounts",
          "BS02": "Financial institutions' accounts", "IR01": "Basic discount and loan rates", "IR02": "Deposit rates by type",
          "IR03": "Time deposit rates", "IR04": "Loan rates", "FM01": "Overnight call rate", "FM02": "Short-term money market rates",
          "FM08": "Foreign exchange rates", "FM09": "Effective exchange rates", "CO01": "Tankan survey", "FF01": "Flow of funds"}

ECB_THEMES = [
    ("exr", "Exchange rates", "EXR FXI"),
    ("prices", "Prices, wages and costs", "ICP HICP INW PPC LCI STS STBS WTS"),
    ("property", "Property prices", "RPP CPP RESR RESC RESH RESV RPV RDE RDF"),
    ("rates", "Interest rates, yield curve and markets", "MIR IRS YC EST EON MMSR MMS RIR FM RTD PEM"),
    ("banking", "Money, banks and the ECB's balance sheet", "BSI MFI BLS CBD CBD2 SUP BSP KRI ILM RA RA6 RAS OMO ICB BKN BNT "
                                                            "CAR DWA SSI SSP SST"),
    ("securities", "Securities, funds and insurers", "SEC CSEC IVF ICPF OFI FVC SHS SHSS SHI DCM IDCM IDCS EFS"),
    ("payments", "Payments and settlement", "PAY PSS PDD PCN PCP PCT PTN PTT PSN PST PMC PLB PIS"),
    ("accounts", "National accounts and government", "MNA ENA QSA GFS EDP E09 E11 ESA IEAF IEAQ IESS AME GST TGB NEC"),
    ("external", "Balance of payments and trade", "BOP BP6 BPS TRD ICO"),
    ("labour", "Jobs and labour", "LFSI JVS JVC LIG"),
    ("surveys", "Surveys", "SPF SAFE CES ECS SEE"),
    ("stability", "Financial stability", "CISS CLIFS SESFOD EWT CCP"),
]
ECB_THEME_OF = {code: tid for tid, _, codes in ECB_THEMES for code in codes.split()}

OECD_DIR = {"SDD": "Statistics and data", "ECO": "Economics", "ELS": "Employment, labour and social", "TAD": "Trade and agriculture",
            "ENV": "Environment", "STI": "Science, technology and innovation", "CTP": "Tax", "DAF": "Finance and companies",
            "EDU": "Education", "GOV": "Public governance", "WISE": "Well-being and inclusion", "CFE": "Regions and cities",
            "DCD": "Development", "ITF": "Transport", "IEA": "Energy", "NEA": "Nuclear energy", "DEV": "Development Centre"}

WB_PREFIX = [("SP.POP", "Population"), ("SP.", "Population and health"), ("NY.", "National accounts"), ("NE.", "National accounts"),
             ("NV.", "National accounts"), ("FP.", "Prices"), ("PA.", "Exchange rates and prices"), ("SL.", "Labor"),
             ("SE.", "Education"), ("SH.", "Health"), ("SN.", "Health"), ("EN.", "Environment"), ("ER.", "Environment"),
             ("AG.", "Agriculture and land"), ("EG.", "Energy"), ("BX.", "Balance of payments"), ("BM.", "Balance of payments"),
             ("BN.", "Balance of payments"), ("TX.", "Trade"), ("TM.", "Trade"), ("TG.", "Trade"), ("DT.", "External debt"),
             ("FR.", "Financial sector"), ("FS.", "Financial sector"), ("FB.", "Financial sector"), ("FM.", "Financial sector"),
             ("FD.", "Financial sector"), ("CM.", "Stock markets"), ("GC.", "Government finance"), ("GB.", "Science and research"),
             ("IC.", "Business climate"), ("IE.", "Infrastructure"), ("IS.", "Infrastructure"), ("IT.", "Infrastructure"),
             ("IP.", "Science and research"), ("IQ.", "Public sector quality"), ("SI.", "Poverty and inequality"),
             ("SG.", "Gender"), ("SM.", "Migration"), ("ST.", "Tourism"), ("VC.", "Conflict"), ("MS.", "Military"),
             ("DC.", "Aid"), ("HD.", "Human capital")]

STATCAN_SUBJECTS = {"10": "Government", "11": "Income, pensions, spending and wealth", "12": "International trade",
                    "13": "Health", "14": "Labour", "16": "Manufacturing", "17": "Population and demography",
                    "18": "Prices and price indexes", "20": "Retail and wholesale", "21": "Business and consumer services",
                    "22": "Information and communications", "23": "Transportation", "24": "Travel and tourism",
                    "25": "Energy", "27": "Science and technology", "32": "Agriculture and food",
                    "33": "Business performance and ownership", "34": "Construction", "35": "Crime and justice",
                    "36": "Economic accounts", "37": "Education", "38": "Environment", "43": "Immigration and diversity",
                    "46": "Housing", "98": "Census of population"}

EUROSTAT_PREFIX = [("nama", "Economy and finance"), ("namq", "Economy and finance"), ("nasa", "Economy and finance"),
                   ("nasq", "Economy and finance"), ("naid", "Economy and finance"), ("naio", "Economy and finance"),
                   ("gov", "Economy and finance"), ("ei_", "Economy and finance"), ("prc", "Economy and finance"),
                   ("bop", "Economy and finance"), ("ert", "Economy and finance"), ("irt", "Economy and finance"),
                   ("demo", "Population and social conditions"), ("migr", "Population and social conditions"),
                   ("lfs", "Population and social conditions"), ("une", "Population and social conditions"),
                   ("earn", "Population and social conditions"), ("lc_", "Population and social conditions"),
                   ("ilc", "Population and social conditions"), ("hlth", "Population and social conditions"),
                   ("educ", "Population and social conditions"), ("trng", "Population and social conditions"),
                   ("cens", "Population and social conditions"), ("yth", "Population and social conditions"),
                   ("spr", "Population and social conditions"), ("hbs", "Population and social conditions"),
                   ("sts", "Industry, trade and services"), ("sbs", "Industry, trade and services"),
                   ("bd_", "Industry, trade and services"), ("tour", "Industry, trade and services"),
                   ("ds-", "International trade"), ("ext", "International trade"), ("agr", "Agriculture, forestry and fisheries"),
                   ("apro", "Agriculture, forestry and fisheries"), ("ef_", "Agriculture, forestry and fisheries"),
                   ("fish", "Agriculture, forestry and fisheries"), ("for_", "Agriculture, forestry and fisheries"),
                   ("org", "Agriculture, forestry and fisheries"), ("tran", "Transport"), ("road", "Transport"),
                   ("rail", "Transport"), ("avia", "Transport"), ("mar_", "Transport"), ("iww", "Transport"),
                   ("env", "Environment and energy"), ("nrg", "Environment and energy"), ("cei", "Environment and energy"),
                   ("isoc", "Science, technology, digital society"), ("rd_", "Science, technology, digital society"),
                   ("htec", "Science, technology, digital society"), ("inn", "Science, technology, digital society"),
                   ("urb", "General and regional statistics"), ("reg", "General and regional statistics")]


SPY_ROW = ["SPY", "S&P 500 (SPDR S&P 500 ETF)", "i", "USD", "D", None, None, None]

PRIORITY = {
    "fred": ["prices", "rates", "money", "labor", "nipa", "production", "fx", "intl", "regional", "academic"],
    "bls": ["cu", "su", "ce", "ln", "la", "wp", "pc", "ei", "ci", "ap", "le", "cw", "bd", "mp", "ip", "cm", "lu", "fm", "kv",
            "ep", "or", "ws", "wd", "nd"],
    "ecb": ["exr", "rates", "prices", "banking", "accounts", "external", "labour", "property", "securities", "surveys",
            "stability", "payments"],
    "instrument": ["stocks-technology", "stocks-communication-services", "stocks-consumer-cyclical", "stocks-financial",
                   "stocks-healthcare", "stocks-industrials", "stocks-consumer-defensive", "stocks-energy", "stocks-basic-materials",
                   "stocks-real-estate", "stocks-utilities", "funds"],
    "boj": ["pr01", "pr02", "pr03", "md02", "md01", "md11", "bs01", "fm01", "fm02", "fm08", "ir01", "ir02", "ir03", "ir04", "bp01"],
}


def slugify(text):
    s = re.sub(r"[^a-z0-9]+", "-", str(text or "").lower()).strip("-")
    return (s or "other")[:48]


def fred_category(d):
    c = FRED_KEY_CAT.get(d[D_KEY] or "")
    if c:
        return c
    t = d[D_TITLE] or ""
    if RE_REGIONAL.search(t):
        return "regional"
    if RE_INTL.search(t):
        return "intl"
    for cid, rx in FRED_TOPICS:
        if rx.search(t):
            return cid
    return "other"


def ecb_base(code):
    c = code.split(":")[-1]
    for pre in ("JDF_PUB_", "JDF_", "MOBILE_"):
        if c.startswith(pre):
            c = c[len(pre):]
    if c.endswith("_PUB"):
        c = c[:-4]
    return c.split("_")[0]


def ecb_category(code):
    """ECB dataflows: one theme per base code; the publication copies (_PUB, JDF_, MOBILE_, ECB.DISS:, ESTAT:, IMF:)
    hold the same series again, so they go in their own group after the themes."""
    if ":" in code or code.endswith("_PUB") or code.startswith(("JDF_", "MOBILE_")):
        return "copies"
    return ECB_THEME_OF.get(ecb_base(code), "other")


def worldbank_category(code):
    for pre, name in WB_PREFIX:
        if code.startswith(pre):
            return name
    return "Other indicators"


def eurostat_category(code, toc_theme):
    t = toc_theme.get(code.upper()) if toc_theme else None
    if t:
        return t
    lc = code.lower()
    for pre, name in EUROSTAT_PREFIX:
        if lc.startswith(pre):
            return name
    return "Other datasets"


def row_of(d, kind=None):
    k = kind or {"series": "s", "dataset": "d", "instrument": "i"}.get(d[D_KIND], "s")
    rid = d[D_ID]
    unit = d[D_UNIT] if isinstance(d[D_UNIT], str) else ((d[D_UNIT] or {}).get("name") if isinstance(d[D_UNIT], dict) else None)
    return [rid, (d[D_TITLE] or rid)[:220], k, (unit or None) and str(unit)[:40], d[D_FREQ], d[D_FIRST], d[D_LAST], d[D_N]]


def categorize(prov, d, ctx):
    """(category id, category name) for one directory document."""
    x = d[D_EXTRA] or {}
    if prov == "fred":
        c = fred_category(d)
        return c, dict(FRED_CATS)[c]
    if prov == "bls":
        s = x.get("survey") or "other"
        return s, BLS_SURVEYS.get(s, "BLS survey %s" % s.upper())
    if prov == "boj":
        db = (d[D_KEY] or d[D_ID].split(":")[-1] or "").upper()
        if d[D_KIND] == "dataset":
            db = d[D_ID].split(":")[-1].upper()
        group = BOJ_PREFIX.get(db[:2], "Other")
        return db.lower() or "other", "%s: %s" % (group, BOJ_DB.get(db, db))
    if prov in ("census", "treasury", "ofr"):
        ds = x.get("ds") or (d[D_ID].split(":")[1] if d[D_ID].count(":") >= 2 else None)
        if d[D_KIND] == "dataset":
            return "datasets", "Datasets"
        name = (ctx.get("ds_names", {}).get(prov, {}).get(ds) or (ds or "Other").replace("_", " ").capitalize())
        return slugify(ds or "other"), name
    if prov == "ecb":
        code = d[D_ID].split(":", 1)[1]
        c = ecb_category(code)
        return c, dict((t, n) for t, n, _ in ECB_THEMES).get(c, "Publication copies of the same series" if c == "copies" else "Other datasets")
    if prov == "eurostat":
        name = eurostat_category(d[D_ID].split(":", 1)[1], ctx.get("eurostat_toc"))
        return slugify(name), name
    if prov == "worldbank":
        name = worldbank_category(d[D_ID].split(":", 1)[1])
        return slugify(name), name
    if prov == "statcan":
        pid = d[D_ID].split(":", 1)[1]
        name = STATCAN_SUBJECTS.get(pid[:2], "Tables %s-xx" % pid[:2])
        return slugify(name), name
    if prov == "oecd":
        trip = (x.get("triplet") or "").split(",")[0]
        dcode = trip.split(".")[1] if trip.count(".") >= 1 else ""
        name = OECD_DIR.get(dcode, "Other datasets")
        return slugify(name), name
    if prov == "instrument":
        typ = (x.get("type") or "").lower()
        if typ in ("etf", "etn", "etv", "fund", "mf", "cef"):
            return "funds", "ETFs and funds"
        if typ and typ not in ("cs", "adrc", "stock", "common"):
            return slugify(typ), "Other symbols (%s)" % typ.upper()
        sec = x.get("sector") or "Other"
        return slugify("stocks " + sec), "Stocks: %s" % sec
    if prov == "tv":
        typ = x.get("type") or "other"
        return slugify(typ), "TradingView %s" % typ
    if d[D_KIND] == "dataset":
        return "datasets", "Datasets"
    return "all", "All series"


def order_instruments(rows, stock_order):
    """S&P 500 first, then the industry leaders largest first, then every other stock by market value."""
    lead = {t: i for i, t in enumerate((stock_order or {}).get("leaders") or [])}
    caps = (stock_order or {}).get("caps_musd") or {}

    def key(r):
        t = r[0]
        if t == "SPY":
            return (0, 0, 0)
        if t in lead:
            return (1, lead[t], 0)
        return (2, -(caps.get(t) or 0), 0)
    rows.sort(key=key)
    return rows


PINS = {"eia": ["eia:RWTC", "eia:RBRTE", "eia:RNGWHHD", "eia:EMM_EPMR_PTE_NUS_DPG", "eia:EMD_EPD2D_PTE_NUS_DPG", "eia:WCESTUS1",
                "eia:WCSSTUS1", "eia:NW2_EPG0_SWO_R48_BCF", "eia:WCRFPUS2", "eia:WRPUPUS2", "eia:WGTSTUS1", "eia:WDISTUS1",
                "eia:STEO.BREPUUS", "eia:STEO.WTIPUUS", "eia:MER.TETCBUS"]}


def eia_rows(leaves, lists):
    """Rows for the EIA provider from justhodl-eia-series: leaves = data/library/eia/leaves.json routes table,
    lists = {route: [[id, name, 's', unit, freq, first, last, n], ...]}.  Category in positions 8 and 9; categories
    ordered by EIA's own most-used parts (rank), series still published listed before discontinued ones."""
    out = []
    for route in sorted(lists, key=lambda r: ((leaves.get(r) or {}).get("rank", 99), r)):
        t = leaves.get(route) or {}
        cid, cname = slugify(t.get("category") or route), t.get("category_name") or route
        rows = lists[route] or []
        newest = max((r[6] or "" for r in rows), default="")
        cut = str(int(newest[:4]) - 2) if newest[:4].isdigit() else ""
        rows = sorted(rows, key=lambda r: ((r[6] or "") < cut, r[1] or "", r[0]))
        for r in rows:
            out.append(list(r[:8]) + [cid, cname])
    return out


def build(docs, catalog, ctx, reviewed=None, stock_order=None):
    """Every provider: header, categories with counts, featured rows, and the shard rows.

    docs: symbol directory documents. catalog: data/provider-catalog.json. ctx: names and Tier-0 counts.
    reviewed: {provider: [rows from the data proxy's reviewed series directories]}.
    Returns (index, providers) where providers[slug] = {"head": {...}, "shards": {cat_id: [rows...]}}.
    """
    by_prov = defaultdict(list)
    hub_docs = {}
    for d in docs:
        if d[D_ID].startswith("provider:"):
            hub_docs[d[D_PROV]] = d
            continue
        by_prov[d[D_PROV]].append(d)
    cat_by_slug = {p["slug"]: p for p in (catalog or {}).get("providers") or []}
    tier0 = ctx.get("tier0") or {}
    out = {}

    def ensure(slug):
        if slug not in out:
            out[slug] = {"cats": defaultdict(list), "names": {}, "series": 0, "datasets": 0, "instruments": 0, "inside": 0}
        return out[slug]

    for prov, ds in by_prov.items():
        P = ensure(prov)
        ds.sort(key=lambda d: (-(d[D_POP] or 0), d[D_ID]))
        for d in ds:
            cid, cname = categorize(prov, d, ctx)
            P["names"][cid] = cname
            row = row_of(d)
            if prov == "ecb":
                row[1] = (ctx.get("ecb_names") or {}).get(d[D_ID].split(":", 1)[1].split(":")[-1]) or row[1]
            if prov == "ecb" or prov == "eurostat":
                rec = (tier0.get(prov) or {}).get(d[D_ID].split(":", 1)[1].upper())
                if rec and rec.get("series") is not None:
                    row[7] = rec["series"]
            P["cats"][cid].append(row)
            if row[2] == "s":
                P["series"] += 1
            elif row[2] == "d":
                P["datasets"] += 1
                if isinstance(row[7], int):
                    P["inside"] += row[7]
            else:
                P["instruments"] += 1
    for prov, rows in (reviewed or {}).items():
        P = ensure(prov)
        have = {r[0] for c in P["cats"].values() for r in c}
        for r in rows:
            if not r or r[0] in have:
                continue
            cid, cname = r[8], r[9]
            P["names"][cid] = cname
            P["cats"][cid].append(r[:8])
            have.add(r[0])
            P["series"] += 1
    if "instrument" in out:
        for cid in out["instrument"]["cats"]:
            order_instruments(out["instrument"]["cats"][cid], stock_order)
        if "funds" in out["instrument"]["cats"] and not any(r[0] == "SPY" for r in out["instrument"]["cats"]["funds"]):
            out["instrument"]["cats"]["funds"].insert(0, list(SPY_ROW))

    providers = {}
    index_rows = []
    slugs = set(out) | set(cat_by_slug)
    for slug in slugs:
        P = out.get(slug) or {"cats": {}, "names": {}, "series": 0, "datasets": 0, "instruments": 0, "inside": 0}
        c = cat_by_slug.get(slug) or {}
        hub = hub_docs.get(slug)
        name = NAMES.get(slug) or c.get("name") or (hub[D_TITLE] if hub else slug.upper())
        cats = []
        for cid, rows in P["cats"].items():
            cats.append({"id": cid, "name": P["names"].get(cid, cid), "n": len(rows), "pages": -(-len(rows) // SHARD)})
        # categories: the provider's headline parts first (PRIORITY), then largest first, "other"/"copies" last
        pri = {c: i for i, c in enumerate((ctx.get("priority") or {}).get(slug) or PRIORITY.get(slug, []))}
        cats.sort(key=lambda k: (k["id"] in ("other", "copies") or k["id"].startswith("other"),
                                 pri.get(k["id"], len(pri)), -k["n"], k["name"]))
        allrows = [r for cid in P["cats"] for r in P["cats"][cid][:FEATURED]]
        featured = []
        sp = [r for r in allrows if r[0] in ("fred:SP500", "SPY")]
        if slug == "instrument":
            sp = [SPY_ROW]
        featured.extend(sp)
        if slug in PINS:
            byid = {r[0]: r for cid in P["cats"] for r in P["cats"][cid]}
            featured.extend(byid[i] for i in PINS[slug] if i in byid)
        seen = {r[0] for r in featured}
        # round-robin over categories so the first view shows each part of the provider (stocks: leaders, largest first)
        lists = [P["cats"][k["id"]] for k in cats]
        if slug == "instrument":
            lists = [order_instruments([r for cid in P["cats"] for r in P["cats"][cid] if not cid.startswith("other")], stock_order)]
        i = 0
        while len(featured) < FEATURED and any(i < len(l) for l in lists):
            for l in lists:
                if i < len(l) and l[i][0] not in seen and len(featured) < FEATURED:
                    featured.append(l[i])
                    seen.add(l[i][0])
            i += 1
        t0 = (ctx.get("tier0_totals") or {}).get(slug)
        inside = t0 if t0 else P["inside"]
        level = "series" if P["series"] else ("datasets" if P["datasets"] else ("symbols" if P["instruments"] else "files"))
        head = {
            "slug": slug, "name": name, "group": GROUP_OF.get(slug, "aggregators"), "api": c.get("api"),
            "series": P["series"], "datasets": P["datasets"], "symbols": P["instruments"],
            "series_in_datasets": inside or None, "stored_series": c.get("series_count"),
            "files": c.get("n_keys"), "mb": c.get("total_mb"), "freshest_h": c.get("freshest_h"),
            "level": level, "categories": cats, "featured": featured[:FEATURED], "desks": DESKS.get(slug, []),
            "note": (c.get("catalog_note") or "")[:220] or None, "engines": (c.get("engines") or [])[:12],
        }
        providers[slug] = {"head": head, "shards": P["cats"]}
        index_rows.append({k: head[k] for k in ("slug", "name", "group", "api", "series", "datasets", "symbols",
                                                "series_in_datasets", "stored_series", "files", "mb", "freshest_h", "level")}
                          | {"n_categories": len(cats), "desks": head["desks"]})
    index_rows.sort(key=lambda r: (-(max(r["series"] or 0, r["series_in_datasets"] or 0) + (r["symbols"] or 0)), r["slug"]))
    totals = {
        "providers": len(index_rows),
        "series": sum(r["series"] or 0 for r in index_rows),
        "datasets": sum(r["datasets"] or 0 for r in index_rows),
        "symbols": sum(r["symbols"] or 0 for r in index_rows),
        "series_in_datasets": sum(r["series_in_datasets"] or 0 for r in index_rows),
        "with_series_pages": sum(1 for r in index_rows if r["level"] != "files"),
    }
    index = {"groups": [{"id": g, "name": n} for g, n in GROUPS], "providers": index_rows, "totals": totals}
    return index, providers


def shard_docs(slug, cat_id, rows):
    """[(page number, document)] for one category, SHARD rows each."""
    pages = max(1, -(-len(rows) // SHARD))
    return [(p, {"slug": slug, "cat": cat_id, "page": p, "pages": pages, "n": len(rows),
                 "cols": ["id", "title", "kind", "unit", "freq", "first", "last", "n"],
                 "rows": rows[p * SHARD:(p + 1) * SHARD]}) for p in range(pages)]


IMF_FLOWS = {"MFS_IR": "Interest rates (monetary and financial statistics)", "LS": "Labour statistics",
             "PI": "Production indexes", "PPI": "Producer prices", "CPI": "Consumer prices", "IFS": "International financial statistics",
             "BOP": "Balance of payments", "DOT": "Direction of trade", "GFS": "Government finance", "FSI": "Financial soundness",
             "MFS": "Monetary and financial statistics", "ER": "Exchange rates", "COFER": "Currency composition of reserves",
             "WEO": "World Economic Outlook", "IRFCL": "Reserves and foreign currency liquidity", "ITG": "Trade in goods",
             "PCPS": "Commodity prices", "MFS_MA": "Monetary aggregates", "MFS_CBS": "Central bank survey"}


def reviewed_row(prov, r):
    """A row from the data proxy's reviewed series directories, with its category in positions 8 and 9."""
    rid = r.get("id")
    if not rid:
        return None
    title = r.get("name") or r.get("title") or rid
    unit = r.get("unit")
    first, last = r.get("first"), r.get("last") or r.get("reference_last")
    if prov == "imf":
        flow = rid.split(":")[1] if rid.count(":") >= 2 else "other"
        cid, cname = slugify("flow " + flow), IMF_FLOWS.get(flow.upper(), "IMF %s" % flow)
    elif prov == "census":
        ds = rid.split(":")[1] if rid.count(":") >= 2 else "other"
        cid, cname = slugify(ds), (title.split(" · ")[0] if " · " in title else ds)
    elif prov == "cftc":
        fam = r.get("report_family") or "Other"
        basis = (r.get("report_basis") or "").replace("_", " ")
        cid, cname = slugify(fam + " " + basis), ("%s, %s" % (fam, basis)).strip(", ")
    elif prov == "regionalfed":
        part = rid.split(":")[1] if rid.count(":") >= 2 else "other"
        cid, cname = slugify(part), (r.get("provider_name") or "Regional Fed") + " · " + part
    elif prov == "bis":
        flow = rid.split(":")[1] if rid.count(":") >= 2 else "other"
        cid, cname = slugify(flow), {"WS_CBPOL": "Central bank policy rates", "WS_XRU": "Exchange rates against the dollar"}.get(flow, flow)
    elif prov == "oecd":
        m = re.search(r"@(DF_[A-Z0-9_]+)", rid)
        flow = m.group(1) if m else "other"
        cid, cname = slugify(flow), {"DF_INDSERV": "Industry, services and construction", "DF_FINMARK": "Financial markets",
                                     "DF_BTS": "Business surveys", "DF_CLI": "Leading indicators"}.get(flow, flow)
    elif prov in ("cboe", "cboeindex"):
        cid, cname = "indexes", "Cboe indexes and settlements"
    elif prov == "defillama":
        cid, cname = "tvl", "Total value locked by chain and protocol"
    else:
        cid, cname = "all", "All series"
    return [rid, str(title)[:220], "s", unit and str(unit)[:40], r.get("freq"), first, last, r.get("n"), cid, cname]
