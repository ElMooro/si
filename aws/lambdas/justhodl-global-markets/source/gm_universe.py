"""Global Markets: the markets the engine follows, and how each is found in the warehouse.  Pure data, no I/O.

A market is a country (keyed by its ISO3 code, the key of the map's outlines).  For each one:
  index   its own national index in the FMP price bank, in its own currency (None when the bank holds none)
  fund    the US-listed fund that follows it, in dollars, from the Polygon end-of-day bank (None when there is none)
  exch    the FMP exchange codes whose listings are its home market (the companies that lead it)
  dom     the domiciles counted as home on those exchanges (default: the country itself)
  ccy     its currency; the bank quotes <CCY>USD
Nothing here is a price.  A country with neither an index nor a fund is still followed for its bonds, its
sovereign CDS and its companies when the warehouse holds them.
"""

REGIONS = (("na", "North America"), ("latam", "Latin America"), ("eur", "Europe"), ("apac", "Asia Pacific"), ("mea", "Middle East and Africa"))
REGION_NAME = dict(REGIONS)


def _c(iso2, iso3, name, region, tier, ccy, index=None, fund=None, exch=(), dom=None, words=(), sov=None, minor=None, euro=False):
    return {"iso2": iso2, "iso3": iso3, "name": name, "region": region, "tier": tier, "ccy": ccy,
            "index": ({"sym": index[0], "name": index[1], "ccy": index[2] if len(index) > 2 else ccy} if index else None),
            "fund": fund, "exch": tuple(exch), "dom": tuple(dom or (iso2,)), "words": tuple(words), "sov": sov or name,
            "minor": minor, "euro": euro, "cal": "UK" if iso2 == "GB" else iso2}


# tier: DM developed, EM emerging, FM frontier.  `minor` = the unit prices are quoted in when it is not the currency itself.
COUNTRIES = [
    _c("US", "USA", "United States", "na", "DM", "USD", ("^GSPC", "S&P 500"), "SPY", ("NASDAQ", "NYSE", "AMEX"),
       words=("United States", r"U\.S\.", "Wall Street", "S&P 500", "Nasdaq", "Dow", "Federal Reserve", "Fed", "Treasury yields")),
    _c("CA", "CAN", "Canada", "na", "DM", "CAD", ("^GSPTSE", "S&P/TSX Composite"), "EWC", ("TSX",), words=("Canada", "Canadian", "TSX", "Bank of Canada", "loonie")),
    _c("MX", "MEX", "Mexico", "latam", "EM", "MXN", ("^MXX", "IPC Mexico"), "EWW", ("MEX",), words=("Mexico", "Mexican", "Banxico", "peso")),
    _c("BR", "BRA", "Brazil", "latam", "EM", "BRL", ("^BVSP", "Ibovespa"), "EWZ", ("SAO",), words=("Brazil", "Brazilian", "Bovespa", "Ibovespa", "Petrobras", "real")),
    _c("AR", "ARG", "Argentina", "latam", "FM", "ARS", ("^MERV", "S&P Merval"), "ARGT", ("BUE",), words=("Argentina", "Argentine", "Merval", "Milei")),
    _c("CL", "CHL", "Chile", "latam", "EM", "CLP", None, "ECH", ("SGO",), words=("Chile", "Chilean")),
    _c("CO", "COL", "Colombia", "latam", "EM", "COP", None, "COLO", ("BVC",), words=("Colombia", "Colombian")),
    _c("PE", "PER", "Peru", "latam", "EM", "PEN", None, "EPU", (), words=("Peru", "Peruvian")),
    _c("GB", "GBR", "United Kingdom", "eur", "DM", "GBP", ("^FTSE", "FTSE 100"), "EWU", ("LSE",), minor="GBp",
       words=("UK", r"U\.K\.", "Britain", "British", "FTSE", "Bank of England", "BoE", "gilt", "gilts", "sterling")),
    _c("DE", "DEU", "Germany", "eur", "DM", "EUR", ("^GDAXI", "DAX"), "EWG", ("XETRA",), euro=True, words=("Germany", "German", "DAX", "Bund", "Bunds", "Bundesbank")),
    _c("FR", "FRA", "France", "eur", "DM", "EUR", ("^FCHI", "CAC 40"), "EWQ", ("PAR",), euro=True, words=("France", "French", "CAC 40", "OAT", "OATs")),
    _c("IT", "ITA", "Italy", "eur", "DM", "EUR", ("FTSEMIB.MI", "FTSE MIB"), "EWI", ("MIL",), euro=True, words=("Italy", "Italian", "FTSE MIB", "BTP", "BTPs")),
    _c("ES", "ESP", "Spain", "eur", "DM", "EUR", ("^IBEX", "IBEX 35"), "EWP", ("BME",), euro=True, words=("Spain", "Spanish", "IBEX")),
    _c("NL", "NLD", "Netherlands", "eur", "DM", "EUR", ("^AEX", "AEX"), "EWN", ("AMS",), euro=True, words=("Netherlands", "Dutch", "AEX", "ASML")),
    _c("CH", "CHE", "Switzerland", "eur", "DM", "CHF", ("^SSMI", "SMI"), "EWL", ("SIX",), words=("Switzerland", "Swiss", "SNB", "franc")),
    _c("SE", "SWE", "Sweden", "eur", "DM", "SEK", ("^OMXS30", "OMX Stockholm 30"), "EWD", ("STO",), words=("Sweden", "Swedish", "Riksbank", "krona")),
    _c("DK", "DNK", "Denmark", "eur", "DM", "DKK", ("^OMXC20", "OMX Copenhagen 20"), "EDEN", ("CPH",), words=("Denmark", "Danish", "Novo Nordisk")),
    _c("NO", "NOR", "Norway", "eur", "DM", "NOK", ("^OSEAX", "Oslo All-Share"), "ENOR", ("OSL",), words=("Norway", "Norwegian", "Norges Bank", "krone")),
    _c("FI", "FIN", "Finland", "eur", "DM", "EUR", ("^OMXH25", "OMX Helsinki 25"), "EFNL", ("HEL",), euro=True, words=("Finland", "Finnish")),
    _c("BE", "BEL", "Belgium", "eur", "DM", "EUR", ("^BFX", "BEL 20"), "EWK", ("BRU",), euro=True, words=("Belgium", "Belgian")),
    _c("AT", "AUT", "Austria", "eur", "DM", "EUR", ("^ATX", "ATX"), "EWO", ("VIE",), euro=True, words=("Austria", "Austrian")),
    _c("IE", "IRL", "Ireland", "eur", "DM", "EUR", None, "EIRL", ("DUB",), euro=True, words=("Ireland", "Irish")),
    _c("PT", "PRT", "Portugal", "eur", "DM", "EUR", None, None, ("LIS",), euro=True, words=("Portugal", "Portuguese")),
    _c("GR", "GRC", "Greece", "eur", "EM", "EUR", None, "GREK", ("ATH",), euro=True, words=("Greece", "Greek", "Athens")),
    _c("PL", "POL", "Poland", "eur", "EM", "PLN", ("WIG20.WA", "WIG20"), "EPOL", ("WSE",), words=("Poland", "Polish", "zloty")),
    _c("CZ", "CZE", "Czechia", "eur", "EM", "CZK", None, None, ("PRA",), words=("Czech", "Czechia", "koruna"), sov="Czech Republic"),
    _c("HU", "HUN", "Hungary", "eur", "EM", "HUF", None, None, ("BUD",), words=("Hungary", "Hungarian", "forint")),
    _c("TR", "TUR", "Turkey", "eur", "EM", "TRY", ("XU100.IS", "BIST 100"), "TUR", ("IST",), words=("Turkey", "Turkish", "Türkiye", "lira", "Erdogan", "BIST")),
    _c("RU", "RUS", "Russia", "eur", "FM", "RUB", ("IMOEX.ME", "MOEX Russia"), None, ("MCX",), words=("Russia", "Russian", "ruble", "rouble", "Moscow")),
    _c("IS", "ISL", "Iceland", "eur", "DM", "ISK", None, None, ("ICE",), words=("Iceland", "Icelandic")),
    _c("IL", "ISR", "Israel", "mea", "DM", "ILS", ("^TA125.TA", "TA-125"), "EIS", ("TLV",), minor="ILA", words=("Israel", "Israeli", "shekel", "Tel Aviv")),
    _c("SA", "SAU", "Saudi Arabia", "mea", "EM", "SAR", ("^TASI.SR", "Tadawul All Share"), "KSA", ("SAU",), words=("Saudi", "Tadawul", "Aramco", "Riyadh")),
    _c("AE", "ARE", "United Arab Emirates", "mea", "EM", "AED", None, "UAE", ("DFM",), words=("UAE", "Emirates", "Dubai", "Abu Dhabi")),
    _c("QA", "QAT", "Qatar", "mea", "EM", "QAR", None, "QAT", ("DOH",), words=("Qatar", "Qatari", "Doha")),
    _c("KW", "KWT", "Kuwait", "mea", "EM", "KWD", None, "KWT", ("KUW",), minor="KWF", words=("Kuwait", "Kuwaiti")),
    _c("EG", "EGY", "Egypt", "mea", "FM", "EGP", ("^CASE30", "EGX 30"), None, ("EGX",), words=("Egypt", "Egyptian", "Cairo")),
    _c("ZA", "ZAF", "South Africa", "mea", "EM", "ZAR", ("^JN0U.JO", "FTSE/JSE Top 40 (USD, net return)", "USD"), "EZA", ("JNB",), minor="ZAc",
       words=("South Africa", "South African", "rand", "Johannesburg", "JSE")),
    _c("JP", "JPN", "Japan", "apac", "DM", "JPY", ("^N225", "Nikkei 225"), "EWJ", ("JPX",), words=("Japan", "Japanese", "Nikkei", "Topix", "BOJ", "Bank of Japan", "yen", "JGB", "JGBs")),
    _c("CN", "CHN", "China", "apac", "EM", "CNY", ("000001.SS", "Shanghai Composite"), "MCHI", ("SHH", "SHZ"),
       words=("China", "Chinese", "Shanghai", "Shenzhen", "PBOC", "yuan", "renminbi", "Beijing")),
    _c("HK", "HKG", "Hong Kong", "apac", "DM", "HKD", ("^HSI", "Hang Seng"), "EWH", ("HKSE",), dom=("HK", "CN", "MO"), words=("Hong Kong", "Hang Seng")),
    _c("TW", "TWN", "Taiwan", "apac", "EM", "TWD", ("^TWII", "Taiwan Weighted"), "EWT", ("TAI",), words=("Taiwan", "Taiwanese", "TSMC", "Taiex")),
    _c("KR", "KOR", "South Korea", "apac", "EM", "KRW", ("^KS11", "KOSPI"), "EWY", ("KSC",), words=("Korea", "Korean", "KOSPI", "Kospi", "Samsung", "SK Hynix", "won", "Bank of Korea")),
    _c("IN", "IND", "India", "apac", "EM", "INR", ("^NSEI", "Nifty 50"), "INDA", ("NSE",), words=("India", "Indian", "Nifty", "Sensex", "RBI", "rupee", "Mumbai")),
    _c("ID", "IDN", "Indonesia", "apac", "EM", "IDR", ("^JKSE", "Jakarta Composite"), "EIDO", ("JKT",), words=("Indonesia", "Indonesian", "rupiah", "Jakarta")),
    _c("MY", "MYS", "Malaysia", "apac", "EM", "MYR", ("^KLSE", "FTSE Bursa Malaysia KLCI"), "EWM", ("KLS",), words=("Malaysia", "Malaysian", "ringgit")),
    _c("SG", "SGP", "Singapore", "apac", "DM", "SGD", ("^STI", "Straits Times"), "EWS", ("SES",), words=("Singapore", "Singaporean", "MAS")),
    _c("TH", "THA", "Thailand", "apac", "EM", "THB", ("^SET.BK", "SET"), "THD", ("SET",), words=("Thailand", "Thai", "baht", "Bangkok")),
    _c("PH", "PHL", "Philippines", "apac", "EM", "PHP", None, "EPHE", (), words=("Philippines", "Philippine", "Manila")),
    _c("VN", "VNM", "Vietnam", "apac", "FM", "VND", None, "VNM", (), words=("Vietnam", "Vietnamese", "dong", "Hanoi")),
    _c("AU", "AUS", "Australia", "apac", "DM", "AUD", ("^AXJO", "S&P/ASX 200"), "EWA", ("ASX",), words=("Australia", "Australian", "ASX", "RBA", "Aussie")),
    _c("NZ", "NZL", "New Zealand", "apac", "DM", "NZD", ("^NZ50", "S&P/NZX 50"), "ENZL", ("NZE",), words=("New Zealand", "RBNZ", "kiwi")),
]
BY_ISO3 = {c["iso3"]: c for c in COUNTRIES}
BY_ISO2 = {c["iso2"]: c for c in COUNTRIES}

# Benchmarks drawn beside the countries (dollars, from the Polygon bank).  The first is the world every market is read against.
BENCHMARKS = [("ACWI", "World", "all countries"), ("EFA", "Developed ex-US", "Europe, Australasia, Far East"), ("EEM", "Emerging markets", "MSCI emerging"),
              ("EZU", "Euro area", "MSCI Eurozone"), ("AAXJ", "Asia ex-Japan", "MSCI all Asia ex-Japan"), ("ILF", "Latin America", "S&P Latin America 40"),
              ("FM", "Frontier markets", "MSCI frontier and select emerging"), ("AFK", "Africa", "Africa index fund")]
WORLD = "ACWI"

# The first engine's fifteen funds, kept in its own document for the engines and pages that read it.
LEGACY = [
    {"sym": "ACWI", "name": "All Country World", "kind": "baseline", "region": "Global"},
    {"sym": "SPY", "name": "US Large Cap", "kind": "baseline", "region": "US"},
    {"sym": "QQQ", "name": "US Tech (NDX)", "kind": "style", "region": "US"},
    {"sym": "IWM", "name": "US Small Cap (RUT)", "kind": "style", "region": "US"},
    {"sym": "EFA", "name": "Developed ex-US", "kind": "region", "region": "DM ex-US"},
    {"sym": "VEU", "name": "All-World ex-US", "kind": "region", "region": "World ex-US"},
    {"sym": "EEM", "name": "Emerging Markets", "kind": "region", "region": "EM"},
    {"sym": "EWJ", "name": "Japan", "kind": "country", "region": "Japan"},
    {"sym": "EWG", "name": "Germany", "kind": "country", "region": "Germany"},
    {"sym": "EWU", "name": "UK", "kind": "country", "region": "UK"},
    {"sym": "MCHI", "name": "China (MSCI)", "kind": "country", "region": "China"},
    {"sym": "INDA", "name": "India", "kind": "country", "region": "India"},
    {"sym": "EWZ", "name": "Brazil", "kind": "country", "region": "Brazil"},
    {"sym": "EWY", "name": "South Korea", "kind": "country", "region": "South Korea"},
    {"sym": "EWA", "name": "Australia", "kind": "country", "region": "Australia"},
]

# Daily 10-year yields banked by the bond war room (data/warm/official-yields/<slug>.json), by ISO2.
OFFICIAL_YIELD = {"AU": "au-10y-rba", "CA": "ca-10y-boc", "DE": "de-10y-bbk", "GB": "gb-10y-boe", "JP": "jp-10y-mof", "BR": "br-10y-tv", "CH": "ch-10y-tv",
                  "CN": "cn-10y-tv", "ES": "es-10y-tv", "FR": "fr-10y-tv", "GR": "gr-10y-tv", "IN": "in-10y-tv", "IT": "it-10y-tv", "KR": "kr-10y-tv",
                  "MX": "mx-10y-tv", "NL": "nl-10y-tv", "PT": "pt-10y-tv"}
US_YIELD_INDEX = "^TNX"

# Names other documents use for the same country.
ALIASES = {"czech republic": "CZE", "czechia": "CZE", "korea": "KOR", "south korea": "KOR", "republic of korea": "KOR", "uk": "GBR", "united kingdom": "GBR",
           "great britain": "GBR", "usa": "USA", "united states": "USA", "united states of america": "USA", "uae": "ARE", "united arab emirates": "ARE",
           "russia": "RUS", "russian federation": "RUS", "turkey": "TUR", "turkiye": "TUR", "türkiye": "TUR", "hong kong": "HKG", "viet nam": "VNM",
           "vietnam": "VNM", "ivory coast": "CIV", "cote d'ivoire": "CIV", "côte d'ivoire": "CIV", "slovak republic": "SVK", "slovakia": "SVK"}


def iso3_of(name, extra=None):
    """The ISO3 code a country name stands for: this file's own names, the aliases, then a name -> code table handed in."""
    key = " ".join(str(name or "").strip().lower().split())
    if not key:
        return None
    if key in ALIASES:
        return ALIASES[key]
    for c in COUNTRIES:
        if key in (c["name"].lower(), c["sov"].lower()):
            return c["iso3"]
    return (extra or {}).get(key)


# Market units: FMP quotes these in a hundredth (or a thousandth) of the currency.
MINOR_UNITS = {"GBp": ("GBP", 100.0), "ZAc": ("ZAR", 100.0), "ILA": ("ILS", 100.0), "KWF": ("KWD", 1000.0)}
