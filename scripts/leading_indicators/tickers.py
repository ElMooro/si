"""tickers - the 62 rows of Khalid's TradingView list "Leading Indicators: THE SINGLE BEST Barometer to gauge the ENIRE MARKET", in his own
order, with what each one really is and which free official series it is read from.

row: (ticker, what it really is, country, kind, series, match, words)
kind   lead = an index built to turn before the economy; survey = companies or investors asked; hard = orders, plants in use; act = the economy
       itself (it cannot lead); mkt = a price
match  same = the very same figures; own = the publisher's own index behind the ticker; near = the closest free official relative, named in the
       words; none = nothing free to read, the words say why"""

OECD8 = ("KOR", "DEU", "JPN", "CHN", "FRA", "ITA", "USA", "GBR")
PMI = "S&P Global sells this survey"
TV = {"USCLI": "USA", "JPCLI": "JPN", "KRCLI": "KOR", "DECLI": "DEU", "CNCLI": "CHN", "FRCLI": "FRA", "ITCLI": "ITA", "GBCLI": "GBR", "CACLI": "CAN", "BRCLI": "BRA", "MXCLI": "MEX", "INCLI": "IND",
      "AUCLI": "AUS", "TRCLI": "TUR", "ZACLI": "ZAF", "IDCLI": "IDN"}


def cli(t):
    return ("ECONOMICS:" + t, "OECD leading index", TV[t], "lead", "cli:" + TV[t], "same", "")


ROWS = [
    ("ECONOMICS:WWMPMI", "Factory survey, world (JPMorgan PMI)", "World", "survey", "bci:G20", "near", PMI + "; the OECD's business confidence of the G20 asks companies the same"),
    ("ECONOMICS:KRCLI+ECONOMICS:DECLI+ECONOMICS:JPCLI+ECONOMICS:CNCLI+ECONOMICS:FRCLI+ECONOMICS:ITCLI+ECONOMICS:USCLI+ECONOMICS:GBCLI", "Your sum of eight OECD leading indexes", "World", "lead", "sum8", "same",
     "shown as the average of the eight, so 100 is still the usual"),
    ("FRED:USALOLITONOSTSAM", "OECD leading index, normalised form", "USA", "lead", "cli:USA", "near", "FRED stopped it in January 2024; read from the OECD itself, in the form it still publishes"),
    ("FRED:ONMLOLITOAASTSAM", "OECD leading index, OECD and six large others", "World", "lead", "cli:G20", "near", "the OECD ended this group in 2022; the G20 holds nearly the same countries"),
    cli("KRCLI"),
    ("ECONOMICS:USMNO", "Factories' new orders survey (ISM)", "USA", "survey", "us_orders", "near", "ISM sells this survey; the factories' new orders of the Philadelphia, New York and Dallas Feds ask the same"),
    ("ECONOMICS:EUGDPYY", "Economic growth on a year", "Euro area", "act", "eu_gdp_y", "same", ""),
    ("ECONOMICS:USBCOI", "Factory survey (ISM PMI)", "USA", "survey", "bci:USA", "near", "ISM sells the figures; the OECD publishes the same survey rescaled as US business confidence"),
    ("ECONOMICS:EUGDPGA", "Economic growth on a quarter, yearly rate", "Euro area", "act", "eu_gdp_q", "same", ""),
    ("ECONOMICS:USCPMI", "Factory and services survey (S&P Global composite PMI)", "USA", "survey", "us_fed_all", "near", PMI + "; factories and services asked by the New York, Philadelphia and Dallas Feds"),
    ("ECONOMICS:USMPMI", "Factory survey (S&P Global PMI)", "USA", "survey", "us_fed_mfg", "near", PMI + "; factories asked by the New York, Philadelphia and Dallas Feds"),
    ("ECONOMICS:EUMPMI", "Factory survey (S&P Global PMI)", "Euro area", "survey", "eu_ind", "near", PMI + "; the European Commission's industry survey asks the same"),
    ("AMEX:EEM", "Stocks fund (EEM)", "Emerging", "mkt", "eem", "same", ""),
    ("ECONOMICS:USMPMI+ECONOMICS:EUMPMI", "Your sum of the US and euro area factory surveys", "US + euro area", "survey", "bci_us_eu", "near", PMI + "; the average of the OECD's business confidence of both"),
    ("FRED:CHNLORSGPNOSTSAM", "The economy against its trend, the yardstick of the OECD index", "CHN", "act", "bci:CHN", "near", "ended in December 2023; China's own companies survey, as the OECD scales it, follows the same cycle"),
    ("FRED:USALORSGPNOSTSAM", "The economy against its trend, the yardstick of the OECD index", "USA", "act", "us_gap", "near", "ended in November 2023; worked out here the same way: real GDP against what the economy can make"),
    ("FRED:MCUMFN", "Factory capacity in use", "USA", "hard", "fred:MCUMFN", "same", ""),
    ("FRED:WEI", "Weekly economic index (Dallas Fed)", "USA", "act", "fred:WEI", "same", ""),
    ("ECONOMICS:EUESI", "Investors' outlook survey (ZEW)", "Euro area", "survey", "eu_esi", "near", "ZEW sells its history; the European Commission's economic sentiment asks companies and households"),
    ("ECONOMICS:USDFMNORDI", "Factories' new orders, Texas (Dallas Fed)", "USA", "survey", "fred:VNWOSAMFRBDAL", "same", ""),
    ("ECONOMICS:JPMTO", "Machine tool orders", "JPN", "hard", "jp_tools", "near", "the makers' association gives no permission for automatic use; Japan's Cabinet Office counts machine tool orders too"),
    ("ECONOMICS:USWEI", "Weekly economic index (Dallas Fed)", "USA", "act", "fred:WEI", "same", ""),
    ("ECONOMICS:TWLEI", "The government's own leading index", "TWN", "lead", "tw", "own", "the trend-adjusted form the office announces"),
    ("ECONOMICS:JPLEI", "The government's own leading index", "JPN", "lead", "jp", "own", ""),
    ("ECONOMICS:CNLEI", "Conference Board leading index", "CHN", "lead", "cli:CHN", "near", "the Conference Board sells it; the OECD's index is built for the same purpose"),
    ("ECONOMICS:BRLEI", "Conference Board and FGV leading index", "BRA", "lead", "cli:BRA", "near", "sold by its makers; the OECD's index is built for the same purpose"),
    ("ECONOMICS:AULEI", "Westpac and Melbourne Institute leading index", "AUS", "lead", "cli:AUS", "near", "sold by its makers; the OECD's index is built for the same purpose"),
    ("ECONOMICS:MXLEI", "Economic activity, monthly", "MEX", "act", "cli:MEX", "near", "Mexico's office asks for a free key; the OECD's index is a real leading one, better than the activity figure"),
    ("ECONOMICS:MYLEI", "The government's own leading index", "MYS", "lead", "my", "own", ""),
    ("ECONOMICS:SGLEI", "The government's own leading index", "SGP", "lead", None, "none", "the office ended its table in March 2025 and now names only the change of the quarter, in the text of its reports"),
    ("ECONOMICS:THLEI", "Bank of Thailand leading index", "THA", "lead", None, "none", "the Bank of Thailand gives it to machines only with its own key (free, needs an account)"),
    ("ECONOMICS:ZALEI", "South African Reserve Bank leading index", "ZAF", "lead", "cli:ZAF", "near", "the Reserve Bank gives its own out as a PDF only; the OECD's index is built for the same purpose"),
    ("ECONOMICS:GBLEI", "Conference Board leading index", "GBR", "lead", "cli:GBR", "near", "the Conference Board sells it; the OECD's index is built for the same purpose"),
    cli("BRCLI"), cli("CACLI"), cli("CNCLI"), cli("MXCLI"), cli("JPCLI"), cli("INCLI"), cli("ITCLI"), cli("FRCLI"), cli("AUCLI"), cli("GBCLI"), cli("TRCLI"), cli("DECLI"), cli("USCLI"), cli("ZACLI"), cli("IDCLI"),
    ("ECONOMICS:CALEI", "Canada's composite leading index", "CAN", "lead", "cli:CAN", "near", "no free current source found; the OECD's index is built for the same purpose"),
    ("ECONOMICS:NOLEI", "Mainland economy, monthly growth", "NOR", "act", "no", "own", "TradingView calls it leading; it is the size of the economy, month by month"),
    ("ECONOMICS:PELEI", "Economic activity, monthly", "PER", "act", "pe", "own", "TradingView calls it leading; it is the monthly GDP, here seasonally adjusted"),
    ("ECONOMICS:KRLEI", "Statistics Korea leading index", "KOR", "lead", "cli:KOR", "near", "Korea's office asks for a key; the OECD's index is built for the same purpose"),
    ("ECONOMICS:BOLEI", "Economic activity, monthly", "BOL", "act", None, "none", "no figure after December 2024 was found; and it is activity, not a leading index"),
    ("ECONOMICS:CLLEI", "Economic activity, monthly (Imacec)", "CHL", "act", "cl", "own", "TradingView calls it leading; it is the monthly GDP"),
    ("ECONOMICS:FILEI", "Output, monthly trend indicator", "FIN", "act", "fi", "own", "TradingView calls it leading; it is the monthly GDP"),
    ("ECONOMICS:ECLEI", "Economic activity, monthly (Ideac)", "ECU", "act", None, "none", "no table that a machine can read was found at Ecuador's central bank; and it is activity, not a leading index"),
    ("ECONOMICS:PALEI", "Economic activity, monthly (Imae)", "PAN", "act", None, "none", "Panama's office publishes it as a PDF only; and it is activity, not a leading index"),
    ("ECONOMICS:TRLEI", "Central bank leading index", "TUR", "lead", "cli:TUR", "near", "the central bank asks for a key; it built the index together with the OECD"),
    ("ECONOMICS:PHLEI", "The government's own leading index", "PHL", "lead", None, "none", "no current figure is published: the last one found is from 2014"),
    ("ECONOMICS:PYLEI", "Economic activity, monthly (Imaep)", "PRY", "act", None, "none", "Paraguay's central bank turns automatic readers away; and it is activity, not a leading index"),
    ("ECONOMICS:USLEI", "Conference Board leading index", "USA", "lead", "us_lead", "near", "the Conference Board sells it; rebuilt here from the public figures behind it"),
    ("FRED:USSLIND", "Philadelphia Fed leading index", "USA", "lead", "us_lead", "near", "ended in February 2020; read from the same rebuilt index"),
]
NAMES = {"USA": "United States", "CHN": "China", "JPN": "Japan", "DEU": "Germany", "IND": "India", "GBR": "United Kingdom", "FRA": "France", "ITA": "Italy", "BRA": "Brazil", "CAN": "Canada", "MEX": "Mexico", "KOR": "South Korea",
         "AUS": "Australia", "ESP": "Spain", "IDN": "Indonesia", "TUR": "Türkiye", "ZAF": "South Africa", "TWN": "Taiwan", "SGP": "Singapore", "THA": "Thailand", "MYS": "Malaysia", "PHL": "Philippines", "NOR": "Norway",
         "FIN": "Finland", "CHL": "Chile", "PER": "Peru", "ECU": "Ecuador", "PAN": "Panama", "BOL": "Bolivia", "PRY": "Paraguay", "Emerging": "Emerging markets"}
# largest economies first (his rule: leaders at the top), by the IMF's 2025 dollars
SIZE = ["World", "USA", "US + euro area", "Euro area", "CHN", "DEU", "JPN", "IND", "GBR", "FRA", "ITA", "BRA", "CAN", "MEX", "KOR", "AUS", "ESP", "IDN", "TUR", "TWN", "SGP", "NOR", "THA", "PHL", "MYS", "ZAF", "CHL", "FIN", "PER",
        "ECU", "PAN", "BOL", "PRY", "Emerging"]
AREAS = [a for a in SIZE if a in set(TV.values()) | {"ESP"}]           # the 17 countries the OECD builds a leading index for
# what a stand-in itself is, wherever it is spoken of by its own name
NEAR = {"bci:G20": "companies' confidence, G20 (OECD)",
        "bci:USA": "companies' confidence (OECD, from the ISM survey)",
        "bci:CHN": "companies' confidence (OECD)",
        "bci_us_eu": "companies' confidence, average (OECD)",
        "us_orders": "new orders in three Fed districts",
        "us_fed_mfg": "factories in three Fed districts",
        "us_fed_all": "factories and services in three Fed districts",
        "eu_ind": "industry survey (European Commission)",
        "eu_esi": "economic sentiment (European Commission)",
        "jp_tools": "machine tool orders (Cabinet Office)",
        "us_gap": "the economy against what it can make",
        "us_lead": "leading index, rebuilt"}
