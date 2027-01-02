"""ue_catalog - what the unemployment engine reads: US measures (FRED), every state, and every country's source.

Each US row: (FRED id, short name, group, unit, good direction). good = "down" means a fall is good news (rates,
claims, weeks unemployed); "up" means a rise is good news (participation, employment ratio, openings, quits).
"""
VERSION = "1.0.0"

US = [
    # headline
    ("UNRATE", "Unemployment rate", "Headline", "%", "down"),
    ("U6RATE", "U-6 rate (unemployed + marginally attached + part time for economic reasons)", "Headline", "%", "down"),
    ("UNEMPLOY", "Unemployed people", "Headline", "thousands", "down"),
    ("CLF16OV", "Labor force", "Headline", "thousands", "up"),
    ("CIVPART", "Labor force participation rate", "Headline", "%", "up"),
    ("EMRATIO", "Employment to population ratio", "Headline", "%", "up"),
    ("LNS12300060", "Employment to population ratio, ages 25 to 54", "Headline", "%", "up"),
    ("LNS11300060", "Participation rate, ages 25 to 54", "Headline", "%", "up"),
    ("LNS14000060", "Unemployment rate, ages 25 to 54", "Headline", "%", "down"),
    ("SAHMREALTIME", "Sahm rule, real time (0.50 or more has marked every recession since 1970)", "Recession gauges", "pts", "down"),
    ("SAHMCURRENT", "Sahm rule, current data", "Recession gauges", "pts", "down"),
    ("NROU", "Noncyclical rate of unemployment (CBO)", "Recession gauges", "%", "down"),
    ("UNRATENSA", "Unemployment rate, not seasonally adjusted", "Headline", "%", "down"),
    # broader measures
    ("U1RATE", "U-1: unemployed 15 weeks or longer", "Broader measures (U-1 to U-6)", "%", "down"),
    ("U2RATE", "U-2: job losers", "Broader measures (U-1 to U-6)", "%", "down"),
    ("U4RATE", "U-4: plus discouraged workers", "Broader measures (U-1 to U-6)", "%", "down"),
    ("U5RATE", "U-5: plus all marginally attached", "Broader measures (U-1 to U-6)", "%", "down"),
    ("LNS12032194", "Part time for economic reasons", "Broader measures (U-1 to U-6)", "thousands", "down"),
    # duration
    ("UEMPMED", "Median weeks unemployed", "How long people stay unemployed", "weeks", "down"),
    ("UEMPMEAN", "Average weeks unemployed", "How long people stay unemployed", "weeks", "down"),
    ("UEMPLT5", "Unemployed less than 5 weeks", "How long people stay unemployed", "thousands", "down"),
    ("UEMP5TO14", "Unemployed 5 to 14 weeks", "How long people stay unemployed", "thousands", "down"),
    ("UEMP15T26", "Unemployed 15 to 26 weeks", "How long people stay unemployed", "thousands", "down"),
    ("UEMP27OV", "Unemployed 27 weeks or longer", "How long people stay unemployed", "thousands", "down"),
    ("LNS13025703", "Share of unemployed out 27 weeks or longer", "How long people stay unemployed", "%", "down"),
    # reasons
    ("LNS13023621", "Job losers", "Why people are unemployed", "thousands", "down"),
    ("LNS13023653", "Job losers on temporary layoff", "Why people are unemployed", "thousands", "down"),
    ("LNS13026638", "Permanent job losers", "Why people are unemployed", "thousands", "down"),
    ("LNS13023705", "Job leavers (quit to look for work)", "Why people are unemployed", "thousands", "down"),
    ("LNS13023557", "Re-entrants to the labor force", "Why people are unemployed", "thousands", "down"),
    ("LNS13023569", "New entrants", "Why people are unemployed", "thousands", "down"),
    # groups
    ("LNS14000001", "Men", "Who is unemployed", "%", "down"),
    ("LNS14000002", "Women", "Who is unemployed", "%", "down"),
    ("LNS14000012", "Ages 16 to 19", "Who is unemployed", "%", "down"),
    ("LNS14000036", "Ages 20 to 24", "Who is unemployed", "%", "down"),
    ("LNS14000089", "Ages 25 to 34", "Who is unemployed", "%", "down"),
    ("LNS14000091", "Ages 35 to 44", "Who is unemployed", "%", "down"),
    ("LNS14000093", "Ages 45 to 54", "Who is unemployed", "%", "down"),
    ("LNS14024230", "Ages 55 and over", "Who is unemployed", "%", "down"),
    ("LNS14000003", "White", "Who is unemployed", "%", "down"),
    ("LNS14000006", "Black or African American", "Who is unemployed", "%", "down"),
    ("LNS14000009", "Hispanic or Latino", "Who is unemployed", "%", "down"),
    ("LNS14032183", "Asian", "Who is unemployed", "%", "down"),
    ("LNU04073395", "Foreign born (not seasonally adjusted)", "Who is unemployed", "%", "down"),
    ("LNU04073413", "Native born (not seasonally adjusted)", "Who is unemployed", "%", "down"),
    ("LNU04074597", "People with a disability (not seasonally adjusted)", "Who is unemployed", "%", "down"),
    ("LNS14027659", "Less than high school, 25 and over", "By education", "%", "down"),
    ("LNS14027660", "High school, no college, 25 and over", "By education", "%", "down"),
    ("LNS14027689", "Some college or associate degree, 25 and over", "By education", "%", "down"),
    ("LNS14027662", "Bachelor's degree and higher, 25 and over", "By education", "%", "down"),
    ("CGBD25O", "Bachelor's degree only, 25 and over (not seasonally adjusted)", "By education", "%", "down"),
    ("CGMD25O", "Master's degree, 25 and over (not seasonally adjusted)", "By education", "%", "down"),
    # job market flows
    ("JTSJOL", "Job openings", "Openings, quits and layoffs (JOLTS)", "thousands", "up"),
    ("JTSJOR", "Job openings rate", "Openings, quits and layoffs (JOLTS)", "%", "up"),
    ("JTSQUR", "Quits rate", "Openings, quits and layoffs (JOLTS)", "%", "up"),
    ("JTSLDR", "Layoffs and discharges rate", "Openings, quits and layoffs (JOLTS)", "%", "down"),
]
US_WEEKLY = [
    ("ICSA", "Initial jobless claims", "number", "down"),
    ("IC4WSA", "Initial claims, 4 week average", "number", "down"),
    ("CCSA", "Continuing claims", "number", "down"),
    ("IURSA", "Insured unemployment rate", "%", "down"),
]
RECESSIONS = "USREC"
GROUP_ORDER = ["Headline", "Recession gauges", "Broader measures (U-1 to U-6)", "Openings, quits and layoffs (JOLTS)",
               "How long people stay unemployed", "Why people are unemployed", "Who is unemployed", "By education"]

STATES = [
    ("AL", "Alabama"), ("AK", "Alaska"), ("AZ", "Arizona"), ("AR", "Arkansas"), ("CA", "California"), ("CO", "Colorado"),
    ("CT", "Connecticut"), ("DE", "Delaware"), ("DC", "District of Columbia"), ("FL", "Florida"), ("GA", "Georgia"),
    ("HI", "Hawaii"), ("ID", "Idaho"), ("IL", "Illinois"), ("IN", "Indiana"), ("IA", "Iowa"), ("KS", "Kansas"),
    ("KY", "Kentucky"), ("LA", "Louisiana"), ("ME", "Maine"), ("MD", "Maryland"), ("MA", "Massachusetts"),
    ("MI", "Michigan"), ("MN", "Minnesota"), ("MS", "Mississippi"), ("MO", "Missouri"), ("MT", "Montana"),
    ("NE", "Nebraska"), ("NV", "Nevada"), ("NH", "New Hampshire"), ("NJ", "New Jersey"), ("NM", "New Mexico"),
    ("NY", "New York"), ("NC", "North Carolina"), ("ND", "North Dakota"), ("OH", "Ohio"), ("OK", "Oklahoma"),
    ("OR", "Oregon"), ("PA", "Pennsylvania"), ("RI", "Rhode Island"), ("SC", "South Carolina"), ("SD", "South Dakota"),
    ("TN", "Tennessee"), ("TX", "Texas"), ("UT", "Utah"), ("VT", "Vermont"), ("VA", "Virginia"), ("WA", "Washington"),
    ("WV", "West Virginia"), ("WI", "Wisconsin"), ("WY", "Wyoming"), ("PR", "Puerto Rico"),
]

# Eurostat geo code -> ISO3 (the European database: une_rt_m, seasonally adjusted, % of labour force)
EUROSTAT_GEO = {
    "EU27_2020": "EU", "EA21": "EA", "BE": "BEL", "BG": "BGR", "CZ": "CZE", "DK": "DNK", "DE": "DEU", "EE": "EST",
    "IE": "IRL", "EL": "GRC", "ES": "ESP", "FR": "FRA", "HR": "HRV", "IT": "ITA", "CY": "CYP", "LV": "LVA", "LT": "LTU",
    "LU": "LUX", "HU": "HUN", "MT": "MLT", "NL": "NLD", "AT": "AUT", "PL": "POL", "PT": "PRT", "RO": "ROU", "SI": "SVN",
    "SK": "SVK", "FI": "FIN", "SE": "SWE", "IS": "ISL", "NO": "NOR", "CH": "CHE", "UK": "GBR", "BA": "BIH", "MK": "MKD",
    "TR": "TUR", "US": None, "JP": None,
}
AGGREGATES = {"EU": "European Union", "EA": "Euro area", "OECD": "OECD", "G7": "G7"}

# country -> (fund, name) for the graded signal; SPY is graded against cash (BIL), every other fund against SPY
FUNDS = {
    "USA": "SPY", "CAN": "EWC", "MEX": "EWW", "BRA": "EWZ", "CHL": "ECH", "PER": "EPU", "ARG": "ARGT", "COL": "GXG",
    "GBR": "EWU", "DEU": "EWG", "FRA": "EWQ", "ITA": "EWI", "ESP": "EWP", "NLD": "EWN", "BEL": "EWK", "CHE": "EWL",
    "SWE": "EWD", "AUT": "EWO", "IRL": "EIRL", "POL": "EPOL", "NOR": "NORW", "DNK": "EDEN", "FIN": "EFNL", "GRC": "GREK",
    "TUR": "TUR", "ISR": "EIS", "JPN": "EWJ", "KOR": "EWY", "HKG": "EWH", "AUS": "EWA", "NZL": "ENZL", "TWN": "EWT",
    "CHN": "MCHI", "IND": "INDA", "ZAF": "EZA", "SGP": "EWS", "IDN": "EIDO", "PHL": "EPHE", "THA": "THD", "MYS": "EWM",
    "SAU": "KSA", "EA": "EZU",
}

# countries the person named: always shown first after the United States, with their own national source on top
FOCUS = ["HKG", "CHL", "PER", "KOR"]

# Hong Kong: Census and Statistics Department table 210-06101 (labour force, unemployment, underemployment)
HK_TABLES = ("210-06101", "210-06103")
# Peru: Banco Central de Reserva del Perú, Lima Metropolitana employment survey (3 month moving average)
PERU = [
    ("PN38063GM", "rate", "Unemployment rate, Lima Metropolitana"),
    ("PN38064GM", "men", "Men"),
    ("PN38065GM", "women", "Women"),
    ("PN38066GM", "youth", "Ages 14 to 24"),
    ("PN38067GM", "age25_44", "Ages 25 to 44"),
    ("PN38068GM", "age45", "Ages 45 and over"),
    ("PN38061GM", "adequate", "Adequately employed (thousands)"),
    ("PN38062GM", "underemployed", "Underemployed (thousands)"),
]

SOURCES = {
    "fred": ("U.S. Bureau of Labor Statistics and U.S. Department of Labor, through FRED (Federal Reserve Bank of St. Louis)",
             "https://fred.stlouisfed.org/categories/32447"),
    "eurostat": ("Eurostat, Unemployment by sex and age, monthly data (une_rt_m)",
                 "https://ec.europa.eu/eurostat/databrowser/view/une_rt_m/default/table"),
    "oecd": ("OECD, Monthly unemployment rates (harmonised)", "https://data-explorer.oecd.org/"),
    "ilo": ("International Labour Organization, ILOSTAT", "https://ilostat.ilo.org/data/"),
    "hk": ("Census and Statistics Department, Hong Kong (table 210-06101)",
           "https://www.censtatd.gov.hk/en/web_table.html?id=210-06101"),
    "bcrp": ("Banco Central de Reserva del Perú, BCRPData (Lima Metropolitana employment)",
             "https://estadisticas.bcrp.gob.pe/estadisticas/series/mensuales/empleo"),
    "wb": ("World Bank, World Development Indicators (modelled ILO estimates)",
           "https://data.worldbank.org/indicator/SL.UEM.TOTL.ZS"),
    "imf": ("IMF, World Economic Outlook", "https://www.imf.org/en/Publications/WEO"),
}


def fred_monthly():
    return [r[0] for r in US] + [RECESSIONS] + ["%sUR" % s for s, _ in STATES]


def fred_weekly():
    return [r[0] for r in US_WEEKLY] + ["%sICLAIMS" % s for s, _ in STATES if s != "PR"]
